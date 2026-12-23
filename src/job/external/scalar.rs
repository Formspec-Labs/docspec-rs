//! Scalar functions answered by long-lived programs, one Arrow batch at a time.
// Rust guideline compliant 2026-02-21
use super::{Code, Function, Interface, encode, process::Program};
use crate::{Error, Result, budget::Budget};
use arrow::{
    array::{ArrayRef, new_empty_array},
    datatypes::{DataType, SchemaRef},
    ipc::{reader::StreamReader, writer::StreamWriter},
    record_batch::RecordBatch,
};
use datafusion::{
    common::{DataFusionError, ScalarValue},
    logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    },
    prelude::SessionContext,
};
use std::{
    hash::{Hash, Hasher},
    io::{BufReader, BufWriter},
    os::unix::process::CommandExt,
    path::PathBuf,
    process::{Child, ChildStdin, ChildStdout, Stdio},
    sync::{Arc, Mutex, mpsc},
};

pub(super) fn register(
    context: &SessionContext,
    budget: &Budget,
    function: &Arc<Function>,
    live: bool,
) -> Result<()> {
    super::sql::require_new_name(context, &function.name)?;
    let workers = Workers::new(function.clone(), budget.clone())?;
    let kinds = workers
        .arguments
        .fields()
        .iter()
        .map(|field| field.data_type().clone())
        .collect();
    context.register_udf(ScalarUDF::from(External {
        workers,
        signature: Signature::exact(kinds, Volatility::Immutable),
        live,
    }));
    Ok(())
}

#[derive(Debug)]
struct External {
    workers: Workers,
    signature: Signature,
    live: bool,
}
impl PartialEq for External {
    fn eq(&self, other: &Self) -> bool {
        self.workers.function.sha256 == other.workers.function.sha256
    }
}
impl Eq for External {}
impl Hash for External {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.workers.function.sha256.hash(state);
    }
}

impl ScalarUDFImpl for External {
    fn name(&self) -> &str {
        &self.workers.function.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(self.workers.returns.field(0).data_type().clone())
    }
    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if !self.live {
            return Err(DataFusionError::Plan(
                "schema-only preparation does not run functions".into(),
            ));
        }
        let constant = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let rows = if constant { 1 } else { args.number_rows };
        let arrays = args
            .args
            .iter()
            .map(|value| value.to_array(rows))
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        let result = self
            .workers
            .call(arrays, rows)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        Ok(if constant {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
        } else {
            ColumnarValue::Array(result)
        })
    }
}

/// Idle programs for one scalar function; each concurrent batch takes or starts one.
#[derive(Debug)]
pub(super) struct Workers {
    function: Arc<Function>,
    program: Program,
    arguments: SchemaRef,
    returns: SchemaRef,
    budget: Budget,
    idle: Mutex<Vec<Worker>>,
}

impl Workers {
    pub(super) fn new(function: Arc<Function>, budget: Budget) -> Result<Self> {
        let (Interface::Scalar { arguments, returns }, Code::Program(program)) =
            (&function.interface, &function.code)
        else {
            return Err(Error::refusal("invalid_spec", "not a scalar program"));
        };
        Ok(Self {
            program: program.clone(),
            arguments: arguments.clone(),
            returns: returns.clone(),
            function,
            budget,
            idle: Mutex::default(),
        })
    }

    /// Computes one result per row, blocking the calling thread.
    pub(super) fn call(&self, arguments: Vec<ArrayRef>, rows: usize) -> Result<ArrayRef> {
        if rows == 0 {
            return Ok(new_empty_array(self.returns.field(0).data_type()));
        }
        let batch = RecordBatch::try_new(self.arguments.clone(), arguments)?;
        let idle = self
            .idle
            .lock()
            .map_err(|_| Error::refusal("worker", "function worker list is poisoned"))?
            .pop();
        let mut worker = match idle {
            Some(worker) => worker,
            None => Worker::start(&self.program, &self.arguments, &self.returns)?,
        };
        // A failed worker is dropped here, which stops its program.
        let result = worker.exchange(&self.program, &batch)?;
        let name = &self.function.name;
        super::require_columns(
            &format!("the reply of function {name:?}"),
            &result.schema(),
            &self.returns,
        )?;
        if result.num_rows() != rows {
            return Err(Error::refusal(
                "function_rows",
                format!(
                    "function {name:?} returned {} rows for {rows}",
                    result.num_rows()
                ),
            ));
        }
        if result.get_array_memory_size() > self.budget.limits.max_batch_bytes {
            return Err(Error::refusal(
                "capacity",
                format!("a reply of function {name:?} exceeds the batch byte allowance"),
            ));
        }
        self.idle
            .lock()
            .map_err(|_| Error::refusal("worker", "function worker list is poisoned"))?
            .push(worker);
        Ok(arrow::compute::cast(
            result.column(0),
            self.returns.field(0).data_type(),
        )?)
    }
}

/// One running program, in its own process group so its children stop with it.
struct Worker {
    child: Child,
    input: Option<StreamWriter<BufWriter<ChildStdin>>>,
    /// The program's reply stream, opened after its first batch: only then has it a schema.
    output: Output,
    errors: PathBuf,
}
impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("child", &self.child)
            .finish_non_exhaustive()
    }
}
enum Output {
    Unopened(Option<ChildStdout>),
    Open(Box<StreamReader<BufReader<ChildStdout>>>),
}

impl Worker {
    fn start(program: &Program, arguments: &SchemaRef, returns: &SchemaRef) -> Result<Self> {
        let request = program
            .work
            .0
            .join(format!("worker-{}.json", uuid::Uuid::new_v4().simple()));
        std::fs::write(
            &request,
            serde_json::to_vec(&serde_json::json!({
                "function": program.name,
                "kind": "scalar",
                "returns": encode(returns)?,
            }))?,
        )?;
        let errors = request.with_extension("stderr");
        let mut child = program
            .command(&request, &errors)?
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .process_group(0)
            .spawn()
            .map_err(|error| program.failed(&format!("did not start: {error}"), &errors))?;
        let stdin = child.stdin.take();
        let output = Output::Unopened(child.stdout.take());
        // Owned before the first write, so a program that ends at once is still reaped.
        let mut worker = Self {
            child,
            input: None,
            output,
            errors,
        };
        let stdin = stdin.ok_or_else(|| Error::refusal("worker", "function input is closed"))?;
        worker.input = Some(
            StreamWriter::try_new_buffered(stdin, arguments)
                .map_err(|_| program.failed("stopped early", &worker.errors))?,
        );
        Ok(worker)
    }

    /// Sends one batch and waits for its reply, within the function's time limit.
    fn exchange(&mut self, program: &Program, batch: &RecordBatch) -> Result<RecordBatch> {
        let (finished, wait) = mpsc::channel::<()>();
        let group = rustix::process::Pid::from_child(&self.child);
        let timeout = program.timeout;
        // The child is reaped only after this thread ends, so its group stays its own.
        let watch = std::thread::Builder::new().spawn(move || {
            let expired = wait.recv_timeout(timeout) == Err(mpsc::RecvTimeoutError::Timeout);
            if expired {
                let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
            }
            expired
        })?;
        let reply = self.send_and_receive(batch);
        drop(finished);
        let expired = watch
            .join()
            .map_err(|_| Error::refusal("worker", "function time limit thread failed"))?;
        if expired {
            return Err(program.timed_out(&self.errors));
        }
        reply.map_err(|error| {
            // Let the program finish writing its own explanation before quoting it.
            self.stop();
            program.failed(&format!("did not answer a batch: {error}"), &self.errors)
        })
    }

    fn send_and_receive(
        &mut self,
        batch: &RecordBatch,
    ) -> std::result::Result<RecordBatch, arrow::error::ArrowError> {
        let closed = || arrow::error::ArrowError::IpcError("the program closed its stream".into());
        let input = self.input.as_mut().ok_or_else(closed)?;
        input.write(batch)?;
        input.flush()?;
        if let Output::Unopened(stdout) = &mut self.output {
            let stdout = stdout.take().ok_or_else(closed)?;
            self.output = Output::Open(Box::new(StreamReader::try_new_buffered(stdout, None)?));
        }
        let Output::Open(output) = &mut self.output else {
            return Err(closed());
        };
        output.next().ok_or_else(closed)?
    }

    /// Closes the program's input, gives it a moment to end, then stops its whole group.
    fn stop(&mut self) {
        self.input = None;
        for _ in 0..50 {
            if !matches!(self.child.try_wait(), Ok(None)) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let group = rustix::process::Pid::from_child(&self.child);
        let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
        let _ = self.child.wait();
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.stop();
    }
}
