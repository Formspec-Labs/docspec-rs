//! Catalog functions: reusable SQL or programs, used as job steps or called inside SQL.
//!
//! A function is a folder with a `function.json` entry and the files it names.
//! SQL functions become part of the calling query, so they cost nothing at run
//! time and later steps are planned through them. Programs cover the rest.
//!
//! `DocSpec` copies exactly those files into job scratch, hashes the copy
//! and runs from it, so the recorded fingerprint is the code that ran and an
//! unlisted file is missing when the function needs it. Programs are separate
//! processes: any language works and a crash is an ordinary step failure. They
//! are not sandboxed; a catalog holds only code its owner trusts.
// Rust guideline compliant 2026-02-21
mod check;
mod process;
mod scalar;
mod sql;

use super::{Job, JobSpec, JobStep, SqlQuery, StepStorage, materialized, plan};
use crate::{Error, Result, budget::Budget};
use arrow::{
    datatypes::{DataType, Field, Schema, SchemaRef},
    ipc::writer::StreamWriter,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use datafusion::prelude::{cast, ident};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Component, Path, PathBuf},
    str::FromStr,
    sync::Arc,
    time::Duration,
};

pub use check::{FunctionReport, TestReport, test_catalog};

const ENTRY: &str = "function.json";

/// One catalog function a job may use, optionally pinned to exact code.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionRef {
    /// The function's folder, or a folder of function folders to make all of them available.
    pub path: PathBuf,
    /// Fingerprint one function's entry and files must have before anything runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
}

/// One step computed by a table function from the results of SQL queries.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionStep {
    pub name: String,
    pub function: FunctionCall,
    #[serde(default)]
    pub release_after: Vec<String>,
}

/// The function to run, one query per declared input, and free-form settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionCall {
    pub name: String,
    #[serde(default)]
    pub inputs: BTreeMap<String, String>,
    #[serde(default)]
    pub parameters: BTreeMap<String, Value>,
}

/// Whether a function runs as a job step or on rows inside SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FunctionKind {
    Table,
    Scalar,
}

/// The exact function code used by completed parts of a job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionResult {
    pub name: String,
    pub version: String,
    pub kind: FunctionKind,
    pub sha256: String,
    /// The author's promise that equal inputs give equal results; not verified.
    pub repeatable: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outputs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queries: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Column {
    name: String,
    #[serde(rename = "type")]
    data_type: TypeName,
}

/// An Arrow type by its name, such as `Int64`, `Utf8` or `Date32`.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "String")]
struct TypeName(DataType);
impl TryFrom<String> for TypeName {
    type Error = String;
    fn try_from(name: String) -> std::result::Result<Self, String> {
        DataType::from_str(&name)
            .map(Self)
            .map_err(|error| format!("{name:?} is not an Arrow type: {error}"))
    }
}

/// `function.json` as written; [`Interface`] holds the parts that differ by kind.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    name: String,
    version: String,
    /// What the function does, for people reading the catalog.
    #[serde(default, rename = "description")]
    _description: String,
    kind: FunctionKind,
    /// The program and its first arguments; one of `command`, `query` or `expression` is given.
    command: Option<Vec<String>>,
    /// The SQL file that computes a table function from its named inputs.
    query: Option<String>,
    /// The SQL expression that computes a scalar function from its named arguments.
    expression: Option<String>,
    /// Folder the program's `files` are relative to, seen from the entry's own folder.
    /// It lets a function use code that lives elsewhere in the same project.
    #[serde(default = "own_folder")]
    root: PathBuf,
    #[serde(default)]
    files: Vec<String>,
    inputs: Option<BTreeMap<String, Vec<Column>>>,
    arguments: Option<Vec<Column>>,
    returns: Value,
    #[serde(default = "yes")]
    repeatable: bool,
    #[serde(default)]
    environment: Vec<String>,
    #[serde(default = "five_minutes")]
    timeout_seconds: u64,
    #[serde(default)]
    tests: Vec<Value>,
}
fn own_folder() -> PathBuf {
    PathBuf::from(".")
}
const fn yes() -> bool {
    true
}
const fn five_minutes() -> u64 {
    300
}

/// What a function takes and gives, checked on both sides of every run.
#[derive(Debug)]
enum Interface {
    Table {
        inputs: BTreeMap<String, SchemaRef>,
        returns: SchemaRef,
    },
    Scalar {
        arguments: SchemaRef,
        returns: SchemaRef,
    },
}

/// A loaded catalog entry, ready to start from its private copy of the code.
#[derive(Debug)]
struct Function {
    name: String,
    version: String,
    sha256: String,
    repeatable: bool,
    interface: Interface,
    tests: Vec<Value>,
    code: Code,
}

/// How a function computes its result.
#[derive(Debug)]
enum Code {
    Program(process::Program),
    /// A query over the inputs, or an expression over the arguments.
    Sql(String),
}

/// A directory under job scratch, removed with its last user.
#[derive(Debug)]
struct WorkDir(PathBuf);
impl WorkDir {
    fn new(root: &Path) -> Result<Self> {
        let path = std::path::absolute(root)?.join(format!(
            "docspec-function-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }
    /// Adds the helpers a function may import, so no function folder carries a copy.
    fn with_helpers(root: &Path) -> Result<Self> {
        let work = Self::new(root)?;
        std::fs::create_dir(work.helpers())?;
        std::fs::write(
            work.helpers().join("docspec_function.py"),
            include_str!("external/docspec_function.py"),
        )?;
        Ok(work)
    }

    fn helpers(&self) -> PathBuf {
        self.0.join("helpers")
    }
}
impl Drop for WorkDir {
    fn drop(&mut self) {
        // Scratch cleanup must not replace the outcome of the job.
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::refusal("invalid_function", message)
}

impl Function {
    /// Copies the function folder at `path` into `work`, then hashes and checks the copy.
    fn load(path: &Path, work: Arc<WorkDir>, budget: &Budget) -> Result<Self> {
        Self::read(path, work, budget)
            .map_err(|error| error.context(format_args!("function {}", path.display())))
    }

    fn read(source: &Path, work: Arc<WorkDir>, budget: &Budget) -> Result<Self> {
        let code = work
            .0
            .join(format!("code-{}", uuid::Uuid::new_v4().simple()));
        let mut hashes = BTreeMap::new();
        copy_hashed(source, ENTRY, &code, &mut hashes, budget)?;
        let size = std::fs::metadata(code.join(ENTRY))?.len();
        if size > budget.limits.max_metadata_bytes as u64 {
            return Err(Error::refusal(
                "metadata_capacity",
                "function entry exceeds the metadata allowance",
            ));
        }
        let entry: Entry = serde_json::from_slice(&std::fs::read(code.join(ENTRY))?)
            .map_err(|error| invalid(error.to_string()))?;
        entry.check()?;
        if entry.root.is_absolute() {
            return Err(invalid("root must be relative to the function's folder"));
        }
        let source = &source.join(&entry.root);
        for file in entry.query.iter().chain(&entry.files) {
            if hashes.contains_key(file) {
                return Err(invalid(format!("file {file:?} is listed twice")));
            }
            copy_hashed(source, file, &code, &mut hashes, budget)?;
        }
        // The format of `sha256sum` over sorted names, so anyone can recompute it.
        let listing: String = hashes
            .iter()
            .map(|(name, digest)| format!("{digest}  {name}\n"))
            .collect();
        let interface = entry.interface()?;
        let source = match (entry.command, entry.query, entry.expression) {
            (Some(command), None, None) if command.first().is_some_and(|c| !c.is_empty()) => {
                Code::Program(process::Program {
                    name: entry.name.clone(),
                    command,
                    directory: code,
                    environment: entry.environment,
                    timeout: Duration::from_secs(entry.timeout_seconds),
                    work,
                })
            }
            (None, Some(query), None) if entry.kind == FunctionKind::Table => {
                Code::Sql(std::fs::read_to_string(code.join(query))?)
            }
            (None, None, Some(expression)) if entry.kind == FunctionKind::Scalar => {
                Code::Sql(expression)
            }
            _ => {
                return Err(invalid(
                    "give exactly one of command, query (table functions) or expression (scalar functions)",
                ));
            }
        };
        Ok(Self {
            sha256: super::spec::sha256_hex(listing.as_bytes()),
            interface,
            tests: entry.tests,
            repeatable: entry.repeatable,
            code: source,
            name: entry.name,
            version: entry.version,
        })
    }

    const fn kind(&self) -> FunctionKind {
        match self.interface {
            Interface::Table { .. } => FunctionKind::Table,
            Interface::Scalar { .. } => FunctionKind::Scalar,
        }
    }
}

/// Copies one listed file and records its digest under its listed name.
fn copy_hashed(
    source: &Path,
    name: &str,
    target: &Path,
    hashes: &mut BTreeMap<String, String>,
    budget: &Budget,
) -> Result<()> {
    let relative = Path::new(name);
    if relative.as_os_str().is_empty()
        || !relative
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
        || name.contains('\n')
    {
        return Err(invalid(format!(
            "file {name:?} must be a relative path inside the function's root folder"
        )));
    }
    let from = source.join(relative);
    if !from.is_file() {
        return Err(Error::refusal(
            "missing_function_file",
            format!("{} is not a file", from.display()),
        ));
    }
    let to = target.join(relative);
    if let Some(parent) = to.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::copy(&from, &to)?;
    let (digest, _) = super::spec::hash_local_file(&to, budget)?;
    hashes.insert(name.to_owned(), digest);
    Ok(())
}

impl Entry {
    fn check(&self) -> Result<()> {
        if !self
            .name
            .starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
            || !self
                .name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        {
            return Err(invalid(format!(
                "name {:?} must use lowercase letters, digits and underscores, and not start with a digit",
                self.name
            )));
        }
        if self.version.trim().is_empty() {
            return Err(invalid("version must not be empty"));
        }
        if self.timeout_seconds == 0 {
            return Err(invalid("timeout_seconds must be positive"));
        }
        if self.kind == FunctionKind::Scalar && !self.repeatable {
            return Err(invalid(
                "a scalar function must be repeatable, because a query may call it in any order or more than once",
            ));
        }
        Ok(())
    }

    fn interface(&self) -> Result<Interface> {
        let returns = |error: serde_json::Error| invalid(format!("returns: {error}"));
        match (self.kind, &self.inputs, &self.arguments) {
            (FunctionKind::Table, Some(inputs), None) => Ok(Interface::Table {
                inputs: inputs
                    .iter()
                    .map(|(name, columns)| Ok((name.clone(), schema(columns)?)))
                    .collect::<Result<_>>()?,
                returns: schema(&Vec::<Column>::deserialize(&self.returns).map_err(returns)?)?,
            }),
            (FunctionKind::Scalar, None, Some(arguments)) if !arguments.is_empty() => {
                Ok(Interface::Scalar {
                    arguments: schema(arguments)?,
                    returns: Arc::new(Schema::new(vec![Field::new(
                        "result",
                        TypeName::deserialize(&self.returns).map_err(returns)?.0,
                        true,
                    )])),
                })
            }
            (FunctionKind::Table, ..) => {
                Err(invalid("a table function declares inputs, not arguments"))
            }
            (FunctionKind::Scalar, ..) => Err(invalid(
                "a scalar function declares at least one argument, and no inputs",
            )),
        }
    }
}

fn schema(columns: &[Column]) -> Result<SchemaRef> {
    let mut names = BTreeSet::new();
    if columns.is_empty() || !columns.iter().all(|column| names.insert(&column.name)) {
        return Err(invalid(
            "columns and arguments need at least one entry and distinct names",
        ));
    }
    Ok(Arc::new(Schema::new(
        columns
            .iter()
            .map(|column| Field::new(&column.name, column.data_type.0.clone(), true))
            .collect::<Vec<_>>(),
    )))
}

/// One plain type for each family of string and binary encodings.
fn plain(kind: &DataType) -> DataType {
    match kind {
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        DataType::Dictionary(_, value) => plain(value),
        other => other.clone(),
    }
}

/// Refuses a table whose column names, order or types differ from the declaration.
fn require_columns(what: &str, actual: &Schema, declared: &Schema) -> Result<()> {
    let same = actual.fields().len() == declared.fields().len()
        && actual
            .fields()
            .iter()
            .zip(declared.fields())
            .all(|(a, d)| a.name() == d.name() && plain(a.data_type()) == plain(d.data_type()));
    if same {
        return Ok(());
    }
    let describe = |schema: &Schema| {
        schema
            .fields()
            .iter()
            .map(|field| format!("{} {}", field.name(), plain(field.data_type())))
            .collect::<Vec<_>>()
            .join(", ")
    };
    Err(Error::refusal(
        "function_columns",
        format!(
            "{what} has columns ({}), but {ENTRY} declares ({})",
            describe(actual),
            describe(declared)
        ),
    ))
}

/// The declared result, as an Arrow IPC schema message any Arrow library reads.
fn encode(schema: &Schema) -> Result<String> {
    Ok(STANDARD.encode(StreamWriter::try_new(Vec::new(), schema)?.into_inner()?))
}

/// The function folder at `path`, or every function folder directly inside it.
fn folders(path: &Path) -> Result<Vec<PathBuf>> {
    if path.join(ENTRY).is_file() {
        return Ok(vec![path.to_owned()]);
    }
    let mut folders = std::fs::read_dir(path)
        .map_err(Error::from)
        .map_err(|error| error.context(format_args!("function catalog {}", path.display())))?
        .map(|entry| Ok(entry?.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    folders.retain(|folder| folder.join(ENTRY).is_file());
    if folders.is_empty() {
        return Err(Error::refusal(
            "missing_function",
            format!("{} holds no {ENTRY} and no function folder", path.display()),
        ));
    }
    folders.sort();
    Ok(folders)
}

/// The functions one job declared, by name.
#[derive(Debug, Default)]
pub(super) struct Functions(BTreeMap<String, Arc<Function>>);

impl Functions {
    /// Loads and checks every declared function before any input is read.
    pub(super) async fn load(spec: &JobSpec, scratch: &Path, budget: &Budget) -> Result<Self> {
        if spec.functions.is_empty() {
            let functions = Self::default();
            functions.check_calls(spec)?;
            return Ok(functions);
        }
        let references = spec.functions.clone();
        let scratch = scratch.to_owned();
        let worker_budget = budget.clone();
        let functions = budget
            .blocking_admitted_queued(move || {
                let work = Arc::new(WorkDir::with_helpers(&scratch)?);
                let mut functions = Self::default();
                for FunctionRef { path, sha256 } in &references {
                    let Some(pin) = sha256 else {
                        for folder in folders(path)? {
                            functions.add(Function::load(
                                &folder,
                                work.clone(),
                                &worker_budget,
                            )?)?;
                        }
                        continue;
                    };
                    let function = Function::load(path, work.clone(), &worker_budget)?;
                    if pin != &function.sha256 {
                        return Err(Error::refusal(
                            "function_changed",
                            format!(
                                "function {:?} has fingerprint {}, but the job pins {pin}",
                                function.name, function.sha256
                            ),
                        ));
                    }
                    functions.add(function)?;
                }
                Ok(functions)
            })
            .await?;
        functions.check_calls(spec)?;
        Ok(functions)
    }

    fn add(&mut self, function: Function) -> Result<()> {
        let name = function.name.clone();
        if self.0.insert(name.clone(), Arc::new(function)).is_some() {
            return Err(Error::refusal(
                "invalid_spec",
                format!("function {name:?} is declared twice"),
            ));
        }
        Ok(())
    }

    fn check_calls(&self, spec: &JobSpec) -> Result<()> {
        for step in &spec.steps {
            if let JobStep::Function(step) = step {
                self.table(&step.function)
                    .map_err(|error| error.context(format_args!("step {:?}", step.name)))?;
            }
        }
        Ok(())
    }

    fn table(&self, call: &FunctionCall) -> Result<Table<'_>> {
        let function = self.0.get(&call.name).ok_or_else(|| {
            Error::refusal(
                "missing_function",
                format!(
                    "function {:?} is not listed in the job's functions",
                    call.name
                ),
            )
        })?;
        let Interface::Table { inputs, returns } = &function.interface else {
            return Err(Error::refusal(
                "invalid_spec",
                format!(
                    "{:?} is a scalar function; call it inside a query",
                    call.name
                ),
            ));
        };
        if !inputs.keys().eq(call.inputs.keys()) {
            let names = |keys: Vec<&String>| format!("{keys:?}");
            return Err(Error::refusal(
                "invalid_spec",
                format!(
                    "function {:?} takes inputs {}, but the step supplies {}",
                    call.name,
                    names(inputs.keys().collect()),
                    names(call.inputs.keys().collect())
                ),
            ));
        }
        Ok(Table {
            function,
            inputs,
            returns,
        })
    }

    /// Adds scalar functions to `job`; with `live` false programs plan but refuse to run.
    pub(super) fn register(&self, job: &Job, live: bool) -> Result<()> {
        let mut expressions = Vec::new();
        for function in self.0.values() {
            match (&function.interface, &function.code) {
                (Interface::Scalar { arguments, returns }, Code::Sql(expression)) => {
                    sql::declare(&job.context, &function.name, arguments, returns)?;
                    expressions.push((function, expression));
                }
                (Interface::Scalar { .. }, Code::Program(_)) => {
                    scalar::register(&job.context, &job.budget, function, live)?;
                }
                (Interface::Table { .. }, _) => {}
            }
        }
        sql::define(&job.context, &expressions)
    }

    /// Plans a function step without running programs and registers its declared result.
    pub(super) async fn describe(&self, job: &Job, step: &FunctionStep) -> Result<SchemaRef> {
        let call = &step.function;
        let table = self.table(call)?;
        if let Code::Sql(query) = &table.function.code {
            sql::view(job, &step.name, query, call, table.inputs, table.returns).await?;
            return Ok(table.returns.clone());
        }
        for (name, declared) in table.inputs {
            let frame = job.sql(&call.inputs[name]).await?;
            let actual = plan::declared_schema(&frame, &job.budget)?;
            require_columns(&format!("input {name:?}"), &actual, declared)?;
        }
        job.context.register_table(
            &step.name,
            Arc::new(plan::SchemaOnlyTable(table.returns.clone())),
        )?;
        Ok(table.returns.clone())
    }

    /// Runs a table function and keeps its result as step `name`.
    pub(super) async fn run(
        &self,
        job: &Job,
        name: &str,
        call: &FunctionCall,
    ) -> Result<(StepStorage, usize, usize)> {
        let table = self.table(call)?;
        if job.context.table_exist(name)? {
            return Err(Error::refusal(
                "invalid_spec",
                "named relation already exists",
            ));
        }
        match &table.function.code {
            Code::Sql(query) => {
                sql::view(job, name, query, call, table.inputs, table.returns).await?;
                Ok((StepStorage::View, 0, 0))
            }
            Code::Program(program) => table.run(job, name, call, program).await,
        }
    }

    /// Whether `sql` calls scalar function `name`, directly or through another SQL function.
    fn calls(&self, sql: &str, name: &str) -> bool {
        sql::calls(sql, name)
            || self.0.values().any(|function| {
                function.name != name
                    && function.kind() == FunctionKind::Scalar
                    // Follow only calls that are there; definitions never form a cycle.
                    && sql::calls(sql, &function.name)
                    && matches!(&function.code, Code::Sql(body) if self.calls(body, name))
            })
    }

    /// The functions used by the parts of `spec` that completed.
    pub(super) fn used(&self, spec: &JobSpec, completed: &super::JobResult) -> Vec<FunctionResult> {
        let steps = &spec.steps[..completed.steps.len()];
        let outputs = &spec.outputs[..completed.outputs.len()];
        let queries: &[SqlQuery] = &spec.queries[..completed.queries.len()];
        self.0
            .values()
            .map(|function| {
                let calls = |sql: &str| {
                    function.kind() == FunctionKind::Scalar && self.calls(sql, &function.name)
                };
                FunctionResult {
                    name: function.name.clone(),
                    version: function.version.clone(),
                    kind: function.kind(),
                    sha256: function.sha256.clone(),
                    repeatable: function.repeatable,
                    steps: steps
                        .iter()
                        .filter(|step| match step {
                            JobStep::Sql(step) => calls(&step.sql),
                            JobStep::Components(step) => calls(&step.components.sql),
                            JobStep::Function(step) => {
                                step.function.name == function.name
                                    || step.function.inputs.values().any(|sql| calls(sql))
                                    || matches!(
                                        self.0.get(&step.function.name).map(|step| &step.code),
                                        Some(Code::Sql(query)) if calls(query)
                                    )
                            }
                            #[cfg(feature = "substrait")]
                            JobStep::Substrait(_) => false,
                        })
                        .map(|step| step.name().to_owned())
                        .collect(),
                    outputs: outputs
                        .iter()
                        .filter(|output| calls(&output.sql))
                        .map(|output| output.name.clone())
                        .collect(),
                    queries: queries
                        .iter()
                        .filter(|query| calls(&query.sql))
                        .map(|query| query.name.clone())
                        .collect(),
                }
            })
            .filter(|used| {
                !(used.steps.is_empty() && used.outputs.is_empty() && used.queries.is_empty())
            })
            .collect()
    }
}

/// A table function whose call supplies exactly its declared inputs.
struct Table<'a> {
    function: &'a Arc<Function>,
    inputs: &'a BTreeMap<String, SchemaRef>,
    returns: &'a SchemaRef,
}

impl Table<'_> {
    async fn run(
        &self,
        job: &Job,
        name: &str,
        call: &FunctionCall,
        program: &process::Program,
    ) -> Result<(StepStorage, usize, usize)> {
        let run = WorkDir::new(&program.work.0)?;
        let mut scratch = job.budget.limits.scratch_bytes;
        let mut inputs = BTreeMap::new();
        for (index, (input, declared)) in self.inputs.iter().enumerate() {
            let path = run.0.join(format!("input-{index}.parquet"));
            let file = job.retained_sql(&call.inputs[input], &path).await?;
            require_columns(&format!("input {input:?}"), &file.schema, declared)?;
            scratch = charge(scratch, file.size)?;
            inputs.insert(input.clone(), path);
        }
        let output = run.0.join("output.parquet");
        let request = run.0.join("request.json");
        std::fs::write(
            &request,
            serde_json::to_vec(&serde_json::json!({
                "function": self.function.name,
                "kind": "table",
                "inputs": inputs,
                "parameters": call.parameters,
                "output": output,
                "returns": encode(self.returns)?,
            }))?,
        )?;
        let program = program.clone();
        job.budget
            .blocking_admitted_queued(move || program.run(&request))
            .await?;
        let size = std::fs::metadata(&output)
            .map_err(|_| {
                Error::refusal(
                    "function_failed",
                    format!(
                        "function {:?} finished without writing its output file",
                        self.function.name
                    ),
                )
            })?
            .len();
        charge(scratch, size)?;
        let frame = materialized::read_retained(&job.budget, &output, |_| {})
            .await
            .map_err(|error| {
                error.context(format_args!("output of function {:?}", self.function.name))
            })?;
        require_columns(
            &format!("the output of function {:?}", self.function.name),
            frame.schema().as_arrow(),
            self.returns,
        )?;
        let columns = self
            .returns
            .fields()
            .iter()
            .map(|field| cast(ident(field.name()), field.data_type().clone()).alias(field.name()))
            .collect::<Vec<_>>();
        let frame = job.context.read_table(frame.into_view())?.select(columns)?;
        let stream = plan::execute_stream(frame).await?;
        materialized::retain(
            &job.context,
            &job.budget,
            name,
            self.returns.clone(),
            stream,
        )
        .await
    }
}

fn charge(available: u64, size: u64) -> Result<u64> {
    available.checked_sub(size).ok_or_else(|| {
        Error::refusal(
            "disk_capacity",
            "a function step's input and output files exceed the scratch allowance",
        )
    })
}
