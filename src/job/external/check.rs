//! Runs the examples written in each catalog entry, without a job or real data.
// Rust guideline compliant 2026-02-21
use super::{Function, FunctionCall, FunctionKind, Functions, Interface, WorkDir, invalid};
use crate::{Error, Result, budget::Limits, job::Job};
use arrow::{
    datatypes::SchemaRef,
    json::{ReaderBuilder, WriterBuilder, writer::JsonArray},
    record_batch::RecordBatch,
};
use datafusion::datasource::MemTable;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

/// One example: what goes in, and either the exact result or the failure it must cause.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Example {
    name: String,
    /// Rows for each input of a table function.
    #[serde(default)]
    inputs: BTreeMap<String, Vec<Value>>,
    #[serde(default)]
    parameters: BTreeMap<String, Value>,
    /// One list of argument values for each call of a SQL function.
    #[serde(default)]
    arguments: Vec<Vec<Value>>,
    /// Result rows in order, or one value for each call of a SQL function.
    expected: Option<Vec<Value>>,
    /// Text the failure must contain.
    expected_error: Option<String>,
    /// Largest accepted difference between numbers; zero by default.
    #[serde(default)]
    tolerance: f64,
}

/// The outcome of one example.
#[derive(Debug, Clone, Serialize)]
pub struct TestReport {
    pub name: String,
    pub passed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// One catalog entry with its fingerprint and the outcome of every example.
#[derive(Debug, Clone, Serialize)]
pub struct FunctionReport {
    pub path: PathBuf,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<FunctionKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// `passed`, `failed`, or `untested` for an entry without examples.
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    pub tests: Vec<TestReport>,
}

/// Tests every function folder directly inside `catalog`, or only the one named `only`.
///
/// # Errors
/// Refuses an unreadable catalog, one without entries, or one lacking `only`.
/// A broken entry or a failed example is reported, not returned.
pub async fn test_catalog(
    catalog: &Path,
    only: Option<&str>,
    limits: Limits,
) -> Result<Vec<FunctionReport>> {
    let work = Arc::new(WorkDir::with_helpers(&std::env::temp_dir())?);
    // One thread keeps the row order a function wrote.
    let limits = Limits {
        compute_threads: 1,
        ..limits
    };
    let job = Job::new(limits, work.0.clone())?;
    // Functions may call each other, so each one is tested beside the whole catalog.
    let mut functions = Functions::default();
    let mut reports = Vec::new();
    let mut loaded = Vec::new();
    for path in super::folders(catalog)? {
        match Function::load(&path, work.clone(), &job.budget) {
            Ok(function) => {
                loaded.push((path, function.name.clone()));
                functions.add(function)?;
            }
            Err(error) => reports.push(FunctionReport {
                path,
                name: None,
                version: None,
                kind: None,
                sha256: None,
                status: "failed",
                message: Some(error.message().to_owned()),
                tests: Vec::new(),
            }),
        }
    }
    functions.register(&job, true)?;
    loaded.retain(|(_, name)| only.is_none_or(|only| only == name));
    if loaded.is_empty() && (only.is_some() || reports.is_empty()) {
        return Err(Error::refusal(
            "missing_function",
            format!("{} has no function {only:?}", catalog.display()),
        ));
    }
    for (path, name) in loaded {
        let function = functions.0[&name].clone();
        reports.push(test_function(path, &function, &functions, &job).await);
    }
    Ok(reports)
}

async fn test_function(
    path: PathBuf,
    function: &Function,
    functions: &Functions,
    job: &Job,
) -> FunctionReport {
    let mut tests = Vec::new();
    for (index, example) in function.tests.iter().enumerate() {
        let (name, outcome) = match Example::deserialize(example) {
            Ok(example) => {
                let table = format!("test_{}_{index}", function.name);
                let outcome = example.check(function, functions, job, &table).await;
                (example.name, outcome)
            }
            Err(error) => (format!("test {index}"), Err(invalid(error.to_string()))),
        };
        tests.push(TestReport {
            name,
            passed: outcome.is_ok(),
            message: outcome.err().map(|error| error.message().to_owned()),
        });
    }
    let status = if tests.is_empty() {
        "untested"
    } else if tests.iter().all(|test| test.passed) {
        "passed"
    } else {
        "failed"
    };
    FunctionReport {
        path,
        name: Some(function.name.clone()),
        version: Some(function.version.clone()),
        kind: Some(function.kind()),
        sha256: Some(function.sha256.clone()),
        status,
        message: None,
        tests,
    }
}

impl Example {
    async fn check(
        &self,
        function: &Function,
        functions: &Functions,
        job: &Job,
        table: &str,
    ) -> Result<()> {
        let outcome = self.run(function, functions, job, table).await;
        match (&self.expected, &self.expected_error, outcome) {
            (Some(expected), None, Ok((actual, returns))) => {
                let expected = if function.kind() == FunctionKind::Scalar {
                    named_rows(&returns, expected.iter().map(std::slice::from_ref))?
                } else {
                    expected.clone()
                };
                let expected = rows(&batch(&returns, &expected, "expected")?)?;
                compare(&expected, &actual, self.tolerance)
            }
            (Some(_), None, Err(error)) => Err(error),
            (None, Some(text), Err(error)) if error.message().contains(text) => Ok(()),
            (None, Some(text), Err(error)) => Err(invalid(format!(
                "expected a failure containing {text:?}, but got: {}",
                error.message()
            ))),
            (None, Some(text), Ok(_)) => Err(invalid(format!(
                "expected a failure containing {text:?}, but the function succeeded"
            ))),
            _ => Err(invalid(
                "a test needs either expected or expected_error, not both",
            )),
        }
    }

    async fn run(
        &self,
        function: &Function,
        functions: &Functions,
        job: &Job,
        table: &str,
    ) -> Result<(Vec<Value>, SchemaRef)> {
        let register = |name: &str, schema: &SchemaRef, rows: RecordBatch| {
            let rows = MemTable::try_new(schema.clone(), vec![vec![rows]])?;
            job.context.register_table(name, Arc::new(rows))?;
            Ok::<_, Error>(())
        };
        let (sql, returns) = match &function.interface {
            Interface::Scalar { arguments, returns } => {
                let input = named_rows(arguments, self.arguments.iter().map(Vec::as_slice))?;
                register(table, arguments, batch(arguments, &input, "arguments")?)?;
                let names = arguments
                    .fields()
                    .iter()
                    .map(|field| format!("\"{}\"", field.name().replace('"', "\"\"")))
                    .collect::<Vec<_>>()
                    .join(", ");
                (
                    format!("SELECT {}({names}) AS result FROM {table}", function.name),
                    returns,
                )
            }
            Interface::Table { inputs, returns } => {
                let mut call = FunctionCall {
                    name: function.name.clone(),
                    inputs: BTreeMap::new(),
                    parameters: self.parameters.clone(),
                };
                for (position, (name, values)) in self.inputs.iter().enumerate() {
                    let schema = inputs.get(name).ok_or_else(|| {
                        invalid(format!("the test supplies unknown input {name:?}"))
                    })?;
                    let input = format!("{table}_input_{position}");
                    register(&input, schema, batch(schema, values, name)?)?;
                    call.inputs
                        .insert(name.clone(), format!("SELECT * FROM {input}"));
                }
                functions.run(job, table, &call).await?;
                (format!("SELECT * FROM {table}"), returns)
            }
        };
        let mut actual = Vec::new();
        for batch in &job.sql(&sql).await?.collect().await? {
            actual.extend(rows(batch)?);
        }
        Ok((actual, returns.clone()))
    }
}

/// Names each row's values by position, so one JSON reader serves both kinds.
fn named_rows<'a>(
    schema: &SchemaRef,
    lists: impl Iterator<Item = &'a [Value]>,
) -> Result<Vec<Value>> {
    lists
        .map(|values| {
            if values.len() != schema.fields().len() {
                return Err(invalid(format!(
                    "the test gives {} arguments, but the function takes {}",
                    values.len(),
                    schema.fields().len()
                )));
            }
            Ok(Value::Object(
                schema
                    .fields()
                    .iter()
                    .zip(values)
                    .map(|(field, value)| (field.name().clone(), value.clone()))
                    .collect::<Map<_, _>>(),
            ))
        })
        .collect()
}

fn batch(schema: &SchemaRef, rows: &[Value], what: &str) -> Result<RecordBatch> {
    let read = || -> std::result::Result<_, arrow::error::ArrowError> {
        let mut decoder = ReaderBuilder::new(schema.clone())
            .with_strict_mode(true)
            .with_batch_size(rows.len().max(1))
            .build_decoder()?;
        decoder.serialize(rows)?;
        Ok(decoder
            .flush()?
            .unwrap_or_else(|| RecordBatch::new_empty(schema.clone())))
    };
    read().map_err(|error| invalid(format!("test rows for {what:?} do not fit: {error}")))
}

fn rows(batch: &RecordBatch) -> Result<Vec<Value>> {
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, JsonArray>(Vec::new());
    writer.write(batch)?;
    writer.finish()?;
    let bytes = writer.into_inner();
    Ok(if bytes.is_empty() {
        Vec::new()
    } else {
        serde_json::from_slice(&bytes)?
    })
}

fn compare(expected: &[Value], actual: &[Value], tolerance: f64) -> Result<()> {
    if expected.len() != actual.len() {
        return Err(invalid(format!(
            "expected {} rows, but got {}: {}",
            expected.len(),
            actual.len(),
            Value::from(actual.to_vec())
        )));
    }
    for (row, (expected, actual)) in expected.iter().zip(actual).enumerate() {
        if !equal(expected, actual, tolerance) {
            return Err(invalid(format!(
                "row {row}: expected {expected}, but got {actual}"
            )));
        }
    }
    Ok(())
}

fn equal(expected: &Value, actual: &Value, tolerance: f64) -> bool {
    match (expected, actual) {
        (Value::Number(a), Value::Number(b)) if a.is_f64() || b.is_f64() => a
            .as_f64()
            .zip(b.as_f64())
            .is_some_and(|(a, b)| (a - b).abs() <= tolerance),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| equal(a, b, tolerance))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(name, a)| b.get(name).is_some_and(|b| equal(a, b, tolerance)))
        }
        _ => expected == actual,
    }
}
