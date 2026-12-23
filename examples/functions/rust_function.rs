//! A catalog program in Rust, both as a job step and as a function inside SQL.
//!
//! `DocSpec` passes one argument: the path of a JSON request. A table function
//! reads the request's Parquet `inputs` and writes `output`. A scalar function
//! answers each Arrow batch on standard input with one batch on standard
//! output. The integration tests run this program and its deliberate faults.
// Rust guideline compliant 2026-02-21
use arrow::{
    array::{ArrayRef, AsArray, Float64Array, Int64Array, RecordBatch},
    datatypes::{DataType, Field, Int64Type, Schema},
    ipc::{reader::StreamReader, writer::StreamWriter},
};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use serde_json::Value;
use std::{fs::File, io::Write, sync::Arc};

type Outcome = Result<(), Box<dyn std::error::Error>>;

fn main() -> Outcome {
    let mut arguments = std::env::args().skip(1);
    let task = arguments.next().ok_or("name a task")?;
    let request = arguments.next().ok_or("name a request file")?;
    let request: Value = serde_json::from_reader(File::open(request)?)?;
    match task.as_str() {
        "double-table" => double_table(&request, "doubled"),
        "double" => double(0),
        "wrong-column" => double_table(&request, "other"),
        "wrong-rows" => double(1),
        "crash" => Err("the example crashed on purpose".into()),
        "sleep" => {
            std::thread::sleep(std::time::Duration::from_mins(1));
            Ok(())
        }
        "environment" => environment(&request),
        _ => Err("unknown task".into()),
    }
}

/// Reads the column `n` of input `numbers` and writes twice its values.
fn double_table(request: &Value, column: &str) -> Outcome {
    let input = request["inputs"]["numbers"].as_str().ok_or("no input")?;
    let factor = request["parameters"]["factor"].as_i64().unwrap_or(2);
    let schema = Arc::new(Schema::new(vec![Field::new(column, DataType::Int64, true)]));
    let output = File::create(request["output"].as_str().ok_or("no output")?)?;
    let mut writer = ArrowWriter::try_new(output, schema.clone(), None)?;
    for batch in ParquetRecordBatchReaderBuilder::try_new(File::open(input)?)?.build()? {
        let values = scaled(batch?.column(0), factor);
        writer.write(&RecordBatch::try_new(schema.clone(), vec![values])?)?;
    }
    writer.close()?;
    Ok(())
}

/// Answers every batch, dropping `missing` rows to show how `DocSpec` refuses it.
fn double(missing: usize) -> Outcome {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "result",
        DataType::Int64,
        true,
    )]));
    let mut writer = StreamWriter::try_new(std::io::stdout().lock(), &schema)?;
    for batch in StreamReader::try_new(std::io::stdin().lock(), None)? {
        let batch = batch?;
        let batch = batch.slice(0, batch.num_rows() - missing);
        let reply = RecordBatch::try_new(schema.clone(), vec![scaled(batch.column(0), 2)])?;
        writer.write(&reply)?;
        writer.get_mut().flush()?;
    }
    Ok(())
}

/// Writes how many environment variables the program can see.
fn environment(request: &Value) -> Outcome {
    let count = Float64Array::from(vec![std::env::vars_os().count() as f64]);
    let batch = RecordBatch::try_from_iter([("count", Arc::new(count) as ArrayRef)])?;
    let output = File::create(request["output"].as_str().ok_or("no output")?)?;
    let mut writer = ArrowWriter::try_new(output, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

fn scaled(values: &ArrayRef, factor: i64) -> ArrayRef {
    let values = values.as_primitive::<Int64Type>();
    Arc::new(
        values
            .iter()
            .map(|v| v.map(|v| v * factor))
            .collect::<Int64Array>(),
    )
}
