//! Bounded SQL results for manifests, serialized by the maintained Arrow writer.
// Rust guideline compliant 2026-02-21
use super::Job;
use crate::{Error, Result};
use arrow::{
    array::*,
    datatypes::{DataType, TimeUnit},
    record_batch::RecordBatch,
};
use base64::Engine as _;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::{
    io::{self, Write},
    sync::Arc,
};

/// A bounded named result returned beside exported file identities.
#[derive(Debug, Serialize, Deserialize)]
pub struct QueryResult {
    pub name: String,
    #[serde(default)]
    pub columns: Vec<String>,
    pub data: serde_json::Value,
    #[serde(skip)]
    _memory: Option<Arc<MemoryReservation>>,
    #[serde(skip)]
    _metadata: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
}

impl QueryResult {
    pub(crate) fn retained(
        name: &str,
        columns: Vec<String>,
        data: serde_json::Value,
        memory: tokio::sync::OwnedSemaphorePermit,
    ) -> Self {
        Self {
            name: name.into(),
            columns,
            data,
            _memory: None,
            _metadata: Some(Arc::new(memory)),
        }
    }
}

pub(super) fn ensure_distinct_columns(
    _name: &str,
    schema: &arrow::datatypes::Schema,
) -> Result<Vec<String>> {
    let mut seen = std::collections::BTreeSet::new();
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        if !seen.insert(field.name().as_str()) {
            return Err(Error::refusal(
                "invalid_sql",
                format!(
                    "SQL query repeats output column {:?}; give each column a distinct alias",
                    field.name()
                ),
            ));
        }
        columns.push(field.name().clone());
    }
    Ok(columns)
}

fn is_duplicate_column_plan_error(message: &str) -> bool {
    message.contains("Projections require unique expression names")
        || message.contains("contains duplicate qualified field name")
        || message.contains("contains duplicate unqualified field name")
        || message.contains("Source table contains duplicate column name")
}

pub(super) async fn plan_query_frame(
    job: &Job,
    name: &str,
    sql: &str,
) -> Result<(datafusion::dataframe::DataFrame, Vec<String>)> {
    let frame = job.sql(sql).await.map_err(|error| {
        if is_duplicate_column_plan_error(error.message()) {
            error.with_code("invalid_sql")
        } else {
            error
        }
    })?;
    let columns = ensure_distinct_columns(name, frame.schema().as_arrow())?;
    Ok((frame, columns))
}

struct Buffer {
    bytes: Vec<u8>,
    limit: usize,
    memory: MemoryReservation,
}
impl Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let size = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .filter(|size| *size <= self.limit)
            .ok_or_else(|| io::Error::other("SQL result exceeds metadata allowance"))?;
        // Keep encoded bytes and native JSON-tree admission until result drop.
        let allowance = size
            .checked_mul(32)
            .ok_or_else(|| io::Error::other("SQL result allocation overflow"))?;
        self.memory
            .try_resize(allowance)
            .map_err(io::Error::other)?;
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) async fn query(job: &Job, name: &str, sql: &str) -> Result<QueryResult> {
    Ok(query_with_joins(job, name, sql).await?.0)
}

pub(crate) fn encode_query_result_cell(
    raw_array: &dyn Array,
    raw_index: usize,
    depth: usize,
) -> Result<Value> {
    if depth > crate::owner_worker::exact::MAX_EXACT_DEPTH {
        return Err(Error::refusal(
            "capacity",
            "SQL result nesting depth exceeds supported limit",
        ));
    }

    let Some((array, index)) = crate::owner_worker::exact::unwrap_dictionary(raw_array, raw_index)
        .map_err(|e| Error::refusal("data_format", e.to_string()))?
    else {
        return Ok(Value::Null);
    };

    let dtype = array.data_type();
    match dtype {
        DataType::Null => Ok(Value::Null),
        DataType::Boolean => {
            let a = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    Error::refusal("data_format", format!("downcast failed for {dtype}"))
                })?;
            Ok(Value::Bool(a.value(index)))
        }
        DataType::Int8 => {
            let a = array.as_any().downcast_ref::<Int8Array>().unwrap();
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::Int16 => {
            let a = array.as_any().downcast_ref::<Int16Array>().unwrap();
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::Int32 => {
            let a = array.as_any().downcast_ref::<Int32Array>().unwrap();
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::Int64 => {
            let a = array.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::UInt8 => {
            let a = array.as_any().downcast_ref::<UInt8Array>().unwrap();
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::UInt16 => {
            let a = array.as_any().downcast_ref::<UInt16Array>().unwrap();
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::UInt32 => {
            let a = array.as_any().downcast_ref::<UInt32Array>().unwrap();
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::UInt64 => {
            let a = array.as_any().downcast_ref::<UInt64Array>().unwrap();
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::Float16 => {
            let a = array.as_any().downcast_ref::<Float16Array>().unwrap();
            let v = a.value(index).to_f32();
            if v.is_nan() {
                Ok(Value::String("NaN".to_owned()))
            } else if v.is_infinite() {
                Ok(Value::String(
                    if v.is_sign_positive() {
                        "Infinity"
                    } else {
                        "-Infinity"
                    }
                    .to_owned(),
                ))
            } else if let Some(n) = serde_json::Number::from_f64(v as f64) {
                Ok(Value::Number(n))
            } else {
                Ok(Value::Null)
            }
        }
        DataType::Float32 => {
            let a = array.as_any().downcast_ref::<Float32Array>().unwrap();
            let v = a.value(index);
            if v.is_nan() {
                Ok(Value::String("NaN".to_owned()))
            } else if v.is_infinite() {
                Ok(Value::String(
                    if v.is_sign_positive() {
                        "Infinity"
                    } else {
                        "-Infinity"
                    }
                    .to_owned(),
                ))
            } else if let Some(n) = serde_json::Number::from_f64(v as f64) {
                Ok(Value::Number(n))
            } else {
                Ok(Value::Null)
            }
        }
        DataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            let v = a.value(index);
            if v.is_nan() {
                Ok(Value::String("NaN".to_owned()))
            } else if v.is_infinite() {
                Ok(Value::String(
                    if v.is_sign_positive() {
                        "Infinity"
                    } else {
                        "-Infinity"
                    }
                    .to_owned(),
                ))
            } else if let Some(n) = serde_json::Number::from_f64(v) {
                Ok(Value::Number(n))
            } else {
                Ok(Value::Null)
            }
        }
        DataType::Decimal128(_, scale) => {
            let a = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
            let lex = crate::owner_worker::exact::decimal_lexeme_from_raw(
                &a.value(index).to_string(),
                *scale,
            )
            .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            Ok(json!({ "$number": lex }))
        }
        DataType::Decimal256(_, scale) => {
            let a = array.as_any().downcast_ref::<Decimal256Array>().unwrap();
            let lex = crate::owner_worker::exact::decimal_lexeme_from_raw(
                &a.value(index).to_string(),
                *scale,
            )
            .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            Ok(json!({ "$number": lex }))
        }
        DataType::Utf8 => {
            let a = array.as_any().downcast_ref::<StringArray>().unwrap();
            Ok(Value::String(a.value(index).to_owned()))
        }
        DataType::LargeUtf8 => {
            let a = array.as_any().downcast_ref::<LargeStringArray>().unwrap();
            Ok(Value::String(a.value(index).to_owned()))
        }
        DataType::Utf8View => {
            let a = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            Ok(Value::String(a.value(index).to_owned()))
        }
        DataType::Binary => {
            let a = array.as_any().downcast_ref::<BinaryArray>().unwrap();
            let b64 = base64::engine::general_purpose::STANDARD.encode(a.value(index));
            Ok(json!({ "type": "binary", "encoding": "base64", "value": b64 }))
        }
        DataType::LargeBinary => {
            let a = array.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
            let b64 = base64::engine::general_purpose::STANDARD.encode(a.value(index));
            Ok(json!({ "type": "binary", "encoding": "base64", "value": b64 }))
        }
        DataType::FixedSizeBinary(_) => {
            let a = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            let b64 = base64::engine::general_purpose::STANDARD.encode(a.value(index));
            Ok(json!({ "type": "binary", "encoding": "base64", "value": b64 }))
        }
        DataType::BinaryView => {
            let a = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            let b64 = base64::engine::general_purpose::STANDARD.encode(a.value(index));
            Ok(json!({ "type": "binary", "encoding": "base64", "value": b64 }))
        }
        DataType::Date32 => {
            let a = array.as_any().downcast_ref::<Date32Array>().unwrap();
            let (y, m, d) = crate::owner_worker::exact::civil_from_days(i64::from(a.value(index)))
                .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            Ok(Value::String(format!("{y:04}-{m:02}-{d:02}")))
        }
        DataType::Date64 => {
            let a = array.as_any().downcast_ref::<Date64Array>().unwrap();
            let ms = a.value(index);
            let (y, m, d) = crate::owner_worker::exact::civil_from_days(ms.div_euclid(86_400_000))
                .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            Ok(Value::String(format!("{y:04}-{m:02}-{d:02}")))
        }
        DataType::Timestamp(unit, tz) => {
            let raw = match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .unwrap()
                    .value(index),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .value(index),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(index),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .unwrap()
                    .value(index),
            };
            let formatted =
                crate::owner_worker::exact::format_epoch_timestamp(raw, *unit, tz.as_deref())
                    .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            Ok(Value::String(formatted))
        }
        DataType::Time32(unit) => {
            let raw = match unit {
                TimeUnit::Second => i64::from(
                    array
                        .as_any()
                        .downcast_ref::<Time32SecondArray>()
                        .unwrap()
                        .value(index),
                ),
                TimeUnit::Millisecond => i64::from(
                    array
                        .as_any()
                        .downcast_ref::<Time32MillisecondArray>()
                        .unwrap()
                        .value(index),
                ),
                _ => {
                    return Err(Error::refusal(
                        "data_format",
                        format!("unsupported time32 unit {unit:?}"),
                    ));
                }
            };
            let formatted = crate::owner_worker::exact::format_time_of_day(raw, *unit)
                .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            Ok(Value::String(formatted))
        }
        DataType::Time64(unit) => {
            let raw = match unit {
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<Time64MicrosecondArray>()
                    .unwrap()
                    .value(index),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<Time64NanosecondArray>()
                    .unwrap()
                    .value(index),
                _ => {
                    return Err(Error::refusal(
                        "data_format",
                        format!("unsupported time64 unit {unit:?}"),
                    ));
                }
            };
            let formatted = crate::owner_worker::exact::format_time_of_day(raw, *unit)
                .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            Ok(Value::String(formatted))
        }
        DataType::Duration(unit) => {
            let raw = match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<DurationSecondArray>()
                    .unwrap()
                    .value(index),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<DurationMillisecondArray>()
                    .unwrap()
                    .value(index),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<DurationMicrosecondArray>()
                    .unwrap()
                    .value(index),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<DurationNanosecondArray>()
                    .unwrap()
                    .value(index),
            };
            Ok(json!({ "$number": raw.to_string() }))
        }
        DataType::List(_) => {
            let a = array.as_any().downcast_ref::<ListArray>().unwrap();
            let offsets = a.value_offsets();
            let start = offsets[index] as usize;
            let end = offsets[index + 1] as usize;
            let mut list = Vec::with_capacity(end.saturating_sub(start));
            for i in start..end {
                list.push(encode_query_result_cell(a.values().as_ref(), i, depth + 1)?);
            }
            Ok(Value::Array(list))
        }
        DataType::LargeList(_) => {
            let a = array.as_any().downcast_ref::<LargeListArray>().unwrap();
            let offsets = a.value_offsets();
            let start = offsets[index] as usize;
            let end = offsets[index + 1] as usize;
            let mut list = Vec::with_capacity(end.saturating_sub(start));
            for i in start..end {
                list.push(encode_query_result_cell(a.values().as_ref(), i, depth + 1)?);
            }
            Ok(Value::Array(list))
        }
        DataType::FixedSizeList(_, _) => {
            let a = array.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            let start = a.value_offset(index) as usize;
            let len = a.value_length() as usize;
            let mut list = Vec::with_capacity(len);
            for i in start..start + len {
                list.push(encode_query_result_cell(a.values().as_ref(), i, depth + 1)?);
            }
            Ok(Value::Array(list))
        }
        DataType::ListView(_) => {
            let a = array.as_any().downcast_ref::<ListViewArray>().unwrap();
            let start = a.value_offset(index) as usize;
            let len = a.value_size(index) as usize;
            let mut list = Vec::with_capacity(len);
            for i in start..start + len {
                list.push(encode_query_result_cell(a.values().as_ref(), i, depth + 1)?);
            }
            Ok(Value::Array(list))
        }
        DataType::LargeListView(_) => {
            let a = array.as_any().downcast_ref::<LargeListViewArray>().unwrap();
            let start = a.value_offset(index) as usize;
            let len = a.value_size(index) as usize;
            let mut list = Vec::with_capacity(len);
            for i in start..start + len {
                list.push(encode_query_result_cell(a.values().as_ref(), i, depth + 1)?);
            }
            Ok(Value::Array(list))
        }
        DataType::Map(_, _) => {
            let a = array.as_any().downcast_ref::<MapArray>().unwrap();
            let offsets = a.value_offsets();
            let start = offsets[index] as usize;
            let end = offsets[index + 1] as usize;
            let keys = a.keys().as_ref();
            let vals = a.values().as_ref();
            let mut pairs = Vec::with_capacity(end.saturating_sub(start));
            for i in start..end {
                let k = encode_query_result_cell(keys, i, depth + 1)?;
                let v = encode_query_result_cell(vals, i, depth + 1)?;
                pairs.push(Value::Array(vec![k, v]));
            }
            Ok(Value::Array(pairs))
        }
        DataType::Struct(_) => {
            let a = array.as_any().downcast_ref::<StructArray>().unwrap();
            let mut needs_escape = false;
            let mut entries = Vec::with_capacity(a.num_columns());
            for (field, col) in a.fields().iter().zip(a.columns()) {
                let name = field.name().clone();
                if name == "$number" || name == "$object" {
                    needs_escape = true;
                }
                let val = encode_query_result_cell(col.as_ref(), index, depth + 1)?;
                entries.push((name, val));
            }
            if needs_escape {
                let pairs: Vec<Value> = entries
                    .into_iter()
                    .map(|(k, v)| Value::Array(vec![Value::String(k), v]))
                    .collect();
                Ok(json!({ "$object": pairs }))
            } else {
                let mut map = Map::with_capacity(entries.len());
                for (k, v) in entries {
                    map.insert(k, v);
                }
                Ok(Value::Object(map))
            }
        }
        other => Err(Error::refusal(
            "data_format",
            format!("Unsupported Arrow value type in query result: {other}"),
        )),
    }
}

pub(crate) fn encode_query_result_row(batch: &RecordBatch, row_idx: usize) -> Result<Value> {
    let schema = batch.schema();
    let fields = schema.fields();
    let mut map = Map::with_capacity(fields.len());
    for (col_idx, field) in fields.iter().enumerate() {
        let val = encode_query_result_cell(batch.column(col_idx).as_ref(), row_idx, 1)?;
        map.insert(field.name().clone(), val);
    }
    Ok(Value::Object(map))
}

pub(super) async fn query_with_joins(
    job: &Job,
    name: &str,
    sql: &str,
) -> Result<(QueryResult, Vec<super::metrics::JoinSummary>)> {
    let (frame, _) = plan_query_frame(job, name, sql).await?;
    let (plan, mut stream) = super::plan::execute_plan_stream(frame).await?;
    let columns = ensure_distinct_columns(name, &stream.schema())?;
    let mut buffer = Buffer {
        bytes: Vec::new(),
        limit: job.budget.limits.max_metadata_bytes,
        memory: MemoryConsumer::new("SQL metadata result")
            .register(&job.budget.runtime_env().memory_pool),
    };
    buffer.write_all(b"[")?;
    let mut writer_started = false;
    while let Some(batch) = stream.try_next().await? {
        let size = batch.get_array_memory_size();
        if size > job.budget.limits.max_metadata_bytes {
            return Err(Error::refusal(
                "metadata_capacity",
                "SQL result batch exceeds metadata allowance",
            ));
        }
        let _encoding = job.budget.reserve(size.checked_mul(8).ok_or_else(|| {
            Error::refusal("capacity", "SQL result encoding allowance overflow")
        })?)?;
        for r_idx in 0..batch.num_rows() {
            let row_val = encode_query_result_row(&batch, r_idx)?;
            if writer_started {
                buffer.write_all(b",")?;
            } else {
                writer_started = true;
            }
            serde_json::to_writer(&mut buffer, &row_val)?;
        }
    }
    buffer.write_all(b"]")?;
    let data = serde_json::from_slice(&buffer.bytes)?;
    Ok((
        QueryResult {
            name: name.into(),
            columns,
            data,
            _memory: Some(Arc::new(buffer.memory)),
            _metadata: None,
        },
        super::materialized::summarize_joins(&plan),
    ))
}

#[cfg(test)]
mod tests {
    use crate::{
        budget::Limits,
        job::{Job, JobSpec},
    };
    use arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema},
        ipc::writer::StreamWriter,
        record_batch::RecordBatch,
    };
    use serde_json::json;
    use std::sync::Arc;

    fn test_limits() -> Limits {
        Limits {
            compute_threads: 2,
            memory_bytes: 32 << 20,
            scratch_bytes: 16 << 20,
            max_metadata_bytes: 2 << 20,
            max_batch_bytes: 2 << 20,
            batch_rows: 16,
        }
    }

    #[tokio::test]
    async fn query_refuses_duplicate_output_column_names() {
        let root = tempfile::tempdir().unwrap();
        for (label, sql) in [
            ("explicit_alias", "SELECT 1 AS sha, 2 AS sha"),
            ("empty_batches", "SELECT 1 AS sha, 2 AS sha WHERE false"),
            (
                "join_qualified",
                "SELECT k.sha, c.sha FROM k LEFT JOIN c ON c.sha = k.sha",
            ),
            ("join_star", "SELECT * FROM k LEFT JOIN c ON c.sha = k.sha"),
            ("wildcard_twice", "SELECT k.*, k.* FROM k"),
            (
                "cte_duplicate_alias",
                "WITH t(sha, sha) AS (SELECT 1, 2) SELECT * FROM t",
            ),
        ] {
            let spec: JobSpec = serde_json::from_value(json!({
                "scratch": root.path().join(label),
                "inputs": [],
                "steps": [
                    {"name": "k", "sql": "SELECT 'a' AS sha UNION ALL SELECT 'b' AS sha"},
                    {"name": "c", "sql": "SELECT 'a' AS sha"}
                ],
                "outputs": [],
                "queries": [{"name": "dup_rows", "sql": sql}]
            }))
            .unwrap();
            let err = spec.run(test_limits()).await.expect_err(label).error;
            assert_eq!(err.code(), "invalid_sql", "{label}: {err}");
            assert!(
                err.to_string().contains("sha"),
                "{label}: expected column name in {err}"
            );
        }

        // Distinct aliases over the same join succeed and keep both values.
        let ok_spec: JobSpec = serde_json::from_value(json!({
            "scratch": root.path().join("distinct"),
            "inputs": [],
            "steps": [
                {"name": "k", "sql": "SELECT 'a' AS sha UNION ALL SELECT 'b' AS sha"},
                {"name": "c", "sql": "SELECT 'a' AS sha"}
            ],
            "outputs": [],
            "queries": [{
                "name": "distinct_rows",
                "sql": "SELECT k.sha AS k_sha, c.sha AS c_sha FROM k LEFT JOIN c ON c.sha = k.sha ORDER BY k.sha"
            }]
        }))
        .unwrap();
        let res = ok_spec.run(test_limits()).await.unwrap();
        assert_eq!(res.queries[0].columns, vec!["k_sha", "c_sha"]);
        assert_eq!(
            res.queries[0].data,
            json!([
                {"k_sha": "a", "c_sha": "a"},
                {"k_sha": "b", "c_sha": null}
            ])
        );

        // Managed-job `report_ipc` and `report_result` also refuse duplicate output columns.
        let job = Job::new(test_limits(), root.path().join("managed")).unwrap();
        for sql in [
            "SELECT 1 AS dup_col, 2 AS dup_col",
            "SELECT l.v, r.v FROM (SELECT 1 AS v) l LEFT JOIN (SELECT 1 AS v) r ON l.v = r.v",
        ] {
            let ipc_err = job.report_ipc("dup_ipc", sql).await.unwrap_err();
            assert_eq!(ipc_err.code(), "invalid_sql", "{ipc_err}");
        }

        let dup_schema = Arc::new(Schema::new(vec![
            Field::new("dup_col", DataType::Int64, false),
            Field::new("dup_col", DataType::Int64, false),
        ]));
        let dup_batch = RecordBatch::try_new(
            dup_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![2])),
            ],
        )
        .unwrap();
        let mut ipc_bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc_bytes, &dup_schema).unwrap();
            writer.write(&dup_batch).unwrap();
            writer.finish().unwrap();
        }
        let result_err = job.report_result("dup_res", &ipc_bytes).unwrap_err();
        assert_eq!(result_err.code(), "invalid_sql", "{result_err}");

        // Schema-only `prepare-job` also refuses duplicate query columns up front.
        for (idx, sql) in [
            "SELECT 1 AS same, 2 AS same",
            "SELECT l.v, r.v FROM (SELECT 1 AS v) l LEFT JOIN (SELECT 1 AS v) r ON l.v = r.v",
        ]
        .into_iter()
        .enumerate()
        {
            let prep_bytes = serde_json::to_vec(&json!({
                "scratch": root.path().join("must-not-exist"),
                "inputs": [],
                "steps": [],
                "outputs": [],
                "queries": [{"name": "dup_prep", "sql": sql}]
            }))
            .unwrap();
            let prep_path = root.path().join(format!("prep-{idx}.json"));
            std::fs::write(&prep_path, &prep_bytes).unwrap();
            let prep_sha = format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(&prep_bytes));
            let prep_req: crate::job::PrepareJobSpec = serde_json::from_value(json!({
                "job": {"path": prep_path, "sha256": prep_sha},
                "inputs": []
            }))
            .unwrap();
            let prep_err = prep_req.prepare(test_limits()).await.unwrap_err();
            assert_eq!(prep_err.code(), "invalid_sql", "{prep_err}");
        }
    }
}
