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

const MAX_SAFE_JSON_INT: u64 = (1_u64 << 53) - 1;
const NODE_OVERHEAD_BYTES: usize = 32;

#[derive(Debug)]
struct CellBudget {
    nodes: usize,
    bytes: usize,
    max_bytes: usize,
}

impl CellBudget {
    fn new(max_bytes: usize) -> Self {
        Self {
            nodes: 0,
            bytes: 0,
            max_bytes,
        }
    }

    fn step(&mut self, depth: usize) -> Result<()> {
        if depth > crate::owner_worker::exact::MAX_EXACT_DEPTH {
            return Err(Error::refusal(
                "capacity",
                "SQL result nesting depth exceeds supported limit",
            ));
        }
        self.nodes = self.nodes.saturating_add(1);
        self.charge_bytes(NODE_OVERHEAD_BYTES)
    }

    fn charge_bytes(&mut self, additional: usize) -> Result<()> {
        let next = self
            .bytes
            .checked_add(additional)
            .filter(|size| *size <= self.max_bytes)
            .ok_or_else(|| {
                Error::refusal("metadata_capacity", "SQL result exceeds metadata allowance")
            })?;
        self.bytes = next;
        Ok(())
    }
}

struct CountingBuffer {
    len: usize,
    limit: usize,
    memory: MemoryReservation,
}

impl Write for CountingBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let size = self
            .len
            .checked_add(bytes.len())
            .filter(|size| *size <= self.limit)
            .ok_or_else(|| io::Error::other("SQL result exceeds metadata allowance"))?;
        // Keep JSON-tree admission proportional to serialized byte volume until result drop.
        let allowance = size
            .checked_mul(32)
            .ok_or_else(|| io::Error::other("SQL result allocation overflow"))?;
        self.memory
            .try_resize(allowance)
            .map_err(io::Error::other)?;
        self.len = size;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn downcast<'a, T: Array + 'static>(array: &'a dyn Array, dtype: &DataType) -> Result<&'a T> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| Error::refusal("data_format", format!("downcast failed for {dtype}")))
}

fn encode_string(s: &str, budget: &mut CellBudget) -> Result<Value> {
    budget.charge_bytes(s.len())?;
    Ok(Value::String(s.to_owned()))
}

fn encode_binary(bytes: &[u8], budget: &mut CellBudget) -> Result<Value> {
    let encoded_len = bytes.len().div_ceil(3).saturating_mul(4);
    budget.charge_bytes(encoded_len)?;
    let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
    Ok(json!({ "type": "binary", "encoding": "base64", "value": b64 }))
}

fn encode_float(v: f64, budget: &mut CellBudget) -> Result<Value> {
    if v.is_nan() {
        encode_string("NaN", budget)
    } else if v.is_infinite() {
        encode_string(
            if v.is_sign_positive() {
                "Infinity"
            } else {
                "-Infinity"
            },
            budget,
        )
    } else if let Some(n) = serde_json::Number::from_f64(v) {
        Ok(Value::Number(n))
    } else {
        Ok(Value::Null)
    }
}

fn encode_signed_64(value: i64, budget: &mut CellBudget) -> Result<Value> {
    if value.unsigned_abs() > MAX_SAFE_JSON_INT {
        let lex = value.to_string();
        budget.charge_bytes(lex.len())?;
        Ok(json!({ "$number": lex }))
    } else {
        Ok(Value::Number(value.into()))
    }
}

fn encode_unsigned_64(value: u64, budget: &mut CellBudget) -> Result<Value> {
    if value > MAX_SAFE_JSON_INT {
        let lex = value.to_string();
        budget.charge_bytes(lex.len())?;
        Ok(json!({ "$number": lex }))
    } else {
        Ok(Value::Number(value.into()))
    }
}

fn checked_slice_range(
    start_raw: i64,
    end_raw: i64,
    values_len: usize,
) -> Result<std::ops::Range<usize>> {
    let start = usize::try_from(start_raw)
        .map_err(|_| Error::refusal("data_format", "negative collection offset"))?;
    let end = usize::try_from(end_raw)
        .map_err(|_| Error::refusal("data_format", "negative collection end offset"))?;
    if start > end || end > values_len {
        return Err(Error::refusal(
            "data_format",
            "collection slice offsets exceed values array length",
        ));
    }
    Ok(start..end)
}

fn checked_view_range(
    offset_raw: i64,
    len_raw: i64,
    values_len: usize,
) -> Result<std::ops::Range<usize>> {
    let start = usize::try_from(offset_raw)
        .map_err(|_| Error::refusal("data_format", "negative collection offset"))?;
    let len = usize::try_from(len_raw)
        .map_err(|_| Error::refusal("data_format", "negative collection length"))?;
    let end = start
        .checked_add(len)
        .filter(|&end| end <= values_len)
        .ok_or_else(|| {
            Error::refusal(
                "data_format",
                "collection length overflows values array length",
            )
        })?;
    Ok(start..end)
}

fn encode_list_range(
    values: &dyn Array,
    range: std::ops::Range<usize>,
    depth: usize,
    budget: &mut CellBudget,
) -> Result<Value> {
    let count = range.end.saturating_sub(range.start);
    let min_needed = count.saturating_mul(NODE_OVERHEAD_BYTES);
    if budget.bytes.saturating_add(min_needed) > budget.max_bytes {
        return Err(Error::refusal(
            "metadata_capacity",
            "SQL result exceeds metadata allowance",
        ));
    }
    let mut list = Vec::with_capacity(count);
    for i in range {
        list.push(encode_cell_with_budget(values, i, depth + 1, budget)?);
    }
    Ok(Value::Array(list))
}

fn encode_object_entries(entries: Vec<(String, Value)>, budget: &mut CellBudget) -> Result<Value> {
    let mut needs_escape = false;
    for (name, _) in &entries {
        budget.charge_bytes(name.len())?;
        if name == "$number" || name == "$object" {
            needs_escape = true;
        }
    }
    if needs_escape {
        budget.charge_bytes("$object".len())?;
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

pub(super) async fn query(job: &Job, name: &str, sql: &str) -> Result<QueryResult> {
    Ok(query_with_joins(job, name, sql).await?.0)
}

#[cfg(test)]
pub(crate) fn encode_query_result_cell(
    raw_array: &dyn Array,
    raw_index: usize,
    depth: usize,
) -> Result<Value> {
    let mut budget = CellBudget::new(crate::budget::Limits::default().max_metadata_bytes);
    encode_cell_with_budget(raw_array, raw_index, depth, &mut budget)
}

fn encode_cell_with_budget(
    raw_array: &dyn Array,
    raw_index: usize,
    depth: usize,
    budget: &mut CellBudget,
) -> Result<Value> {
    budget.step(depth)?;
    if raw_index >= raw_array.len() {
        return Err(Error::refusal("data_format", "cell index out of bounds"));
    }

    let Some((array, index)) = crate::owner_worker::exact::unwrap_dictionary(raw_array, raw_index)
        .map_err(|e| Error::refusal("data_format", e.to_string()))?
    else {
        return Ok(Value::Null);
    };
    if index >= array.len() {
        return Err(Error::refusal(
            "data_format",
            "dictionary index out of bounds",
        ));
    }

    let dtype = array.data_type();
    match dtype {
        DataType::Null => Ok(Value::Null),
        DataType::Boolean => {
            let a = downcast::<BooleanArray>(array, dtype)?;
            Ok(Value::Bool(a.value(index)))
        }
        DataType::Int8 => {
            let a = downcast::<Int8Array>(array, dtype)?;
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::Int16 => {
            let a = downcast::<Int16Array>(array, dtype)?;
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::Int32 => {
            let a = downcast::<Int32Array>(array, dtype)?;
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::Int64 => {
            let a = downcast::<Int64Array>(array, dtype)?;
            encode_signed_64(a.value(index), budget)
        }
        DataType::UInt8 => {
            let a = downcast::<UInt8Array>(array, dtype)?;
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::UInt16 => {
            let a = downcast::<UInt16Array>(array, dtype)?;
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::UInt32 => {
            let a = downcast::<UInt32Array>(array, dtype)?;
            Ok(Value::Number(a.value(index).into()))
        }
        DataType::UInt64 => {
            let a = downcast::<UInt64Array>(array, dtype)?;
            encode_unsigned_64(a.value(index), budget)
        }
        DataType::Float16 => {
            let a = downcast::<Float16Array>(array, dtype)?;
            encode_float(f64::from(a.value(index).to_f32()), budget)
        }
        DataType::Float32 => {
            let a = downcast::<Float32Array>(array, dtype)?;
            encode_float(f64::from(a.value(index)), budget)
        }
        DataType::Float64 => {
            let a = downcast::<Float64Array>(array, dtype)?;
            encode_float(a.value(index), budget)
        }
        DataType::Decimal128(_, scale) => {
            let a = downcast::<Decimal128Array>(array, dtype)?;
            let lex = crate::owner_worker::exact::decimal_lexeme_from_raw(
                &a.value(index).to_string(),
                *scale,
            )
            .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            budget.charge_bytes(lex.len())?;
            Ok(json!({ "$number": lex }))
        }
        DataType::Decimal256(_, scale) => {
            let a = downcast::<Decimal256Array>(array, dtype)?;
            let lex = crate::owner_worker::exact::decimal_lexeme_from_raw(
                &a.value(index).to_string(),
                *scale,
            )
            .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            budget.charge_bytes(lex.len())?;
            Ok(json!({ "$number": lex }))
        }
        DataType::Utf8 => {
            let a = downcast::<StringArray>(array, dtype)?;
            encode_string(a.value(index), budget)
        }
        DataType::LargeUtf8 => {
            let a = downcast::<LargeStringArray>(array, dtype)?;
            encode_string(a.value(index), budget)
        }
        DataType::Utf8View => {
            let a = downcast::<StringViewArray>(array, dtype)?;
            encode_string(a.value(index), budget)
        }
        DataType::Binary => {
            let a = downcast::<BinaryArray>(array, dtype)?;
            encode_binary(a.value(index), budget)
        }
        DataType::LargeBinary => {
            let a = downcast::<LargeBinaryArray>(array, dtype)?;
            encode_binary(a.value(index), budget)
        }
        DataType::FixedSizeBinary(_) => {
            let a = downcast::<FixedSizeBinaryArray>(array, dtype)?;
            encode_binary(a.value(index), budget)
        }
        DataType::BinaryView => {
            let a = downcast::<BinaryViewArray>(array, dtype)?;
            encode_binary(a.value(index), budget)
        }
        DataType::Date32 => {
            let a = downcast::<Date32Array>(array, dtype)?;
            let (y, m, d) = crate::owner_worker::exact::civil_from_days(i64::from(a.value(index)))
                .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            encode_string(&format!("{y:04}-{m:02}-{d:02}"), budget)
        }
        DataType::Date64 => {
            let a = downcast::<Date64Array>(array, dtype)?;
            let ms = a.value(index);
            if ms.rem_euclid(86_400_000) != 0 {
                return Err(Error::refusal(
                    "data_format",
                    "Date64 value contains non-midnight sub-day milliseconds.",
                ));
            }
            let (y, m, d) = crate::owner_worker::exact::civil_from_days(ms.div_euclid(86_400_000))
                .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            encode_string(&format!("{y:04}-{m:02}-{d:02}"), budget)
        }
        DataType::Timestamp(unit, tz) => {
            let raw = match unit {
                TimeUnit::Second => downcast::<TimestampSecondArray>(array, dtype)?.value(index),
                TimeUnit::Millisecond => {
                    downcast::<TimestampMillisecondArray>(array, dtype)?.value(index)
                }
                TimeUnit::Microsecond => {
                    downcast::<TimestampMicrosecondArray>(array, dtype)?.value(index)
                }
                TimeUnit::Nanosecond => {
                    downcast::<TimestampNanosecondArray>(array, dtype)?.value(index)
                }
            };
            let formatted =
                crate::owner_worker::exact::format_epoch_timestamp(raw, *unit, tz.as_deref())
                    .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            encode_string(&formatted, budget)
        }
        DataType::Time32(unit) => {
            let raw = match unit {
                TimeUnit::Second => {
                    i64::from(downcast::<Time32SecondArray>(array, dtype)?.value(index))
                }
                TimeUnit::Millisecond => {
                    i64::from(downcast::<Time32MillisecondArray>(array, dtype)?.value(index))
                }
                _ => {
                    return Err(Error::refusal(
                        "data_format",
                        format!("unsupported time32 unit {unit:?}"),
                    ));
                }
            };
            let formatted = crate::owner_worker::exact::format_time_of_day(raw, *unit)
                .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            encode_string(&formatted, budget)
        }
        DataType::Time64(unit) => {
            let raw = match unit {
                TimeUnit::Microsecond => {
                    downcast::<Time64MicrosecondArray>(array, dtype)?.value(index)
                }
                TimeUnit::Nanosecond => {
                    downcast::<Time64NanosecondArray>(array, dtype)?.value(index)
                }
                _ => {
                    return Err(Error::refusal(
                        "data_format",
                        format!("unsupported time64 unit {unit:?}"),
                    ));
                }
            };
            let formatted = crate::owner_worker::exact::format_time_of_day(raw, *unit)
                .map_err(|e| Error::refusal("data_format", e.to_string()))?;
            encode_string(&formatted, budget)
        }
        DataType::Duration(unit) => {
            let raw = match unit {
                TimeUnit::Second => downcast::<DurationSecondArray>(array, dtype)?.value(index),
                TimeUnit::Millisecond => {
                    downcast::<DurationMillisecondArray>(array, dtype)?.value(index)
                }
                TimeUnit::Microsecond => {
                    downcast::<DurationMicrosecondArray>(array, dtype)?.value(index)
                }
                TimeUnit::Nanosecond => {
                    downcast::<DurationNanosecondArray>(array, dtype)?.value(index)
                }
            };
            let lex = raw.to_string();
            budget.charge_bytes(lex.len())?;
            Ok(json!({ "$number": lex }))
        }
        DataType::List(_) => {
            let a = downcast::<ListArray>(array, dtype)?;
            let offsets = a.value_offsets();
            let range = checked_slice_range(
                i64::from(offsets[index]),
                i64::from(offsets[index + 1]),
                a.values().len(),
            )?;
            encode_list_range(a.values().as_ref(), range, depth, budget)
        }
        DataType::LargeList(_) => {
            let a = downcast::<LargeListArray>(array, dtype)?;
            let offsets = a.value_offsets();
            let range = checked_slice_range(offsets[index], offsets[index + 1], a.values().len())?;
            encode_list_range(a.values().as_ref(), range, depth, budget)
        }
        DataType::FixedSizeList(_, _) => {
            let a = downcast::<FixedSizeListArray>(array, dtype)?;
            let range = checked_view_range(
                i64::try_from(a.value_offset_at(index)).unwrap_or(i64::MAX),
                i64::from(a.value_length()),
                a.values().len(),
            )?;
            encode_list_range(a.values().as_ref(), range, depth, budget)
        }
        DataType::ListView(_) => {
            let a = downcast::<ListViewArray>(array, dtype)?;
            let range = checked_view_range(
                i64::from(a.value_offset(index)),
                i64::from(a.value_size(index)),
                a.values().len(),
            )?;
            encode_list_range(a.values().as_ref(), range, depth, budget)
        }
        DataType::LargeListView(_) => {
            let a = downcast::<LargeListViewArray>(array, dtype)?;
            let range =
                checked_view_range(a.value_offset(index), a.value_size(index), a.values().len())?;
            encode_list_range(a.values().as_ref(), range, depth, budget)
        }
        DataType::Map(_, _) => {
            let a = downcast::<MapArray>(array, dtype)?;
            let offsets = a.value_offsets();
            let keys = a.keys().as_ref();
            let vals = a.values().as_ref();
            let range = checked_slice_range(
                i64::from(offsets[index]),
                i64::from(offsets[index + 1]),
                keys.len().min(vals.len()),
            )?;
            let count = range.end.saturating_sub(range.start);
            if budget
                .bytes
                .saturating_add(count.saturating_mul(NODE_OVERHEAD_BYTES))
                > budget.max_bytes
            {
                return Err(Error::refusal(
                    "metadata_capacity",
                    "SQL result exceeds metadata allowance",
                ));
            }
            let mut pairs = Vec::with_capacity(count);
            for i in range {
                let k = encode_cell_with_budget(keys, i, depth + 1, budget)?;
                let v = encode_cell_with_budget(vals, i, depth + 1, budget)?;
                pairs.push(Value::Array(vec![k, v]));
            }
            Ok(Value::Array(pairs))
        }
        DataType::Struct(_) => {
            let a = downcast::<StructArray>(array, dtype)?;
            let mut entries = Vec::with_capacity(a.num_columns());
            for (field, col) in a.fields().iter().zip(a.columns()) {
                let val = encode_cell_with_budget(col.as_ref(), index, depth + 1, budget)?;
                entries.push((field.name().clone(), val));
            }
            encode_object_entries(entries, budget)
        }
        other => Err(Error::refusal(
            "data_format",
            format!("Unsupported Arrow value type in query result: {other}"),
        )),
    }
}

fn encode_row_with_budget(
    batch: &RecordBatch,
    row_idx: usize,
    budget: &mut CellBudget,
) -> Result<Value> {
    if row_idx >= batch.num_rows() {
        return Err(Error::refusal("data_format", "row index out of bounds"));
    }
    budget.step(0)?;
    let schema = batch.schema();
    let fields = schema.fields();
    let mut entries = Vec::with_capacity(fields.len());
    for (col_idx, field) in fields.iter().enumerate() {
        let val = encode_cell_with_budget(batch.column(col_idx).as_ref(), row_idx, 1, budget)?;
        entries.push((field.name().clone(), val));
    }
    encode_object_entries(entries, budget)
}

pub(crate) fn encode_query_result_row(batch: &RecordBatch, row_idx: usize) -> Result<Value> {
    let mut budget = CellBudget::new(crate::budget::Limits::default().max_metadata_bytes);
    encode_row_with_budget(batch, row_idx, &mut budget)
}

pub(super) async fn query_with_joins(
    job: &Job,
    name: &str,
    sql: &str,
) -> Result<(QueryResult, Vec<super::metrics::JoinSummary>)> {
    let (frame, _) = plan_query_frame(job, name, sql).await?;
    let (plan, mut stream) = super::plan::execute_plan_stream(frame).await?;
    let columns = ensure_distinct_columns(name, &stream.schema())?;
    let mut counter = CountingBuffer {
        len: 0,
        limit: job.budget.limits.max_metadata_bytes,
        memory: MemoryConsumer::new("SQL metadata result")
            .register(&job.budget.runtime_env().memory_pool),
    };
    let mut cell_budget = CellBudget::new(job.budget.limits.max_metadata_bytes);
    let mut rows = Vec::new();
    counter.write_all(b"[")?;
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
            let row_val = encode_row_with_budget(&batch, r_idx, &mut cell_budget)?;
            if writer_started {
                counter.write_all(b",")?;
            } else {
                writer_started = true;
            }
            serde_json::to_writer(&mut counter, &row_val)?;
            rows.push(row_val);
        }
    }
    counter.write_all(b"]")?;
    Ok((
        QueryResult {
            name: name.into(),
            columns,
            data: Value::Array(rows),
            _memory: Some(Arc::new(counter.memory)),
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

    #[tokio::test]
    async fn query_escapes_top_level_tags_and_large_integers_and_refuses_non_midnight_date64() {
        use arrow::array::{Date64Array, Int32Array, StringArray, UInt64Array};
        use arrow::buffer::{Buffer as ArrowBuffer, ScalarBuffer};

        let root = tempfile::tempdir().unwrap();
        let spec: JobSpec = serde_json::from_value(json!({
            "scratch": root.path().join("tags"),
            "inputs": [],
            "steps": [],
            "outputs": [],
            "queries": [
                {
                    "name": "tag_col",
                    "sql": "SELECT 1 AS \"$number\", 'safe' AS normal_col"
                },
                {
                    "name": "obj_col",
                    "sql": "SELECT 2 AS \"$object\""
                },
                {
                    "name": "ints",
                    "sql": "SELECT CAST(9007199254740991 AS BIGINT) AS safe_max, \
                                   CAST(9007199254740992 AS BIGINT) AS unsafe_pos, \
                                   CAST(-9007199254740992 AS BIGINT) AS unsafe_neg, \
                                   CAST(18446744073709551615 AS BIGINT UNSIGNED) AS umax"
                }
            ]
        }))
        .unwrap();
        let res = spec.run(test_limits()).await.unwrap();
        assert_eq!(
            res.queries[0].data,
            json!([{"$object": [["$number", 1], ["normal_col", "safe"]]}])
        );
        assert_eq!(res.queries[1].data, json!([{"$object": [["$object", 2]]}]));
        assert_eq!(
            res.queries[2].data,
            json!([{
                "safe_max": 9_007_199_254_740_991_i64,
                "unsafe_pos": {"$number": "9007199254740992"},
                "unsafe_neg": {"$number": "-9007199254740992"},
                "umax": {"$number": "18446744073709551615"},
            }])
        );

        let uint_arr = UInt64Array::from(vec![9_007_199_254_740_991_u64, 9_007_199_254_740_992]);
        assert_eq!(
            super::encode_query_result_cell(&uint_arr, 0, 1).unwrap(),
            json!(9_007_199_254_740_991_u64)
        );
        assert_eq!(
            super::encode_query_result_cell(&uint_arr, 1, 1).unwrap(),
            json!({"$number": "9007199254740992"})
        );

        // Midnight Date64 succeeds; sub-day milliseconds are refused.
        let midnight = Date64Array::from(vec![86_400_000_i64]);
        assert_eq!(
            super::encode_query_result_cell(&midnight, 0, 1).unwrap(),
            json!("1970-01-02")
        );
        let non_midnight = Date64Array::from(vec![86_400_001_i64]);
        let err = super::encode_query_result_cell(&non_midnight, 0, 1).unwrap_err();
        assert_eq!(err.code(), "data_format");

        // Negative ListView offsets/sizes fail with a refusal instead of panicking or truncating.
        let values = Arc::new(Int32Array::from(vec![10, 20]));
        let field = Arc::new(Field::new("item", DataType::Int32, false));
        let offsets = ScalarBuffer::<i32>::from(ArrowBuffer::from_vec(vec![0_i32]));
        let sizes = ScalarBuffer::<i32>::from(ArrowBuffer::from_vec(vec![-1_i32]));
        // Safety via raw ArrowData check bypass isn't needed if constructed with try_new or unchecked; test unchecked bounds via encode_row out-of-bounds + negative slice helper:
        assert!(super::checked_view_range(-1, 1, 2).is_err());
        assert!(super::checked_view_range(0, -1, 2).is_err());
        assert!(super::checked_view_range(1, 2, 2).is_err());
        assert!(super::checked_slice_range(-1, 1, 2).is_err());
        assert!(super::checked_slice_range(2, 1, 2).is_err());
        drop((values, field, offsets, sizes));
        let tiny_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, false)]));
        let tiny_batch =
            RecordBatch::try_new(tiny_schema, vec![Arc::new(StringArray::from(vec!["ok"]))])
                .unwrap();
        assert_eq!(
            super::encode_query_result_row(&tiny_batch, 1)
                .unwrap_err()
                .code(),
            "data_format"
        );
        let mut tight = super::CellBudget::new(100);
        let big = StringArray::from(vec!["x".repeat(200)]);
        assert_eq!(
            super::encode_cell_with_budget(&big, 0, 1, &mut tight)
                .unwrap_err()
                .code(),
            "metadata_capacity"
        );
    }
}
