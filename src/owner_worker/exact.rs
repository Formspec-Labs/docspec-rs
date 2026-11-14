// Rust guideline compliant 2026-02-21
//! Lossless `ddk-exact-json-v1` Arrow-to-JSON encoding and temporal/numeric lexemes.

use arrow::{
    array::{
        Array, AsArray, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
        Decimal128Array, Decimal256Array, DurationMicrosecondArray, DurationMillisecondArray,
        DurationNanosecondArray, DurationSecondArray, FixedSizeBinaryArray, FixedSizeListArray,
        Float16Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
        LargeBinaryArray, LargeListArray, LargeListViewArray, LargeStringArray, ListArray,
        ListViewArray, MapArray, StringArray, StringViewArray, StructArray, Time32MillisecondArray,
        Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    },
    datatypes::{DataType, TimeUnit},
    record_batch::RecordBatch,
};
use base64::Engine as _;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

pub(crate) const MAX_EXACT_NODES: usize = 300_000;
pub(crate) const MAX_EXACT_DEPTH: usize = 48;
pub(super) const MAX_EXACT_STRING_BYTES: usize = 1_000_000;
pub(super) const MAX_EXACT_PAGE_BYTES: usize = 16 << 20;
pub(super) const MAX_EXACT_NUMBER_LEN: usize = 1024;
const NODE_OVERHEAD_BYTES: usize = 32;

/// Structured protocol error mapped to `{ code, message, status }` on stdout.
#[derive(Debug, Clone)]
pub struct BridgeError {
    pub code: &'static str,
    pub message: String,
    pub status: u16,
}

impl BridgeError {
    pub fn new(code: &'static str, message: impl Into<String>, status: u16) -> Self {
        Self {
            code,
            message: message.into(),
            status,
        }
    }
}

impl std::fmt::Display for BridgeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for BridgeError {}

const PAGE_RESERVATION_SLAB_BYTES: usize = 64 * 1024;

/// Mutable node and byte counter enforcing structure, depth, and shared memory budgets across a page.
#[derive(Debug)]
pub(super) struct ExactBudget {
    pub nodes: usize,
    pub bytes: usize,
    pub max_bytes: usize,
    budget: Option<crate::budget::Budget>,
    reserved_bytes: usize,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl ExactBudget {
    pub(super) fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            nodes: 0,
            bytes: 0,
            max_bytes,
            budget: None,
            reserved_bytes: 0,
            permit: None,
        }
    }

    pub(super) fn admitted(budget: crate::budget::Budget, max_bytes: usize) -> Self {
        Self {
            nodes: 0,
            bytes: 0,
            max_bytes,
            budget: Some(budget),
            reserved_bytes: 0,
            permit: None,
        }
    }

    pub(super) fn step(&mut self, depth: usize) -> Result<(), BridgeError> {
        self.nodes = self.nodes.saturating_add(1);
        if self.nodes > MAX_EXACT_NODES || depth > MAX_EXACT_DEPTH {
            return Err(BridgeError::new(
                "adapter_budget",
                "The owner page exceeds the supported structure budget.",
                413,
            ));
        }
        self.charge_bytes(NODE_OVERHEAD_BYTES)
    }

    pub(super) fn charge_bytes(&mut self, add: usize) -> Result<(), BridgeError> {
        self.bytes = self.bytes.saturating_add(add);
        if self.bytes > self.max_bytes {
            return Err(BridgeError::new(
                "adapter_budget",
                "The owner page exceeds the supported byte budget.",
                413,
            ));
        }
        if let Some(budget) = &self.budget
            && self.bytes > self.reserved_bytes
        {
            let needed = self.bytes - self.reserved_bytes;
            let remaining_cap = self.max_bytes - self.reserved_bytes;
            let preferred = needed
                .div_ceil(PAGE_RESERVATION_SLAB_BYTES)
                .saturating_mul(PAGE_RESERVATION_SLAB_BYTES)
                .min(remaining_cap);
            let (acquired, chunk_permit) = match budget.reserve(preferred) {
                Ok(p) => (preferred, p),
                Err(_) if preferred > needed => {
                    let exact_permit = budget.reserve(needed).map_err(super::map_job_error)?;
                    (needed, exact_permit)
                }
                Err(err) => return Err(super::map_job_error(err)),
            };
            self.reserved_bytes = self.reserved_bytes.saturating_add(acquired);
            match &mut self.permit {
                Some(existing) => existing.merge(chunk_permit),
                None => self.permit = Some(chunk_permit),
            }
        }
        Ok(())
    }
}

impl Default for ExactBudget {
    fn default() -> Self {
        Self::with_max_bytes(MAX_EXACT_PAGE_BYTES)
    }
}

/// Validates a JSON number lexeme against `/^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/`
/// and the `ddk-exact-json-v1` length and exponent bounds.
pub(super) fn valid_json_number(value: &str) -> bool {
    if value.is_empty() || value.len() > MAX_EXACT_NUMBER_LEN {
        return false;
    }
    let bytes = value.as_bytes();
    let mut i = 0usize;
    if bytes[i] == b'-' {
        i += 1;
        if i == bytes.len() {
            return false;
        }
    }
    if bytes[i] == b'0' {
        i += 1;
        if i < bytes.len() && bytes[i].is_ascii_digit() {
            return false;
        }
    } else if matches!(bytes[i], b'1'..=b'9') {
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    } else {
        return false;
    }

    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        if i == bytes.len() || !bytes[i].is_ascii_digit() {
            return false;
        }
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    }

    if i < bytes.len() && matches!(bytes[i], b'e' | b'E') {
        i += 1;
        let exp_sign_start = i;
        if i < bytes.len() && matches!(bytes[i], b'+' | b'-') {
            i += 1;
        }
        if i == bytes.len() || !bytes[i].is_ascii_digit() {
            return false;
        }
        let digits_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        let exp_slice = &value[exp_sign_start..i];
        if exp_slice.len() >= 6 {
            return false;
        }
        let Ok(exp_mag) = value[digits_start..i].parse::<u32>() else {
            return false;
        };
        if exp_mag > 1000 {
            return false;
        }
    }

    i == bytes.len()
}

pub(super) fn valid_integer_lexeme(value: &str) -> bool {
    if value.is_empty() || value.len() > MAX_EXACT_NUMBER_LEN {
        return false;
    }
    let bytes = value.as_bytes();
    let start = if bytes[0] == b'-' { 1 } else { 0 };
    if start >= bytes.len() {
        return false;
    }
    if bytes[start] == b'0' {
        return start + 1 == bytes.len();
    }
    matches!(bytes[start], b'1'..=b'9') && bytes[start + 1..].iter().all(u8::is_ascii_digit)
}

fn exact_number(lexeme: String, budget: &mut ExactBudget) -> Result<Value, BridgeError> {
    if !valid_json_number(&lexeme) {
        return Err(BridgeError::new(
            "owner_unsupported_type",
            "Numeric value exceeds exact JSON number bounds.",
            422,
        ));
    }
    budget.charge_bytes(lexeme.len().saturating_add(16))?;
    Ok(json!({ "$number": lexeme }))
}

/// Formats an unscaled integer string and Arrow Decimal `scale` into the exact
/// fixed-point or scientific lexeme produced by `docspec-owner-bridge.py:_decimal_lexeme`.
pub(crate) fn decimal_lexeme_from_raw(
    raw_unscaled: &str,
    scale: i8,
) -> Result<String, BridgeError> {
    let (neg, raw_digits) = match raw_unscaled.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, raw_unscaled),
    };
    let stripped = raw_digits.trim_start_matches('0');
    let digits = if stripped.is_empty() { "0" } else { stripped };
    let sign = if neg && digits != "0" { "-" } else { "" };
    let exp = -i32::from(scale);

    let text = if digits == "0" {
        if exp < 0 {
            format!("0.{}", "0".repeat((-exp) as usize))
        } else {
            "0".to_owned()
        }
    } else if (-30..=0).contains(&exp) {
        let s = (-exp) as usize;
        if s == 0 {
            format!("{sign}{digits}")
        } else if digits.len() <= s {
            let zeros = "0".repeat(s - digits.len());
            format!("{sign}0.{zeros}{digits}")
        } else {
            let split = digits.len() - s;
            format!("{sign}{}.{}", &digits[..split], &digits[split..])
        }
    } else {
        let adj = (digits.len() as i32) + exp - 1;
        if exp <= 0 && adj >= -6 {
            let s = (-exp) as usize;
            if digits.len() <= s {
                let zeros = "0".repeat(s - digits.len());
                format!("{sign}0.{zeros}{digits}")
            } else {
                let split = digits.len() - s;
                format!("{sign}{}.{}", &digits[..split], &digits[split..])
            }
        } else {
            let first = &digits[..1];
            let rest = &digits[1..];
            let coeff = if rest.is_empty() {
                first.to_owned()
            } else {
                format!("{first}.{rest}")
            };
            format!("{sign}{coeff}E{adj:+}")
        }
    };

    if !valid_json_number(&text) {
        return Err(BridgeError::new(
            "owner_unsupported_type",
            "Numeric value exceeds exact JSON number bounds.",
            422,
        ));
    }
    Ok(text)
}

fn float_lexeme_f32(value: f32) -> Result<String, BridgeError> {
    if !value.is_finite() {
        return Err(BridgeError::new(
            "owner_unsupported_type",
            "Non-finite floating-point value cannot be serialized.",
            422,
        ));
    }
    if value == 0.0 && value.is_sign_negative() {
        return Ok("-0".to_owned());
    }
    let mut buf = ryu::Buffer::new();
    let text = buf.format_finite(value).to_owned();
    if !valid_json_number(&text) {
        return Err(BridgeError::new(
            "owner_unsupported_type",
            "Floating-point value exceeds exact JSON bounds.",
            422,
        ));
    }
    Ok(text)
}

fn float_lexeme_f64(value: f64) -> Result<String, BridgeError> {
    if !value.is_finite() {
        return Err(BridgeError::new(
            "owner_unsupported_type",
            "Non-finite floating-point value cannot be serialized.",
            422,
        ));
    }
    if value == 0.0 && value.is_sign_negative() {
        return Ok("-0".to_owned());
    }
    let mut buf = ryu::Buffer::new();
    let text = buf.format_finite(value).to_owned();
    if !valid_json_number(&text) {
        return Err(BridgeError::new(
            "owner_unsupported_type",
            "Floating-point value exceeds exact JSON bounds.",
            422,
        ));
    }
    Ok(text)
}

/// Howard Hinnant's civil-from-days proleptic Gregorian calendar conversion.
/// Input `days` is days since `1970-01-01`.
pub(crate) fn civil_from_days(days: i64) -> Result<(i32, u32, u32), BridgeError> {
    let z = days.checked_add(719_468).ok_or_else(|| {
        BridgeError::new(
            "owner_unsupported_type",
            "Date value overflows calendar range.",
            422,
        )
    })?;
    let era = (if z >= 0 { z } else { z - 146_096 }) / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = if m <= 2 { y + 1 } else { y };
    if !(1..=9999).contains(&year) {
        return Err(BridgeError::new(
            "owner_unsupported_type",
            format!("Calendar year {year} is outside supported ISO range 0001..9999."),
            422,
        ));
    }
    Ok((year as i32, m, d))
}

fn format_date_days(days: i64, budget: &mut ExactBudget) -> Result<Value, BridgeError> {
    let (year, month, day) = civil_from_days(days)?;
    budget.charge_bytes(10)?;
    Ok(Value::String(format!("{year:04}-{month:02}-{day:02}")))
}

fn unit_scale_and_digits(unit: TimeUnit) -> (i64, usize) {
    match unit {
        TimeUnit::Second => (1, 0),
        TimeUnit::Millisecond => (1_000, 3),
        TimeUnit::Microsecond => (1_000_000, 6),
        TimeUnit::Nanosecond => (1_000_000_000, 9),
    }
}

fn format_fraction(rem: i64, digits: usize) -> String {
    if digits == 0 || rem == 0 {
        return String::new();
    }
    let formatted = format!(".{rem:0width$}", width = digits);
    let trimmed = formatted.trim_end_matches('0');
    if trimmed == "." {
        String::new()
    } else {
        trimmed.to_owned()
    }
}

pub(crate) fn format_epoch_timestamp(
    raw: i64,
    unit: TimeUnit,
    tz: Option<&str>,
) -> Result<String, BridgeError> {
    let (scale, digits) = unit_scale_and_digits(unit);
    let seconds = raw.div_euclid(scale);
    let rem = raw.rem_euclid(scale);
    let days = seconds.div_euclid(86_400);
    let sec_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days)?;
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day % 3600) / 60;
    let second = sec_of_day % 60;
    let frac = format_fraction(rem, digits);
    let suffix = match tz {
        Some(z) if !z.is_empty() => {
            if z.eq_ignore_ascii_case("UTC")
                || z == "+00:00"
                || z.eq_ignore_ascii_case("Z")
                || z.eq_ignore_ascii_case("Etc/UTC")
            {
                "Z".to_owned()
            } else {
                format!(" [{z}]")
            }
        }
        _ => String::new(),
    };
    Ok(format!(
        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}{frac}{suffix}"
    ))
}

pub(crate) fn format_time_of_day(raw: i64, unit: TimeUnit) -> Result<String, BridgeError> {
    let (scale, digits) = unit_scale_and_digits(unit);
    let day_ticks = 86_400_i64.saturating_mul(scale);
    if raw < 0 || raw >= day_ticks {
        return Err(BridgeError::new(
            "owner_unsupported_type",
            "Time-of-day value is outside valid 00:00:00..24:00:00 range.",
            422,
        ));
    }
    let total_seconds = raw.div_euclid(scale);
    let rem = raw.rem_euclid(scale);
    let hours = total_seconds / 3600;
    let rem_s = total_seconds % 3600;
    let minutes = rem_s / 60;
    let seconds = rem_s % 60;
    let frac = format_fraction(rem, digits);
    Ok(format!("{hours:02}:{minutes:02}:{seconds:02}{frac}"))
}

pub(super) fn wrap_exact_object(
    entries: Vec<(String, Value)>,
    budget: &mut ExactBudget,
) -> Result<Value, BridgeError> {
    let mut seen = BTreeSet::new();
    let mut needs_escape = false;
    let mut key_bytes = 0usize;
    for (key, _) in &entries {
        if !seen.insert(key.as_str()) {
            return Err(BridgeError::new(
                "adapter_transport",
                "Duplicate field names in struct cannot be serialized.",
                409,
            ));
        }
        key_bytes = key_bytes.saturating_add(key.len().saturating_add(16));
        if key == "$number" || key == "$object" {
            needs_escape = true;
        }
    }
    budget.charge_bytes(key_bytes)?;
    if needs_escape {
        let pairs: Vec<Value> = entries
            .into_iter()
            .map(|(k, v)| Value::Array(vec![Value::String(k), v]))
            .collect();
        return Ok(json!({ "$object": pairs }));
    }
    let mut map = Map::with_capacity(entries.len());
    for (k, v) in entries {
        map.insert(k, v);
    }
    Ok(Value::Object(map))
}

fn encode_binary(bytes: &[u8], budget: &mut ExactBudget) -> Result<Value, BridgeError> {
    if bytes.len() > MAX_EXACT_STRING_BYTES {
        return Err(BridgeError::new(
            "adapter_budget",
            "An owner binary value exceeds the supported value budget.",
            413,
        ));
    }
    let b64_len = bytes.len().div_ceil(3).saturating_mul(4);
    budget.charge_bytes(b64_len.saturating_add(48))?;
    let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
    Ok(json!({
        "type": "binary",
        "encoding": "base64",
        "value": b64,
    }))
}

fn encode_string(text: &str, budget: &mut ExactBudget) -> Result<Value, BridgeError> {
    if text.len() > MAX_EXACT_STRING_BYTES {
        return Err(BridgeError::new(
            "adapter_budget",
            "An owner string exceeds the supported value budget.",
            413,
        ));
    }
    budget.charge_bytes(text.len())?;
    Ok(Value::String(text.to_owned()))
}

fn downcast_err(data_type: &DataType) -> BridgeError {
    BridgeError::new(
        "owner_unsupported_type",
        format!("Arrow array physical layout disagreed with declared type {data_type}"),
        422,
    )
}

pub(crate) fn unwrap_dictionary(
    mut array: &dyn Array,
    mut index: usize,
) -> Result<Option<(&dyn Array, usize)>, BridgeError> {
    let mut hops = 0usize;
    while matches!(array.data_type(), DataType::Dictionary(_, _)) {
        if array.is_null(index) {
            return Ok(None);
        }
        hops += 1;
        if hops > MAX_EXACT_DEPTH {
            return Err(BridgeError::new(
                "adapter_budget",
                "The owner page exceeds the supported structure budget.",
                413,
            ));
        }
        let dtype = array.data_type();
        let dict = array
            .as_any_dictionary_opt()
            .ok_or_else(|| downcast_err(dtype))?;
        let val_idx = dict_key_index(dict.keys(), index)
            .filter(|&k| k < dict.values().len())
            .ok_or_else(|| downcast_err(dtype))?;
        array = dict.values().as_ref();
        index = val_idx;
    }
    if array.data_type() == &DataType::Null || array.is_null(index) {
        return Ok(None);
    }
    Ok(Some((array, index)))
}

/// Encodes one cell of an Arrow [`Array`] into lossless `ddk-exact-json-v1`.
pub(super) fn encode_array_value(
    raw_array: &dyn Array,
    raw_index: usize,
    depth: usize,
    budget: &mut ExactBudget,
) -> Result<Value, BridgeError> {
    budget.step(depth)?;
    let Some((array, index)) = unwrap_dictionary(raw_array, raw_index)? else {
        return Ok(Value::Null);
    };
    let dtype = array.data_type();
    match dtype {
        DataType::Null => Ok(Value::Null),
        DataType::Boolean => {
            let a = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            Ok(Value::Bool(a.value(index)))
        }
        DataType::Int8 => {
            let a = array
                .as_any()
                .downcast_ref::<Int8Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            exact_number(a.value(index).to_string(), budget)
        }
        DataType::Int16 => {
            let a = array
                .as_any()
                .downcast_ref::<Int16Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            exact_number(a.value(index).to_string(), budget)
        }
        DataType::Int32 => {
            let a = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            exact_number(a.value(index).to_string(), budget)
        }
        DataType::Int64 => {
            let a = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            exact_number(a.value(index).to_string(), budget)
        }
        DataType::UInt8 => {
            let a = array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            exact_number(a.value(index).to_string(), budget)
        }
        DataType::UInt16 => {
            let a = array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            exact_number(a.value(index).to_string(), budget)
        }
        DataType::UInt32 => {
            let a = array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            exact_number(a.value(index).to_string(), budget)
        }
        DataType::UInt64 => {
            let a = array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            exact_number(a.value(index).to_string(), budget)
        }
        DataType::Decimal128(_, scale) => {
            let a = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            let lex = decimal_lexeme_from_raw(&a.value(index).to_string(), *scale)?;
            exact_number(lex, budget)
        }
        DataType::Decimal256(_, scale) => {
            let a = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            let lex = decimal_lexeme_from_raw(&a.value(index).to_string(), *scale)?;
            exact_number(lex, budget)
        }
        DataType::Float16 => {
            let a = array
                .as_any()
                .downcast_ref::<Float16Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            let v = a.value(index).to_f32();
            if v.is_nan() {
                encode_string("NaN", budget)
            } else if v.is_infinite() {
                let s = if v.is_sign_positive() {
                    "Infinity"
                } else {
                    "-Infinity"
                };
                encode_string(s, budget)
            } else {
                let lex = float_lexeme_f32(v)?;
                exact_number(lex, budget)
            }
        }
        DataType::Float32 => {
            let a = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            let v = a.value(index);
            if v.is_nan() {
                encode_string("NaN", budget)
            } else if v.is_infinite() {
                let s = if v.is_sign_positive() {
                    "Infinity"
                } else {
                    "-Infinity"
                };
                encode_string(s, budget)
            } else {
                let lex = float_lexeme_f32(v)?;
                exact_number(lex, budget)
            }
        }
        DataType::Float64 => {
            let a = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            let v = a.value(index);
            if v.is_nan() {
                encode_string("NaN", budget)
            } else if v.is_infinite() {
                let s = if v.is_sign_positive() {
                    "Infinity"
                } else {
                    "-Infinity"
                };
                encode_string(s, budget)
            } else {
                let lex = float_lexeme_f64(v)?;
                exact_number(lex, budget)
            }
        }
        DataType::Utf8 => {
            let a = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            encode_string(a.value(index), budget)
        }
        DataType::LargeUtf8 => {
            let a = array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            encode_string(a.value(index), budget)
        }
        DataType::Utf8View => {
            let a = array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            encode_string(a.value(index), budget)
        }
        DataType::Binary => {
            let a = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            encode_binary(a.value(index), budget)
        }
        DataType::LargeBinary => {
            let a = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            encode_binary(a.value(index), budget)
        }
        DataType::FixedSizeBinary(_) => {
            let a = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            encode_binary(a.value(index), budget)
        }
        DataType::BinaryView => {
            let a = array
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            encode_binary(a.value(index), budget)
        }
        DataType::Date32 => {
            let a = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            format_date_days(i64::from(a.value(index)), budget)
        }
        DataType::Date64 => {
            let a = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .ok_or_else(|| downcast_err(dtype))?;
            let ms = a.value(index);
            if ms.rem_euclid(86_400_000) != 0 {
                return Err(BridgeError::new(
                    "owner_unsupported_type",
                    "Date64 value contains non-midnight sub-day milliseconds.",
                    422,
                ));
            }
            format_date_days(ms.div_euclid(86_400_000), budget)
        }
        DataType::Timestamp(unit, tz) => {
            let raw = match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .ok_or_else(|| downcast_err(dtype))?
                    .value(index),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .ok_or_else(|| downcast_err(dtype))?
                    .value(index),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| downcast_err(dtype))?
                    .value(index),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .ok_or_else(|| downcast_err(dtype))?
                    .value(index),
            };
            let formatted = format_epoch_timestamp(raw, *unit, tz.as_deref())?;
            budget.charge_bytes(formatted.len())?;
            Ok(Value::String(formatted))
        }
        DataType::Time32(unit) => {
            let raw = match unit {
                TimeUnit::Second => i64::from(
                    array
                        .as_any()
                        .downcast_ref::<Time32SecondArray>()
                        .ok_or_else(|| downcast_err(dtype))?
                        .value(index),
                ),
                TimeUnit::Millisecond => i64::from(
                    array
                        .as_any()
                        .downcast_ref::<Time32MillisecondArray>()
                        .ok_or_else(|| downcast_err(dtype))?
                        .value(index),
                ),
                _ => return Err(downcast_err(dtype)),
            };
            let formatted = format_time_of_day(raw, *unit)?;
            budget.charge_bytes(formatted.len())?;
            Ok(Value::String(formatted))
        }
        DataType::Time64(unit) => {
            let raw = match unit {
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<Time64MicrosecondArray>()
                    .ok_or_else(|| downcast_err(dtype))?
                    .value(index),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<Time64NanosecondArray>()
                    .ok_or_else(|| downcast_err(dtype))?
                    .value(index),
                _ => return Err(downcast_err(dtype)),
            };
            let formatted = format_time_of_day(raw, *unit)?;
            budget.charge_bytes(formatted.len())?;
            Ok(Value::String(formatted))
        }
        DataType::Duration(unit) => {
            let raw = match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<DurationSecondArray>()
                    .ok_or_else(|| downcast_err(dtype))?
                    .value(index),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<DurationMillisecondArray>()
                    .ok_or_else(|| downcast_err(dtype))?
                    .value(index),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<DurationMicrosecondArray>()
                    .ok_or_else(|| downcast_err(dtype))?
                    .value(index),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<DurationNanosecondArray>()
                    .ok_or_else(|| downcast_err(dtype))?
                    .value(index),
            };
            exact_number(raw.to_string(), budget)
        }
        DataType::List(_) => {
            let a = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            let offsets = a.value_offsets();
            let start = offsets[index] as usize;
            let end = offsets[index + 1] as usize;
            encode_list_range(a.values().as_ref(), start, end, depth + 1, budget)
        }
        DataType::LargeList(_) => {
            let a = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            let offsets = a.value_offsets();
            let start = offsets[index] as usize;
            let end = offsets[index + 1] as usize;
            encode_list_range(a.values().as_ref(), start, end, depth + 1, budget)
        }
        DataType::FixedSizeList(_, _) => {
            let a = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            let start = a.value_offset(index) as usize;
            let len = a.value_length() as usize;
            encode_list_range(a.values().as_ref(), start, start + len, depth + 1, budget)
        }
        DataType::ListView(_) => {
            let a = array
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            let start = a.value_offset(index) as usize;
            let len = a.value_size(index) as usize;
            encode_list_range(a.values().as_ref(), start, start + len, depth + 1, budget)
        }
        DataType::LargeListView(_) => {
            let a = array
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            let start = a.value_offset(index) as usize;
            let len = a.value_size(index) as usize;
            encode_list_range(a.values().as_ref(), start, start + len, depth + 1, budget)
        }
        DataType::Map(_, _) => {
            let a = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            let offsets = a.value_offsets();
            let start = offsets[index] as usize;
            let end = offsets[index + 1] as usize;
            let keys = a.keys().as_ref();
            let vals = a.values().as_ref();
            let mut pairs = Vec::with_capacity(end.saturating_sub(start));
            for elem_idx in start..end {
                let k = encode_array_value(keys, elem_idx, depth + 1, budget)?;
                let v = encode_array_value(vals, elem_idx, depth + 1, budget)?;
                pairs.push(Value::Array(vec![k, v]));
            }
            Ok(Value::Array(pairs))
        }
        DataType::Struct(_) => {
            let a = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| downcast_err(dtype))?;
            let mut entries = Vec::with_capacity(a.num_columns());
            for (field, col) in a.fields().iter().zip(a.columns()) {
                let val = encode_array_value(col.as_ref(), index, depth + 1, budget)?;
                entries.push((field.name().clone(), val));
            }
            wrap_exact_object(entries, budget)
        }
        other => Err(BridgeError::new(
            "owner_unsupported_type",
            format!("Unsupported Arrow value type: {other}"),
            422,
        )),
    }
}

fn dict_key_index(keys: &dyn Array, index: usize) -> Option<usize> {
    let any = keys.as_any();
    if let Some(a) = any.downcast_ref::<Int8Array>() {
        usize::try_from(a.value(index)).ok()
    } else if let Some(a) = any.downcast_ref::<Int16Array>() {
        usize::try_from(a.value(index)).ok()
    } else if let Some(a) = any.downcast_ref::<Int32Array>() {
        usize::try_from(a.value(index)).ok()
    } else if let Some(a) = any.downcast_ref::<Int64Array>() {
        usize::try_from(a.value(index)).ok()
    } else if let Some(a) = any.downcast_ref::<UInt8Array>() {
        Some(usize::from(a.value(index)))
    } else if let Some(a) = any.downcast_ref::<UInt16Array>() {
        Some(usize::from(a.value(index)))
    } else if let Some(a) = any.downcast_ref::<UInt32Array>() {
        usize::try_from(a.value(index)).ok()
    } else if let Some(a) = any.downcast_ref::<UInt64Array>() {
        usize::try_from(a.value(index)).ok()
    } else {
        None
    }
}

fn encode_list_range(
    values: &dyn Array,
    start: usize,
    end: usize,
    depth: usize,
    budget: &mut ExactBudget,
) -> Result<Value, BridgeError> {
    let mut out = Vec::with_capacity(end.saturating_sub(start));
    for idx in start..end {
        out.push(encode_array_value(values, idx, depth, budget)?);
    }
    Ok(Value::Array(out))
}

/// Encodes one row (`row_idx`) of a [`RecordBatch`] into an exact `ddk-exact-json-v1` object.
pub(super) fn encode_batch_row(
    batch: &RecordBatch,
    row_idx: usize,
    budget: &mut ExactBudget,
) -> Result<Value, BridgeError> {
    let schema = batch.schema();
    let fields = schema.fields();
    let mut entries = Vec::with_capacity(batch.num_columns());
    for (col_idx, field) in fields.iter().enumerate() {
        let val = encode_array_value(batch.column(col_idx).as_ref(), row_idx, 1, budget)?;
        entries.push((field.name().clone(), val));
    }
    wrap_exact_object(entries, budget)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{DictionaryArray, LargeBinaryArray};
    use arrow::datatypes::Int32Type;

    #[test]
    fn decimal_lexemes_preserve_trailing_zeros_and_signs() {
        assert_eq!(
            decimal_lexeme_from_raw("123456700", 4).unwrap(),
            "12345.6700"
        );
        assert_eq!(decimal_lexeme_from_raw("-50", 4).unwrap(), "-0.0050");
        assert_eq!(decimal_lexeme_from_raw("0", 4).unwrap(), "0.0000");
        assert_eq!(
            decimal_lexeme_from_raw("12345678901234567891", 4).unwrap(),
            "1234567890123456.7891"
        );
        assert_eq!(decimal_lexeme_from_raw("-42", 0).unwrap(), "-42");
        assert_eq!(decimal_lexeme_from_raw("123", -2).unwrap(), "1.23E+4");
        assert_eq!(
            decimal_lexeme_from_raw("0", 31).unwrap(),
            format!("0.{}", "0".repeat(31))
        );
        assert_eq!(
            decimal_lexeme_from_raw("0", 38).unwrap(),
            format!("0.{}", "0".repeat(38))
        );
        assert_eq!(decimal_lexeme_from_raw("0", -2).unwrap(), "0");
    }

    #[test]
    fn timestamps_dates_times_binary_and_dictionary_accounting_enforce_bounds() {
        assert_eq!(
            format_epoch_timestamp(1_794_406_516_123_456_789, TimeUnit::Nanosecond, Some("UTC"))
                .unwrap(),
            "2026-11-11T14:15:16.123456789Z"
        );
        assert_eq!(
            format_epoch_timestamp(0, TimeUnit::Second, None).unwrap(),
            "1970-01-01T00:00:00"
        );
        assert_eq!(
            format_epoch_timestamp(-1_500, TimeUnit::Millisecond, Some("America/New_York"))
                .unwrap(),
            "1969-12-31T23:59:58.5 [America/New_York]"
        );
        assert_eq!(
            format_time_of_day(3_723_050_000, TimeUnit::Microsecond).unwrap(),
            "01:02:03.05"
        );
        // Out-of-range time-of-day (>= 24h) is refused
        assert_eq!(
            format_time_of_day(86_400, TimeUnit::Second)
                .unwrap_err()
                .code,
            "owner_unsupported_type"
        );

        // Non-midnight Date64 is refused
        let bad_date64 = Date64Array::from(vec![45_000_000_i64]);
        let mut budget = ExactBudget::default();
        assert_eq!(
            encode_array_value(&bad_date64, 0, 1, &mut budget)
                .unwrap_err()
                .code,
            "owner_unsupported_type"
        );

        // Dictionary array charges only 1 node (not 2)
        let dict: DictionaryArray<Int32Type> = vec!["alpha", "beta", "alpha"].into_iter().collect();
        let mut dict_budget = ExactBudget::default();
        let encoded = encode_array_value(&dict, 2, 1, &mut dict_budget).unwrap();
        assert_eq!(encoded, json!("alpha"));
        assert_eq!(dict_budget.nodes, 1);

        // Oversized LargeBinary (> 1 MB) is refused before base64 allocation
        let huge_bin =
            LargeBinaryArray::from(vec![vec![0u8; MAX_EXACT_STRING_BYTES + 1].as_slice()]);
        let mut bin_budget = ExactBudget::default();
        assert_eq!(
            encode_array_value(&huge_bin, 0, 1, &mut bin_budget)
                .unwrap_err()
                .code,
            "adapter_budget"
        );
    }
}
