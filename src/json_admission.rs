//! Pre-parse strict JSON admission with duplicate-key and nesting-depth bounds.
//!
//! Standard `serde_json::Value` and map deserializers silently discard earlier
//! duplicate object keys, and deeply nested payloads can exhaust call stacks or
//! trigger non-deterministic recursion limits. This module validates raw UTF-8
//! JSON inputs BEFORE typed or dynamic deserialization so every strict config,
//! evidence, manifest, HTTP, and restore boundary shares the same fail-closed
//! admission contract.
// Rust guideline compliant 2026-02-21

use crate::{Error, Result};
use serde::de::{
    self, DeserializeOwned, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor,
};
use std::{collections::BTreeSet, fmt};

/// Recursion ceiling for JSON container nesting (objects and arrays counted together).
///
/// Matches `serde_json`'s built-in recursion limit (`128`), admitting up to
/// `MAX_JSON_DEPTH - 1` (127) nested open containers (`[[]]` has depth 2) and
/// refusing on the 128th nested container. Enforcing this ceiling iteratively
/// before deserialization guarantees bounded stack use while agreeing exactly
/// with `serde_json::from_str` and `serde_json::Value`.
pub const MAX_JSON_DEPTH: usize = 128;

/// Validates raw UTF-8 JSON text for syntax, duplicate keys, and nesting depth.
///
/// Refuses any object containing duplicate keys (including Unicode-escaped
/// aliases such as `"a"` and `"\u0061"`), any input reaching the
/// [`MAX_JSON_DEPTH`] recursion limit (128 open containers; 127 admitted), and
/// any trailing non-whitespace tokens.
///
/// # Errors
/// Returns an `invalid_json` refusal if the input is malformed, reaches
/// [`MAX_JSON_DEPTH`], repeats any object key, or contains trailing tokens.
pub fn validate_json_str(raw: &str) -> Result<()> {
    validate_json_str_with_recursion_limit(raw, MAX_JSON_DEPTH)
}

/// Validates raw UTF-8 JSON text against a caller-specified exclusive recursion limit.
///
/// Admits up to `recursion_limit.saturating_sub(1)` open containers and refuses
/// when container nesting reaches `recursion_limit`. The limit is additionally
/// capped at [`MAX_JSON_DEPTH`] to match `serde_json`'s built-in stack bound.
///
/// # Errors
/// Returns an `invalid_json` refusal if `recursion_limit` exceeds [`MAX_JSON_DEPTH`],
/// the input is malformed, nesting reaches `recursion_limit`, any object repeats a
/// key, or trailing tokens appear after the root value.
pub fn validate_json_str_with_recursion_limit(raw: &str, recursion_limit: usize) -> Result<()> {
    if recursion_limit > MAX_JSON_DEPTH {
        return Err(Error::refusal(
            "invalid_json",
            format!(
                "requested JSON recursion limit {recursion_limit} exceeds ceiling {MAX_JSON_DEPTH}"
            ),
        ));
    }
    check_lexical_depth(raw.as_bytes(), recursion_limit)?;
    let mut deserializer = serde_json::Deserializer::from_str(raw);
    UniqueSeed {
        depth: 0,
        recursion_limit,
    }
    .deserialize(&mut deserializer)
    .map_err(|error| Error::refusal("invalid_json", error.to_string()))?;
    deserializer
        .end()
        .map_err(|error| Error::refusal("invalid_json", error.to_string()))
}

/// Validates raw UTF-8 JSON bytes for syntax, duplicate keys, and nesting depth.
///
/// # Errors
/// Returns an `invalid_json` refusal if `bytes` is not valid UTF-8 or fails
/// [`validate_json_str`].
pub fn validate_json_slice(bytes: &[u8]) -> Result<()> {
    validate_json_slice_with_recursion_limit(bytes, MAX_JSON_DEPTH)
}

/// Validates raw UTF-8 JSON bytes against a caller-specified exclusive recursion limit.
///
/// # Errors
/// Returns an `invalid_json` refusal if `bytes` is not valid UTF-8 or fails
/// [`validate_json_str_with_recursion_limit`].
pub fn validate_json_slice_with_recursion_limit(
    bytes: &[u8],
    recursion_limit: usize,
) -> Result<()> {
    let raw = std::str::from_utf8(bytes).map_err(|error| {
        Error::refusal("invalid_json", format!("JSON must be valid UTF-8: {error}"))
    })?;
    validate_json_str_with_recursion_limit(raw, recursion_limit)
}

/// Strictly validates and deserializes `T` from a JSON string.
///
/// Runs [`validate_json_str`] before deserializing `T` so duplicate keys inside
/// maps, flattened structs, or `serde_json::Value` fields are never silently
/// overwritten.
///
/// # Errors
/// Returns an `invalid_json` refusal if pre-parse validation or typed
/// deserialization fails.
pub fn parse_json_str<T: DeserializeOwned>(raw: &str) -> Result<T> {
    parse_json_str_with_recursion_limit(raw, MAX_JSON_DEPTH)
}

/// Strictly validates and deserializes `T` from a JSON string with a custom recursion limit.
///
/// # Errors
/// Returns an `invalid_json` refusal if pre-parse validation or typed
/// deserialization fails.
pub fn parse_json_str_with_recursion_limit<T: DeserializeOwned>(
    raw: &str,
    recursion_limit: usize,
) -> Result<T> {
    validate_json_str_with_recursion_limit(raw, recursion_limit)?;
    let mut deserializer = serde_json::Deserializer::from_str(raw);
    let value = T::deserialize(&mut deserializer)
        .map_err(|error| Error::refusal("invalid_json", error.to_string()))?;
    deserializer
        .end()
        .map_err(|error| Error::refusal("invalid_json", error.to_string()))?;
    Ok(value)
}

/// Strictly validates and deserializes `T` from raw UTF-8 JSON bytes.
///
/// # Errors
/// Returns an `invalid_json` refusal if `bytes` is not valid UTF-8, fails
/// pre-parse validation, or fails typed deserialization.
pub fn parse_json_slice<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    parse_json_slice_with_recursion_limit(bytes, MAX_JSON_DEPTH)
}

/// Strictly validates and deserializes `T` from raw UTF-8 JSON bytes with a custom recursion limit.
///
/// # Errors
/// Returns an `invalid_json` refusal if `bytes` is not valid UTF-8, fails
/// pre-parse validation, or fails typed deserialization.
pub fn parse_json_slice_with_recursion_limit<T: DeserializeOwned>(
    bytes: &[u8],
    recursion_limit: usize,
) -> Result<T> {
    let raw = std::str::from_utf8(bytes).map_err(|error| {
        Error::refusal("invalid_json", format!("JSON must be valid UTF-8: {error}"))
    })?;
    parse_json_str_with_recursion_limit(raw, recursion_limit)
}

/// Strictly validates and parses a dynamic `serde_json::Value` from JSON text.
///
/// Prevents `serde_json::Value` from silently dropping duplicate object keys.
///
/// # Errors
/// Returns an `invalid_json` refusal if validation or parsing fails.
pub fn parse_json_value_str(raw: &str) -> Result<serde_json::Value> {
    parse_json_str(raw)
}

/// Strictly validates and parses a dynamic `serde_json::Value` from raw JSON bytes.
///
/// # Errors
/// Returns an `invalid_json` refusal if UTF-8 decoding, validation, or parsing fails.
pub fn parse_json_value_slice(bytes: &[u8]) -> Result<serde_json::Value> {
    parse_json_slice(bytes)
}

/// Strictly validates and deserializes `T` for HTTP admission.
///
/// Preserves Axum's `400 Bad Request` classification for malformed UTF-8 or JSON syntax
/// while mapping duplicate keys, depth overflow, and typed schema mismatches to
/// `422 Unprocessable Entity`.
pub(crate) fn parse_json_slice_for_http<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let raw = std::str::from_utf8(bytes).map_err(|error| {
        Error::refusal_with_kind(
            crate::ErrorKind::BadRequest,
            "invalid_json",
            format!("JSON must be valid UTF-8: {error}"),
        )
    })?;
    check_lexical_depth(raw.as_bytes(), MAX_JSON_DEPTH)?;
    let mut precheck = serde_json::Deserializer::from_str(raw);
    UniqueSeed {
        depth: 0,
        recursion_limit: MAX_JSON_DEPTH,
    }
    .deserialize(&mut precheck)
    .map_err(classify_http_serde_error)?;
    precheck.end().map_err(classify_http_serde_error)?;

    let mut deserializer = serde_json::Deserializer::from_str(raw);
    let value = T::deserialize(&mut deserializer).map_err(classify_http_serde_error)?;
    deserializer.end().map_err(classify_http_serde_error)?;
    Ok(value)
}

fn classify_http_serde_error(error: serde_json::Error) -> Error {
    match error.classify() {
        serde_json::error::Category::Syntax | serde_json::error::Category::Eof => {
            Error::refusal_with_kind(
                crate::ErrorKind::BadRequest,
                "invalid_json",
                error.to_string(),
            )
        }
        serde_json::error::Category::Data | serde_json::error::Category::Io => {
            Error::refusal("invalid_json", error.to_string())
        }
    }
}

/// Iterative zero-recursion pass rejecting container nesting at or above `recursion_limit`.
///
/// Respects JSON string literals and backslash escapes so brackets inside
/// strings are never counted toward container depth.
fn check_lexical_depth(bytes: &[u8], recursion_limit: usize) -> Result<()> {
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for (offset, &byte) in bytes.iter().enumerate() {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                if depth >= recursion_limit {
                    return Err(Error::refusal(
                        "invalid_json",
                        format!(
                            "JSON nesting reaches recursion limit {recursion_limit} at byte {offset}"
                        ),
                    ));
                }
            }
            b']' | b'}' => {
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct UniqueSeed {
    depth: usize,
    recursion_limit: usize,
}

impl<'de> DeserializeSeed<'de> for UniqueSeed {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        deserializer.deserialize_any(UniqueVisitor {
            depth: self.depth,
            recursion_limit: self.recursion_limit,
        })
    }
}

struct UniqueVisitor {
    depth: usize,
    recursion_limit: usize,
}

impl<'de> Visitor<'de> for UniqueVisitor {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("bounded JSON without duplicate object keys")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        let next_depth = self.depth.saturating_add(1);
        if next_depth >= self.recursion_limit {
            return Err(de::Error::custom(format!(
                "JSON nesting reaches recursion limit {}",
                self.recursion_limit
            )));
        }
        let mut keys = BTreeSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !keys.insert(key.clone()) {
                return Err(de::Error::custom(format!("duplicate JSON key: {key}")));
            }
            map.next_value_seed(UniqueSeed {
                depth: next_depth,
                recursion_limit: self.recursion_limit,
            })?;
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
        let next_depth = self.depth.saturating_add(1);
        if next_depth >= self.recursion_limit {
            return Err(de::Error::custom(format!(
                "JSON nesting reaches recursion limit {}",
                self.recursion_limit
            )));
        }
        while seq
            .next_element_seed(UniqueSeed {
                depth: next_depth,
                recursion_limit: self.recursion_limit,
            })?
            .is_some()
        {}
        Ok(())
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_i128<E: de::Error>(self, _: i128) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_u128<E: de::Error>(self, _: u128) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_none<E: de::Error>(self) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_unit<E: de::Error>(self) -> std::result::Result<(), E> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    #[serde(deny_unknown_fields)]
    struct StrictConfig {
        name: String,
        #[serde(default)]
        extra: std::collections::BTreeMap<String, serde_json::Value>,
    }

    #[test]
    fn duplicate_keys_are_refused_top_level_nested_and_unicode_escaped() {
        for raw in [
            r#"{"a": 1, "a": 2}"#,
            r#"{"outer": {"k": 1, "k": 2}}"#,
            r#"{"list": [{"x": true, "x": false}]}"#,
            r#"{"a": 1, "\u0061": 2}"#,
        ] {
            let err = validate_json_str(raw).unwrap_err();
            assert_eq!(err.code(), "invalid_json", "{raw}");
            assert!(
                err.message().contains("duplicate JSON key"),
                "{raw}: {}",
                err.message()
            );
            assert_eq!(
                parse_json_value_str(raw).unwrap_err().code(),
                "invalid_json",
                "{raw}"
            );
        }
        // Sibling objects may independently reuse keys.
        let value = parse_json_value_str(r#"[{"a": 1}, {"a": 2}]"#).unwrap();
        assert_eq!(value.as_array().unwrap().len(), 2);
    }

    #[test]
    fn nesting_depth_accepts_below_limit_and_refuses_at_limit() {
        let admitted_depth = MAX_JSON_DEPTH - 1;
        let exact_arrays = format!(
            "{}0{}",
            "[".repeat(admitted_depth),
            "]".repeat(admitted_depth)
        );
        validate_json_str(&exact_arrays).unwrap();
        let parsed = parse_json_value_str(&exact_arrays).unwrap();
        assert!(parsed.is_array());

        let too_deep_arrays = format!(
            "{}0{}",
            "[".repeat(MAX_JSON_DEPTH),
            "]".repeat(MAX_JSON_DEPTH)
        );
        let err = validate_json_str(&too_deep_arrays).unwrap_err();
        assert_eq!(err.code(), "invalid_json");
        assert!(err.message().contains("recursion limit 128"));

        let mut exact_objects = String::new();
        for _ in 0..admitted_depth {
            exact_objects.push_str(r#"{"a":"#);
        }
        exact_objects.push('1');
        for _ in 0..admitted_depth {
            exact_objects.push('}');
        }
        validate_json_str(&exact_objects).unwrap();

        let too_deep_objects = format!(r#"{{"a":{exact_objects}}}"#);
        let err = validate_json_str(&too_deep_objects).unwrap_err();
        assert_eq!(err.code(), "invalid_json");
        assert!(err.message().contains("recursion limit 128"));

        // Custom recursion_limit=3 admits depth 2 ([[]]) and refuses depth 3 ([[[]]]).
        validate_json_str_with_recursion_limit("[[]]", 3).unwrap();
        assert_eq!(
            validate_json_str_with_recursion_limit("[[[]]]", 3)
                .unwrap_err()
                .code(),
            "invalid_json"
        );
    }

    #[test]
    fn extreme_nesting_refuses_without_stack_overflow_and_string_brackets_are_ignored() {
        let adversarial = "[".repeat(100_000);
        let err = validate_json_str(&adversarial).unwrap_err();
        assert_eq!(err.code(), "invalid_json");
        assert!(err.message().contains("recursion limit 128"));

        let brackets_in_string = format!(
            r#"{{"payload":"{}","escaped":"\"{}\""}}"#,
            "[".repeat(500),
            "{".repeat(500)
        );
        validate_json_str(&brackets_in_string).unwrap();
    }

    #[test]
    fn trailing_tokens_invalid_utf8_and_unknown_fields_are_refused() {
        let err = validate_json_str(r#"{"a": 1} {"b": 2}"#).unwrap_err();
        assert_eq!(err.code(), "invalid_json");

        let err = validate_json_slice(&[0xff, 0xfe]).unwrap_err();
        assert_eq!(err.code(), "invalid_json");

        let err = parse_json_str::<StrictConfig>(r#"{"name":"ok","rogue":1}"#).unwrap_err();
        assert_eq!(err.code(), "invalid_json");
        assert!(err.message().contains("unknown field"));

        let err = parse_json_str::<StrictConfig>(r#"{"name":"ok","extra":{"dup":1,"dup":2}}"#)
            .unwrap_err();
        assert_eq!(err.code(), "invalid_json");
        assert!(err.message().contains("duplicate JSON key"));

        let valid: StrictConfig =
            parse_json_str(r#"{"name":"ok","extra":{"nested":{"x":1}}}"#).unwrap();
        assert_eq!(valid.name, "ok");

        // Strict docspec config and identity models reject unknown fields.
        let bad_limits =
            parse_json_str::<crate::budget::Limits>(r#"{"compute_threads":4,"rogue_flag":true}"#)
                .unwrap_err();
        assert_eq!(bad_limits.code(), "invalid_json");
        assert!(bad_limits.message().contains("unknown field"));

        let bad_version = parse_json_str::<crate::model::VersionRef>(
            r#"{"dataset":"ds","version":"v1","manifest":{"owner":"ds","path":"/a","digest":"00","bytes":1},"unexpected":true}"#,
        )
        .unwrap_err();
        assert_eq!(bad_version.code(), "invalid_json");
        assert!(bad_version.message().contains("unknown field"));
    }
}
