//! Derived sub-frontier leaf-anchor schema (`leaf-anchor/1`), verifier, staleness guard, and resolver.
// Rust guideline compliant 2026-02-21

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::evidence::{sha256_hex, valid_sha256_hex};
use crate::json_admission::{parse_json_slice, parse_json_str};
use crate::{Error, Result};

/// Canonical schema version for derived sub-frontier leaf anchors.
pub const LEAF_ANCHOR_SCHEMA_VERSION: &str = "leaf-anchor/1";

/// Maximum cumulative UTF-8 byte length permitted in one Arrow `Utf8` column (`i32::MAX`).
pub const MAX_ARROW_STRING_COLUMN_BYTES: usize = i32::MAX as usize;

/// Provenance confidence level of a derived sub-frontier leaf anchor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeafAnchorConfidence {
    /// Emitted directly from structured publisher markup (e.g., XML element boundaries).
    MachineAsserted,
    /// Inferred deterministically from typographical label boundaries inside parent text.
    LabelInferred,
}

impl LeafAnchorConfidence {
    /// Returns the canonical wire-format string for this confidence level.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MachineAsserted => "machine_asserted",
            Self::LabelInferred => "label_inferred",
        }
    }

    /// Parses a canonical wire-format confidence string.
    ///
    /// # Errors
    /// Refuses unknown confidence labels.
    pub fn parse(raw: &str) -> Result<Self> {
        match raw {
            "machine_asserted" => Ok(Self::MachineAsserted),
            "label_inferred" => Ok(Self::LabelInferred),
            _ => Err(Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "invalid leaf anchor confidence `{raw}`; expected `machine_asserted` or `label_inferred`"
                ),
            )),
        }
    }
}

/// One derived sub-frontier leaf anchor bound to a parent provision body by SHA-256.
///
/// Primary documents stay unchanged at publisher-asserted boundaries; sub-frontier
/// typographical subdivisions live only in this rebuildable collection keyed by
/// `(parent_id, sub_path)` / `anchor_path` (never surrogate UUIDs).
///
/// Deserialization accepts strictly JSON object mappings (refusing positional JSON arrays,
/// missing fields, duplicate fields, and unknown fields) in exact parity with `spicy-docs`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct LeafAnchor {
    /// Must equal [`LEAF_ANCHOR_SCHEMA_VERSION`] (`"leaf-anchor/1"`).
    pub schema_version: String,
    /// Durable logical key formatted strictly as `"{parent_id}/{sub_path}"`.
    pub anchor_path: String,
    /// Canonical identifier of the unchanged parent document or provision record.
    pub parent_id: String,
    /// Chained parenthesized typographical subdivision path beneath `parent_id` (e.g., `"(d)(6)(iii)"`).
    pub sub_path: String,
    /// Inclusive 0-based Unicode code-point start offset in `parent_body`.
    pub char_start: usize,
    /// Exclusive Unicode code-point end offset in `parent_body` (`char_start < char_end`).
    pub char_end: usize,
    /// Exact Unicode slice `parent_body[char_start..char_end]`.
    pub anchor_text: String,
    /// Strict confidence provenance (`machine_asserted` or `label_inferred`).
    pub confidence: LeafAnchorConfidence,
    /// Versioned extractor identity that produced this derived anchor.
    pub extractor_version: String,
    /// Exact 64-char lowercase hex SHA-256 of `parent_body.as_bytes()`.
    pub parent_body_sha256: String,
}

impl<'de> Deserialize<'de> for LeafAnchor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        const FIELDS: &[&str] = &[
            "schema_version",
            "anchor_path",
            "parent_id",
            "sub_path",
            "char_start",
            "char_end",
            "anchor_text",
            "confidence",
            "extractor_version",
            "parent_body_sha256",
        ];

        struct LeafAnchorVisitor;

        impl<'de> Visitor<'de> for LeafAnchorVisitor {
            type Value = LeafAnchor;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a leaf-anchor/1 JSON object mapping")
            }

            // Intentionally omit `visit_seq` so positional JSON arrays `[...]` are refused.
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut schema_version: Option<String> = None;
                let mut anchor_path: Option<String> = None;
                let mut parent_id: Option<String> = None;
                let mut sub_path: Option<String> = None;
                let mut char_start: Option<usize> = None;
                let mut char_end: Option<usize> = None;
                let mut anchor_text: Option<String> = None;
                let mut confidence: Option<LeafAnchorConfidence> = None;
                let mut extractor_version: Option<String> = None;
                let mut parent_body_sha256: Option<String> = None;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "schema_version" => {
                            if schema_version.is_some() {
                                return Err(de::Error::duplicate_field("schema_version"));
                            }
                            schema_version = Some(map.next_value()?);
                        }
                        "anchor_path" => {
                            if anchor_path.is_some() {
                                return Err(de::Error::duplicate_field("anchor_path"));
                            }
                            anchor_path = Some(map.next_value()?);
                        }
                        "parent_id" => {
                            if parent_id.is_some() {
                                return Err(de::Error::duplicate_field("parent_id"));
                            }
                            parent_id = Some(map.next_value()?);
                        }
                        "sub_path" => {
                            if sub_path.is_some() {
                                return Err(de::Error::duplicate_field("sub_path"));
                            }
                            sub_path = Some(map.next_value()?);
                        }
                        "char_start" => {
                            if char_start.is_some() {
                                return Err(de::Error::duplicate_field("char_start"));
                            }
                            char_start = Some(map.next_value()?);
                        }
                        "char_end" => {
                            if char_end.is_some() {
                                return Err(de::Error::duplicate_field("char_end"));
                            }
                            char_end = Some(map.next_value()?);
                        }
                        "anchor_text" => {
                            if anchor_text.is_some() {
                                return Err(de::Error::duplicate_field("anchor_text"));
                            }
                            anchor_text = Some(map.next_value()?);
                        }
                        "confidence" => {
                            if confidence.is_some() {
                                return Err(de::Error::duplicate_field("confidence"));
                            }
                            confidence = Some(map.next_value()?);
                        }
                        "extractor_version" => {
                            if extractor_version.is_some() {
                                return Err(de::Error::duplicate_field("extractor_version"));
                            }
                            extractor_version = Some(map.next_value()?);
                        }
                        "parent_body_sha256" => {
                            if parent_body_sha256.is_some() {
                                return Err(de::Error::duplicate_field("parent_body_sha256"));
                            }
                            parent_body_sha256 = Some(map.next_value()?);
                        }
                        unknown => return Err(de::Error::unknown_field(unknown, FIELDS)),
                    }
                }

                Ok(LeafAnchor {
                    schema_version: schema_version
                        .ok_or_else(|| de::Error::missing_field("schema_version"))?,
                    anchor_path: anchor_path
                        .ok_or_else(|| de::Error::missing_field("anchor_path"))?,
                    parent_id: parent_id.ok_or_else(|| de::Error::missing_field("parent_id"))?,
                    sub_path: sub_path.ok_or_else(|| de::Error::missing_field("sub_path"))?,
                    char_start: char_start.ok_or_else(|| de::Error::missing_field("char_start"))?,
                    char_end: char_end.ok_or_else(|| de::Error::missing_field("char_end"))?,
                    anchor_text: anchor_text
                        .ok_or_else(|| de::Error::missing_field("anchor_text"))?,
                    confidence: confidence.ok_or_else(|| de::Error::missing_field("confidence"))?,
                    extractor_version: extractor_version
                        .ok_or_else(|| de::Error::missing_field("extractor_version"))?,
                    parent_body_sha256: parent_body_sha256
                        .ok_or_else(|| de::Error::missing_field("parent_body_sha256"))?,
                })
            }
        }

        deserializer.deserialize_map(LeafAnchorVisitor)
    }
}

impl LeafAnchor {
    /// Constructs a canonical verified [`LeafAnchor`] from a parent body and Unicode code-point span.
    ///
    /// Computes the parent body index and SHA-256 digest once per call.
    ///
    /// # Errors
    /// Refuses invalid identifiers, malformed `sub_path`, out-of-range offsets, or spans whose
    /// trimmed head lacks the parenthesized terminal label token.
    pub fn build(
        parent_id: impl Into<String>,
        sub_path: impl Into<String>,
        parent_body: &str,
        char_start: usize,
        char_end: usize,
        confidence: LeafAnchorConfidence,
        extractor_version: impl Into<String>,
    ) -> Result<Self> {
        let parent_id = parent_id.into();
        let sub_path = sub_path.into();
        let extractor_version = extractor_version.into();
        let index = CharOffsetIndex::new(parent_body);
        let slice = index.slice(char_start, char_end).ok_or_else(|| {
            Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "invalid Unicode char span [{char_start}..{char_end}) for parent `{parent_id}`"
                ),
            )
        })?;
        let digest = parent_body_sha256(parent_body);
        let anchor = Self {
            schema_version: LEAF_ANCHOR_SCHEMA_VERSION.to_string(),
            anchor_path: canonical_anchor_path(&parent_id, &sub_path),
            parent_id,
            sub_path,
            char_start,
            char_end,
            anchor_text: slice.to_string(),
            confidence,
            extractor_version,
            parent_body_sha256: digest.clone(),
        };
        verify_anchor_with_index(&anchor, &index, &digest)?;
        Ok(anchor)
    }

    /// Parses and structurally validates one [`LeafAnchor`] from strict JSON object text.
    ///
    /// Call [`verify_leaf_anchor`] against the exact parent body before trusting offsets or freshness.
    ///
    /// # Errors
    /// Refuses non-object JSON, duplicate JSON keys, deep nesting, unknown fields, or schema violations.
    pub fn from_json_str(raw: &str) -> Result<Self> {
        let anchor: Self = parse_json_str(raw)?;
        anchor.validate_structure()?;
        Ok(anchor)
    }

    /// Parses and structurally validates one [`LeafAnchor`] from strict JSON object UTF-8 bytes.
    ///
    /// # Errors
    /// Refuses invalid UTF-8, non-object JSON, duplicate keys, deep nesting, unknown fields, or schema violations.
    pub fn from_json_slice(raw: &[u8]) -> Result<Self> {
        let anchor: Self = parse_json_slice(raw)?;
        anchor.validate_structure()?;
        Ok(anchor)
    }

    /// Validates intrinsic schema invariants that do not require loading `parent_body`.
    ///
    /// # Errors
    /// Refuses wrong schema version, malformed IDs, non-canonical `anchor_path`, bad `sub_path`,
    /// empty/reversed bounds, malformed `parent_body_sha256`, or missing parenthesized terminal label.
    pub fn validate_structure(&self) -> Result<()> {
        if self.schema_version != LEAF_ANCHOR_SCHEMA_VERSION {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "expected schema_version `{LEAF_ANCHOR_SCHEMA_VERSION}`, got `{}`",
                    self.schema_version
                ),
            ));
        }
        validate_parent_id(&self.parent_id)?;
        let segments = parse_sub_path_segments(&self.sub_path)?;
        let expected_path = canonical_anchor_path(&self.parent_id, &self.sub_path);
        if self.anchor_path != expected_path {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "anchor_path `{}` does not match canonical `{expected_path}`",
                    self.anchor_path
                ),
            ));
        }
        if self.char_start >= self.char_end {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "anchor `{}` requires char_start < char_end, got {}..{}",
                    self.anchor_path, self.char_start, self.char_end
                ),
            ));
        }
        if self.anchor_text.is_empty() {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "anchor `{}` must have non-empty anchor_text",
                    self.anchor_path
                ),
            ));
        }
        let expected_chars = self.char_end - self.char_start;
        let actual_chars = self.anchor_text.chars().count();
        if actual_chars != expected_chars {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "anchor `{}` anchor_text length ({actual_chars} chars) differs from span ({expected_chars} chars)",
                    self.anchor_path
                ),
            ));
        }
        validate_label_at_head(&self.anchor_path, &segments, &self.anchor_text)?;
        if self.extractor_version.chars().all(is_wire_whitespace) {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "anchor `{}` requires a non-empty extractor_version",
                    self.anchor_path
                ),
            ));
        }
        if !valid_sha256_hex(&self.parent_body_sha256) {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "anchor `{}` parent_body_sha256 must be a 64-char lowercase hex SHA-256",
                    self.anchor_path
                ),
            ));
        }
        Ok(())
    }
}

/// Computes the canonical 64-char lowercase hex SHA-256 digest of a UTF-8 parent body.
pub fn parent_body_sha256(parent_body: &str) -> String {
    sha256_hex(parent_body.as_bytes())
}

/// Formats the canonical logical anchor path `"{parent_id}/{sub_path}"`.
pub fn canonical_anchor_path(parent_id: &str, sub_path: &str) -> String {
    format!("{parent_id}/{sub_path}")
}

/// Matches Python `str.isspace()` / `re` `\s` across all Unicode scalar values
/// (Unicode `White_Space` plus ASCII information separators U+001C..=U+001F).
fn is_wire_whitespace(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, '\u{001c}'..='\u{001f}')
}

fn validate_parent_id(parent_id: &str) -> Result<()> {
    if parent_id.is_empty() || parent_id.ends_with('/') {
        return Err(Error::refusal(
            "invalid_leaf_anchor",
            format!("invalid parent_id `{parent_id}`: must be non-empty and must not end with `/`"),
        ));
    }
    Ok(())
}

fn valid_label_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment
            .chars()
            .all(|ch| !is_wire_whitespace(ch) && !matches!(ch, '(' | ')' | '/'))
}

/// Parses a canonical wire `sub_path` matching `(?:\([^()\s/]+\))+` into bare label segments.
///
/// Exact cross-lane parity with `spicy-docs/src/spicy_docs/extraction/leaf_anchors.py`:
/// accepts chained parenthesized tokens including Unicode labels (e.g., `"(d)(6)(iii)"`,
/// `"(α)(1)"`), and refuses slash-separated or unparenthesized paths on the wire.
///
/// # Errors
/// Refuses empty, slash-separated, unparenthesized, unclosed, nested, or whitespace-containing paths.
pub fn parse_sub_path_segments(sub_path: &str) -> Result<Vec<String>> {
    if sub_path.is_empty() || !sub_path.starts_with('(') {
        return Err(Error::refusal(
            "invalid_leaf_anchor",
            format!(
                "invalid sub_path `{sub_path}`: wire sub_path must be chained parenthesized tokens like `(d)(6)(iii)`"
            ),
        ));
    }
    let mut segments = Vec::new();
    let mut rest = sub_path;
    while !rest.is_empty() {
        let Some(after_open) = rest.strip_prefix('(') else {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!("malformed parenthesized sub_path `{sub_path}`"),
            ));
        };
        let Some(close_idx) = after_open.find(')') else {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!("unclosed parenthesis in sub_path `{sub_path}`"),
            ));
        };
        let inner = &after_open[..close_idx];
        if !valid_label_segment(inner) {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!("invalid subdivision label `({inner})` in sub_path `{sub_path}`"),
            ));
        }
        segments.push(inner.to_string());
        rest = &after_open[close_idx + 1..];
    }
    if segments.is_empty() {
        return Err(Error::refusal(
            "invalid_leaf_anchor",
            format!("sub_path `{sub_path}` produced no segments"),
        ));
    }
    Ok(segments)
}

/// Returns the terminal parenthesized label token for `sub_path` (e.g., `"(iii)"` for `"(d)(6)(iii)"`).
///
/// # Errors
/// Refuses malformed sub-paths.
pub fn terminal_label_token(sub_path: &str) -> Result<String> {
    let segments = parse_sub_path_segments(sub_path)?;
    let last = segments
        .last()
        .expect("validated sub_path has at least one segment");
    Ok(format!("({last})"))
}

fn validate_label_at_head(anchor_path: &str, segments: &[String], anchor_text: &str) -> Result<()> {
    let terminal = segments
        .last()
        .expect("validated sub_path has at least one segment");
    let head = anchor_text.trim_start();
    let paren_token = format!("({terminal})");
    if !head.starts_with(&paren_token) {
        return Err(Error::refusal(
            "invalid_leaf_anchor",
            format!(
                "anchor `{anchor_path}` text head does not start with terminal label `{paren_token}`"
            ),
        ));
    }
    Ok(())
}

/// Precomputed O(1) Unicode code-point index over one parent body string.
struct CharOffsetIndex<'a> {
    body: &'a str,
    /// `None` when `body.is_ascii()` (code-point index == UTF-8 byte index).
    byte_offsets: Option<Vec<usize>>,
    char_len: usize,
}

impl<'a> CharOffsetIndex<'a> {
    fn new(body: &'a str) -> Self {
        if body.is_ascii() {
            Self {
                body,
                byte_offsets: None,
                char_len: body.len(),
            }
        } else {
            let mut offsets: Vec<usize> =
                body.char_indices().map(|(byte_idx, _)| byte_idx).collect();
            let char_len = offsets.len();
            offsets.push(body.len());
            Self {
                body,
                byte_offsets: Some(offsets),
                char_len,
            }
        }
    }

    fn slice(&self, char_start: usize, char_end: usize) -> Option<&'a str> {
        if char_start >= char_end || char_end > self.char_len {
            return None;
        }
        match &self.byte_offsets {
            None => Some(&self.body[char_start..char_end]),
            Some(offsets) => Some(&self.body[offsets[char_start]..offsets[char_end]]),
        }
    }
}

/// Slices `body` by Unicode code-point offsets `[char_start..char_end)` without using UTF-8 byte offsets.
///
/// Returns `None` when `char_start >= char_end` or `char_end > body.chars().count()`.
pub fn slice_by_char_offsets(body: &str, char_start: usize, char_end: usize) -> Option<&str> {
    if char_start >= char_end {
        return None;
    }
    if body.is_ascii() {
        return (char_end <= body.len()).then(|| &body[char_start..char_end]);
    }
    let mut start_byte = None;
    let mut end_byte = None;
    let mut count = 0usize;
    for (byte_idx, _) in body.char_indices() {
        if count == char_start {
            start_byte = Some(byte_idx);
        }
        if count == char_end {
            end_byte = Some(byte_idx);
            break;
        }
        count += 1;
    }
    if end_byte.is_none() && count == char_end {
        end_byte = Some(body.len());
    }
    match (start_byte, end_byte) {
        (Some(s), Some(e)) => Some(&body[s..e]),
        _ => None,
    }
}

fn verify_anchor_with_index(
    anchor: &LeafAnchor,
    index: &CharOffsetIndex<'_>,
    expected_sha256: &str,
) -> Result<()> {
    anchor.validate_structure()?;
    if anchor.parent_body_sha256 != expected_sha256 {
        return Err(Error::refusal(
            "stale_leaf_anchor",
            format!(
                "anchor `{}` parent_body_sha256 `{}` mismatches current parent body `{expected_sha256}`",
                anchor.anchor_path, anchor.parent_body_sha256
            ),
        ));
    }
    let Some(actual_slice) = index.slice(anchor.char_start, anchor.char_end) else {
        return Err(Error::refusal(
            "invalid_leaf_anchor",
            format!(
                "anchor `{}` span [{}..{}) exceeds parent body length ({} Unicode chars)",
                anchor.anchor_path, anchor.char_start, anchor.char_end, index.char_len
            ),
        ));
    };
    if actual_slice != anchor.anchor_text {
        return Err(Error::refusal(
            "invalid_leaf_anchor",
            format!(
                "anchor `{}` anchor_text does not match parent_body[{}..{}]",
                anchor.anchor_path, anchor.char_start, anchor.char_end
            ),
        ));
    }
    Ok(())
}

/// Verifies every `leaf-anchor/1` invariant against the exact `parent_body` string.
///
/// Checks schema version, canonical `anchor_path`, `parent_body_sha256` staleness,
/// Unicode code-point bounds, exact slice equality, and parenthesized terminal label-at-head.
///
/// # Errors
/// Returns `"stale_leaf_anchor"` on parent SHA-256 mismatch or `"invalid_leaf_anchor"`
/// on any structural, bounds, slice, or label violation.
pub fn verify_leaf_anchor(anchor: &LeafAnchor, parent_body: &str) -> Result<()> {
    let index = CharOffsetIndex::new(parent_body);
    let expected_sha = parent_body_sha256(parent_body);
    verify_anchor_with_index(anchor, &index, &expected_sha)
}

fn check_collection_uniqueness(anchors: &[LeafAnchor]) -> Result<()> {
    let mut seen_paths = BTreeSet::new();
    let mut seen_normalized = BTreeSet::new();
    for anchor in anchors {
        anchor.validate_structure()?;
        if !seen_paths.insert(anchor.anchor_path.as_str()) {
            return Err(Error::refusal(
                "leaf_anchor_collision",
                format!("duplicate leaf anchor_path `{}`", anchor.anchor_path),
            ));
        }
        let segments = parse_sub_path_segments(&anchor.sub_path)?;
        if !seen_normalized.insert((anchor.parent_id.as_str(), segments)) {
            return Err(Error::refusal(
                "leaf_anchor_collision",
                format!(
                    "colliding subdivision path `{}` under parent `{}`",
                    anchor.sub_path, anchor.parent_id
                ),
            ));
        }
    }
    Ok(())
}

/// Verifies a full derived anchor collection against parent bodies with O(N + M) indexing.
///
/// Enforces zero collision on `(parent_id, sub_path)` / `anchor_path` and fails closed if any
/// parent body is missing, stale, or slice-mismatched.
///
/// # Errors
/// Returns `"leaf_anchor_collision"`, `"missing_leaf_anchor"`, `"stale_leaf_anchor"`, or
/// `"invalid_leaf_anchor"`.
pub fn verify_leaf_anchor_collection(
    anchors: &[LeafAnchor],
    parent_bodies: &BTreeMap<String, String>,
) -> Result<()> {
    let _ = verify_collection_borrowed(anchors, parent_bodies)?;
    Ok(())
}

fn verify_collection_borrowed<'a>(
    anchors: &[LeafAnchor],
    parent_bodies: &'a BTreeMap<String, String>,
) -> Result<BTreeMap<&'a str, String>> {
    check_collection_uniqueness(anchors)?;
    let mut cached_parents: BTreeMap<&'a str, (CharOffsetIndex<'a>, String)> = BTreeMap::new();
    for anchor in anchors {
        let entry = match cached_parents.get(anchor.parent_id.as_str()) {
            Some(cached) => cached,
            None => {
                let (key, body) =
                    parent_bodies
                        .get_key_value(&anchor.parent_id)
                        .ok_or_else(|| {
                            Error::refusal(
                                "missing_leaf_anchor",
                                format!(
                                    "parent body `{}` not supplied while verifying anchor `{}`",
                                    anchor.parent_id, anchor.anchor_path
                                ),
                            )
                        })?;
                let computed = (CharOffsetIndex::new(body), parent_body_sha256(body));
                cached_parents.insert(key.as_str(), computed);
                cached_parents.get(key.as_str()).expect("just inserted")
            }
        };
        verify_anchor_with_index(anchor, &entry.0, &entry.1)?;
    }
    Ok(cached_parents
        .into_iter()
        .map(|(parent_id, (_, sha))| (parent_id, sha))
        .collect())
}

/// Resolution status returned by [`LeafAnchorResolver`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolutionStatus {
    /// Exact `(parent_id, sub_path)` matched and verified fresh against `parent_body_sha256`.
    Exact,
    /// No exact anchor existed; fresh stored descendants cover the requested subdivision.
    DescendantFallback,
    /// No exact or descendant anchor existed; the deepest fresh ancestor prefix matched.
    AncestorFallback,
    /// One or more matching anchors failed `parent_body_sha256` freshness (spans withheld).
    Stale,
    /// No exact, descendant, or ancestor anchor exists for `(parent_id, requested_sub_path)`.
    NotFound,
}

/// Structured result from resolving `(parent_id, requested_sub_path)`.
///
/// When `status` is [`ResolutionStatus::Stale`] or [`ResolutionStatus::NotFound`],
/// `char_start`, `char_end`, `anchor_text`, and `anchor` are strictly `None` so callers
/// can never silently consume stale spans or stale text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafAnchorResolution {
    /// Explicit resolution outcome.
    pub status: ResolutionStatus,
    /// Queried parent record identifier.
    pub parent_id: String,
    /// Queried subdivision path.
    pub requested_sub_path: String,
    /// Matched `anchor_path` on `Exact` or `AncestorFallback` (`None` on multi-descendant/stale/not_found).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_anchor_path: Option<String>,
    /// All fresh matched `anchor_path`s (1 for exact/ancestor, >=1 sorted for descendant fallback).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub matched_anchor_paths: Vec<String>,
    /// Resolved inclusive Unicode code-point start (`None` when stale or not found).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub char_start: Option<usize>,
    /// Resolved exclusive Unicode code-point end (`None` when stale or not found).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub char_end: Option<usize>,
    /// Resolved fresh text slice (`None` when stale or not found).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_text: Option<String>,
    /// Full matched [`LeafAnchor`] for fresh `Exact` or `AncestorFallback` matches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<LeafAnchor>,
    /// Expected current parent body SHA-256 checked during resolution.
    pub expected_parent_body_sha256: String,
    /// Diagnostic list of stale anchor paths detected when `status == ResolutionStatus::Stale`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale_anchor_paths: Vec<String>,
}

#[derive(Clone, Debug)]
struct IndexedAnchor {
    segments: Vec<String>,
    anchor: LeafAnchor,
}

/// Collision-free `exact | descendant | ancestor` leaf-anchor resolver with fail-closed staleness checks.
///
/// Resolvers built via [`LeafAnchorResolver::from_anchors`] validate wire structure and uniqueness
/// only and therefore require the live parent body ([`LeafAnchorResolver::resolve_against_body`]).
/// Fast digest-only lookup ([`LeafAnchorResolver::resolve_with_sha256`]) is permitted exclusively
/// on resolvers verified against exact parent bodies via [`LeafAnchorResolver::from_verified`].
#[derive(Clone, Debug, Default)]
pub struct LeafAnchorResolver {
    by_parent: BTreeMap<String, Vec<IndexedAnchor>>,
    /// Present only when constructed via [`Self::from_verified`]: maps `parent_id -> (sha256, body)`.
    verified_bodies: Option<BTreeMap<String, (String, String)>>,
}

impl LeafAnchorResolver {
    /// Builds an unverified resolver after enforcing structural validation and zero-collision.
    ///
    /// Callers must pass the live parent body to [`Self::resolve_against_body`]; digest-only
    /// calls via [`Self::resolve_with_sha256`] fail closed on an unverified resolver.
    ///
    /// # Errors
    /// Returns `"leaf_anchor_collision"` or `"invalid_leaf_anchor"`.
    pub fn from_anchors(anchors: Vec<LeafAnchor>) -> Result<Self> {
        check_collection_uniqueness(&anchors)?;
        Ok(Self {
            by_parent: index_anchors(anchors)?,
            verified_bodies: None,
        })
    }

    /// Builds a body-verified resolver after checking every anchor against its exact parent body.
    ///
    /// Enables fast digest-only resolution via [`Self::resolve_with_sha256`] in addition to
    /// [`Self::resolve_against_body`].
    ///
    /// # Errors
    /// Returns `"leaf_anchor_collision"`, `"missing_leaf_anchor"`, `"stale_leaf_anchor"`, or
    /// `"invalid_leaf_anchor"`.
    pub fn from_verified(
        anchors: Vec<LeafAnchor>,
        parent_bodies: &BTreeMap<String, String>,
    ) -> Result<Self> {
        let verified_shas = verify_collection_borrowed(&anchors, parent_bodies)?;
        let verified_bodies = verified_shas
            .into_iter()
            .map(|(parent_id, sha)| {
                let body = parent_bodies
                    .get(parent_id)
                    .expect("verified parent exists in map")
                    .clone();
                (parent_id.to_string(), (sha, body))
            })
            .collect();
        Ok(Self {
            by_parent: index_anchors(anchors)?,
            verified_bodies: Some(verified_bodies),
        })
    }

    /// Returns `true` if every stored anchor has been verified against its exact parent body.
    pub fn is_body_verified(&self) -> bool {
        self.verified_bodies.is_some()
    }

    /// Resolves `(parent_id, requested_sub_path)` against the live `current_parent_body`.
    ///
    /// Hashes `current_parent_body` once. Precedence:
    /// `exact` -> `descendant_fallback` -> `ancestor_fallback` -> `not_found`.
    /// Any matching anchor whose `parent_body_sha256` differs from `current_parent_body` yields
    /// [`ResolutionStatus::Stale`] with `None` spans and `None` text. Matched fresh anchors are
    /// verified against `current_parent_body` for exact slice integrity before returning.
    ///
    /// # Errors
    /// Refuses invalid `parent_id`, malformed `requested_sub_path`, or corrupted fresh spans.
    pub fn resolve_against_body(
        &self,
        parent_id: &str,
        requested_sub_path: &str,
        current_parent_body: &str,
    ) -> Result<LeafAnchorResolution> {
        let current_sha = parent_body_sha256(current_parent_body);
        self.resolve_inner(
            parent_id,
            requested_sub_path,
            &current_sha,
            Some(current_parent_body),
            false,
        )
    }

    /// Resolves `(parent_id, requested_sub_path)` against a verified 64-hex parent SHA-256.
    ///
    /// Requires a resolver constructed via [`Self::from_verified`] so forged offsets or text can
    /// never be returned from unverified wire records. Precedence:
    /// `exact` -> `descendant_fallback` -> `ancestor_fallback` -> `not_found`.
    ///
    /// # Errors
    /// Returns `"invalid_leaf_anchor"` when called on an unverified resolver (built via
    /// [`Self::from_anchors`]), or on invalid `parent_id`, `requested_sub_path`, or SHA-256.
    pub fn resolve_with_sha256(
        &self,
        parent_id: &str,
        requested_sub_path: &str,
        current_parent_body_sha256: &str,
    ) -> Result<LeafAnchorResolution> {
        let Some(verified) = &self.verified_bodies else {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                "digest-only resolution requires a body-verified resolver built via LeafAnchorResolver::from_verified; pass current_parent_body to resolve_against_body instead",
            ));
        };
        if !valid_sha256_hex(current_parent_body_sha256) {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                "current_parent_body_sha256 must be a 64-char lowercase hex SHA-256",
            ));
        }
        let cached_body = verified.get(parent_id).map(|(_, body)| body.as_str());
        self.resolve_inner(
            parent_id,
            requested_sub_path,
            current_parent_body_sha256,
            cached_body,
            true,
        )
    }

    /// Resolves strictly against `current_parent_body`, returning errors on `Stale` or `NotFound`.
    ///
    /// # Errors
    /// Returns `"stale_leaf_anchor"` on staleness, `"missing_leaf_anchor"` when absent, or
    /// `"invalid_leaf_anchor"` on invalid inputs or corrupted slices.
    pub fn resolve_strict_against_body(
        &self,
        parent_id: &str,
        requested_sub_path: &str,
        current_parent_body: &str,
    ) -> Result<LeafAnchorResolution> {
        let res = self.resolve_against_body(parent_id, requested_sub_path, current_parent_body)?;
        match res.status {
            ResolutionStatus::Exact
            | ResolutionStatus::DescendantFallback
            | ResolutionStatus::AncestorFallback => Ok(res),
            ResolutionStatus::Stale => Err(Error::refusal(
                "stale_leaf_anchor",
                format!(
                    "leaf anchor resolution for `{parent_id}/{requested_sub_path}` is stale (mismatched anchors: {})",
                    res.stale_anchor_paths.join(", ")
                ),
            )),
            ResolutionStatus::NotFound => Err(Error::refusal(
                "missing_leaf_anchor",
                format!("no leaf anchor found for `{parent_id}/{requested_sub_path}`"),
            )),
        }
    }

    fn resolve_inner(
        &self,
        parent_id: &str,
        requested_sub_path: &str,
        current_sha: &str,
        body_for_slice: Option<&str>,
        already_verified: bool,
    ) -> Result<LeafAnchorResolution> {
        validate_parent_id(parent_id)?;
        let requested_segments = parse_sub_path_segments(requested_sub_path)?;

        let Some(candidates) = self.by_parent.get(parent_id) else {
            return Ok(not_found_resolution(
                parent_id,
                requested_sub_path,
                current_sha,
            ));
        };

        // 1. Exact match.
        if let Some(exact) = candidates
            .iter()
            .find(|item| item.segments == requested_segments)
        {
            if exact.anchor.parent_body_sha256 != current_sha {
                return Ok(stale_resolution(
                    parent_id,
                    requested_sub_path,
                    current_sha,
                    vec![exact.anchor.anchor_path.clone()],
                ));
            }
            if !already_verified && let Some(body) = body_for_slice {
                let index = CharOffsetIndex::new(body);
                verify_anchor_with_index(&exact.anchor, &index, current_sha)?;
            }
            return Ok(LeafAnchorResolution {
                status: ResolutionStatus::Exact,
                parent_id: parent_id.to_string(),
                requested_sub_path: requested_sub_path.to_string(),
                matched_anchor_path: Some(exact.anchor.anchor_path.clone()),
                matched_anchor_paths: vec![exact.anchor.anchor_path.clone()],
                char_start: Some(exact.anchor.char_start),
                char_end: Some(exact.anchor.char_end),
                anchor_text: Some(exact.anchor.anchor_text.clone()),
                anchor: Some(exact.anchor.clone()),
                expected_parent_body_sha256: current_sha.to_string(),
                stale_anchor_paths: Vec::new(),
            });
        }

        // 2. Descendant fallback (all matching descendants must be fresh).
        let descendants: Vec<&IndexedAnchor> = candidates
            .iter()
            .filter(|item| {
                item.segments.len() > requested_segments.len()
                    && item.segments.starts_with(&requested_segments)
            })
            .collect();
        if !descendants.is_empty() {
            let stale_paths: Vec<String> = descendants
                .iter()
                .filter(|item| item.anchor.parent_body_sha256 != current_sha)
                .map(|item| item.anchor.anchor_path.clone())
                .collect();
            if !stale_paths.is_empty() {
                return Ok(stale_resolution(
                    parent_id,
                    requested_sub_path,
                    current_sha,
                    stale_paths,
                ));
            }

            let mut min_start = usize::MAX;
            let mut max_end = 0usize;
            let mut matched_paths = Vec::with_capacity(descendants.len());
            let body = body_for_slice.ok_or_else(|| {
                Error::refusal(
                    "invalid_leaf_anchor",
                    format!(
                        "missing verified parent body for `{parent_id}` during descendant lookup"
                    ),
                )
            })?;
            let index = CharOffsetIndex::new(body);
            for item in &descendants {
                if !already_verified {
                    verify_anchor_with_index(&item.anchor, &index, current_sha)?;
                }
                min_start = min_start.min(item.anchor.char_start);
                max_end = max_end.max(item.anchor.char_end);
                matched_paths.push(item.anchor.anchor_path.clone());
            }
            let covering_text = index.slice(min_start, max_end).ok_or_else(|| {
                Error::refusal(
                    "invalid_leaf_anchor",
                    format!(
                        "descendant covering span [{min_start}..{max_end}) exceeds parent `{parent_id}`"
                    ),
                )
            })?;
            return Ok(LeafAnchorResolution {
                status: ResolutionStatus::DescendantFallback,
                parent_id: parent_id.to_string(),
                requested_sub_path: requested_sub_path.to_string(),
                matched_anchor_path: (matched_paths.len() == 1).then(|| matched_paths[0].clone()),
                matched_anchor_paths: matched_paths,
                char_start: Some(min_start),
                char_end: Some(max_end),
                anchor_text: Some(covering_text.to_string()),
                anchor: None,
                expected_parent_body_sha256: current_sha.to_string(),
                stale_anchor_paths: Vec::new(),
            });
        }

        // 3. Ancestor fallback (deepest stored prefix; never skip a stale nearest ancestor).
        let deepest_ancestor = candidates
            .iter()
            .filter(|item| {
                item.segments.len() < requested_segments.len()
                    && requested_segments.starts_with(&item.segments)
            })
            .max_by_key(|item| item.segments.len());

        if let Some(ancestor) = deepest_ancestor {
            if ancestor.anchor.parent_body_sha256 != current_sha {
                return Ok(stale_resolution(
                    parent_id,
                    requested_sub_path,
                    current_sha,
                    vec![ancestor.anchor.anchor_path.clone()],
                ));
            }
            if !already_verified && let Some(body) = body_for_slice {
                let index = CharOffsetIndex::new(body);
                verify_anchor_with_index(&ancestor.anchor, &index, current_sha)?;
            }
            return Ok(LeafAnchorResolution {
                status: ResolutionStatus::AncestorFallback,
                parent_id: parent_id.to_string(),
                requested_sub_path: requested_sub_path.to_string(),
                matched_anchor_path: Some(ancestor.anchor.anchor_path.clone()),
                matched_anchor_paths: vec![ancestor.anchor.anchor_path.clone()],
                char_start: Some(ancestor.anchor.char_start),
                char_end: Some(ancestor.anchor.char_end),
                anchor_text: Some(ancestor.anchor.anchor_text.clone()),
                anchor: Some(ancestor.anchor.clone()),
                expected_parent_body_sha256: current_sha.to_string(),
                stale_anchor_paths: Vec::new(),
            });
        }

        Ok(not_found_resolution(
            parent_id,
            requested_sub_path,
            current_sha,
        ))
    }
}

fn index_anchors(anchors: Vec<LeafAnchor>) -> Result<BTreeMap<String, Vec<IndexedAnchor>>> {
    let mut by_parent: BTreeMap<String, Vec<IndexedAnchor>> = BTreeMap::new();
    for anchor in anchors {
        let segments = parse_sub_path_segments(&anchor.sub_path)?;
        by_parent
            .entry(anchor.parent_id.clone())
            .or_default()
            .push(IndexedAnchor { segments, anchor });
    }
    for list in by_parent.values_mut() {
        list.sort_by(|a, b| a.anchor.anchor_path.cmp(&b.anchor.anchor_path));
    }
    Ok(by_parent)
}

fn stale_resolution(
    parent_id: &str,
    requested_sub_path: &str,
    current_sha: &str,
    stale_anchor_paths: Vec<String>,
) -> LeafAnchorResolution {
    LeafAnchorResolution {
        status: ResolutionStatus::Stale,
        parent_id: parent_id.to_string(),
        requested_sub_path: requested_sub_path.to_string(),
        matched_anchor_path: None,
        matched_anchor_paths: Vec::new(),
        char_start: None,
        char_end: None,
        anchor_text: None,
        anchor: None,
        expected_parent_body_sha256: current_sha.to_string(),
        stale_anchor_paths,
    }
}

fn not_found_resolution(
    parent_id: &str,
    requested_sub_path: &str,
    current_sha: &str,
) -> LeafAnchorResolution {
    LeafAnchorResolution {
        status: ResolutionStatus::NotFound,
        parent_id: parent_id.to_string(),
        requested_sub_path: requested_sub_path.to_string(),
        matched_anchor_path: None,
        matched_anchor_paths: Vec::new(),
        char_start: None,
        char_end: None,
        anchor_text: None,
        anchor: None,
        expected_parent_body_sha256: current_sha.to_string(),
        stale_anchor_paths: Vec::new(),
    }
}

/// Parses strict JSONL leaf-anchor records split strictly on `\n` (preserving `U+2028`/`U+2029`).
///
/// Enforces strict JSON admission (object mapping only, duplicate keys, nesting depth, unknown
/// fields), structural validation, and zero logical-key collision across the entire stream.
///
/// # Errors
/// Refuses invalid JSON, non-object records, duplicate keys, schema errors, or key collisions.
pub fn parse_anchors_jsonl(raw: &str) -> Result<Vec<LeafAnchor>> {
    let mut anchors = Vec::new();
    let segments: Vec<&str> = raw.split('\n').collect();
    let last_idx = segments.len().saturating_sub(1);
    for (idx, segment) in segments.into_iter().enumerate() {
        let line = if idx < last_idx {
            segment.strip_suffix('\r').unwrap_or(segment)
        } else {
            if segment.ends_with('\r') {
                return Err(Error::refusal(
                    "invalid_leaf_anchor",
                    format!(
                        "leaf anchor JSONL line {} ends with a bare carriage return",
                        idx + 1
                    ),
                ));
            }
            segment
        };
        if line.contains('\r') {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "leaf anchor JSONL line {} contains an unescaped bare carriage return",
                    idx + 1
                ),
            ));
        }
        if line.trim().is_empty() {
            continue;
        }
        let anchor = LeafAnchor::from_json_str(line)
            .map_err(|err| err.context(format!("leaf anchor JSONL line {}", idx + 1)))?;
        anchors.push(anchor);
    }
    check_collection_uniqueness(&anchors)?;
    Ok(anchors)
}

/// Serializes leaf anchors into deterministic JSONL sorted by `anchor_path`.
///
/// # Errors
/// Refuses invalid anchors or logical-key collisions before emitting bytes.
pub fn serialize_anchors_jsonl(anchors: &[LeafAnchor]) -> Result<String> {
    check_collection_uniqueness(anchors)?;
    let mut ordered: Vec<&LeafAnchor> = anchors.iter().collect();
    ordered.sort_by(|a, b| a.anchor_path.cmp(&b.anchor_path));
    let mut out = String::new();
    for anchor in ordered {
        let line = serde_json::to_string(anchor)
            .map_err(|err| Error::refusal("invalid_leaf_anchor", err.to_string()))?;
        out.push_str(&line);
        out.push('\n');
    }
    Ok(out)
}

/// Returns the Iceberg-compatible Arrow [`Schema`] for the derived `leaf-anchor/1` table.
///
/// Character offsets use non-nullable `Int64` (Iceberg `long`) for direct native table storage.
pub fn leaf_anchor_arrow_schema() -> Schema {
    Schema::new(vec![
        Field::new("schema_version", DataType::Utf8, false),
        Field::new("anchor_path", DataType::Utf8, false),
        Field::new("parent_id", DataType::Utf8, false),
        Field::new("sub_path", DataType::Utf8, false),
        Field::new("char_start", DataType::Int64, false),
        Field::new("char_end", DataType::Int64, false),
        Field::new("anchor_text", DataType::Utf8, false),
        Field::new("confidence", DataType::Utf8, false),
        Field::new("extractor_version", DataType::Utf8, false),
        Field::new("parent_body_sha256", DataType::Utf8, false),
    ])
}

fn check_string_column_budget<'a>(
    column_name: &str,
    values: impl Iterator<Item = &'a str>,
    limit: usize,
) -> Result<()> {
    let mut total = 0usize;
    for value in values {
        total = total.checked_add(value.len()).ok_or_else(|| {
            Error::refusal(
                "invalid_leaf_anchor",
                format!("leaf anchor Arrow column `{column_name}` byte length overflow"),
            )
        })?;
        if total > limit {
            return Err(Error::refusal(
                "invalid_leaf_anchor",
                format!(
                    "leaf anchor Arrow column `{column_name}` cumulative UTF-8 bytes ({total}) exceeds limit {limit}"
                ),
            ));
        }
    }
    Ok(())
}

/// Encodes validated collision-free leaf anchors into an Iceberg-compatible Arrow [`RecordBatch`].
///
/// Bounds cumulative UTF-8 bytes per `Utf8` column at [`MAX_ARROW_STRING_COLUMN_BYTES`] (`i32::MAX`)
/// before allocating Arrow buffers so oversized batches return an error instead of panicking.
///
/// # Errors
/// Refuses invalid anchors, logical-key collisions, offsets exceeding `i64::MAX`, or any
/// string column exceeding [`MAX_ARROW_STRING_COLUMN_BYTES`].
pub fn anchors_to_record_batch(anchors: &[LeafAnchor]) -> Result<RecordBatch> {
    anchors_to_record_batch_with_string_limit(anchors, MAX_ARROW_STRING_COLUMN_BYTES)
}

/// Encodes validated leaf anchors into an Arrow [`RecordBatch`] enforcing an explicit per-column
/// UTF-8 byte ceiling (capped at [`MAX_ARROW_STRING_COLUMN_BYTES`]).
///
/// # Errors
/// Refuses invalid anchors, logical-key collisions, offsets exceeding `i64::MAX`, or any
/// string column exceeding `max_string_column_bytes.min(MAX_ARROW_STRING_COLUMN_BYTES)`.
pub fn anchors_to_record_batch_with_string_limit(
    anchors: &[LeafAnchor],
    max_string_column_bytes: usize,
) -> Result<RecordBatch> {
    check_collection_uniqueness(anchors)?;
    let limit = max_string_column_bytes.min(MAX_ARROW_STRING_COLUMN_BYTES);
    check_string_column_budget(
        "schema_version",
        anchors.iter().map(|a| a.schema_version.as_str()),
        limit,
    )?;
    check_string_column_budget(
        "anchor_path",
        anchors.iter().map(|a| a.anchor_path.as_str()),
        limit,
    )?;
    check_string_column_budget(
        "parent_id",
        anchors.iter().map(|a| a.parent_id.as_str()),
        limit,
    )?;
    check_string_column_budget(
        "sub_path",
        anchors.iter().map(|a| a.sub_path.as_str()),
        limit,
    )?;
    check_string_column_budget(
        "anchor_text",
        anchors.iter().map(|a| a.anchor_text.as_str()),
        limit,
    )?;
    check_string_column_budget(
        "confidence",
        anchors.iter().map(|a| a.confidence.as_str()),
        limit,
    )?;
    check_string_column_budget(
        "extractor_version",
        anchors.iter().map(|a| a.extractor_version.as_str()),
        limit,
    )?;
    check_string_column_budget(
        "parent_body_sha256",
        anchors.iter().map(|a| a.parent_body_sha256.as_str()),
        limit,
    )?;

    let mut char_starts = Vec::with_capacity(anchors.len());
    let mut char_ends = Vec::with_capacity(anchors.len());
    for anchor in anchors {
        char_starts.push(i64::try_from(anchor.char_start).map_err(|_| {
            Error::refusal(
                "invalid_leaf_anchor",
                "char_start exceeds signed 64-bit limit",
            )
        })?);
        char_ends.push(i64::try_from(anchor.char_end).map_err(|_| {
            Error::refusal(
                "invalid_leaf_anchor",
                "char_end exceeds signed 64-bit limit",
            )
        })?);
    }

    let schema = Arc::new(leaf_anchor_arrow_schema());
    let columns: Vec<Arc<dyn Array>> = vec![
        Arc::new(StringArray::from_iter_values(
            anchors.iter().map(|a| a.schema_version.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            anchors.iter().map(|a| a.anchor_path.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            anchors.iter().map(|a| a.parent_id.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            anchors.iter().map(|a| a.sub_path.as_str()),
        )),
        Arc::new(Int64Array::from(char_starts)),
        Arc::new(Int64Array::from(char_ends)),
        Arc::new(StringArray::from_iter_values(
            anchors.iter().map(|a| a.anchor_text.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            anchors.iter().map(|a| a.confidence.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            anchors.iter().map(|a| a.extractor_version.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            anchors.iter().map(|a| a.parent_body_sha256.as_str()),
        )),
    ];
    RecordBatch::try_new(schema, columns)
        .map_err(|err| Error::refusal("invalid_leaf_anchor", err.to_string()))
}

fn require_string_col<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    let idx = batch.schema().index_of(name).map_err(|_| {
        Error::refusal(
            "invalid_leaf_anchor",
            format!("leaf anchor batch missing required column `{name}`"),
        )
    })?;
    let col = batch
        .column(idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            Error::refusal(
                "invalid_leaf_anchor",
                format!("leaf anchor column `{name}` must have Utf8 type"),
            )
        })?;
    if col.null_count() > 0 {
        return Err(Error::refusal(
            "invalid_leaf_anchor",
            format!("leaf anchor column `{name}` must not contain nulls"),
        ));
    }
    Ok(col)
}

fn require_i64_col<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    let idx = batch.schema().index_of(name).map_err(|_| {
        Error::refusal(
            "invalid_leaf_anchor",
            format!("leaf anchor batch missing required column `{name}`"),
        )
    })?;
    let col = batch
        .column(idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            Error::refusal(
                "invalid_leaf_anchor",
                format!("leaf anchor column `{name}` must have Int64 type"),
            )
        })?;
    if col.null_count() > 0 {
        return Err(Error::refusal(
            "invalid_leaf_anchor",
            format!("leaf anchor column `{name}` must not contain nulls"),
        ));
    }
    Ok(col)
}

/// Decodes and validates a derived `leaf-anchor/1` Arrow [`RecordBatch`].
///
/// # Errors
/// Refuses missing/extra columns, wrong types, nulls, negative offsets, schema violations,
/// or logical-key collisions.
pub fn record_batch_to_anchors(batch: &RecordBatch) -> Result<Vec<LeafAnchor>> {
    let expected_schema = leaf_anchor_arrow_schema();
    if batch.num_columns() != expected_schema.fields().len() {
        return Err(Error::refusal(
            "invalid_leaf_anchor",
            format!(
                "expected {} leaf anchor columns, got {}",
                expected_schema.fields().len(),
                batch.num_columns()
            ),
        ));
    }
    let schema_versions = require_string_col(batch, "schema_version")?;
    let anchor_paths = require_string_col(batch, "anchor_path")?;
    let parent_ids = require_string_col(batch, "parent_id")?;
    let sub_paths = require_string_col(batch, "sub_path")?;
    let char_starts = require_i64_col(batch, "char_start")?;
    let char_ends = require_i64_col(batch, "char_end")?;
    let anchor_texts = require_string_col(batch, "anchor_text")?;
    let confidences = require_string_col(batch, "confidence")?;
    let extractor_versions = require_string_col(batch, "extractor_version")?;
    let parent_shas = require_string_col(batch, "parent_body_sha256")?;

    let mut anchors = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let char_start = usize::try_from(char_starts.value(row)).map_err(|_| {
            Error::refusal(
                "invalid_leaf_anchor",
                format!("row {row} has negative char_start"),
            )
        })?;
        let char_end = usize::try_from(char_ends.value(row)).map_err(|_| {
            Error::refusal(
                "invalid_leaf_anchor",
                format!("row {row} has negative char_end"),
            )
        })?;
        let anchor = LeafAnchor {
            schema_version: schema_versions.value(row).to_string(),
            anchor_path: anchor_paths.value(row).to_string(),
            parent_id: parent_ids.value(row).to_string(),
            sub_path: sub_paths.value(row).to_string(),
            char_start,
            char_end,
            anchor_text: anchor_texts.value(row).to_string(),
            confidence: LeafAnchorConfidence::parse(confidences.value(row))?,
            extractor_version: extractor_versions.value(row).to_string(),
            parent_body_sha256: parent_shas.value(row).to_string(),
        };
        anchor.validate_structure()?;
        anchors.push(anchor);
    }
    check_collection_uniqueness(&anchors)?;
    Ok(anchors)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unicode_code_point_offsets_unicode_labels_and_label_at_head_are_enforced() {
        // Multi-byte UTF-8 characters (§ is 2 bytes, — is 3 bytes) precede the subdivision.
        let body = "§ 273.9 — Deductions.\n(d) Income deductions.\n(6) Excess shelter.\n(iii) Utility allowance — standard.";
        let target = "(iii) Utility allowance — standard.";
        let byte_start = body.find(target).unwrap();
        let char_start = body[..byte_start].chars().count();
        let char_end = char_start + target.chars().count();
        assert_ne!(byte_start, char_start, "test requires multibyte prefix");

        let anchor = LeafAnchor::build(
            "cfr:7:273.9",
            "(d)(6)(iii)",
            body,
            char_start,
            char_end,
            LeafAnchorConfidence::LabelInferred,
            "spicy-docs-leaf-anchor/1",
        )
        .unwrap();
        assert_eq!(anchor.anchor_path, "cfr:7:273.9/(d)(6)(iii)");
        assert_eq!(anchor.anchor_text, target);
        verify_leaf_anchor(&anchor, body).unwrap();

        // Unicode label tokens matching spicy-docs `(?:\([^()\s/]+\))+` grammar are accepted.
        let unicode_body = "(α) Greek subdivision text.";
        let unicode_anchor = LeafAnchor::build(
            "manual:1",
            "(α)",
            unicode_body,
            0,
            unicode_body.chars().count(),
            LeafAnchorConfidence::LabelInferred,
            "spicy-docs-leaf-anchor/1",
        )
        .unwrap();
        verify_leaf_anchor(&unicode_anchor, unicode_body).unwrap();

        // Using raw UTF-8 byte offsets instead of Unicode code-point offsets fails verification.
        let mut wrong_offsets = anchor.clone();
        wrong_offsets.char_start = byte_start;
        wrong_offsets.char_end = byte_start + target.chars().count();
        assert_eq!(
            verify_leaf_anchor(&wrong_offsets, body).unwrap_err().code(),
            "invalid_leaf_anchor"
        );

        // Label-at-head rejects `(1)` against `(10)` and rejects non-parenthesized bare labels.
        let body_ten = "(10) Ten items.";
        assert_eq!(
            LeafAnchor::build(
                "cfr:7:273.9",
                "(d)(1)",
                body_ten,
                0,
                body_ten.chars().count(),
                LeafAnchorConfidence::LabelInferred,
                "v1",
            )
            .unwrap_err()
            .code(),
            "invalid_leaf_anchor"
        );
        let bare_body = "iii. Bare label without parens.";
        assert_eq!(
            LeafAnchor::build(
                "cfr:7:273.9",
                "(d)(6)(iii)",
                bare_body,
                0,
                bare_body.chars().count(),
                LeafAnchorConfidence::LabelInferred,
                "v1",
            )
            .unwrap_err()
            .code(),
            "invalid_leaf_anchor"
        );
    }

    #[test]
    fn wire_grammar_rejects_slash_paths_trailing_parent_slash_and_json_arrays() {
        let body = "(iii) Utility allowance.";
        let sha = parent_body_sha256(body);

        // Slash-separated wire sub_path is rejected to match spicy-docs wire grammar.
        assert_eq!(
            LeafAnchor::build(
                "cfr:7:273.9",
                "d/6/iii",
                body,
                0,
                body.chars().count(),
                LeafAnchorConfidence::MachineAsserted,
                "v1",
            )
            .unwrap_err()
            .code(),
            "invalid_leaf_anchor"
        );

        // Trailing slash in parent_id is rejected.
        assert_eq!(
            LeafAnchor::build(
                "cfr:7:273.9/",
                "(iii)",
                body,
                0,
                body.chars().count(),
                LeafAnchorConfidence::LabelInferred,
                "v1",
            )
            .unwrap_err()
            .code(),
            "invalid_leaf_anchor"
        );

        // Exact Python producer parity: interior spaces in parent_id and surrounding
        // whitespace in non-blank extractor_version are accepted; blank extractor_version
        // and Python `\s` separators (including U+001C..=U+001F) inside labels are refused.
        let spaced = LeafAnchor::build(
            "manual 10",
            "(iii)",
            body,
            0,
            body.chars().count(),
            LeafAnchorConfidence::LabelInferred,
            " spicy-docs-leaf-anchor/1 ",
        )
        .unwrap();
        assert_eq!(spaced.anchor_path, "manual 10/(iii)");
        verify_leaf_anchor(&spaced, body).unwrap();
        for blank_version in ["", "   \t\n", "\u{001c}"] {
            assert_eq!(
                LeafAnchor::build(
                    "manual 10",
                    "(iii)",
                    body,
                    0,
                    body.chars().count(),
                    LeafAnchorConfidence::LabelInferred,
                    blank_version,
                )
                .unwrap_err()
                .code(),
                "invalid_leaf_anchor"
            );
        }
        assert_eq!(
            parse_sub_path_segments("(a\u{001f}b)").unwrap_err().code(),
            "invalid_leaf_anchor"
        );

        // Positional JSON array tuple deserialization MUST be rejected.
        let tuple_json = serde_json::json!([
            LEAF_ANCHOR_SCHEMA_VERSION,
            "cfr:7:273.9/(iii)",
            "cfr:7:273.9",
            "(iii)",
            0,
            body.chars().count(),
            body,
            "label_inferred",
            "spicy-docs-leaf-anchor/1",
            sha
        ])
        .to_string();
        assert_eq!(
            LeafAnchor::from_json_str(&tuple_json).unwrap_err().code(),
            "invalid_json"
        );
        assert!(serde_json::from_str::<LeafAnchor>(&tuple_json).is_err());
    }

    #[test]
    fn zero_collision_refuses_duplicate_anchors_within_parent() {
        let body = "(iii) Utility allowance.";
        let a1 = LeafAnchor::build(
            "cfr:7:273.9",
            "(d)(6)(iii)",
            body,
            0,
            body.chars().count(),
            LeafAnchorConfidence::LabelInferred,
            "v1",
        )
        .unwrap();
        let bodies = BTreeMap::from([("cfr:7:273.9".to_string(), body.to_string())]);
        assert_eq!(
            verify_leaf_anchor_collection(&[a1.clone(), a1], &bodies)
                .unwrap_err()
                .code(),
            "leaf_anchor_collision"
        );
    }

    #[test]
    fn resolver_enforces_body_verification_for_digest_lookup_and_handles_all_statuses() {
        let body =
            "§ 273.9\n(d) Deductions.\n(6) Shelter.\n(i) Rent.\n(ii) Mortgage.\n(iii) Utilities.";
        let span = |needle: &str| {
            let b = body.find(needle).unwrap();
            let cs = body[..b].chars().count();
            (cs, cs + needle.chars().count())
        };
        let (d_s, d_e) =
            span("(d) Deductions.\n(6) Shelter.\n(i) Rent.\n(ii) Mortgage.\n(iii) Utilities.");
        let (i_s, i_e) = span("(i) Rent.");
        let (ii_s, ii_e) = span("(ii) Mortgage.");
        let (iii_s, iii_e) = span("(iii) Utilities.");

        let a_d = LeafAnchor::build(
            "cfr:7:273.9",
            "(d)",
            body,
            d_s,
            d_e,
            LeafAnchorConfidence::MachineAsserted,
            "v1",
        )
        .unwrap();
        let a_i = LeafAnchor::build(
            "cfr:7:273.9",
            "(d)(6)(i)",
            body,
            i_s,
            i_e,
            LeafAnchorConfidence::LabelInferred,
            "v1",
        )
        .unwrap();
        let a_ii = LeafAnchor::build(
            "cfr:7:273.9",
            "(d)(6)(ii)",
            body,
            ii_s,
            ii_e,
            LeafAnchorConfidence::LabelInferred,
            "v1",
        )
        .unwrap();
        let a_iii = LeafAnchor::build(
            "cfr:7:273.9",
            "(d)(6)(iii)",
            body,
            iii_s,
            iii_e,
            LeafAnchorConfidence::LabelInferred,
            "v1",
        )
        .unwrap();

        let body_sha = parent_body_sha256(body);

        // Unverified resolver MUST refuse digest-only lookup (closes forged-span bypass).
        let unverified = LeafAnchorResolver::from_anchors(vec![a_iii.clone()]).unwrap();
        assert!(!unverified.is_body_verified());
        assert_eq!(
            unverified
                .resolve_with_sha256("cfr:7:273.9", "(d)(6)(iii)", &body_sha)
                .unwrap_err()
                .code(),
            "invalid_leaf_anchor"
        );

        let resolver = LeafAnchorResolver::from_verified(
            vec![a_d, a_i, a_ii, a_iii],
            &BTreeMap::from([("cfr:7:273.9".to_string(), body.to_string())]),
        )
        .unwrap();
        assert!(resolver.is_body_verified());

        // Exact lookup via both body and digest-only verified APIs.
        let exact = resolver
            .resolve_against_body("cfr:7:273.9", "(d)(6)(iii)", body)
            .unwrap();
        assert_eq!(exact.status, ResolutionStatus::Exact);
        assert_eq!(exact.anchor_text.as_deref(), Some("(iii) Utilities."));
        assert_eq!(exact.char_start, Some(iii_s));
        assert_eq!(exact.char_end, Some(iii_e));
        assert_eq!(
            resolver
                .resolve_with_sha256("cfr:7:273.9", "(d)(6)(iii)", &body_sha)
                .unwrap(),
            exact
        );

        // Descendant fallback for `(d)(6)` covers `(i)` through `(iii)` in both modes.
        let desc = resolver
            .resolve_against_body("cfr:7:273.9", "(d)(6)", body)
            .unwrap();
        assert_eq!(desc.status, ResolutionStatus::DescendantFallback);
        assert_eq!(desc.char_start, Some(i_s));
        assert_eq!(desc.char_end, Some(iii_e));
        assert_eq!(
            desc.anchor_text.as_deref(),
            Some("(i) Rent.\n(ii) Mortgage.\n(iii) Utilities.")
        );
        assert_eq!(desc.matched_anchor_paths.len(), 3);
        assert_eq!(
            resolver
                .resolve_with_sha256("cfr:7:273.9", "(d)(6)", &body_sha)
                .unwrap(),
            desc
        );

        // Ancestor fallback for `(d)(6)(iii)(A)` falls back to deepest prefix `(d)(6)(iii)`.
        let anc = resolver
            .resolve_against_body("cfr:7:273.9", "(d)(6)(iii)(A)", body)
            .unwrap();
        assert_eq!(anc.status, ResolutionStatus::AncestorFallback);
        assert_eq!(
            anc.matched_anchor_path.as_deref(),
            Some("cfr:7:273.9/(d)(6)(iii)")
        );
        assert_eq!(anc.anchor_text.as_deref(), Some("(iii) Utilities."));

        // Staleness guard: mutating a single character yields Stale with None spans/text.
        let edited_body = body.replace("Utilities.", "Utilities!");
        let stale = resolver
            .resolve_against_body("cfr:7:273.9", "(d)(6)(iii)", &edited_body)
            .unwrap();
        assert_eq!(stale.status, ResolutionStatus::Stale);
        assert!(stale.char_start.is_none());
        assert!(stale.char_end.is_none());
        assert!(stale.anchor_text.is_none());
        assert!(stale.anchor.is_none());
        assert_eq!(stale.stale_anchor_paths, vec!["cfr:7:273.9/(d)(6)(iii)"]);

        let strict_err = resolver
            .resolve_strict_against_body("cfr:7:273.9", "(d)(6)(iii)", &edited_body)
            .unwrap_err();
        assert_eq!(strict_err.code(), "stale_leaf_anchor");

        // NotFound for absent subdivision.
        let missing = resolver
            .resolve_against_body("cfr:7:273.9", "(z)", body)
            .unwrap();
        assert_eq!(missing.status, ResolutionStatus::NotFound);
        assert!(missing.char_start.is_none());
        assert_eq!(
            resolver
                .resolve_strict_against_body("cfr:7:273.9", "(z)", body)
                .unwrap_err()
                .code(),
            "missing_leaf_anchor"
        );
    }

    #[test]
    fn jsonl_preserves_u2028_and_arrow_bounds_string_bytes_and_maps_to_iceberg() {
        let body = "(i) Line\u{2028}separator kept intact.";
        let anchor = LeafAnchor::build(
            "usc:7:2014",
            "(a)(i)",
            body,
            0,
            body.chars().count(),
            LeafAnchorConfidence::MachineAsserted,
            "spicy-docs-leaf-anchor/1",
        )
        .unwrap();

        let jsonl = serialize_anchors_jsonl(std::slice::from_ref(&anchor)).unwrap();
        assert_eq!(jsonl.split('\n').filter(|l| !l.is_empty()).count(), 1);
        let parsed = parse_anchors_jsonl(&jsonl).unwrap();
        assert_eq!(parsed, vec![anchor.clone()]);

        // CRLF and unterminated final LF-free lines pass; bare CR-terminated records fail closed.
        let crlf = jsonl.replace('\n', "\r\n");
        assert_eq!(parse_anchors_jsonl(&crlf).unwrap(), vec![anchor.clone()]);
        let trimmed = jsonl.trim_end_matches('\n');
        assert_eq!(parse_anchors_jsonl(trimmed).unwrap(), vec![anchor.clone()]);
        assert_eq!(
            parse_anchors_jsonl(&format!("{trimmed}\r"))
                .unwrap_err()
                .code(),
            "invalid_leaf_anchor"
        );

        // Duplicate JSON key in JSONL is refused.
        let dup_line = jsonl.replace(
            r#""confidence":"machine_asserted""#,
            r#""confidence":"machine_asserted","confidence":"label_inferred""#,
        );
        assert_eq!(
            parse_anchors_jsonl(&dup_line).unwrap_err().code(),
            "invalid_json"
        );

        // Duplicate logical key across JSONL lines is refused.
        let doubled = format!("{jsonl}{jsonl}");
        assert_eq!(
            parse_anchors_jsonl(&doubled).unwrap_err().code(),
            "leaf_anchor_collision"
        );

        // Arrow string-column byte ceiling returns Err cleanly instead of panicking,
        // and isolates cumulative multi-row multibyte `anchor_text` UTF-8 bytes.
        let body_a = "(i) § 273.9 — Multibyte utility allowance clause alpha — café naïve résumé 0123456789.";
        let body_b = "(ii) § 273.9 — Multibyte shelter allowance clause beta — café naïve résumé 0123456789.";
        let multi_body = format!("{body_a}\n{body_b}");
        let b_start = multi_body[..multi_body.find(body_b).unwrap()]
            .chars()
            .count();
        let multi_anchors = vec![
            LeafAnchor::build(
                "cfr:7:273.9",
                "(d)(6)(i)",
                &multi_body,
                0,
                body_a.chars().count(),
                LeafAnchorConfidence::LabelInferred,
                "v1",
            )
            .unwrap(),
            LeafAnchor::build(
                "cfr:7:273.9",
                "(d)(6)(ii)",
                &multi_body,
                b_start,
                b_start + body_b.chars().count(),
                LeafAnchorConfidence::LabelInferred,
                "v1",
            )
            .unwrap(),
        ];
        assert!(body_a.len() > body_a.chars().count());
        let cumulative_anchor_text_bytes =
            multi_anchors[0].anchor_text.len() + multi_anchors[1].anchor_text.len();
        let sha_pair_bytes =
            multi_anchors[0].parent_body_sha256.len() + multi_anchors[1].parent_body_sha256.len();
        assert!(
            cumulative_anchor_text_bytes > sha_pair_bytes
                && multi_anchors[0].anchor_text.len() < cumulative_anchor_text_bytes - 1
                && multi_anchors[1].anchor_text.len() < cumulative_anchor_text_bytes - 1,
            "cumulative multibyte anchor_text must be the sole column exceeding the limit"
        );
        anchors_to_record_batch_with_string_limit(&multi_anchors, cumulative_anchor_text_bytes)
            .unwrap();
        let over_err = anchors_to_record_batch_with_string_limit(
            &multi_anchors,
            cumulative_anchor_text_bytes - 1,
        )
        .unwrap_err();
        assert_eq!(over_err.code(), "invalid_leaf_anchor");
        assert!(
            over_err.message().contains("`anchor_text`")
                && over_err.message().contains("exceeds limit"),
            "expected anchor_text budget refusal, got: {}",
            over_err.message()
        );

        // Arrow RecordBatch round-trip + Iceberg schema conversion check.
        let batch = anchors_to_record_batch(&parsed).unwrap();
        let decoded = record_batch_to_anchors(&batch).unwrap();
        assert_eq!(decoded, parsed);
        let iceberg_schema =
            iceberg::arrow::arrow_schema_to_schema_auto_assign_ids(&leaf_anchor_arrow_schema())
                .unwrap();
        assert_eq!(iceberg_schema.as_struct().fields().len(), 10);
    }
}
