//! Visual-review and discrepancy disposition ledger, shrink-only ratchets, and acceptance receipts.
// Rust guideline compliant 2026-02-21

use std::collections::{BTreeMap, BTreeSet};

use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::evidence::{sha256_hex, valid_sha256_hex};
use crate::json_admission::{parse_json_slice, parse_json_str};
use crate::{Error, Result};

/// Schema identifier for evidence-backed discrepancy disposition ledgers.
pub const DISPOSITION_LEDGER_SCHEMA: &str = "docspec.dispositions.v1";
/// Schema identifier for bidirectional shrink-only unresolved ratchets.
pub const UNRESOLVED_RATCHET_SCHEMA: &str = "docspec.unresolved_ratchet.v1";
/// Schema identifier for acceptance receipts separating computed and attested premises.
pub const ACCEPTANCE_RECEIPT_SCHEMA: &str = "docspec.acceptance_receipt.v1";
/// Default numeric reconciliation tolerance for arithmetic evidence claims.
pub const DEFAULT_ARITHMETIC_TOLERANCE: f64 = 0.005;
/// Maximum byte length permitted for an arithmetic reconciliation expression.
pub const MAX_ARITHMETIC_EXPR_LEN: usize = 1024;
/// Maximum parser recursion depth for nested parentheses and unary operators.
pub const MAX_ARITHMETIC_DEPTH: usize = 64;

/// Canonical fallback cause identifier assigned to unclassified or expired discrepancies.
pub const UNCLASSIFIED_CAUSE_ID: &str = "unclassified";

/// One cause in a neutral disagreement taxonomy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisagreementCauseDefinition {
    /// Stable lowercase identifier for this cause.
    pub id: String,
    /// Whether an active discrepancy with this cause blocks acceptance or release.
    pub blocks: bool,
    /// Neutral plain-language definition without presuming either side authoritative.
    pub description: String,
}

/// Neutral disagreement taxonomy defining which causes block acceptance and crosswalk aliases.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisagreementTaxonomy {
    /// Canonical cause definitions keyed by `id`.
    pub causes: BTreeMap<String, DisagreementCauseDefinition>,
    /// External vocabulary crosswalks mapping `vocabulary -> external_code -> canonical_cause_id`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub crosswalks: BTreeMap<String, BTreeMap<String, String>>,
}

impl DisagreementTaxonomy {
    /// Returns the default neutral taxonomy with standard crosswalks.
    ///
    /// Neither publisher output nor local parser/encoding output is presumed authoritative;
    /// each cause states explicitly whether unresolved rows block certification.
    pub fn default_neutral() -> Self {
        let mut causes = BTreeMap::new();
        for (id, blocks, description) in [
            (
                "source-departs-from-authority",
                false,
                "External publisher or counterpart record departs from controlling authority.",
            ),
            (
                "parser-or-encoding-wrong",
                true,
                "Local extraction, parsing, or encoding departs from controlling authority.",
            ),
            (
                "mapping-wrong",
                true,
                "Crosswalk, bridge, or projection maps one concept to the wrong target.",
            ),
            (
                "convention",
                false,
                "Intentional formatting or representation convention with equivalent meaning.",
            ),
            (
                UNCLASSIFIED_CAUSE_ID,
                true,
                "Open discrepancy whose root cause has not been verified or whose disposition expired.",
            ),
        ] {
            causes.insert(
                id.to_string(),
                DisagreementCauseDefinition {
                    id: id.to_string(),
                    blocks,
                    description: description.to_string(),
                },
            );
        }

        let mut crosswalks = BTreeMap::new();
        crosswalks.insert(
            "axiom-oracles-disposition-kind".to_string(),
            BTreeMap::from([
                (
                    "upstream_engine_gap".to_string(),
                    "source-departs-from-authority".to_string(),
                ),
                (
                    "axiom_encoding_gap".to_string(),
                    "parser-or-encoding-wrong".to_string(),
                ),
                ("bridge_artifact".to_string(), "mapping-wrong".to_string()),
                ("explained_residual".to_string(), "convention".to_string()),
                ("unexplained".to_string(), UNCLASSIFIED_CAUSE_ID.to_string()),
            ]),
        );
        crosswalks.insert(
            "axiom-mappings".to_string(),
            BTreeMap::from([
                (
                    "counterpart-differs-from-law".to_string(),
                    "source-departs-from-authority".to_string(),
                ),
                (
                    "axiom-encoding-wrong".to_string(),
                    "parser-or-encoding-wrong".to_string(),
                ),
                ("mapping-wrong".to_string(), "mapping-wrong".to_string()),
                ("convention".to_string(), "convention".to_string()),
                (
                    UNCLASSIFIED_CAUSE_ID.to_string(),
                    UNCLASSIFIED_CAUSE_ID.to_string(),
                ),
            ]),
        );

        Self { causes, crosswalks }
    }

    /// Parses and validates a taxonomy from strict JSON text.
    ///
    /// # Errors
    /// Refuses duplicate keys, deep nesting, unknown fields, or invalid taxonomy invariants.
    pub fn from_json_str(raw: &str) -> Result<Self> {
        let taxonomy: Self = parse_json_str(raw)?;
        taxonomy.validate()?;
        Ok(taxonomy)
    }

    /// Validates all cause identifiers, blocking fallback invariants, and crosswalk targets.
    ///
    /// # Errors
    /// Refuses missing/non-blocking `unclassified`, key/id mismatches, or dangling crosswalk targets.
    pub fn validate(&self) -> Result<()> {
        if self.causes.is_empty() {
            return Err(Error::refusal(
                "invalid_disposition",
                "disagreement taxonomy must define at least one cause",
            ));
        }
        for (key, def) in &self.causes {
            if key.trim().is_empty() || key != &def.id {
                return Err(Error::refusal(
                    "invalid_disposition",
                    format!("taxonomy cause key `{key}` must be non-empty and match `id`"),
                ));
            }
            if def.description.trim().is_empty() {
                return Err(Error::refusal(
                    "invalid_disposition",
                    format!("taxonomy cause `{key}` must include a non-empty description"),
                ));
            }
        }
        let unclassified = self.causes.get(UNCLASSIFIED_CAUSE_ID).ok_or_else(|| {
            Error::refusal(
                "invalid_disposition",
                "disagreement taxonomy must define blocking fallback cause `unclassified`",
            )
        })?;
        if !unclassified.blocks {
            return Err(Error::refusal(
                "invalid_disposition",
                "taxonomy fallback cause `unclassified` must set `blocks = true`",
            ));
        }
        for (vocab, mappings) in &self.crosswalks {
            if vocab.trim().is_empty() {
                return Err(Error::refusal(
                    "invalid_disposition",
                    "taxonomy crosswalk vocabulary name must not be empty",
                ));
            }
            for (external, target) in mappings {
                if external.trim().is_empty() {
                    return Err(Error::refusal(
                        "invalid_disposition",
                        format!("taxonomy crosswalk `{vocab}` contains an empty external code"),
                    ));
                }
                if !self.causes.contains_key(target) {
                    return Err(Error::refusal(
                        "invalid_disposition",
                        format!(
                            "taxonomy crosswalk `{vocab}:{external}` targets unknown cause `{target}`"
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Returns whether `cause_id` blocks acceptance, failing closed on unknown causes.
    ///
    /// # Errors
    /// Refuses unknown cause identifiers instead of assuming non-blocking status.
    pub fn blocks(&self, cause_id: &str) -> Result<bool> {
        self.causes
            .get(cause_id)
            .map(|def| def.blocks)
            .ok_or_else(|| {
                Error::refusal(
                    "invalid_disposition",
                    format!("unknown disagreement cause `{cause_id}`"),
                )
            })
    }

    /// Resolves an external vocabulary code into a canonical taxonomy cause identifier.
    ///
    /// # Errors
    /// Refuses unknown vocabularies, unknown external codes, or dangling targets.
    pub fn resolve_crosswalk(&self, vocabulary: &str, code: &str) -> Result<&str> {
        let vocab = self.crosswalks.get(vocabulary).ok_or_else(|| {
            Error::refusal(
                "invalid_disposition",
                format!("unknown crosswalk vocabulary `{vocabulary}`"),
            )
        })?;
        let target = vocab.get(code).ok_or_else(|| {
            Error::refusal(
                "invalid_disposition",
                format!("unknown code `{code}` in crosswalk vocabulary `{vocabulary}`"),
            )
        })?;
        if !self.causes.contains_key(target) {
            return Err(Error::refusal(
                "invalid_disposition",
                format!("crosswalk `{vocabulary}:{code}` points to undefined cause `{target}`"),
            ));
        }
        Ok(target.as_str())
    }
}

/// Returns `true` when `value` is a 40-character lowercase hexadecimal Git commit SHA.
pub fn valid_commit_sha40(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Returns `true` when `value` is a 64-character lowercase hexadecimal SHA-256 digest.
pub fn valid_artifact_sha256(value: &str) -> bool {
    valid_sha256_hex(value)
}

fn valid_source_pin(value: &str) -> bool {
    valid_commit_sha40(value) || valid_artifact_sha256(value)
}

fn decode_github_segment(raw_url: &str, raw_segment: &str) -> Result<String> {
    let decoded = percent_decode_str(raw_segment)
        .decode_utf8()
        .map_err(|_| {
            Error::refusal(
                "invalid_disposition",
                format!("GitHub citation URL `{raw_url}` contains non-UTF-8 percent-encoding"),
            )
        })?
        .into_owned();
    if decoded.is_empty()
        || decoded == "."
        || decoded == ".."
        || decoded.contains('/')
        || decoded.contains('\\')
        || decoded.chars().any(char::is_control)
    {
        return Err(Error::refusal(
            "invalid_disposition",
            format!(
                "GitHub citation URL `{raw_url}` contains noncanonical path segment `{raw_segment}`"
            ),
        ));
    }
    Ok(decoded)
}

/// Validates a cited HTTP(S) URL, refusing unpinned or noncanonical GitHub code links.
///
/// GitHub `/blob/`, `/tree/`, `/raw/`, `/blame/`, `/commit/`, `/commits/` paths and
/// `raw.githubusercontent.com` paths must use canonical lowercase route names without
/// percent-encoded obfuscation and must pin a full 40-character lowercase hex commit SHA.
///
/// # Errors
/// Refuses malformed URLs, non-HTTP(S) schemes, percent-encoded GitHub route obfuscation,
/// or GitHub code links pinned to branches or tags.
pub fn validate_cited_url(raw: &str) -> Result<()> {
    let _ = validate_cited_url_is_pinned_code(raw)?;
    Ok(())
}

/// Validates `raw` and returns `true` if it is a 40-hex commit-pinned GitHub code URL.
fn validate_cited_url_is_pinned_code(raw: &str) -> Result<bool> {
    let parsed = Url::parse(raw).map_err(|err| {
        Error::refusal(
            "invalid_disposition",
            format!("invalid citation URL `{raw}`: {err}"),
        )
    })?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(Error::refusal(
            "invalid_disposition",
            format!("citation URL `{raw}` must use http or https"),
        ));
    }
    let Some(host) = parsed.host_str() else {
        return Err(Error::refusal(
            "invalid_disposition",
            format!("citation URL `{raw}` must include a host"),
        ));
    };
    let host_lower = host.trim_end_matches('.').to_ascii_lowercase();
    let raw_segments: Vec<&str> = parsed
        .path_segments()
        .map(|iter| iter.filter(|seg| !seg.is_empty()).collect())
        .unwrap_or_default();

    if host_lower == "raw.githubusercontent.com" {
        let mut decoded = Vec::with_capacity(raw_segments.len());
        for seg in &raw_segments {
            decoded.push(decode_github_segment(raw, seg)?);
        }
        let raw_rev = raw_segments.get(2).copied().unwrap_or("");
        let decoded_rev = decoded.get(2).map(String::as_str).unwrap_or("");
        if decoded.len() < 4 || raw_rev != decoded_rev || !valid_commit_sha40(decoded_rev) {
            return Err(Error::refusal(
                "invalid_disposition",
                format!(
                    "raw.githubusercontent.com URL `{raw}` must pin a canonical 40-hex commit SHA, not `{raw_rev}`"
                ),
            ));
        }
        return Ok(true);
    }

    if host_lower == "github.com" || host_lower == "www.github.com" {
        let mut decoded = Vec::with_capacity(raw_segments.len());
        for seg in &raw_segments {
            decoded.push(decode_github_segment(raw, seg)?);
        }
        if decoded.len() >= 3 {
            let route_raw = raw_segments[2];
            let route_decoded = decoded[2].as_str();
            let route_lower = route_decoded.to_ascii_lowercase();
            if matches!(
                route_lower.as_str(),
                "blob" | "tree" | "raw" | "blame" | "commit" | "commits"
            ) {
                if route_raw != route_lower {
                    return Err(Error::refusal(
                        "invalid_disposition",
                        format!(
                            "GitHub code URL `{raw}` must use canonical lowercase route `{route_lower}` without percent-encoding"
                        ),
                    ));
                }
                let raw_rev = raw_segments.get(3).copied().unwrap_or("");
                let decoded_rev = decoded.get(3).map(String::as_str).unwrap_or("");
                if raw_rev != decoded_rev || !valid_commit_sha40(decoded_rev) {
                    return Err(Error::refusal(
                        "invalid_disposition",
                        format!(
                            "GitHub code URL `{raw}` must pin a canonical 40-hex commit SHA instead of `{raw_rev}`"
                        ),
                    ));
                }
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Validates a safe relative path for a pinned evidence artifact.
fn validate_relative_artifact_path(path: &str) -> Result<()> {
    let trimmed = path.trim();
    if trimmed.is_empty() || trimmed != path {
        return Err(Error::refusal(
            "invalid_disposition",
            "artifact pin path must be non-empty without surrounding whitespace",
        ));
    }
    if trimmed.starts_with('/') || trimmed.contains('\\') || trimmed.contains('\0') {
        return Err(Error::refusal(
            "invalid_disposition",
            format!("artifact pin path `{path}` must be a clean relative POSIX path"),
        ));
    }
    for segment in trimmed.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(Error::refusal(
                "invalid_disposition",
                format!("artifact pin path `{path}` contains traversal or empty segment"),
            ));
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq)]
enum ArithToken {
    Number(f64),
    Ident(String),
    Plus,
    Minus,
    Star,
    Slash,
    LParen,
    RParen,
}

fn tokenize_arithmetic(expr: &str) -> Result<Vec<ArithToken>> {
    if expr.len() > MAX_ARITHMETIC_EXPR_LEN {
        return Err(Error::refusal(
            "invalid_disposition",
            format!("arithmetic expression exceeds {MAX_ARITHMETIC_EXPR_LEN} bytes"),
        ));
    }
    let bytes = expr.as_bytes();
    let mut index = 0usize;
    let mut tokens = Vec::new();
    while index < bytes.len() {
        let byte = bytes[index];
        match byte {
            b' ' | b'\t' | b'\r' | b'\n' => {
                index += 1;
            }
            b'+' => {
                tokens.push(ArithToken::Plus);
                index += 1;
            }
            b'-' => {
                tokens.push(ArithToken::Minus);
                index += 1;
            }
            b'*' => {
                tokens.push(ArithToken::Star);
                index += 1;
            }
            b'/' => {
                tokens.push(ArithToken::Slash);
                index += 1;
            }
            b'(' => {
                tokens.push(ArithToken::LParen);
                index += 1;
            }
            b')' => {
                tokens.push(ArithToken::RParen);
                index += 1;
            }
            b'0'..=b'9' => {
                let start = index;
                while index < bytes.len() && bytes[index].is_ascii_digit() {
                    index += 1;
                }
                if index < bytes.len() && bytes[index] == b'.' {
                    index += 1;
                    let frac_start = index;
                    while index < bytes.len() && bytes[index].is_ascii_digit() {
                        index += 1;
                    }
                    if index == frac_start {
                        return Err(Error::refusal(
                            "invalid_disposition",
                            format!("malformed decimal literal in `{expr}`"),
                        ));
                    }
                }
                if index < bytes.len() && matches!(bytes[index], b'e' | b'E') {
                    index += 1;
                    if index < bytes.len() && matches!(bytes[index], b'+' | b'-') {
                        index += 1;
                    }
                    let exp_start = index;
                    while index < bytes.len() && bytes[index].is_ascii_digit() {
                        index += 1;
                    }
                    if index == exp_start {
                        return Err(Error::refusal(
                            "invalid_disposition",
                            format!("malformed exponent literal in `{expr}`"),
                        ));
                    }
                }
                if index < bytes.len()
                    && (bytes[index].is_ascii_alphabetic()
                        || bytes[index] == b'_'
                        || bytes[index] == b'.')
                {
                    return Err(Error::refusal(
                        "invalid_disposition",
                        format!("unexpected trailing character in numeric literal `{expr}`"),
                    ));
                }
                let literal = &expr[start..index];
                let value: f64 = literal.parse().map_err(|err| {
                    Error::refusal(
                        "invalid_disposition",
                        format!("invalid numeric literal `{literal}`: {err}"),
                    )
                })?;
                if !value.is_finite() {
                    return Err(Error::refusal(
                        "invalid_disposition",
                        format!("non-finite numeric literal `{literal}`"),
                    ));
                }
                tokens.push(ArithToken::Number(value));
            }
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                let start = index;
                while index < bytes.len()
                    && (bytes[index].is_ascii_alphanumeric()
                        || bytes[index] == b'_'
                        || bytes[index] == b'.')
                {
                    index += 1;
                }
                tokens.push(ArithToken::Ident(expr[start..index].to_string()));
            }
            _ => {
                return Err(Error::refusal(
                    "invalid_disposition",
                    format!("disallowed token at byte {index} in arithmetic expression `{expr}`"),
                ));
            }
        }
    }
    if tokens.is_empty() {
        return Err(Error::refusal(
            "invalid_disposition",
            "arithmetic expression must not be empty",
        ));
    }
    Ok(tokens)
}

fn validate_row_variable_name(name: &str) -> Result<()> {
    if matches!(name, "left" | "right" | "difference") {
        return Ok(());
    }
    if let Some(fact_key) = name.strip_prefix("facts.")
        && !fact_key.is_empty()
        && !fact_key.contains('.')
        && !fact_key.starts_with("__")
    {
        let mut chars = fact_key.bytes();
        let first_ok = chars
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_');
        if first_ok && chars.all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Ok(());
        }
    }
    Err(Error::refusal(
        "invalid_disposition",
        format!(
            "disallowed row arithmetic variable `{name}`; expected left, right, difference, or facts.<ident>"
        ),
    ))
}

#[derive(Clone, Copy)]
enum ArithMode<'a> {
    EvaluateConstant,
    EvaluateRow(&'a BTreeMap<String, f64>),
    SyntaxAndVariables,
}

struct ArithParser<'a> {
    tokens: &'a [ArithToken],
    pos: usize,
    mode: ArithMode<'a>,
    referenced: BTreeSet<String>,
}

impl<'a> ArithParser<'a> {
    fn parse_add_sub(&mut self, depth: usize) -> Result<f64> {
        if depth > MAX_ARITHMETIC_DEPTH {
            return Err(Error::refusal(
                "invalid_disposition",
                format!("arithmetic expression exceeds max depth {MAX_ARITHMETIC_DEPTH}"),
            ));
        }
        let mut acc = self.parse_mul_div(depth)?;
        while let Some(tok) = self.tokens.get(self.pos) {
            match tok {
                ArithToken::Plus => {
                    self.pos += 1;
                    let rhs = self.parse_mul_div(depth)?;
                    if !matches!(self.mode, ArithMode::SyntaxAndVariables) {
                        acc += rhs;
                        ensure_finite_step(acc, "+")?;
                    }
                }
                ArithToken::Minus => {
                    self.pos += 1;
                    let rhs = self.parse_mul_div(depth)?;
                    if !matches!(self.mode, ArithMode::SyntaxAndVariables) {
                        acc -= rhs;
                        ensure_finite_step(acc, "-")?;
                    }
                }
                _ => break,
            }
        }
        Ok(acc)
    }

    fn parse_mul_div(&mut self, depth: usize) -> Result<f64> {
        let mut acc = self.parse_unary(depth)?;
        while let Some(tok) = self.tokens.get(self.pos) {
            match tok {
                ArithToken::Star => {
                    self.pos += 1;
                    let rhs = self.parse_unary(depth)?;
                    if !matches!(self.mode, ArithMode::SyntaxAndVariables) {
                        acc *= rhs;
                        ensure_finite_step(acc, "*")?;
                    }
                }
                ArithToken::Slash => {
                    self.pos += 1;
                    let rhs = self.parse_unary(depth)?;
                    if !matches!(self.mode, ArithMode::SyntaxAndVariables) {
                        if rhs == 0.0 {
                            return Err(Error::refusal(
                                "invalid_disposition",
                                "division by zero in arithmetic expression",
                            ));
                        }
                        acc /= rhs;
                        ensure_finite_step(acc, "/")?;
                    }
                }
                _ => break,
            }
        }
        Ok(acc)
    }

    fn parse_unary(&mut self, depth: usize) -> Result<f64> {
        if depth > MAX_ARITHMETIC_DEPTH {
            return Err(Error::refusal(
                "invalid_disposition",
                format!("arithmetic expression exceeds max depth {MAX_ARITHMETIC_DEPTH}"),
            ));
        }
        match self.tokens.get(self.pos) {
            Some(ArithToken::Plus) => {
                self.pos += 1;
                let value = self.parse_unary(depth + 1)?;
                if !matches!(self.mode, ArithMode::SyntaxAndVariables) {
                    ensure_finite_step(value, "unary +")?;
                }
                Ok(value)
            }
            Some(ArithToken::Minus) => {
                self.pos += 1;
                let value = -self.parse_unary(depth + 1)?;
                if !matches!(self.mode, ArithMode::SyntaxAndVariables) {
                    ensure_finite_step(value, "unary -")?;
                }
                Ok(value)
            }
            _ => self.parse_primary(depth),
        }
    }

    fn parse_primary(&mut self, depth: usize) -> Result<f64> {
        match self.tokens.get(self.pos) {
            Some(ArithToken::Number(value)) => {
                self.pos += 1;
                ensure_finite_step(*value, "literal")?;
                Ok(*value)
            }
            Some(ArithToken::Ident(name)) => {
                self.pos += 1;
                match self.mode {
                    ArithMode::EvaluateConstant => Err(Error::refusal(
                        "invalid_disposition",
                        format!("identifier `{name}` is forbidden in constant arithmetic"),
                    )),
                    ArithMode::SyntaxAndVariables => {
                        validate_row_variable_name(name)?;
                        self.referenced.insert(name.clone());
                        Ok(0.0)
                    }
                    ArithMode::EvaluateRow(vars) => {
                        validate_row_variable_name(name)?;
                        self.referenced.insert(name.clone());
                        let value = vars.get(name).copied().ok_or_else(|| {
                            Error::refusal(
                                "invalid_disposition",
                                format!("missing row variable `{name}` for row_arithmetic"),
                            )
                        })?;
                        ensure_finite_step(value, name)?;
                        Ok(value)
                    }
                }
            }
            Some(ArithToken::LParen) => {
                self.pos += 1;
                let value = self.parse_add_sub(depth + 1)?;
                match self.tokens.get(self.pos) {
                    Some(ArithToken::RParen) => {
                        self.pos += 1;
                        Ok(value)
                    }
                    _ => Err(Error::refusal(
                        "invalid_disposition",
                        "unclosed parenthesis in arithmetic expression",
                    )),
                }
            }
            _ => Err(Error::refusal(
                "invalid_disposition",
                format!("unexpected token at position {}", self.pos),
            )),
        }
    }
}

fn ensure_finite_step(value: f64, op: &str) -> Result<()> {
    if !value.is_finite() {
        return Err(Error::refusal(
            "invalid_disposition",
            format!("non-finite result produced during `{op}`"),
        ));
    }
    Ok(())
}

/// Evaluates a constant-only arithmetic expression (`+ - * /`, unary `+/-`, parentheses).
///
/// Every literal, intermediate operation, and final value must remain finite.
///
/// # Errors
/// Refuses identifiers, function calls, non-finite numbers, division by zero, or deep nesting.
pub fn evaluate_arithmetic(expr: &str) -> Result<f64> {
    let tokens = tokenize_arithmetic(expr)?;
    let mut parser = ArithParser {
        tokens: &tokens,
        pos: 0,
        mode: ArithMode::EvaluateConstant,
        referenced: BTreeSet::new(),
    };
    let value = parser.parse_add_sub(0)?;
    if parser.pos != tokens.len() {
        return Err(Error::refusal(
            "invalid_disposition",
            format!("trailing tokens in arithmetic expression `{expr}`"),
        ));
    }
    ensure_finite_step(value, "result")?;
    Ok(value)
}

/// Evaluates a row-scoped arithmetic expression over `left`, `right`, `difference`, and `facts.<ident>`.
///
/// # Errors
/// Refuses disallowed variables, missing bindings, non-finite values, division by zero, or deep nesting.
pub fn evaluate_row_arithmetic(expr: &str, vars: &BTreeMap<String, f64>) -> Result<f64> {
    let tokens = tokenize_arithmetic(expr)?;
    let mut parser = ArithParser {
        tokens: &tokens,
        pos: 0,
        mode: ArithMode::EvaluateRow(vars),
        referenced: BTreeSet::new(),
    };
    let value = parser.parse_add_sub(0)?;
    if parser.pos != tokens.len() {
        return Err(Error::refusal(
            "invalid_disposition",
            format!("trailing tokens in row arithmetic expression `{expr}`"),
        ));
    }
    ensure_finite_step(value, "result")?;
    Ok(value)
}

/// Parses a row-scoped arithmetic expression syntactically and returns every referenced variable.
///
/// Does not evaluate arithmetic operators against synthetic placeholders, so expressions such as
/// `1e308 + 1e308 * left` pass syntax validation and apply overflow checks only on live row values.
///
/// # Errors
/// Refuses invalid syntax, disallowed variable names, non-finite literals, or deep nesting.
pub fn expression_variables(expr: &str) -> Result<BTreeSet<String>> {
    let tokens = tokenize_arithmetic(expr)?;
    let mut parser = ArithParser {
        tokens: &tokens,
        pos: 0,
        mode: ArithMode::SyntaxAndVariables,
        referenced: BTreeSet::new(),
    };
    let _ = parser.parse_add_sub(0)?;
    if parser.pos != tokens.len() {
        return Err(Error::refusal(
            "invalid_disposition",
            format!("trailing tokens in row arithmetic expression `{expr}`"),
        ));
    }
    Ok(parser.referenced)
}

fn validate_finite_tolerance(tolerance: Option<f64>) -> Result<f64> {
    let value = tolerance.unwrap_or(DEFAULT_ARITHMETIC_TOLERANCE);
    if !value.is_finite() || value < 0.0 {
        return Err(Error::refusal(
            "invalid_disposition",
            format!("tolerance must be finite and non-negative, got {value}"),
        ));
    }
    Ok(value)
}

/// Constant numeric reconciliation claim verified during disposition validation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArithmeticClaim {
    /// Constant arithmetic expression (`+ - * /`, unary `+/-`, parentheses).
    pub expression: String,
    /// Expected finite numeric value.
    pub equals: f64,
    /// Non-negative finite reconciliation tolerance (defaults to `0.005`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tolerance: Option<f64>,
}

impl ArithmeticClaim {
    /// Evaluates and reconciles the constant arithmetic claim.
    ///
    /// # Errors
    /// Refuses invalid expressions, non-finite targets/tolerances, or reconciliation mismatches.
    pub fn verify(&self) -> Result<f64> {
        if !self.equals.is_finite() {
            return Err(Error::refusal(
                "invalid_disposition",
                "arithmetic claim `equals` must be finite",
            ));
        }
        let tolerance = validate_finite_tolerance(self.tolerance)?;
        let actual = evaluate_arithmetic(&self.expression)?;
        if (actual - self.equals).abs() > tolerance {
            return Err(Error::refusal(
                "invalid_disposition",
                format!(
                    "arithmetic claim `{}` evaluated to {actual}, expected {} within {tolerance}",
                    self.expression, self.equals
                ),
            ));
        }
        Ok(actual)
    }
}

/// Row-level numeric reconciliation claim evaluated against every selected discrepancy row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowArithmeticClaim {
    /// Row expression referencing `left`, `right`, `difference`, or `facts.<ident>`.
    pub expression: String,
    /// Non-empty set of finite expected outcomes (row passes when matching any entry).
    pub equals: Vec<f64>,
    /// Non-negative finite reconciliation tolerance (defaults to `0.005`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tolerance: Option<f64>,
}

impl RowArithmeticClaim {
    /// Validates the claim syntax, variable references, target list, and tolerance.
    ///
    /// # Errors
    /// Refuses expressions without row variables, empty/non-finite targets, or bad tolerances.
    pub fn validate(&self) -> Result<()> {
        let vars = expression_variables(&self.expression)?;
        if vars.is_empty() {
            return Err(Error::refusal(
                "invalid_disposition",
                format!(
                    "row_arithmetic expression `{}` must reference at least one row variable",
                    self.expression
                ),
            ));
        }
        if self.equals.is_empty() {
            return Err(Error::refusal(
                "invalid_disposition",
                "row_arithmetic `equals` must contain at least one finite value",
            ));
        }
        if self.equals.iter().any(|v| !v.is_finite()) {
            return Err(Error::refusal(
                "invalid_disposition",
                "row_arithmetic `equals` values must all be finite",
            ));
        }
        let _ = validate_finite_tolerance(self.tolerance)?;
        Ok(())
    }

    /// Evaluates this claim against one live discrepancy row.
    ///
    /// # Errors
    /// Returns an error if evaluation fails or row variables are missing/non-finite.
    pub fn matches_row(&self, row: &DiscrepancyRow) -> Result<bool> {
        let tolerance = validate_finite_tolerance(self.tolerance)?;
        let vars = row.arithmetic_vars()?;
        let actual = evaluate_row_arithmetic(&self.expression, &vars)?;
        Ok(self
            .equals
            .iter()
            .any(|expected| (actual - *expected).abs() <= tolerance))
    }
}

/// Immutable Git commit pin citing code or specification evidence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitPin {
    /// Repository slug or canonical identifier (e.g. `spicy-stack/docspec-rs`).
    pub repository: String,
    /// Full 40-character lowercase hexadecimal Git commit SHA.
    pub commit_sha: String,
    /// Optional relative path inside the repository.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

impl CommitPin {
    /// Validates that the commit pin names a non-empty repo and a 40-hex commit SHA.
    ///
    /// # Errors
    /// Refuses empty repository names, short/non-hex commit SHAs, or unsafe relative paths.
    pub fn validate(&self) -> Result<()> {
        if self.repository.trim().is_empty() {
            return Err(Error::refusal(
                "invalid_disposition",
                "commit pin repository must not be empty",
            ));
        }
        if !valid_commit_sha40(&self.commit_sha) {
            return Err(Error::refusal(
                "invalid_disposition",
                format!(
                    "commit pin `{}` must use a 40-char lowercase hex commit SHA",
                    self.commit_sha
                ),
            ));
        }
        if let Some(path) = &self.path {
            validate_relative_artifact_path(path)?;
        }
        Ok(())
    }
}

/// Immutable content-addressed artifact pin (e.g. visual review image or original publisher file).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactPin {
    /// Clean relative path to the retained original or visual-review artifact.
    pub path: String,
    /// Exact 64-character lowercase hexadecimal SHA-256 digest of the artifact bytes.
    pub sha256: String,
    /// Optional locator (page number, record offset, or section identifier).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locator: Option<String>,
}

impl ArtifactPin {
    /// Validates the artifact path and 64-hex SHA-256 digest.
    ///
    /// # Errors
    /// Refuses traversal/absolute paths or malformed SHA-256 digests.
    pub fn validate(&self) -> Result<()> {
        validate_relative_artifact_path(&self.path)?;
        if !valid_artifact_sha256(&self.sha256) {
            return Err(Error::refusal(
                "invalid_disposition",
                format!(
                    "artifact pin `{}` must carry a 64-char lowercase hex sha256",
                    self.path
                ),
            ));
        }
        Ok(())
    }
}

/// Evidence supporting a discrepancy disposition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispositionEvidence {
    /// Plain-language explanation of the observed discrepancy mechanism.
    pub mechanism: String,
    /// Constant numeric reconciliations.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub arithmetic: Vec<ArithmeticClaim>,
    /// Row-level numeric reconciliations checked on every selected live row.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_arithmetic: Vec<RowArithmeticClaim>,
    /// Full 40-hex commit pins.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commit_pins: Vec<CommitPin>,
    /// Content-addressed 64-hex artifact pins (e.g. visual review originals).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifact_pins: Vec<ArtifactPin>,
    /// Optional external upstream URL (GitHub code links must pin a 40-hex commit).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_url: Option<String>,
    /// Optional issue tracker URL (GitHub code links must pin a 40-hex commit).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_issue: Option<String>,
}

impl DispositionEvidence {
    /// Validates mechanism text, verifiable evidence anchors, URL pins, and arithmetic reconciliations.
    ///
    /// A bare non-pinned URL (such as a generic issue link) may accompany evidence but cannot
    /// stand alone without arithmetic reconciliation, row arithmetic, a 40-hex commit pin,
    /// a 64-hex artifact pin, or a 40-hex commit-pinned GitHub code URL.
    ///
    /// # Errors
    /// Refuses empty mechanisms, unbacked assertions, unpinned GitHub links, or failing arithmetic.
    pub fn validate(&self) -> Result<()> {
        if self.mechanism.trim().is_empty() {
            return Err(Error::refusal(
                "invalid_disposition",
                "disposition evidence must include a non-empty `mechanism`",
            ));
        }
        for claim in &self.arithmetic {
            claim.verify()?;
        }
        for claim in &self.row_arithmetic {
            claim.validate()?;
        }
        for pin in &self.commit_pins {
            pin.validate()?;
        }
        for pin in &self.artifact_pins {
            pin.validate()?;
        }
        let mut pinned_code_url = false;
        if let Some(url) = &self.upstream_url {
            pinned_code_url |= validate_cited_url_is_pinned_code(url)?;
        }
        if let Some(url) = &self.linked_issue {
            pinned_code_url |= validate_cited_url_is_pinned_code(url)?;
        }
        let has_verifiable_anchor = !self.arithmetic.is_empty()
            || !self.row_arithmetic.is_empty()
            || !self.commit_pins.is_empty()
            || !self.artifact_pins.is_empty()
            || pinned_code_url;
        if !has_verifiable_anchor {
            return Err(Error::refusal(
                "invalid_disposition",
                "disposition evidence requires at least one verifiable anchor (arithmetic, row_arithmetic, 40-hex commit_pins, 64-hex artifact_pins, or a 40-hex pinned GitHub code URL)",
            ));
        }
        Ok(())
    }
}

/// Pinned live values that expire a disposition if source outputs drift.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PinnedValues {
    /// Expected left-side value (or `None` to pin absence).
    #[serde(default)]
    pub left: Option<f64>,
    /// Expected right-side value (or `None` to pin absence).
    #[serde(default)]
    pub right: Option<f64>,
    /// Optional finite non-negative tolerance for float pin comparison (defaults to `0.005`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tolerance: Option<f64>,
}

impl PinnedValues {
    /// Validates pinned numeric values and tolerance.
    ///
    /// # Errors
    /// Refuses non-finite numbers or negative tolerances.
    pub fn validate(&self) -> Result<()> {
        if let Some(v) = self.left
            && !v.is_finite()
        {
            return Err(Error::refusal(
                "invalid_disposition",
                "pinned `left` value must be finite",
            ));
        }
        if let Some(v) = self.right
            && !v.is_finite()
        {
            return Err(Error::refusal(
                "invalid_disposition",
                "pinned `right` value must be finite",
            ));
        }
        let _ = validate_finite_tolerance(self.tolerance)?;
        Ok(())
    }

    fn matches_row(&self, row: &DiscrepancyRow) -> Result<bool> {
        let tolerance = validate_finite_tolerance(self.tolerance)?;
        let left_ok = match (self.left, row.left) {
            (Some(a), Some(b)) => b.is_finite() && (a - b).abs() <= tolerance,
            (None, None) => true,
            _ => false,
        };
        let right_ok = match (self.right, row.right) {
            (Some(a), Some(b)) => b.is_finite() && (a - b).abs() <= tolerance,
            (None, None) => true,
            _ => false,
        };
        Ok(left_ok && right_ok)
    }
}

/// Cryptographic binding of a selector's matched population so drift expires the disposition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum SelectorBinding {
    /// Binds exact selected row identities, scalar values, live facts, and count.
    RowsSha256 {
        /// Exact number of matched rows (must be at least 1).
        units: usize,
        /// Canonical 64-hex SHA-256 digest from [`selected_rows_sha256`].
        rows_sha256: String,
    },
    /// Binds selected row `(signature, multiplicity)` population and count.
    SignaturePopulationSha256 {
        /// Exact number of matched rows (must be at least 1).
        units: usize,
        /// Canonical 64-hex SHA-256 digest from [`signature_population_sha256_of`].
        signature_population_sha256: String,
    },
}

impl SelectorBinding {
    /// Validates unit count and 64-hex SHA-256 binding digest.
    ///
    /// # Errors
    /// Refuses zero units or malformed SHA-256 digests.
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::RowsSha256 { units, rows_sha256 } => {
                if *units == 0 {
                    return Err(Error::refusal(
                        "invalid_disposition",
                        "selector_binding `units` must be at least 1",
                    ));
                }
                if !valid_artifact_sha256(rows_sha256) {
                    return Err(Error::refusal(
                        "invalid_disposition",
                        "selector_binding `rows_sha256` must be a 64-char lowercase hex SHA-256",
                    ));
                }
            }
            Self::SignaturePopulationSha256 {
                units,
                signature_population_sha256,
            } => {
                if *units == 0 {
                    return Err(Error::refusal(
                        "invalid_disposition",
                        "selector_binding `units` must be at least 1",
                    ));
                }
                if !valid_artifact_sha256(signature_population_sha256) {
                    return Err(Error::refusal(
                        "invalid_disposition",
                        "selector_binding `signature_population_sha256` must be a 64-char lowercase hex SHA-256",
                    ));
                }
            }
        }
        Ok(())
    }

    fn matches_rows(&self, rows: &[&DiscrepancyRow]) -> Result<bool> {
        match self {
            Self::RowsSha256 { units, rows_sha256 } => {
                Ok(rows.len() == *units && selected_rows_sha256(rows)? == *rows_sha256)
            }
            Self::SignaturePopulationSha256 {
                units,
                signature_population_sha256,
            } => Ok(rows.len() == *units
                && signature_population_sha256_of(rows)? == *signature_population_sha256),
        }
    }
}

/// Narrow selector binding a disposition entry to specific discrepancy rows.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscrepancySelector {
    /// Explicit row identifiers.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub row_ids: BTreeSet<String>,
    /// Optional row-identifier prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_id_prefix: Option<String>,
    /// Optional discrepancy field name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    /// Explicit row mismatch signatures.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub signatures: BTreeSet<String>,
    /// Required exact string fact matches.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub facts_equals: BTreeMap<String, String>,
}

impl DiscrepancySelector {
    /// Returns `true` when this selector targets exactly one explicit `row_id`.
    pub fn is_single_row_id(&self) -> bool {
        self.row_ids.len() == 1
            && self.row_id_prefix.is_none()
            && self.field.is_none()
            && self.signatures.is_empty()
            && self.facts_equals.is_empty()
    }

    /// Validates that the selector narrows rows rather than matching universally.
    ///
    /// # Errors
    /// Refuses empty/universal selectors or blank identifier values.
    pub fn validate(&self) -> Result<()> {
        if self.row_ids.iter().any(|id| id.trim().is_empty()) {
            return Err(Error::refusal(
                "invalid_disposition",
                "selector `row_ids` must not contain blank entries",
            ));
        }
        if let Some(prefix) = &self.row_id_prefix
            && prefix.trim().is_empty()
        {
            return Err(Error::refusal(
                "invalid_disposition",
                "selector `row_id_prefix` must not be blank",
            ));
        }
        if let Some(field) = &self.field
            && field.trim().is_empty()
        {
            return Err(Error::refusal(
                "invalid_disposition",
                "selector `field` must not be blank",
            ));
        }
        if self.signatures.iter().any(|sig| sig.trim().is_empty()) {
            return Err(Error::refusal(
                "invalid_disposition",
                "selector `signatures` must not contain blank entries",
            ));
        }
        if self.facts_equals.keys().any(|key| key.trim().is_empty()) {
            return Err(Error::refusal(
                "invalid_disposition",
                "selector `facts_equals` must not contain blank keys",
            ));
        }
        let has_constraint = !self.row_ids.is_empty()
            || self.row_id_prefix.is_some()
            || self.field.is_some()
            || !self.signatures.is_empty()
            || !self.facts_equals.is_empty();
        if !has_constraint {
            return Err(Error::refusal(
                "invalid_disposition",
                "universal discrepancy selectors are forbidden; specify at least one narrowing constraint",
            ));
        }
        Ok(())
    }

    fn matches(&self, row: &DiscrepancyRow, signature: &str) -> bool {
        if !self.row_ids.is_empty() && !self.row_ids.contains(&row.row_id) {
            return false;
        }
        if let Some(prefix) = &self.row_id_prefix
            && !row.row_id.starts_with(prefix)
        {
            return false;
        }
        if let Some(field) = &self.field
            && row.field != *field
        {
            return false;
        }
        if !self.signatures.is_empty() && !self.signatures.contains(signature) {
            return false;
        }
        for (fact_key, expected) in &self.facts_equals {
            if row.string_facts.get(fact_key) != Some(expected) {
                return false;
            }
        }
        true
    }
}

/// One evidence-backed discrepancy disposition entry in a ledger.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispositionEntry {
    /// Stable unique entry identifier within the ledger.
    pub id: String,
    /// Canonical cause identifier defined by the active [`DisagreementTaxonomy`].
    pub cause: String,
    /// Narrow selector identifying the governed rows.
    pub selector: DiscrepancySelector,
    /// Verified mechanism and evidence anchors.
    pub evidence: DispositionEvidence,
    /// Mandatory explicit expiration policy when underlying sources change.
    pub expires_on_source_change: bool,
    /// Optional pinned live values (sufficient live binding only for single-row `row_ids` selectors).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned: Option<PinnedValues>,
    /// Cryptographic selector population binding (required on all multi-row / pattern selectors).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selector_binding: Option<SelectorBinding>,
}

impl DispositionEntry {
    /// Validates this entry against `taxonomy`, requiring source expiry, verifiable evidence,
    /// and a cryptographic selector digest binding.
    ///
    /// # Errors
    /// Refuses blank IDs, unknown causes, universal selectors, unbacked evidence, disabled source
    /// expiry (`expires_on_source_change == false`), or missing `selector_binding`.
    pub fn validate(&self, taxonomy: &DisagreementTaxonomy) -> Result<()> {
        if self.id.trim().is_empty() {
            return Err(Error::refusal(
                "invalid_disposition",
                "disposition entry `id` must not be empty",
            ));
        }
        let _ = taxonomy.blocks(&self.cause)?;
        self.selector.validate()?;
        self.evidence.validate()?;
        if !self.expires_on_source_change {
            return Err(Error::refusal(
                "invalid_disposition",
                format!(
                    "disposition entry `{}` must set `expires_on_source_change = true`",
                    self.id
                ),
            ));
        }
        if let Some(pinned) = &self.pinned {
            pinned.validate()?;
        }
        let Some(binding) = &self.selector_binding else {
            return Err(Error::refusal(
                "invalid_disposition",
                format!(
                    "disposition entry `{}` must carry a cryptographic `selector_binding`",
                    self.id
                ),
            ));
        };
        binding.validate()?;
        Ok(())
    }
}

/// Schema-validated ledger of visual-review and discrepancy dispositions for one dataset.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispositionLedger {
    /// Must equal [`DISPOSITION_LEDGER_SCHEMA`].
    pub schema_version: String,
    /// Dataset or comparison suite governed by this ledger.
    pub dataset: String,
    /// Immutable source reference (40-hex commit or 64-hex SHA-256 digest) active when authored.
    pub source_ref: String,
    /// Ordered disposition entries with unique IDs.
    pub entries: Vec<DispositionEntry>,
}

impl DispositionLedger {
    /// Parses and validates a disposition ledger from strict JSON text.
    ///
    /// # Errors
    /// Refuses duplicate keys, deep nesting, unknown fields, or ledger invariant violations.
    pub fn from_json_str(raw: &str, taxonomy: &DisagreementTaxonomy) -> Result<Self> {
        let ledger: Self = parse_json_str(raw)?;
        ledger.validate(taxonomy)?;
        Ok(ledger)
    }

    /// Parses and validates a disposition ledger from strict JSON UTF-8 bytes.
    ///
    /// # Errors
    /// Refuses invalid UTF-8, duplicate keys, deep nesting, unknown fields, or ledger violations.
    pub fn from_json_slice(raw: &[u8], taxonomy: &DisagreementTaxonomy) -> Result<Self> {
        let ledger: Self = parse_json_slice(raw)?;
        ledger.validate(taxonomy)?;
        Ok(ledger)
    }

    /// Validates ledger metadata, pinned `source_ref`, unique IDs, and every entry.
    ///
    /// # Errors
    /// Refuses schema drift, unpinned `source_ref`, duplicate entry IDs, or invalid entries.
    pub fn validate(&self, taxonomy: &DisagreementTaxonomy) -> Result<()> {
        taxonomy.validate()?;
        if self.schema_version != DISPOSITION_LEDGER_SCHEMA {
            return Err(Error::refusal(
                "invalid_disposition",
                format!(
                    "expected disposition ledger schema `{DISPOSITION_LEDGER_SCHEMA}`, got `{}`",
                    self.schema_version
                ),
            ));
        }
        if self.dataset.trim().is_empty() {
            return Err(Error::refusal(
                "invalid_disposition",
                "disposition ledger `dataset` must not be empty",
            ));
        }
        if !valid_source_pin(&self.source_ref) {
            return Err(Error::refusal(
                "invalid_disposition",
                "disposition ledger `source_ref` must be a 40-hex commit SHA or 64-hex SHA-256 digest",
            ));
        }
        let mut seen_ids = BTreeSet::new();
        for entry in &self.entries {
            if !seen_ids.insert(entry.id.as_str()) {
                return Err(Error::refusal(
                    "invalid_disposition",
                    format!("duplicate disposition entry id `{}`", entry.id),
                ));
            }
            entry.validate(taxonomy)?;
        }
        Ok(())
    }
}

/// One observed discrepancy row evaluated against a [`DispositionLedger`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscrepancyRow {
    /// Stable unique identifier for this discrepancy row.
    pub row_id: String,
    /// Disagreed field or concept identifier.
    pub field: String,
    /// Optional left-side numeric value.
    #[serde(default)]
    pub left: Option<f64>,
    /// Optional right-side numeric value.
    #[serde(default)]
    pub right: Option<f64>,
    /// Optional numeric facts exposed to `row_arithmetic` as `facts.<name>`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub numeric_facts: BTreeMap<String, f64>,
    /// Optional categorical facts matched by `DiscrepancySelector::facts_equals`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub string_facts: BTreeMap<String, String>,
    /// Optional external mismatch signature for signature-population matching only;
    /// exact-row bindings always hash live facts directly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
}

impl DiscrepancyRow {
    fn validate(&self) -> Result<()> {
        if self.row_id.trim().is_empty() || self.field.trim().is_empty() {
            return Err(Error::refusal(
                "invalid_disposition",
                "discrepancy row `row_id` and `field` must be non-empty",
            ));
        }
        if let Some(sig) = &self.signature
            && sig.trim().is_empty()
        {
            return Err(Error::refusal(
                "invalid_disposition",
                format!("discrepancy row `{}` has blank `signature`", self.row_id),
            ));
        }
        if let Some(v) = self.left
            && !v.is_finite()
        {
            return Err(Error::refusal(
                "invalid_disposition",
                format!("discrepancy row `{}` has non-finite `left`", self.row_id),
            ));
        }
        if let Some(v) = self.right
            && !v.is_finite()
        {
            return Err(Error::refusal(
                "invalid_disposition",
                format!("discrepancy row `{}` has non-finite `right`", self.row_id),
            ));
        }
        for (name, value) in &self.numeric_facts {
            if !value.is_finite() {
                return Err(Error::refusal(
                    "invalid_disposition",
                    format!(
                        "discrepancy row `{}` has non-finite numeric fact `{name}`",
                        self.row_id
                    ),
                ));
            }
        }
        Ok(())
    }

    fn arithmetic_vars(&self) -> Result<BTreeMap<String, f64>> {
        let mut vars = BTreeMap::new();
        if let Some(left) = self.left {
            ensure_finite_step(left, "left")?;
            vars.insert("left".to_string(), left);
        }
        if let Some(right) = self.right {
            ensure_finite_step(right, "right")?;
            vars.insert("right".to_string(), right);
        }
        if let (Some(left), Some(right)) = (self.left, self.right) {
            let diff = left - right;
            ensure_finite_step(diff, "difference")?;
            vars.insert("difference".to_string(), diff);
        }
        for (name, value) in &self.numeric_facts {
            ensure_finite_step(*value, name)?;
            vars.insert(format!("facts.{name}"), *value);
        }
        Ok(vars)
    }
}

fn canonical_float(value: Option<f64>) -> Result<serde_json::Value> {
    match value {
        None => Ok(serde_json::Value::Null),
        Some(v) => {
            if !v.is_finite() {
                return Err(Error::refusal(
                    "invalid_disposition",
                    "cannot canonicalize non-finite float value",
                ));
            }
            let normalized = if v == 0.0 { 0.0 } else { v };
            serde_json::Number::from_f64(normalized)
                .map(serde_json::Value::Number)
                .ok_or_else(|| {
                    Error::refusal(
                        "invalid_disposition",
                        "failed to encode finite float into JSON",
                    )
                })
        }
    }
}

fn canonical_numeric_facts(
    facts: &BTreeMap<String, f64>,
) -> Result<serde_json::Map<String, serde_json::Value>> {
    let mut out = serde_json::Map::new();
    for (k, v) in facts {
        out.insert(k.clone(), canonical_float(Some(*v))?);
    }
    Ok(out)
}

/// Computes the canonical 64-hex SHA-256 signature strictly from live scalar fields and facts.
///
/// Never bypassed by a pre-stamped [`DiscrepancyRow::signature`].
///
/// # Errors
/// Refuses rows with invalid metadata or non-finite numeric fields.
pub fn canonical_row_signature(row: &DiscrepancyRow) -> Result<String> {
    row.validate()?;
    let delta = match (row.left, row.right) {
        (Some(l), Some(r)) => Some(l - r),
        _ => None,
    };
    let payload = serde_json::json!({
        "delta": canonical_float(delta)?,
        "field": row.field,
        "left": canonical_float(row.left)?,
        "numeric_facts": canonical_numeric_facts(&row.numeric_facts)?,
        "right": canonical_float(row.right)?,
        "string_facts": row.string_facts,
    });
    let bytes = serde_json::to_vec(&payload)
        .map_err(|err| Error::refusal("invalid_disposition", err.to_string()))?;
    Ok(sha256_hex(&bytes))
}

/// Returns the row's mismatch signature for signature-selector matching (`stamped` if present,
/// otherwise [`canonical_row_signature`]).
///
/// # Errors
/// Refuses rows with invalid metadata or non-finite numeric fields.
pub fn mismatch_signature(row: &DiscrepancyRow) -> Result<String> {
    row.validate()?;
    if let Some(stamped) = &row.signature {
        return Ok(stamped.clone());
    }
    canonical_row_signature(row)
}

/// Computes the canonical 64-hex SHA-256 digest over a selected set of rows.
///
/// Always hashes live `numeric_facts`, `string_facts`, scalar values, and [`canonical_row_signature`]
/// directly so a pre-stamped [`DiscrepancyRow::signature`] can never mask fact drift.
///
/// # Errors
/// Refuses rows with non-finite numeric fields or invalid metadata.
pub fn selected_rows_sha256(rows: &[&DiscrepancyRow]) -> Result<String> {
    let mut canonical_rows = Vec::with_capacity(rows.len());
    for row in rows {
        row.validate()?;
        let live_sig = canonical_row_signature(row)?;
        canonical_rows.push((
            row.row_id.as_str(),
            row.field.as_str(),
            serde_json::json!({
                "canonical_signature": live_sig,
                "field": row.field,
                "left": canonical_float(row.left)?,
                "numeric_facts": canonical_numeric_facts(&row.numeric_facts)?,
                "right": canonical_float(row.right)?,
                "row_id": row.row_id,
                "stamped_signature": row.signature,
                "string_facts": row.string_facts,
            }),
        ));
    }
    canonical_rows.sort_by(|a, b| a.0.cmp(b.0).then_with(|| a.1.cmp(b.1)));
    let array: Vec<serde_json::Value> = canonical_rows.into_iter().map(|(_, _, v)| v).collect();
    let bytes = serde_json::to_vec(&array)
        .map_err(|err| Error::refusal("invalid_disposition", err.to_string()))?;
    Ok(sha256_hex(&bytes))
}

/// Computes the canonical 64-hex SHA-256 digest over selected rows' `(signature, multiplicity)` pairs.
///
/// # Errors
/// Refuses rows with non-finite numeric fields.
pub fn signature_population_sha256_of(rows: &[&DiscrepancyRow]) -> Result<String> {
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for row in rows {
        let sig = mismatch_signature(row)?;
        *counts.entry(sig).or_insert(0) += 1;
    }
    let bytes = serde_json::to_vec(&counts)
        .map_err(|err| Error::refusal("invalid_disposition", err.to_string()))?;
    Ok(sha256_hex(&bytes))
}

/// Reason a disposition entry expired instead of silently classifying drifted rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpiryReason {
    /// Trusted `current_source_ref` changed relative to `ledger.source_ref` while `expires_on_source_change` is true.
    SourceRefChanged,
    /// Cryptographic `selector_binding` no longer matched the live row population.
    SelectorBindingViolated,
    /// At least one selected row failed a `row_arithmetic` claim.
    RowArithmeticFailed,
    /// At least one selected row drifted from `pinned` values while `expires_on_source_change` is true.
    PinnedValuesChanged,
    /// Selector matched zero live rows.
    NoLiveRows,
}

/// One row's final classification after applying a disposition ledger.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowClassification {
    /// Discrepancy row identifier.
    pub row_id: String,
    /// Assigned disposition entry ID, or `None` when unclassified or expired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_id: Option<String>,
    /// Resolved canonical cause identifier (`unclassified` when unowned or expired).
    pub cause: String,
    /// Whether this row blocks acceptance under the active taxonomy.
    pub blocks: bool,
}

/// Conserved summary counts and assignments produced by [`apply_dispositions`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppliedDispositions {
    /// Trusted current source reference evaluated during application.
    pub current_source_ref: String,
    /// Ledger source reference pinned when dispositions were authored.
    pub ledger_source_ref: String,
    /// Total live discrepancy rows evaluated.
    pub total_rows: usize,
    /// Rows assigned to a live, non-expired disposition entry.
    pub classified_rows: usize,
    /// Rows left unclassified (including rows returned from expired entries).
    pub unclassified_rows: usize,
    /// Rows whose final cause sets `blocks = true`.
    pub blocking_rows: usize,
    /// Rows whose final cause sets `blocks = false`.
    pub non_blocking_rows: usize,
    /// Expired ledger entries keyed by entry ID.
    pub expired_entries: BTreeMap<String, ExpiryReason>,
    /// Final per-row classifications ordered by `row_id`.
    pub assignments: Vec<RowClassification>,
    /// Canonical 64-hex SHA-256 over the source pins, expired entries, and final row assignments.
    pub assignment_sha256: String,
}

impl AppliedDispositions {
    /// Returns the sorted set of blocking row IDs that prevent acceptance.
    pub fn blocking_row_ids(&self) -> BTreeSet<String> {
        self.assignments
            .iter()
            .filter(|row| row.blocks)
            .map(|row| row.row_id.clone())
            .collect()
    }
}

/// Applies `ledger` to live `rows` under `taxonomy` against trusted `current_source_ref`.
///
/// Conservation refuses any live discrepancy row matched by more than one disposition entry
/// (`"disposition_conservation"`). Any entry with `expires_on_source_change = true` immediately
/// expires with [`ExpiryReason::SourceRefChanged`] whenever `current_source_ref != ledger.source_ref`,
/// even when live rows are numerically identical. Expired entries do not classify rows; their rows
/// fall back to the blocking `unclassified` cause.
///
/// # Errors
/// Refuses invalid ledgers, malformed `current_source_ref`, duplicate live `row_id`s, or
/// multi-entry row overlap.
pub fn apply_dispositions(
    ledger: &DispositionLedger,
    current_source_ref: &str,
    rows: &[DiscrepancyRow],
    taxonomy: &DisagreementTaxonomy,
) -> Result<AppliedDispositions> {
    ledger.validate(taxonomy)?;
    if !valid_source_pin(current_source_ref) {
        return Err(Error::refusal(
            "invalid_disposition",
            "current_source_ref must be a 40-hex commit SHA or 64-hex SHA-256 digest",
        ));
    }

    let mut seen_row_ids = BTreeSet::new();
    let mut signatures = Vec::with_capacity(rows.len());
    for row in rows {
        row.validate()?;
        if !seen_row_ids.insert(row.row_id.as_str()) {
            return Err(Error::refusal(
                "invalid_disposition",
                format!("duplicate live discrepancy row_id `{}`", row.row_id),
            ));
        }
        signatures.push(mismatch_signature(row)?);
    }

    // Track ownership across all entries for strict conservation before checking expiration.
    let mut row_owners: BTreeMap<usize, Vec<&str>> = BTreeMap::new();
    let mut entry_matches: Vec<Vec<usize>> = Vec::with_capacity(ledger.entries.len());
    for entry in &ledger.entries {
        let mut matched_indices = Vec::new();
        for (idx, row) in rows.iter().enumerate() {
            if entry.selector.matches(row, &signatures[idx]) {
                matched_indices.push(idx);
                row_owners.entry(idx).or_default().push(entry.id.as_str());
            }
        }
        entry_matches.push(matched_indices);
    }

    for (row_idx, owners) in &row_owners {
        if owners.len() > 1 {
            return Err(Error::refusal(
                "disposition_conservation",
                format!(
                    "discrepancy row `{}` matched multiple disposition entries: {}",
                    rows[*row_idx].row_id,
                    owners.join(", ")
                ),
            ));
        }
    }

    let source_changed = ledger.source_ref != current_source_ref;
    let mut expired_entries = BTreeMap::new();
    let mut active_assignment: BTreeMap<usize, (&str, &str)> = BTreeMap::new();

    for (entry, matched_indices) in ledger.entries.iter().zip(entry_matches.iter()) {
        if entry.expires_on_source_change && source_changed {
            expired_entries.insert(entry.id.clone(), ExpiryReason::SourceRefChanged);
            continue;
        }
        if matched_indices.is_empty() {
            expired_entries.insert(entry.id.clone(), ExpiryReason::NoLiveRows);
            continue;
        }
        let matched_rows: Vec<&DiscrepancyRow> =
            matched_indices.iter().map(|idx| &rows[*idx]).collect();

        if let Some(binding) = &entry.selector_binding
            && !binding.matches_rows(&matched_rows)?
        {
            expired_entries.insert(entry.id.clone(), ExpiryReason::SelectorBindingViolated);
            continue;
        }

        let mut row_arith_failed = false;
        for claim in &entry.evidence.row_arithmetic {
            for row in &matched_rows {
                match claim.matches_row(row) {
                    Ok(true) => {}
                    Ok(false) | Err(_) => {
                        row_arith_failed = true;
                        break;
                    }
                }
            }
            if row_arith_failed {
                break;
            }
        }
        if row_arith_failed {
            expired_entries.insert(entry.id.clone(), ExpiryReason::RowArithmeticFailed);
            continue;
        }

        if let Some(pinned) = &entry.pinned {
            let mut pin_drifted = false;
            for row in &matched_rows {
                if !pinned.matches_row(row)? {
                    pin_drifted = true;
                    break;
                }
            }
            if pin_drifted {
                expired_entries.insert(entry.id.clone(), ExpiryReason::PinnedValuesChanged);
                continue;
            }
        }

        for idx in matched_indices {
            active_assignment.insert(*idx, (entry.id.as_str(), entry.cause.as_str()));
        }
    }

    let mut assignments = Vec::with_capacity(rows.len());
    let mut classified_rows = 0usize;
    let mut unclassified_rows = 0usize;
    let mut blocking_rows = 0usize;
    let mut non_blocking_rows = 0usize;

    for (idx, row) in rows.iter().enumerate() {
        let (entry_id, cause) = match active_assignment.get(&idx) {
            Some((entry_id, cause)) => {
                classified_rows += 1;
                (Some((*entry_id).to_string()), (*cause).to_string())
            }
            None => {
                unclassified_rows += 1;
                (None, UNCLASSIFIED_CAUSE_ID.to_string())
            }
        };
        let blocks = taxonomy.blocks(&cause)?;
        if blocks {
            blocking_rows += 1;
        } else {
            non_blocking_rows += 1;
        }
        assignments.push(RowClassification {
            row_id: row.row_id.clone(),
            entry_id,
            cause,
            blocks,
        });
    }
    assignments.sort_by(|a, b| a.row_id.cmp(&b.row_id));

    let total_rows = rows.len();
    debug_assert_eq!(classified_rows + unclassified_rows, total_rows);
    debug_assert_eq!(blocking_rows + non_blocking_rows, total_rows);

    let digest_payload = serde_json::json!({
        "assignments": &assignments,
        "current_source_ref": current_source_ref,
        "expired_entries": &expired_entries,
        "ledger_source_ref": &ledger.source_ref,
    });
    let assignment_bytes = serde_json::to_vec(&digest_payload)
        .map_err(|err| Error::refusal("invalid_disposition", err.to_string()))?;
    let assignment_sha256 = sha256_hex(&assignment_bytes);

    Ok(AppliedDispositions {
        current_source_ref: current_source_ref.to_string(),
        ledger_source_ref: ledger.source_ref.clone(),
        total_rows,
        classified_rows,
        unclassified_rows,
        blocking_rows,
        non_blocking_rows,
        expired_entries,
        assignments,
        assignment_sha256,
    })
}

/// One pinned item inside a bidirectional shrink-only unresolved ratchet.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnresolvedEntry {
    /// Stable identifier of the currently unresolved item.
    pub id: String,
    /// Brief explanation of why this item remains unresolved.
    pub reason: String,
    /// Exact 40-hex commit SHA or 64-hex SHA-256 artifact pin justifying this baseline entry.
    pub pinned_ref: String,
}

/// Bidirectional shrink-only baseline of known unresolved discrepancies.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnresolvedRatchet {
    /// Must equal [`UNRESOLVED_RATCHET_SCHEMA`].
    pub schema_version: String,
    /// Scope or suite covered by this ratchet.
    pub scope: String,
    /// Pinned unresolved items (strictly unique by `id`).
    pub entries: Vec<UnresolvedEntry>,
}

/// Bidirectional comparison result between a pinned ratchet and live unresolved IDs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RatchetOutcome {
    /// Newly observed unresolved IDs absent from the ratchet (regression).
    pub new_misses: BTreeSet<String>,
    /// Pinned IDs no longer unresolved (stale ratchet entry that must be removed).
    pub stale_resolved: BTreeSet<String>,
    /// Pinned IDs that remain unresolved.
    pub remaining: BTreeSet<String>,
}

impl RatchetOutcome {
    /// Returns `true` when neither regressions nor stale resolved entries exist.
    pub fn is_clean(&self) -> bool {
        self.new_misses.is_empty() && self.stale_resolved.is_empty()
    }
}

impl UnresolvedRatchet {
    /// Parses and validates an unresolved ratchet from strict JSON text.
    ///
    /// # Errors
    /// Refuses duplicate keys, deep nesting, unknown fields, or malformed entries.
    pub fn from_json_str(raw: &str) -> Result<Self> {
        let ratchet: Self = parse_json_str(raw)?;
        ratchet.validate()?;
        Ok(ratchet)
    }

    /// Validates schema version, scope, unique IDs, and 40-hex/64-hex entry pins.
    ///
    /// # Errors
    /// Refuses schema mismatches, duplicate IDs, blank reasons, or unpinned references.
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != UNRESOLVED_RATCHET_SCHEMA {
            return Err(Error::refusal(
                "invalid_disposition",
                format!(
                    "expected unresolved ratchet schema `{UNRESOLVED_RATCHET_SCHEMA}`, got `{}`",
                    self.schema_version
                ),
            ));
        }
        if self.scope.trim().is_empty() {
            return Err(Error::refusal(
                "invalid_disposition",
                "unresolved ratchet `scope` must not be empty",
            ));
        }
        let mut seen = BTreeSet::new();
        for entry in &self.entries {
            if entry.id.trim().is_empty() || entry.reason.trim().is_empty() {
                return Err(Error::refusal(
                    "invalid_disposition",
                    "unresolved ratchet entry `id` and `reason` must not be empty",
                ));
            }
            if !valid_source_pin(&entry.pinned_ref) {
                return Err(Error::refusal(
                    "invalid_disposition",
                    format!(
                        "unresolved ratchet entry `{}` `pinned_ref` must be a 40-hex commit or 64-hex SHA-256",
                        entry.id
                    ),
                ));
            }
            if !seen.insert(entry.id.as_str()) {
                return Err(Error::refusal(
                    "invalid_disposition",
                    format!("duplicate unresolved ratchet entry id `{}`", entry.id),
                ));
            }
        }
        Ok(())
    }

    /// Computes both new misses and stale resolved entries against `observed_unresolved`.
    ///
    /// # Errors
    /// Refuses invalid ratchet definitions.
    pub fn check(&self, observed_unresolved: &BTreeSet<String>) -> Result<RatchetOutcome> {
        self.validate()?;
        let pinned: BTreeSet<String> = self.entries.iter().map(|e| e.id.clone()).collect();
        let new_misses = observed_unresolved.difference(&pinned).cloned().collect();
        let stale_resolved = pinned.difference(observed_unresolved).cloned().collect();
        let remaining = pinned.intersection(observed_unresolved).cloned().collect();
        Ok(RatchetOutcome {
            new_misses,
            stale_resolved,
            remaining,
        })
    }

    /// Enforces the bidirectional shrink-only ratchet, failing closed on regressions OR stale entries.
    ///
    /// # Errors
    /// Returns `"unresolved_ratchet_regression"` on new misses or `"unresolved_ratchet_stale"`
    /// when previously pinned entries are now resolved and must be shrunk out.
    pub fn enforce(&self, observed_unresolved: &BTreeSet<String>) -> Result<RatchetOutcome> {
        let outcome = self.check(observed_unresolved)?;
        if !outcome.new_misses.is_empty() {
            let items: Vec<&str> = outcome.new_misses.iter().map(String::as_str).collect();
            return Err(Error::refusal(
                "unresolved_ratchet_regression",
                format!(
                    "new unresolved discrepancies detected: {}",
                    items.join(", ")
                ),
            ));
        }
        if !outcome.stale_resolved.is_empty() {
            let items: Vec<&str> = outcome.stale_resolved.iter().map(String::as_str).collect();
            return Err(Error::refusal(
                "unresolved_ratchet_stale",
                format!(
                    "resolved items still present in shrink-only ratchet (remove them): {}",
                    items.join(", ")
                ),
            ));
        }
        Ok(outcome)
    }

    /// Produces a shrunk ratchet restricted to `remaining_unresolved`, refusing any expansion.
    ///
    /// # Errors
    /// Returns `"unresolved_ratchet_regression"` if `remaining_unresolved` introduces any new ID.
    pub fn shrink_to(&self, remaining_unresolved: &BTreeSet<String>) -> Result<Self> {
        let outcome = self.check(remaining_unresolved)?;
        if !outcome.new_misses.is_empty() {
            let items: Vec<&str> = outcome.new_misses.iter().map(String::as_str).collect();
            return Err(Error::refusal(
                "unresolved_ratchet_regression",
                format!(
                    "shrink-only ratchet cannot add new unresolved entries: {}",
                    items.join(", ")
                ),
            ));
        }
        let entries = self
            .entries
            .iter()
            .filter(|entry| remaining_unresolved.contains(&entry.id))
            .cloned()
            .collect();
        Ok(Self {
            schema_version: self.schema_version.clone(),
            scope: self.scope.clone(),
            entries,
        })
    }
}

/// Verifies a candidate ratchet transition against an independently selected `trusted_prior` baseline.
///
/// Enforces the CI shrink-only invariant end-to-end:
/// 1. `candidate` must share `trusted_prior.scope` and cannot add any ID absent from `trusted_prior`
///    (preventing a branch from expanding its own baseline to hide a regression).
/// 2. `candidate` must cleanly match `observed_unresolved` with zero `new_misses` and zero
///    `stale_resolved` entries.
///
/// # Errors
/// Returns `"invalid_disposition"` on invalid ratchets or scope mismatch,
/// `"unresolved_ratchet_regression"` on baseline expansion or new unresolved items, or
/// `"unresolved_ratchet_stale"` when resolved items were not pruned from `candidate`.
pub fn verify_ratchet_transition(
    trusted_prior: &UnresolvedRatchet,
    candidate: &UnresolvedRatchet,
    observed_unresolved: &BTreeSet<String>,
) -> Result<RatchetOutcome> {
    trusted_prior.validate()?;
    candidate.validate()?;
    if trusted_prior.scope != candidate.scope {
        return Err(Error::refusal(
            "invalid_disposition",
            format!(
                "candidate ratchet scope `{}` does not match trusted prior scope `{}`",
                candidate.scope, trusted_prior.scope
            ),
        ));
    }
    let prior_ids: BTreeSet<&str> = trusted_prior
        .entries
        .iter()
        .map(|e| e.id.as_str())
        .collect();
    let added: Vec<&str> = candidate
        .entries
        .iter()
        .map(|e| e.id.as_str())
        .filter(|id| !prior_ids.contains(id))
        .collect();
    if !added.is_empty() {
        return Err(Error::refusal(
            "unresolved_ratchet_regression",
            format!(
                "candidate ratchet expands beyond trusted prior baseline: {}",
                added.join(", ")
            ),
        ));
    }
    candidate.enforce(observed_unresolved)
}

/// Reads persisted prior and candidate ratchet JSON files via symlink-refusing bounded custody I/O
/// and enforces [`verify_ratchet_transition`] against live `observed_unresolved` IDs.
///
/// # Errors
/// Refuses symlink/path violations, oversize files, duplicate JSON keys, baseline expansion,
/// new unresolved regressions, or stale resolved entries.
pub fn enforce_ratchet_files(
    trusted_prior_path: &std::path::Path,
    candidate_path: &std::path::Path,
    observed_unresolved: &BTreeSet<String>,
    max_bytes: usize,
) -> Result<RatchetOutcome> {
    let prior_bytes = crate::storage::custody_fs::read_regular_file_nofollow_bounded(
        trusted_prior_path,
        max_bytes,
    )?;
    let candidate_bytes =
        crate::storage::custody_fs::read_regular_file_nofollow_bounded(candidate_path, max_bytes)?;
    let prior_str = std::str::from_utf8(&prior_bytes)
        .map_err(|err| Error::refusal("invalid_json", format!("prior ratchet UTF-8: {err}")))?;
    let candidate_str = std::str::from_utf8(&candidate_bytes)
        .map_err(|err| Error::refusal("invalid_json", format!("candidate ratchet UTF-8: {err}")))?;
    let trusted_prior = UnresolvedRatchet::from_json_str(prior_str)?;
    let candidate = UnresolvedRatchet::from_json_str(candidate_str)?;
    verify_ratchet_transition(&trusted_prior, &candidate, observed_unresolved)
}

/// Epistemic provenance of one acceptance premise.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceMode {
    /// Independently re-executed and hashed from retained inputs and outputs.
    Computed,
    /// Asserted from an external report, manual visual review, or uncomputed attestation.
    Attested,
}

/// Provenance pin attached to an acceptance premise.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptEvidencePin {
    /// Required 64-hex SHA-256 digest for `Computed` premises; optional for `Attested`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_sha256: Option<String>,
    /// Required source label for `Attested` premises (e.g. reviewer or upstream report).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Required 40-hex commit or 64-hex digest pinning the attested source snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_commit: Option<String>,
}

/// One premise contributing to an acceptance receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptancePremise {
    /// Unique premise identifier within the receipt.
    pub id: String,
    /// Whether this premise was `Computed` or `Attested`.
    pub evidence_mode: EvidenceMode,
    /// Whether this check passed on its own terms.
    pub passed: bool,
    /// Required non-zero completed case count for passing `Computed` premises.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_cases: Option<usize>,
    /// Concise summary of what was checked.
    pub summary: String,
    /// Provenance pin matching `evidence_mode`.
    pub pin: ReceiptEvidencePin,
}

impl AcceptancePremise {
    /// Validates mode-specific pin and non-zero case requirements.
    ///
    /// # Errors
    /// Refuses blank IDs/summaries, computed premises without 64-hex `artifact_sha256` or
    /// `completed_cases`, passing computed premises with zero completed cases, or attested
    /// premises without `source` and pinned `source_commit`.
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() || self.summary.trim().is_empty() {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                "acceptance premise `id` and `summary` must not be empty",
            ));
        }
        match self.evidence_mode {
            EvidenceMode::Computed => {
                let Some(digest) = &self.pin.artifact_sha256 else {
                    return Err(Error::refusal(
                        "invalid_acceptance_receipt",
                        format!("computed premise `{}` requires `artifact_sha256`", self.id),
                    ));
                };
                if !valid_artifact_sha256(digest) {
                    return Err(Error::refusal(
                        "invalid_acceptance_receipt",
                        format!(
                            "computed premise `{}` has invalid 64-hex `artifact_sha256`",
                            self.id
                        ),
                    ));
                }
                let Some(cases) = self.completed_cases else {
                    return Err(Error::refusal(
                        "invalid_acceptance_receipt",
                        format!(
                            "computed premise `{}` requires explicit `completed_cases`",
                            self.id
                        ),
                    ));
                };
                if self.passed && cases == 0 {
                    return Err(Error::refusal(
                        "invalid_acceptance_receipt",
                        format!(
                            "computed premise `{}` cannot pass with zero completed cases",
                            self.id
                        ),
                    ));
                }
            }
            EvidenceMode::Attested => {
                let source = self.pin.source.as_deref().unwrap_or("").trim();
                let commit = self.pin.source_commit.as_deref().unwrap_or("");
                if source.is_empty() {
                    return Err(Error::refusal(
                        "invalid_acceptance_receipt",
                        format!(
                            "attested premise `{}` requires a non-empty `source`",
                            self.id
                        ),
                    ));
                }
                if !valid_source_pin(commit) {
                    return Err(Error::refusal(
                        "invalid_acceptance_receipt",
                        format!(
                            "attested premise `{}` requires a 40-hex commit or 64-hex SHA-256 `source_commit`",
                            self.id
                        ),
                    ));
                }
                if let Some(digest) = &self.pin.artifact_sha256
                    && !valid_artifact_sha256(digest)
                {
                    return Err(Error::refusal(
                        "invalid_acceptance_receipt",
                        format!(
                            "attested premise `{}` has invalid optional `artifact_sha256`",
                            self.id
                        ),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Trusted locally executed check bound to an exact target digest, retained artifact bytes,
/// and measured execution counts.
///
/// Pass status is never caller-supplied as an unchecked boolean: [`Self::passed`] is derived
/// strictly from `completed_cases > 0 && failed_cases == 0 && error_cases == 0`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedExecutionCheck {
    id: String,
    summary: String,
    target_digest: String,
    artifact_sha256: String,
    completed_cases: usize,
    failed_cases: usize,
    error_cases: usize,
}

impl VerifiedExecutionCheck {
    /// Records one locally executed verification check bound to `target_digest` and hashes its
    /// retained `artifact_bytes` directly.
    ///
    /// # Errors
    /// Refuses blank IDs/summaries, malformed 64-hex `target_digest`, or empty `artifact_bytes`.
    pub fn record(
        id: impl Into<String>,
        summary: impl Into<String>,
        target_digest: impl Into<String>,
        artifact_bytes: &[u8],
        completed_cases: usize,
        failed_cases: usize,
        error_cases: usize,
    ) -> Result<Self> {
        let id = id.into();
        let summary = summary.into();
        let target_digest = target_digest.into();
        if id.trim().is_empty() || summary.trim().is_empty() {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                "verified execution check `id` and `summary` must not be empty",
            ));
        }
        if !valid_artifact_sha256(&target_digest) {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                "verified execution check `target_digest` must be a 64-char lowercase hex SHA-256",
            ));
        }
        if artifact_bytes.is_empty() {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                format!(
                    "verified execution check `{id}` must supply non-empty retained artifact bytes"
                ),
            ));
        }
        Ok(Self {
            id,
            summary,
            target_digest,
            artifact_sha256: sha256_hex(artifact_bytes),
            completed_cases,
            failed_cases,
            error_cases,
        })
    }

    /// Returns the check identifier.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns the check summary.
    pub fn summary(&self) -> &str {
        &self.summary
    }

    /// Returns the 64-hex target digest this check was executed against.
    pub fn target_digest(&self) -> &str {
        &self.target_digest
    }

    /// Returns the 64-hex SHA-256 of the retained artifact bytes hashed during recording.
    pub fn artifact_sha256(&self) -> &str {
        &self.artifact_sha256
    }

    /// Returns the count of completed cases/comparisons executed by this check.
    pub fn completed_cases(&self) -> usize {
        self.completed_cases
    }

    /// Returns the count of failed cases observed by this check.
    pub fn failed_cases(&self) -> usize {
        self.failed_cases
    }

    /// Returns the count of execution errors observed by this check.
    pub fn error_cases(&self) -> usize {
        self.error_cases
    }

    /// Returns `true` strictly when at least one case completed with zero failures and zero errors.
    pub fn passed(&self) -> bool {
        self.completed_cases > 0 && self.failed_cases == 0 && self.error_cases == 0
    }
}

/// Certification state for an acceptance receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CertificationState {
    /// Every required premise was computed against non-zero cases, passed, and zero blockers remain.
    Certified,
    /// All premises were computed, but at least one premise failed, ran zero cases, or a blocker remains.
    Uncertified,
    /// Certification is unavailable because no premises exist or at least one premise is attested.
    Unavailable,
}

/// Machine-checked certification verdict inside an [`AcceptanceReceipt`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CertifiedVerdict {
    /// Three-valued certification state (`certified`, `uncertified`, `unavailable`).
    pub state: CertificationState,
    /// Boolean certification flag; strictly `true` only when `state == Certified`.
    pub value: bool,
    /// Canonical plain-language reason derived deterministically from the evaluated state.
    pub reason: String,
}

fn collect_trusted_blockers(
    dispositions: &AppliedDispositions,
    ratchet: Option<&RatchetOutcome>,
) -> BTreeSet<String> {
    let mut blockers = dispositions.blocking_row_ids();
    if let Some(outcome) = ratchet {
        for id in &outcome.new_misses {
            blockers.insert(format!("ratchet:new:{id}"));
        }
        for id in &outcome.stale_resolved {
            blockers.insert(format!("ratchet:stale:{id}"));
        }
    }
    blockers
}

fn derive_verdict(
    premises: &[AcceptancePremise],
    open_blockers: &BTreeSet<String>,
) -> Result<(usize, usize, CertifiedVerdict)> {
    let mut seen = BTreeSet::new();
    let mut computed_count = 0usize;
    let mut attested_count = 0usize;
    let mut failed_ids = Vec::new();
    let mut attested_ids = Vec::new();

    for premise in premises {
        if !seen.insert(premise.id.as_str()) {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                format!("duplicate acceptance premise id `{}`", premise.id),
            ));
        }
        premise.validate()?;
        match premise.evidence_mode {
            EvidenceMode::Computed => computed_count += 1,
            EvidenceMode::Attested => {
                attested_count += 1;
                attested_ids.push(premise.id.as_str());
            }
        }
        if !premise.passed {
            failed_ids.push(premise.id.as_str());
        }
    }

    let verdict = if premises.is_empty() {
        CertifiedVerdict {
            state: CertificationState::Unavailable,
            value: false,
            reason: "certification unavailable without computed premises".to_string(),
        }
    } else if attested_count > 0 {
        CertifiedVerdict {
            state: CertificationState::Unavailable,
            value: false,
            reason: format!(
                "certification unavailable because attested premises never certify: {}",
                attested_ids.join(", ")
            ),
        }
    } else if !failed_ids.is_empty() {
        CertifiedVerdict {
            state: CertificationState::Uncertified,
            value: false,
            reason: format!("computed premises failed: {}", failed_ids.join(", ")),
        }
    } else if !open_blockers.is_empty() {
        let blockers: Vec<&str> = open_blockers.iter().map(String::as_str).collect();
        CertifiedVerdict {
            state: CertificationState::Uncertified,
            value: false,
            reason: format!(
                "open blocking discrepancies remain: {}",
                blockers.join(", ")
            ),
        }
    } else {
        CertifiedVerdict {
            state: CertificationState::Certified,
            value: true,
            reason: format!(
                "all {computed_count} computed premises passed with zero open blockers"
            ),
        }
    };
    Ok((computed_count, attested_count, verdict))
}

/// Acceptance receipt enforcing strict separation between `computed` and `attested` premises.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptanceReceipt {
    /// Must equal [`ACCEPTANCE_RECEIPT_SCHEMA`].
    pub schema_version: String,
    /// Release, dataset, or corpus target evaluated by this receipt.
    pub target: String,
    /// Exact 64-hex SHA-256 digest binding this receipt to the evaluated target state.
    pub target_digest: String,
    /// Ordered acceptance premises with unique IDs.
    pub premises: Vec<AcceptancePremise>,
    /// Open blocking discrepancy or ratchet IDs derived from trusted evaluation.
    #[serde(default)]
    pub open_blockers: BTreeSet<String>,
    /// Number of `Computed` premises.
    pub computed_count: usize,
    /// Number of `Attested` premises.
    pub attested_count: usize,
    /// Derived certification verdict (attested premises NEVER certify).
    pub certified: CertifiedVerdict,
}

impl AcceptanceReceipt {
    /// Evaluates trusted local execution checks, optional attested premises, and live
    /// disposition/ratchet outcomes into a target-bound acceptance receipt.
    ///
    /// Derives every `Computed` premise's `passed`, `completed_cases`, and `artifact_sha256`
    /// directly from [`VerifiedExecutionCheck`] (bound to `target_digest`) and derives
    /// `open_blockers` directly from `dispositions` and `ratchet`.
    ///
    /// Attested premises NEVER certify: any attested premise (or zero premises) yields
    /// [`CertificationState::Unavailable`] with `value = false`.
    ///
    /// # Errors
    /// Refuses blank targets, malformed `target_digest`, cross-target checks, duplicate premise
    /// IDs, invalid attested pins, or non-attested entries passed in `attested_premises`.
    pub fn evaluate_trusted(
        target: impl Into<String>,
        target_digest: impl Into<String>,
        required_checks: &[VerifiedExecutionCheck],
        attested_premises: Vec<AcceptancePremise>,
        dispositions: &AppliedDispositions,
        ratchet: Option<&RatchetOutcome>,
    ) -> Result<Self> {
        let target = target.into();
        let target_digest = target_digest.into();
        if target.trim().is_empty() {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                "acceptance receipt `target` must not be empty",
            ));
        }
        if !valid_artifact_sha256(&target_digest) {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                "acceptance receipt `target_digest` must be a 64-char lowercase hex SHA-256",
            ));
        }

        let mut premises = Vec::with_capacity(required_checks.len() + attested_premises.len());
        for check in required_checks {
            if check.target_digest() != target_digest {
                return Err(Error::refusal(
                    "invalid_acceptance_receipt",
                    format!(
                        "verified execution check `{}` target_digest `{}` mismatches receipt target `{target_digest}`",
                        check.id(),
                        check.target_digest()
                    ),
                ));
            }
            premises.push(AcceptancePremise {
                id: check.id().to_string(),
                evidence_mode: EvidenceMode::Computed,
                passed: check.passed(),
                completed_cases: Some(check.completed_cases()),
                summary: check.summary().to_string(),
                pin: ReceiptEvidencePin {
                    artifact_sha256: Some(check.artifact_sha256().to_string()),
                    source: None,
                    source_commit: None,
                },
            });
        }
        for attested in attested_premises {
            if attested.evidence_mode != EvidenceMode::Attested {
                return Err(Error::refusal(
                    "invalid_acceptance_receipt",
                    format!(
                        "premise `{}` passed in `attested_premises` must have `evidence_mode = attested`",
                        attested.id
                    ),
                ));
            }
            premises.push(attested);
        }

        let open_blockers = collect_trusted_blockers(dispositions, ratchet);
        let (computed_count, attested_count, certified) =
            derive_verdict(&premises, &open_blockers)?;

        Ok(Self {
            schema_version: ACCEPTANCE_RECEIPT_SCHEMA.to_string(),
            target,
            target_digest,
            premises,
            open_blockers,
            computed_count,
            attested_count,
            certified,
        })
    }

    /// Parses a serialized acceptance receipt and checks wire-level structural consistency.
    ///
    /// Wire-only parsing checks internal consistency only; it does NOT independently verify
    /// that required checks ran and passed against the target or that blockers match live outputs.
    /// Call [`AcceptanceReceipt::verify_against_trusted`] before trusting any certification claim.
    ///
    /// # Errors
    /// Refuses duplicate keys, unknown fields, tampered counts, or inconsistent certification verdicts.
    pub fn from_json_str(raw: &str) -> Result<Self> {
        let receipt: Self = parse_json_str(raw)?;
        receipt.verify_structural_consistency()?;
        Ok(receipt)
    }

    /// Checks wire-level internal consistency of counts, pins, non-zero passing cases, state,
    /// boolean value, and canonical verdict reason.
    ///
    /// This check alone cannot establish external truth of self-reported `Computed` premises;
    /// callers accepting certification MUST call [`AcceptanceReceipt::verify_against_trusted`].
    ///
    /// # Errors
    /// Refuses schema drift, invalid target/premise pins, zero-case passing claims, mismatched
    /// counts, or any inconsistency in `certified.state`, `certified.value`, or `certified.reason`.
    pub fn verify_structural_consistency(&self) -> Result<()> {
        if self.schema_version != ACCEPTANCE_RECEIPT_SCHEMA {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                format!(
                    "expected acceptance receipt schema `{ACCEPTANCE_RECEIPT_SCHEMA}`, got `{}`",
                    self.schema_version
                ),
            ));
        }
        if self.target.trim().is_empty() {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                "acceptance receipt `target` must not be empty",
            ));
        }
        if !valid_artifact_sha256(&self.target_digest) {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                "acceptance receipt `target_digest` must be a 64-char lowercase hex SHA-256",
            ));
        }
        if self.open_blockers.iter().any(|b| b.trim().is_empty()) {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                "acceptance receipt `open_blockers` must not contain blank entries",
            ));
        }
        let (expected_computed, expected_attested, expected_verdict) =
            derive_verdict(&self.premises, &self.open_blockers)?;
        if self.computed_count != expected_computed || self.attested_count != expected_attested {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                "acceptance receipt computed/attested counts do not match premises",
            ));
        }
        if self.certified != expected_verdict {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                format!(
                    "acceptance receipt certification verdict {:?} violates computed/attested rules; expected {:?}",
                    self.certified, expected_verdict
                ),
            ));
        }
        Ok(())
    }

    /// Independently verifies this receipt against the exact target digest, complete required
    /// [`VerifiedExecutionCheck`] set, and live disposition/ratchet outcomes.
    ///
    /// Enforces:
    /// - exact `target_digest` match on receipt and every required check;
    /// - complete set equality between `Computed` premises and `required_checks` (no missing
    ///   required premise and no fabricated extra computed premise);
    /// - exact match on `artifact_sha256`, `completed_cases`, AND derived `passed` outcome for
    ///   every `Computed` premise (wire `passed` flags are never trusted);
    /// - exact match on `open_blockers` and full canonical `CertifiedVerdict`.
    ///
    /// # Errors
    /// Returns `"invalid_acceptance_receipt"` on any structural, target, completeness, digest,
    /// outcome, blocker, or verdict mismatch.
    pub fn verify_against_trusted(
        &self,
        expected_target_digest: &str,
        required_checks: &[VerifiedExecutionCheck],
        dispositions: &AppliedDispositions,
        ratchet: Option<&RatchetOutcome>,
    ) -> Result<()> {
        self.verify_structural_consistency()?;
        if !valid_artifact_sha256(expected_target_digest)
            || self.target_digest != expected_target_digest
        {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                format!(
                    "acceptance receipt target_digest `{}` does not match expected target `{expected_target_digest}`",
                    self.target_digest
                ),
            ));
        }

        let mut expected_by_id: BTreeMap<&str, &VerifiedExecutionCheck> = BTreeMap::new();
        for check in required_checks {
            if check.target_digest() != expected_target_digest {
                return Err(Error::refusal(
                    "invalid_acceptance_receipt",
                    format!(
                        "required check `{}` target_digest `{}` mismatches expected target `{expected_target_digest}`",
                        check.id(),
                        check.target_digest()
                    ),
                ));
            }
            if expected_by_id.insert(check.id(), check).is_some() {
                return Err(Error::refusal(
                    "invalid_acceptance_receipt",
                    format!("duplicate required check id `{}`", check.id()),
                ));
            }
        }

        let mut seen_computed = BTreeSet::new();
        for premise in &self.premises {
            if premise.evidence_mode == EvidenceMode::Computed {
                let check = expected_by_id.get(premise.id.as_str()).ok_or_else(|| {
                    Error::refusal(
                        "invalid_acceptance_receipt",
                        format!(
                            "computed premise `{}` is not in the trusted required check set",
                            premise.id
                        ),
                    )
                })?;
                if premise.pin.artifact_sha256.as_deref() != Some(check.artifact_sha256()) {
                    return Err(Error::refusal(
                        "invalid_acceptance_receipt",
                        format!(
                            "computed premise `{}` artifact_sha256 mismatches independently verified check",
                            premise.id
                        ),
                    ));
                }
                if premise.completed_cases != Some(check.completed_cases()) {
                    return Err(Error::refusal(
                        "invalid_acceptance_receipt",
                        format!(
                            "computed premise `{}` completed_cases {:?} mismatches verified count {}",
                            premise.id,
                            premise.completed_cases,
                            check.completed_cases()
                        ),
                    ));
                }
                if premise.passed != check.passed() {
                    return Err(Error::refusal(
                        "invalid_acceptance_receipt",
                        format!(
                            "computed premise `{}` claimed passed={} but trusted execution derived passed={}",
                            premise.id,
                            premise.passed,
                            check.passed()
                        ),
                    ));
                }
                seen_computed.insert(premise.id.as_str());
            }
        }

        let missing: Vec<&str> = expected_by_id
            .keys()
            .copied()
            .filter(|id| !seen_computed.contains(id))
            .collect();
        if !missing.is_empty() {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                format!(
                    "acceptance receipt omits required computed premises: {}",
                    missing.join(", ")
                ),
            ));
        }

        let expected_blockers = collect_trusted_blockers(dispositions, ratchet);
        if self.open_blockers != expected_blockers {
            return Err(Error::refusal(
                "invalid_acceptance_receipt",
                "acceptance receipt `open_blockers` does not match independently computed disposition/ratchet blockers",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit40(ch: char) -> String {
        std::iter::repeat_n(ch, 40).collect()
    }

    fn sha64(ch: char) -> String {
        std::iter::repeat_n(ch, 64).collect()
    }

    fn sample_row(row_id: &str, left: f64, right: f64) -> DiscrepancyRow {
        DiscrepancyRow {
            row_id: row_id.to_string(),
            field: "benefit_amount".to_string(),
            left: Some(left),
            right: Some(right),
            numeric_facts: BTreeMap::from([("months".to_string(), 12.0)]),
            string_facts: BTreeMap::from([("state".to_string(), "CO".to_string())]),
            signature: None,
        }
    }

    #[test]
    fn neutral_taxonomy_resolves_crosswalks_and_fails_closed_on_unknown_causes() {
        let taxonomy = DisagreementTaxonomy::default_neutral();
        taxonomy.validate().unwrap();

        assert!(!taxonomy.blocks("source-departs-from-authority").unwrap());
        assert!(taxonomy.blocks("parser-or-encoding-wrong").unwrap());
        assert!(taxonomy.blocks("mapping-wrong").unwrap());
        assert!(!taxonomy.blocks("convention").unwrap());
        assert!(taxonomy.blocks("unclassified").unwrap());

        assert_eq!(
            taxonomy
                .resolve_crosswalk("axiom-oracles-disposition-kind", "upstream_engine_gap")
                .unwrap(),
            "source-departs-from-authority"
        );
        assert_eq!(
            taxonomy
                .resolve_crosswalk("axiom-mappings", "axiom-encoding-wrong")
                .unwrap(),
            "parser-or-encoding-wrong"
        );

        let err = taxonomy.blocks("invented-cause").unwrap_err();
        assert_eq!(err.code(), "invalid_disposition");
        assert_eq!(
            taxonomy
                .resolve_crosswalk("axiom-mappings", "no-such-code")
                .unwrap_err()
                .code(),
            "invalid_disposition"
        );

        // Non-blocking `unclassified` is rejected.
        let mut bad = taxonomy.clone();
        bad.causes.get_mut("unclassified").unwrap().blocks = false;
        assert_eq!(bad.validate().unwrap_err().code(), "invalid_disposition");
    }

    #[test]
    fn restricted_arithmetic_evaluates_safely_and_syntactically_extracts_variables() {
        let value = evaluate_arithmetic("(3398.52 - 3386.87) * 2 / 2 + -0.0").unwrap();
        assert!((value - 11.65).abs() < 1e-9);

        // Row arithmetic with allowed variables and facts.<ident>.
        let vars = BTreeMap::from([
            ("left".to_string(), 120.0),
            ("right".to_string(), 108.0),
            ("difference".to_string(), 12.0),
            ("facts.months".to_string(), 12.0),
        ]);
        assert!(
            (evaluate_row_arithmetic("difference / facts.months", &vars).unwrap() - 1.0).abs()
                < 1e-9
        );
        assert_eq!(
            expression_variables("left - right + facts.months").unwrap(),
            BTreeSet::from([
                "facts.months".to_string(),
                "left".to_string(),
                "right".to_string()
            ])
        );

        // Syntactic variable discovery must NOT fail on placeholder overflow when live values are finite.
        assert_eq!(
            expression_variables("1e308 + 1e308 * left").unwrap(),
            BTreeSet::from(["left".to_string()])
        );
        let safe_vars = BTreeMap::from([("left".to_string(), 0.0)]);
        assert_eq!(
            evaluate_row_arithmetic("1e308 + 1e308 * left", &safe_vars).unwrap(),
            1e308
        );
        let overflow_vars = BTreeMap::from([("left".to_string(), 1.0)]);
        assert_eq!(
            evaluate_row_arithmetic("1e308 + 1e308 * left", &overflow_vars)
                .unwrap_err()
                .code(),
            "invalid_disposition"
        );

        for bad in [
            "1 / 0",
            "1 / (2 - 2)",
            "1e309",
            "1e200 * 1e200",
            "1 / (1e200 * 1e200)",
            "__import__('os')",
            "left + 1",
            "1 == 1",
            "1 ** 2",
            &format!("{}1{}", "(".repeat(70), ")".repeat(70)),
        ] {
            assert_eq!(
                evaluate_arithmetic(bad).unwrap_err().code(),
                "invalid_disposition",
                "expected refusal for `{bad}`"
            );
        }

        // Row arithmetic rejects non-whitelisted variables and deep attribute traversal.
        for bad_row in ["facts.__class__", "facts.a.b", "unknown_var + 1"] {
            assert_eq!(
                expression_variables(bad_row).unwrap_err().code(),
                "invalid_disposition",
                "expected refusal for `{bad_row}`"
            );
        }
    }

    #[test]
    fn github_code_urls_require_canonical_routes_and_40_hex_commit_pins() {
        let sha = commit40('a');
        validate_cited_url(&format!(
            "https://github.com/org/repo/blob/{sha}/src/lib.rs#L10"
        ))
        .unwrap();
        validate_cited_url(&format!(
            "https://raw.githubusercontent.com/org/repo/{sha}/data/table.json"
        ))
        .unwrap();
        // Issue URLs (not code links) pass URL syntax validation.
        validate_cited_url("https://github.com/org/repo/issues/42").unwrap();

        for unpinned in [
            "https://github.com/org/repo/blob/main/src/lib.rs",
            "https://github.com/org/repo/tree/v1.2.3/src",
            "https://github.com/org/repo/blob/abcdef1/src/lib.rs",
            "https://github.com/org/repo/commit/HEAD",
            "https://github.com/org/repo/%62lob/main/src/lib.rs",
            &format!("https://github.com/org/repo/%62lob/{sha}/src/lib.rs"),
            "https://github.com/org/repo/BLOB/main/src/lib.rs",
            "https://github.com/org/repo/blob/%6d%61%69%6e/src/lib.rs",
            "https://raw.githubusercontent.com/org/repo/main/data/table.json",
            "https://raw.githubusercontent.com/org/repo/refs/heads/main/data/table.json",
            "https://raw.githubusercontent.com/org/repo/main%2fsub/data/table.json",
            "file:///etc/passwd",
        ] {
            assert_eq!(
                validate_cited_url(unpinned).unwrap_err().code(),
                "invalid_disposition",
                "expected refusal for `{unpinned}`"
            );
        }
    }

    #[test]
    fn disposition_ledger_expires_on_source_only_change_and_enforces_bindings_and_fact_drift() {
        let taxonomy = DisagreementTaxonomy::default_neutral();
        let source_v1 = sha64('b');
        let source_v2 = sha64('e');
        let row1 = sample_row("case-1", 3398.52, 3386.87);
        let row2 = sample_row("case-2", 500.0, 488.35);
        let rows = vec![row1.clone(), row2.clone()];

        let binding_digest = selected_rows_sha256(&[&row1, &row2]).unwrap();
        let ledger = DispositionLedger {
            schema_version: DISPOSITION_LEDGER_SCHEMA.to_string(),
            dataset: "us-co-snap".to_string(),
            source_ref: source_v1.clone(),
            entries: vec![DispositionEntry {
                id: "rounding-convention".to_string(),
                cause: "convention".to_string(),
                selector: DiscrepancySelector {
                    row_id_prefix: Some("case-".to_string()),
                    ..Default::default()
                },
                evidence: DispositionEvidence {
                    mechanism: "Publisher rounds monthly components before summing.".to_string(),
                    arithmetic: vec![ArithmeticClaim {
                        expression: "3398.52 - 3386.87".to_string(),
                        equals: 11.65,
                        tolerance: None,
                    }],
                    row_arithmetic: vec![RowArithmeticClaim {
                        expression: "left - right".to_string(),
                        equals: vec![11.65],
                        tolerance: Some(0.01),
                    }],
                    commit_pins: vec![CommitPin {
                        repository: "spicy-stack/docspec-rs".to_string(),
                        commit_sha: commit40('c'),
                        path: Some("src/evidence/dispositions.rs".to_string()),
                    }],
                    artifact_pins: vec![ArtifactPin {
                        path: "reviews/case-1.png".to_string(),
                        sha256: sha64('d'),
                        locator: Some("page 4".to_string()),
                    }],
                    upstream_url: None,
                    linked_issue: None,
                },
                expires_on_source_change: true,
                pinned: None,
                selector_binding: Some(SelectorBinding::RowsSha256 {
                    units: 2,
                    rows_sha256: binding_digest,
                }),
            }],
        };

        let applied = apply_dispositions(&ledger, &source_v1, &rows, &taxonomy).unwrap();
        assert_eq!(applied.total_rows, 2);
        assert_eq!(applied.classified_rows, 2);
        assert_eq!(applied.unclassified_rows, 0);
        assert_eq!(applied.blocking_rows, 0);
        assert_eq!(applied.non_blocking_rows, 2);
        assert!(applied.expired_entries.is_empty());

        // Source-only change with 100% identical rows MUST expire the disposition and re-block!
        let source_drifted = apply_dispositions(&ledger, &source_v2, &rows, &taxonomy).unwrap();
        assert_eq!(
            source_drifted.expired_entries.get("rounding-convention"),
            Some(&ExpiryReason::SourceRefChanged)
        );
        assert_eq!(source_drifted.classified_rows, 0);
        assert_eq!(source_drifted.unclassified_rows, 2);
        assert_eq!(source_drifted.blocking_rows, 2);
        assert_eq!(source_drifted.non_blocking_rows, 0);

        // Fact drift under an identical pre-stamped signature MUST still change `selected_rows_sha256`!
        let mut stamped_a = row1.clone();
        stamped_a.signature = Some("fixed-stamp".to_string());
        let mut stamped_b = stamped_a.clone();
        stamped_b
            .string_facts
            .insert("state".to_string(), "NY".to_string());
        let digest_a = selected_rows_sha256(&[&stamped_a]).unwrap();
        let digest_b = selected_rows_sha256(&[&stamped_b]).unwrap();
        assert_ne!(
            digest_a, digest_b,
            "RowsSha256 must hash live facts directly even when pre-stamped signature is unchanged"
        );

        // Multi-row selector without selector_binding is refused at validation time.
        let mut unbound = ledger.clone();
        unbound.entries[0].selector_binding = None;
        assert_eq!(
            unbound.validate(&taxonomy).unwrap_err().code(),
            "invalid_disposition"
        );

        // Bare issue URL without any verifiable anchor (commit/artifact/arithmetic) is refused.
        let mut bare_issue = ledger.clone();
        bare_issue.entries[0].evidence = DispositionEvidence {
            mechanism: "Filed issue without pin".to_string(),
            arithmetic: Vec::new(),
            row_arithmetic: Vec::new(),
            commit_pins: Vec::new(),
            artifact_pins: Vec::new(),
            upstream_url: Some("https://github.com/org/repo/issues/99".to_string()),
            linked_issue: None,
        };
        assert_eq!(
            bare_issue.validate(&taxonomy).unwrap_err().code(),
            "invalid_disposition"
        );

        // Disabled source expiry MUST be refused at validation time.
        let mut no_expiry = ledger.clone();
        no_expiry.entries[0].expires_on_source_change = false;
        assert_eq!(
            no_expiry.validate(&taxonomy).unwrap_err().code(),
            "invalid_disposition"
        );

        // Single-row selector without cryptographic `selector_binding` (pinned only) is refused.
        let mut single_no_binding = ledger.clone();
        single_no_binding.entries[0].selector = DiscrepancySelector {
            row_ids: BTreeSet::from(["case-1".to_string()]),
            ..Default::default()
        };
        single_no_binding.entries[0].selector_binding = None;
        single_no_binding.entries[0].pinned = Some(PinnedValues {
            left: Some(3398.52),
            right: Some(3386.87),
            tolerance: Some(0.01),
        });
        assert_eq!(
            single_no_binding.validate(&taxonomy).unwrap_err().code(),
            "invalid_disposition"
        );

        // Single-row selector with BOTH `selector_binding` AND `pinned` expires on source change
        // AND independently on pinned value drift (even when signature population matches).
        let mut single_bound_pinned = single_no_binding;
        single_bound_pinned.entries[0]
            .evidence
            .row_arithmetic
            .clear();
        let mut row1_stamped = row1.clone();
        row1_stamped.signature = Some("stable-sig".to_string());
        let sig_pop = signature_population_sha256_of(&[&row1_stamped]).unwrap();
        single_bound_pinned.entries[0].selector_binding =
            Some(SelectorBinding::SignaturePopulationSha256 {
                units: 1,
                signature_population_sha256: sig_pop,
            });
        // Source + value both changed -> SourceRefChanged expires it immediately.
        let mut drifted_stamped = sample_row("case-1", 3398.52, 3380.00);
        drifted_stamped.signature = Some("stable-sig".to_string());
        let both_changed = apply_dispositions(
            &single_bound_pinned,
            &source_v2,
            std::slice::from_ref(&drifted_stamped),
            &taxonomy,
        )
        .unwrap();
        assert_eq!(
            both_changed.expired_entries.get("rounding-convention"),
            Some(&ExpiryReason::SourceRefChanged)
        );
        assert_eq!(both_changed.blocking_rows, 1);

        // Same source, unchanged signature population, drifted scalar value -> PinnedValuesChanged!
        let pin_drifted = apply_dispositions(
            &single_bound_pinned,
            &source_v1,
            &[drifted_stamped],
            &taxonomy,
        )
        .unwrap();
        assert_eq!(
            pin_drifted.expired_entries.get("rounding-convention"),
            Some(&ExpiryReason::PinnedValuesChanged)
        );
        assert_eq!(pin_drifted.blocking_rows, 1);

        // Conservation check refuses overlapping disposition entries on a single row.
        let mut overlapping = ledger.clone();
        let mut second = single_bound_pinned.entries[0].clone();
        second.id = "second-owner".to_string();
        overlapping.entries.push(second);
        let err = apply_dispositions(&overlapping, &source_v1, &rows, &taxonomy).unwrap_err();
        assert_eq!(err.code(), "disposition_conservation");
    }

    #[test]
    fn signature_population_binding_and_strict_json_admission_work() {
        let taxonomy = DisagreementTaxonomy::default_neutral();
        let row = sample_row("case-1", 100.0, 90.0);
        let sig_pop = signature_population_sha256_of(&[&row]).unwrap();
        let src = commit40('a');
        let pinned_code_url = format!("https://github.com/org/repo/blob/{src}/src/lib.rs#L12");
        let raw = format!(
            r#"{{
                "schema_version": "{DISPOSITION_LEDGER_SCHEMA}",
                "dataset": "snap",
                "source_ref": "{src}",
                "entries": [{{
                    "id": "e1",
                    "cause": "source-departs-from-authority",
                    "selector": {{"row_ids": ["case-1"]}},
                    "evidence": {{
                        "mechanism": "Documented upstream code discrepancy",
                        "upstream_url": "{pinned_code_url}"
                    }},
                    "expires_on_source_change": true,
                    "selector_binding": {{
                        "mode": "signature_population_sha256",
                        "units": 1,
                        "signature_population_sha256": "{sig_pop}"
                    }}
                }}]
            }}"#
        );
        let ledger = DispositionLedger::from_json_str(&raw, &taxonomy).unwrap();
        let applied = apply_dispositions(&ledger, &src, &[row], &taxonomy).unwrap();
        assert_eq!(applied.classified_rows, 1);
        assert_eq!(applied.blocking_rows, 0);

        // Duplicate JSON keys or missing expires_on_source_change are refused.
        let dup_raw = raw.replace(
            r#""dataset": "snap""#,
            r#""dataset": "snap", "dataset": "x""#,
        );
        assert_eq!(
            DispositionLedger::from_json_str(&dup_raw, &taxonomy)
                .unwrap_err()
                .code(),
            "invalid_json"
        );
        let missing_expiry = raw.replace(r#""expires_on_source_change": true,"#, "");
        assert_eq!(
            DispositionLedger::from_json_str(&missing_expiry, &taxonomy)
                .unwrap_err()
                .code(),
            "invalid_json"
        );
    }

    #[test]
    fn bidirectional_unresolved_ratchet_enforces_transition_against_trusted_prior() {
        let trusted_prior = UnresolvedRatchet {
            schema_version: UNRESOLVED_RATCHET_SCHEMA.to_string(),
            scope: "cfr-7-273".to_string(),
            entries: vec![
                UnresolvedEntry {
                    id: "miss-a".to_string(),
                    reason: "Pending agency clarification".to_string(),
                    pinned_ref: commit40('a'),
                },
                UnresolvedEntry {
                    id: "miss-b".to_string(),
                    reason: "Table layout gap".to_string(),
                    pinned_ref: sha64('b'),
                },
            ],
        };

        // Expanding candidate baseline to match a newly introduced miss MUST fail against trusted prior!
        let mut expanded = trusted_prior.clone();
        expanded.entries.push(UnresolvedEntry {
            id: "miss-c".to_string(),
            reason: "Attempted baseline expansion".to_string(),
            pinned_ref: commit40('c'),
        });
        let obs_expanded = BTreeSet::from([
            "miss-a".to_string(),
            "miss-b".to_string(),
            "miss-c".to_string(),
        ]);
        assert!(
            expanded.check(&obs_expanded).unwrap().is_clean(),
            "self-checked expanded ratchet looks clean without trusted prior"
        );
        assert_eq!(
            verify_ratchet_transition(&trusted_prior, &expanded, &obs_expanded)
                .unwrap_err()
                .code(),
            "unresolved_ratchet_regression"
        );

        // Leaving resolved item `miss-b` in candidate fails with stale.
        let shrunk_obs = BTreeSet::from(["miss-a".to_string()]);
        assert_eq!(
            verify_ratchet_transition(&trusted_prior, &trusted_prior, &shrunk_obs)
                .unwrap_err()
                .code(),
            "unresolved_ratchet_stale"
        );

        // Shrinking candidate passes transition and refuses later re-expansion.
        let shrunk = trusted_prior.shrink_to(&shrunk_obs).unwrap();
        assert!(
            verify_ratchet_transition(&trusted_prior, &shrunk, &shrunk_obs)
                .unwrap()
                .is_clean()
        );
        assert_eq!(
            shrunk
                .shrink_to(&BTreeSet::from([
                    "miss-a".to_string(),
                    "miss-b".to_string()
                ]))
                .unwrap_err()
                .code(),
            "unresolved_ratchet_regression"
        );
    }

    #[test]
    fn acceptance_receipts_derive_outcomes_from_trusted_execution_and_reject_forged_or_incomplete_claims()
     {
        let taxonomy = DisagreementTaxonomy::default_neutral();
        let src = sha64('a');
        let target_digest = sha64('f');
        let empty_applied = apply_dispositions(
            &DispositionLedger {
                schema_version: DISPOSITION_LEDGER_SCHEMA.to_string(),
                dataset: "release".to_string(),
                source_ref: src.clone(),
                entries: Vec::new(),
            },
            &src,
            &[],
            &taxonomy,
        )
        .unwrap();

        let schema_bytes = b"verified-arrow-schema-bytes-v1";
        let passing_check = VerifiedExecutionCheck::record(
            "schema-conformance",
            "Recomputed Arrow schema and SHA-256 digest",
            target_digest.clone(),
            schema_bytes,
            12,
            0,
            0,
        )
        .unwrap();
        assert!(passing_check.passed());

        let failed_check = VerifiedExecutionCheck::record(
            "row-parity",
            "Row parity check observed 1 failing case",
            target_digest.clone(),
            b"row-parity-report-v1",
            12,
            1,
            0,
        )
        .unwrap();
        assert!(!failed_check.passed());

        let zero_case_check = VerifiedExecutionCheck::record(
            "zero-case-suite",
            "Suite completed zero cases",
            target_digest.clone(),
            b"empty-suite-report",
            0,
            0,
            0,
        )
        .unwrap();
        assert!(!zero_case_check.passed());

        let attested_ok = AcceptancePremise {
            id: "visual-review-note".to_string(),
            evidence_mode: EvidenceMode::Attested,
            passed: true,
            completed_cases: None,
            summary: "Manual visual inspection report signed off".to_string(),
            pin: ReceiptEvidencePin {
                artifact_sha256: None,
                source: Some("visual-review-log".to_string()),
                source_commit: Some(commit40('2')),
            },
        };

        // 1. Computed-only passing receipt backed by real non-zero execution certifies cleanly.
        let certified = AcceptanceReceipt::evaluate_trusted(
            "release/v1",
            target_digest.clone(),
            std::slice::from_ref(&passing_check),
            Vec::new(),
            &empty_applied,
            None,
        )
        .unwrap();
        assert_eq!(certified.certified.state, CertificationState::Certified);
        assert!(certified.certified.value);
        certified
            .verify_against_trusted(
                &target_digest,
                std::slice::from_ref(&passing_check),
                &empty_applied,
                None,
            )
            .unwrap();

        // 2. Tampering verdict reason alone fails structural consistency.
        let mut bad_reason = certified.clone();
        bad_reason.certified.reason = "manually forged reason".to_string();
        assert_eq!(
            bad_reason
                .verify_structural_consistency()
                .unwrap_err()
                .code(),
            "invalid_acceptance_receipt"
        );

        // 3. Attested premise forces Unavailable / false even when all pass and zero blockers exist.
        let mixed = AcceptanceReceipt::evaluate_trusted(
            "release/v1",
            target_digest.clone(),
            std::slice::from_ref(&passing_check),
            vec![attested_ok],
            &empty_applied,
            None,
        )
        .unwrap();
        assert_eq!(mixed.certified.state, CertificationState::Unavailable);
        assert!(!mixed.certified.value);
        mixed
            .verify_against_trusted(
                &target_digest,
                std::slice::from_ref(&passing_check),
                &empty_applied,
                None,
            )
            .unwrap();

        // 4. Negative control A: receipt keeps the TRUE artifact digest of a failed check but
        //    flips `passed` to `true` and rewrites verdict to `Certified`. Structural check sees a
        //    valid wire shape, while `verify_against_trusted` MUST refuse it!
        let mut forged_failed_pass = AcceptanceReceipt::evaluate_trusted(
            "release/v1",
            target_digest.clone(),
            std::slice::from_ref(&failed_check),
            Vec::new(),
            &empty_applied,
            None,
        )
        .unwrap();
        assert_eq!(
            forged_failed_pass.certified.state,
            CertificationState::Uncertified
        );
        forged_failed_pass.premises[0].passed = true;
        forged_failed_pass.certified = CertifiedVerdict {
            state: CertificationState::Certified,
            value: true,
            reason: "all 1 computed premises passed with zero open blockers".to_string(),
        };
        forged_failed_pass.verify_structural_consistency().unwrap();
        assert_eq!(
            forged_failed_pass
                .verify_against_trusted(
                    &target_digest,
                    std::slice::from_ref(&failed_check),
                    &empty_applied,
                    None,
                )
                .unwrap_err()
                .code(),
            "invalid_acceptance_receipt"
        );

        // 5. Negative control B: receipt omits a required failed check while keeping a passing one.
        assert_eq!(
            certified
                .verify_against_trusted(
                    &target_digest,
                    &[passing_check.clone(), failed_check.clone()],
                    &empty_applied,
                    None,
                )
                .unwrap_err()
                .code(),
            "invalid_acceptance_receipt"
        );

        // 6. Negative control C: zero completed cases MUST NOT certify, and forging `passed: true`
        //    with `completed_cases: 0` fails BOTH structural and trusted verification!
        let zero_receipt = AcceptanceReceipt::evaluate_trusted(
            "release/v1",
            target_digest.clone(),
            std::slice::from_ref(&zero_case_check),
            Vec::new(),
            &empty_applied,
            None,
        )
        .unwrap();
        assert_eq!(
            zero_receipt.certified.state,
            CertificationState::Uncertified
        );
        assert!(!zero_receipt.certified.value);
        let mut forged_zero = zero_receipt;
        forged_zero.premises[0].passed = true;
        forged_zero.certified = CertifiedVerdict {
            state: CertificationState::Certified,
            value: true,
            reason: "all 1 computed premises passed with zero open blockers".to_string(),
        };
        assert_eq!(
            forged_zero
                .verify_structural_consistency()
                .unwrap_err()
                .code(),
            "invalid_acceptance_receipt"
        );
        assert_eq!(
            forged_zero
                .verify_against_trusted(
                    &target_digest,
                    std::slice::from_ref(&zero_case_check),
                    &empty_applied,
                    None,
                )
                .unwrap_err()
                .code(),
            "invalid_acceptance_receipt"
        );

        // 7. Negative control D: cross-target check reuse and omitted blockers are refused.
        let other_target = sha64('9');
        let other_target_check = VerifiedExecutionCheck::record(
            "schema-conformance",
            "Check ran on a different target",
            other_target,
            schema_bytes,
            12,
            0,
            0,
        )
        .unwrap();
        assert_eq!(
            AcceptanceReceipt::evaluate_trusted(
                "release/v1",
                target_digest.clone(),
                std::slice::from_ref(&other_target_check),
                Vec::new(),
                &empty_applied,
                None,
            )
            .unwrap_err()
            .code(),
            "invalid_acceptance_receipt"
        );
        let blocking_applied = apply_dispositions(
            &DispositionLedger {
                schema_version: DISPOSITION_LEDGER_SCHEMA.to_string(),
                dataset: "release".to_string(),
                source_ref: src.clone(),
                entries: Vec::new(),
            },
            &src,
            &[sample_row("blocker-99", 10.0, 20.0)],
            &taxonomy,
        )
        .unwrap();
        assert_eq!(
            certified
                .verify_against_trusted(
                    &target_digest,
                    std::slice::from_ref(&passing_check),
                    &blocking_applied,
                    None,
                )
                .unwrap_err()
                .code(),
            "invalid_acceptance_receipt"
        );
    }
}
