//! Receipt values associated with exact, stable source occurrences.

pub mod dispositions;

use crate::model::{Id, InputSpec, NativeSnapshotRef, ObjectRef, OperationId, TablePin};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Fixed streaming buffer size for chunked out-of-line witness transfer and digest checks.
pub(crate) const WITNESS_STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// Computes lowercase hex SHA-256 of an in-memory buffer.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Returns `true` when `value` is a 64-character lowercase hexadecimal digest.
pub(crate) fn valid_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Streams a reader in fixed [`WITNESS_STREAM_CHUNK_BYTES`] chunks while verifying exact byte
/// count, SHA-256, and optional BLAKE3 digests, optionally mirroring verified chunks to a writer.
///
/// When `expected_blake3` is `None`, BLAKE3 hashing is skipped completely.
pub(crate) fn stream_digests(
    mut reader: impl std::io::Read,
    mut writer: Option<&mut dyn std::io::Write>,
    expected_bytes: u64,
    expected_sha256: &str,
    expected_blake3: Option<&str>,
) -> crate::Result<()> {
    let mut chunk = vec![0u8; WITNESS_STREAM_CHUNK_BYTES];
    let mut sha = Sha256::new();
    let mut blake = expected_blake3.map(|_| blake3::Hasher::new());
    let mut total = 0u64;
    loop {
        let read = reader.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        total = total.checked_add(read as u64).ok_or_else(|| {
            crate::Error::refusal("managed_job_identity", "witness size overflow")
        })?;
        if total > expected_bytes {
            return Err(crate::Error::refusal(
                "managed_job_identity",
                "retained whole-job artifact size exceeds expected witness byte count",
            ));
        }
        let slice = &chunk[..read];
        sha.update(slice);
        if let Some(hasher) = blake.as_mut() {
            hasher.update(slice);
        }
        if let Some(target) = writer.as_deref_mut() {
            target.write_all(slice)?;
        }
    }
    if let Some(target) = writer {
        target.flush()?;
    }
    let blake3_mismatch = match (blake, expected_blake3) {
        (Some(hasher), Some(expected)) => hasher.finalize().to_hex().as_str() != expected,
        _ => false,
    };
    if total != expected_bytes
        || format!("{:x}", sha.finalize()) != expected_sha256
        || blake3_mismatch
    {
        return Err(crate::Error::refusal(
            "managed_job_identity",
            "retained whole-job artifact digest or byte count differs from witness",
        ));
    }
    Ok(())
}

/// Verifies byte length, SHA-256, and optional BLAKE3 of a reader in bounded streaming memory.
pub(crate) fn verify_reader_digests(
    reader: impl std::io::Read,
    expected_bytes: u64,
    expected_sha256: &str,
    expected_blake3: Option<&str>,
) -> crate::Result<()> {
    stream_digests(
        reader,
        None,
        expected_bytes,
        expected_sha256,
        expected_blake3,
    )
}

/// Native field containing the source occurrence's stable file identity.
pub const SOURCE_FILE: &str = "source_file";
/// Native field containing the nonnegative row within that stable identity.
pub const SOURCE_ROW: &str = "source_row";
/// Native field containing an opaque receipt value, including nested values.
pub const EVIDENCE: &str = "evidence";

/// Original native artifact bytes, independently readable by metadata-only consumers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobArtifactWitness {
    pub reference: ObjectRef,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub bytes_base64: String,
}

impl JobArtifactWitness {
    /// Returns true if this witness holds inline base64 artifact bytes.
    pub fn is_inline(&self) -> bool {
        !self.bytes_base64.is_empty()
    }

    /// Returns the exact native object reference.
    pub fn object_ref(&self) -> &ObjectRef {
        &self.reference
    }

    /// Returns the SHA-256 digest of the artifact bytes.
    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    /// Returns the size in bytes of the referenced artifact.
    pub fn size(&self) -> u64 {
        self.reference.bytes
    }
}

/// Replaces complete receipt groups for exact source occurrences.
///
/// Replacement Parquet contains exactly `source_file: string`,
/// `source_row: long`, and `evidence` in that order. The evidence field may use
/// any supported native type; subsequent changes preserve its complete schema.
/// Every key must identify an occurrence in the captured source. Multiple,
/// duplicate, and null receipt values are preserved. Optional deletion Parquet
/// contains only the two key fields. Deletion and replacement keys cannot overlap.
///
/// The original Parquet bytes are retained. A URI in an opaque receipt does not
/// promise that the referenced attachment or external resource was retained.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceSpec {
    pub dataset: Id,
    pub operation: OperationId,
    pub definition: String,
    pub base: Id,
    pub replacements: InputSpec,
    pub deletions: Option<InputSpec>,
}

/// A complete receipt table bound to the selected source.
///
/// This is separate from a join or aggregate's contributor evidence. A source
/// update removes receipts for replaced or deleted occurrences and preserves
/// receipts for every surviving occurrence. An unchanged receipt table retains
/// its exact pin. Optional applied-change history has a separate lifetime.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "EvidenceResultFields")]
pub struct EvidenceResult {
    pub source: NativeSnapshotRef,
    pub table: TablePin,
}

// Older state formats embedded optional changes. Skip that member without
// allocating its tables or allowing it to become a qualified change claim.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EvidenceResultFields {
    source: NativeSnapshotRef,
    table: TablePin,
    #[serde(default, rename = "changes")]
    _changes: Option<serde::de::IgnoredAny>,
}

impl From<EvidenceResultFields> for EvidenceResult {
    fn from(fields: EvidenceResultFields) -> Self {
        Self {
            source: fields.source,
            table: fields.table,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ObjectRef;

    fn result() -> EvidenceResult {
        let table = TablePin {
            table: "receipts".into(),
            metadata: ObjectRef {
                owner: Id::new("comments").unwrap(),
                path: "receipts.metadata.json".into(),
                digest: "0".repeat(64),
                bytes: 100,
            },
            snapshot: Some(1),
            schema_id: 0,
            objects: Vec::new(),
            rows: 0,
            logical_metadata: None,
        };
        EvidenceResult {
            source: (&table).into(),
            table,
        }
    }

    #[test]
    fn current_receipt_state_roundtrips_without_change_history() {
        let expected = result();
        let encoded = serde_json::to_value(&expected).unwrap();
        assert!(encoded.get("changes").is_none());
        assert_eq!(
            serde_json::from_value::<EvidenceResult>(encoded).unwrap(),
            expected
        );
    }

    #[test]
    fn legacy_change_history_is_ignored_without_becoming_state() {
        let expected = result();
        let history = serde_json::json!({
            "base_version": "previous",
            "base_manifest": &expected.table.metadata,
            "before_metadata": &expected.table.metadata,
            "after_metadata": &expected.table.metadata,
            "key_field_ids": [1, 2],
            "removed": &expected.table,
            "added": &expected.table,
        });
        for changes in [serde_json::Value::Null, history] {
            let mut legacy = serde_json::to_value(&expected).unwrap();
            legacy["changes"] = changes;
            let decoded: EvidenceResult = serde_json::from_value(legacy).unwrap();
            assert_eq!(decoded, expected);
            assert!(
                serde_json::to_value(decoded)
                    .unwrap()
                    .get("changes")
                    .is_none()
            );
        }
    }

    #[test]
    fn unrelated_unknown_receipt_fields_are_refused() {
        let mut encoded = serde_json::to_value(result()).unwrap();
        encoded["changes"] = serde_json::Value::Null;
        encoded["unknown_claim"] = serde_json::Value::Bool(true);
        let error = serde_json::from_value::<EvidenceResult>(encoded).unwrap_err();
        assert!(error.to_string().contains("unknown field `unknown_claim`"));
    }
}
