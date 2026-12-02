//! Unified prospective single-SHA-256 manifest contract for managed builds and jobs.
//!
//! Replaces redundant dual BLAKE3 hashing and nested `JobArtifactWitness` envelopes
//! prospectively while keeping existing `managed-build`, `managed-job`, and DDK remote
//! publication contracts backward-compatible in place.
// Rust guideline compliant 2026-02-21

use crate::{
    Error, Result,
    budget::Budget,
    engine::{managed_build::ManagedBuildReceipt, managed_job::ManagedJobReceipt},
    evidence::{sha256_hex, valid_sha256_hex},
    model::Id,
};
use serde::{Deserialize, Serialize};
use std::{io::Read, path::Path};

/// Format tag identifying the unified SHA-256-only managed release manifest JSON.
pub const MANAGED_MANIFEST_FORMAT: &str = "docspec-manifest-sha256-v1";

/// One artifact entry inside a unified SHA-256 [`ManagedManifest`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedManifestEntry {
    /// Semantic role of the entry (for example `"output"`, `"report"`, `"rules"`, `"manifest"`).
    pub role: String,
    /// Stable logical name within its role.
    pub name: String,
    /// Content path or remote key when known; empty when only digest identity is recorded.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    /// Lowercase 64-character hex SHA-256 digest of the entry bytes.
    pub sha256: String,
    /// Exact byte length of the entry when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// Row count for tabular outputs when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
}

/// Unified single-SHA-256 release manifest shared across `managed_build` and `managed_job`.
///
/// Carries deterministic entries and a canonical content-addressed `sha256` digest over
/// the manifest body, with zero dual BLAKE3 fields or nested witness envelopes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedManifest {
    /// Format identifier; must equal [`MANAGED_MANIFEST_FORMAT`].
    pub format: String,
    /// Owning dataset identifier.
    pub dataset: Id,
    /// Operation identifier that produced this manifest.
    pub operation: Id,
    /// Producer family (`"managed_build"` or `"managed_job"`).
    pub kind: String,
    /// Canonical lowercase hex SHA-256 digest of the manifest payload.
    pub sha256: String,
    /// Deterministically sorted artifact entries.
    pub entries: Vec<ManagedManifestEntry>,
}

#[derive(Serialize)]
struct CanonicalManifestBody<'a> {
    format: &'a str,
    dataset: &'a Id,
    operation: &'a Id,
    kind: &'a str,
    entries: &'a [ManagedManifestEntry],
}

impl ManagedManifest {
    /// Builds and seals a canonical single-SHA-256 manifest from validated entries.
    ///
    /// Entries are sorted deterministically before hashing so identical sets always
    /// produce the same `sha256` release identity.
    ///
    /// # Errors
    /// Returns a refusal error if `kind` is empty or any entry carries an invalid SHA-256
    /// digest or empty `role`/`name`.
    pub fn new(
        dataset: Id,
        operation: Id,
        kind: impl Into<String>,
        mut entries: Vec<ManagedManifestEntry>,
    ) -> Result<Self> {
        let kind = kind.into();
        if kind.trim().is_empty() {
            return Err(invalid_manifest(
                "managed manifest requires a non-empty kind",
            ));
        }
        for entry in &entries {
            validate_entry(entry)?;
        }
        entries.sort();
        let sha256 = canonical_sha256(&dataset, &operation, &kind, &entries)?;
        Ok(Self {
            format: MANAGED_MANIFEST_FORMAT.into(),
            dataset,
            operation,
            kind,
            sha256,
            entries,
        })
    }

    /// Parses and verifies a [`ManagedManifest`] from strict UTF-8 JSON text.
    ///
    /// Refuses duplicate keys, nesting above [`crate::json_admission::MAX_JSON_DEPTH`],
    /// unknown fields, unsorted entries, and tampered self-digests.
    ///
    /// # Errors
    /// Returns `invalid_json` on JSON admission failures or `invalid_managed_manifest`
    /// if semantic verification fails.
    pub fn from_json_str(raw: &str) -> Result<Self> {
        let manifest: Self = crate::json_admission::parse_json_str(raw)?;
        manifest.verify()?;
        Ok(manifest)
    }

    /// Parses and verifies a [`ManagedManifest`] from strict UTF-8 JSON bytes.
    ///
    /// # Errors
    /// Returns `invalid_json` on UTF-8 or JSON admission failures or
    /// `invalid_managed_manifest` if semantic verification fails.
    pub fn from_json_slice(bytes: &[u8]) -> Result<Self> {
        let manifest: Self = crate::json_admission::parse_json_slice(bytes)?;
        manifest.verify()?;
        Ok(manifest)
    }

    /// Verifies format version, entry SHA-256 syntax, deterministic order, and self-digest.
    ///
    /// # Errors
    /// Returns a refusal error if any field is malformed or tampered.
    pub fn verify(&self) -> Result<()> {
        if self.format != MANAGED_MANIFEST_FORMAT {
            return Err(invalid_manifest("unsupported managed manifest format"));
        }
        if self.kind.trim().is_empty() || !valid_sha256_hex(&self.sha256) {
            return Err(invalid_manifest("managed manifest identity is malformed"));
        }
        for entry in &self.entries {
            validate_entry(entry)?;
        }
        let mut sorted = self.entries.clone();
        sorted.sort();
        if sorted != self.entries {
            return Err(invalid_manifest("managed manifest entries are not sorted"));
        }
        let expected = canonical_sha256(&self.dataset, &self.operation, &self.kind, &self.entries)?;
        if expected != self.sha256 {
            return Err(invalid_manifest(
                "managed manifest SHA-256 does not match its body",
            ));
        }
        Ok(())
    }

    /// Projects a [`ManagedBuildReceipt`] into a unified SHA-256 manifest.
    ///
    /// Verifies that any local candidate manifest is a regular non-symlink file within
    /// bounded metadata limits whose exact byte length and BLAKE3 digest match the
    /// receipt before sealing its SHA-256 digest.
    ///
    /// # Errors
    /// Returns a refusal error if required receipt SHA-256 fields are malformed or the
    /// candidate manifest fails symlink, size, or digest verification.
    pub fn from_managed_build(receipt: &ManagedBuildReceipt) -> Result<Self> {
        let mut entries = vec![ManagedManifestEntry {
            role: "rules".into(),
            name: receipt.policy_id().as_str().to_owned(),
            path: String::new(),
            sha256: receipt.rules_sha256().to_owned(),
            size: None,
            rows: None,
        }];
        if let Some(candidate) = receipt.candidate() {
            let max_bytes = crate::budget::Limits::default().max_metadata_bytes as u64;
            let manifest_bytes = read_verified_candidate_manifest(&candidate.manifest, max_bytes)?;
            entries.push(ManagedManifestEntry {
                role: "release_manifest".into(),
                name: candidate.version.as_str().to_owned(),
                path: candidate.manifest.path.clone(),
                sha256: sha256_hex(&manifest_bytes),
                size: Some(manifest_bytes.len() as u64),
                rows: None,
            });
        }
        Self::new(
            receipt.dataset().clone(),
            receipt.operation().clone(),
            "managed_build",
            entries,
        )
    }

    /// Projects a [`ManagedJobReceipt`] into a unified SHA-256 manifest.
    ///
    /// Extracts pure SHA-256 entries for the job spec, completed outputs, and completed
    /// reports without embedding BLAKE3 hashes or nested `JobArtifactWitness` envelopes.
    ///
    /// # Errors
    /// Returns a refusal error if any receipt entry lacks a valid SHA-256 digest.
    pub fn from_managed_job(receipt: &ManagedJobReceipt) -> Result<Self> {
        let mut entries = vec![ManagedManifestEntry {
            role: "job_spec".into(),
            name: receipt.operation.as_str().to_owned(),
            path: String::new(),
            sha256: receipt.job_spec_sha256.clone(),
            size: None,
            rows: None,
        }];
        for item in &receipt.completed_outputs {
            let name = item
                .get("name")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| invalid_manifest("managed job output missing name"))?
                .to_owned();
            let sha256 = item
                .get("sha256")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| invalid_manifest("managed job output missing sha256"))?
                .to_owned();
            let path = item
                .get("completion")
                .and_then(|c| c.get("path"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let size = item.get("size").and_then(serde_json::Value::as_u64);
            let rows = item.get("rows").and_then(serde_json::Value::as_u64);
            entries.push(ManagedManifestEntry {
                role: "output".into(),
                name,
                path,
                sha256,
                size,
                rows,
            });
        }
        for item in &receipt.completed_reports {
            let name = item
                .get("name")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| invalid_manifest("managed job report missing name"))?
                .to_owned();
            let (sha256, size) =
                if let Some(digest) = item.get("sha256").and_then(serde_json::Value::as_str) {
                    (
                        digest.to_owned(),
                        item.get("size").and_then(serde_json::Value::as_u64),
                    )
                } else {
                    let mut canonical = item.clone();
                    canonical.sort_all_objects();
                    let encoded = serde_json::to_vec(&canonical)?;
                    (sha256_hex(&encoded), Some(encoded.len() as u64))
                };
            let rows = item
                .get("rows")
                .and_then(serde_json::Value::as_u64)
                .or_else(|| {
                    item.get("data")
                        .and_then(serde_json::Value::as_array)
                        .map(|rows| rows.len() as u64)
                });
            entries.push(ManagedManifestEntry {
                role: "report".into(),
                name,
                path: String::new(),
                sha256,
                size,
                rows,
            });
        }
        Self::new(
            receipt.dataset.clone(),
            receipt.operation.clone(),
            "managed_job",
            entries,
        )
    }
}

/// Reads a bounded local metadata artifact and verifies its exact size and SHA-256 digest.
///
/// Shared by both `managed_build` and `managed_job` so artifact loading uses a single
/// SHA-256 verification path without dual BLAKE3 hashing.
pub(in crate::engine) fn read_sha256_artifact(
    path: &Path,
    expected_sha256: &str,
    expected_size: Option<u64>,
    decode_multiplier: usize,
    budget: &Budget,
    mismatch: fn() -> Error,
    capacity: fn() -> Error,
) -> Result<(Vec<u8>, tokio::sync::OwnedSemaphorePermit)> {
    let file = crate::storage::custody_fs::open_regular_file_nofollow(path)?;
    let size = file.metadata()?.len();
    if expected_size.is_some_and(|expected| size != expected) {
        return Err(mismatch());
    }
    if size > budget.limits.max_metadata_bytes as u64 {
        return Err(capacity());
    }
    let memory = budget.reserve((size as usize).saturating_mul(decode_multiplier))?;
    let mut bytes = Vec::with_capacity(size as usize);
    file.take(size.saturating_add(1)).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != size || sha256_hex(&bytes) != expected_sha256 {
        return Err(mismatch());
    }
    Ok((bytes, memory))
}

fn read_verified_candidate_manifest(
    manifest: &crate::model::ObjectRef,
    max_bytes: u64,
) -> Result<Vec<u8>> {
    if manifest.bytes > max_bytes {
        return Err(invalid_manifest(
            "candidate manifest size exceeds metadata limit",
        ));
    }
    let path = Path::new(&manifest.path);
    let file = crate::storage::custody_fs::open_regular_file_nofollow(path).map_err(|error| {
        if error.code() == "invalid_path" {
            invalid_manifest("candidate manifest path must be a regular non-symlink file")
        } else {
            error
        }
    })?;
    if file.metadata()?.len() != manifest.bytes {
        return Err(invalid_manifest(
            "candidate manifest size differs from receipt identity",
        ));
    }
    let capacity = usize::try_from(manifest.bytes)
        .map_err(|_| invalid_manifest("candidate manifest size is not addressable"))?;
    let mut bytes = Vec::with_capacity(capacity);
    file.take(manifest.bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 != manifest.bytes {
        return Err(invalid_manifest(
            "candidate manifest byte count differs from receipt identity",
        ));
    }
    if !valid_sha256_hex(&manifest.digest)
        || blake3::hash(&bytes).to_hex().as_str() != manifest.digest
    {
        return Err(invalid_manifest(
            "candidate manifest digest differs from receipt identity",
        ));
    }
    Ok(bytes)
}

fn validate_entry(entry: &ManagedManifestEntry) -> Result<()> {
    if entry.role.trim().is_empty()
        || entry.name.trim().is_empty()
        || !valid_sha256_hex(&entry.sha256)
    {
        return Err(invalid_manifest("managed manifest entry is malformed"));
    }
    Ok(())
}

fn canonical_sha256(
    dataset: &Id,
    operation: &Id,
    kind: &str,
    entries: &[ManagedManifestEntry],
) -> Result<String> {
    let bytes = serde_json::to_vec(&CanonicalManifestBody {
        format: MANAGED_MANIFEST_FORMAT,
        dataset,
        operation,
        kind,
        entries,
    })?;
    Ok(sha256_hex(&bytes))
}

fn invalid_manifest(message: &str) -> Error {
    Error::refusal("invalid_managed_manifest", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evidence::{stream_digests, verify_reader_digests};

    #[test]
    fn managed_manifest_is_deterministic_sha256_only_and_detects_tampering() {
        let dataset = Id::new("bills").unwrap();
        let op = Id::new("op-1").unwrap();
        let entry_a = ManagedManifestEntry {
            role: "output".into(),
            name: "items".into(),
            path: "releases/items.parquet".into(),
            sha256: sha256_hex(b"parquet-a"),
            size: Some(9),
            rows: Some(3),
        };
        let entry_b = ManagedManifestEntry {
            role: "report".into(),
            name: "summary".into(),
            path: "releases/summary.json".into(),
            sha256: sha256_hex(b"report-b"),
            size: Some(8),
            rows: None,
        };
        let first = ManagedManifest::new(
            dataset.clone(),
            op.clone(),
            "managed_job",
            vec![entry_b.clone(), entry_a.clone()],
        )
        .unwrap();
        let second =
            ManagedManifest::new(dataset, op, "managed_job", vec![entry_a, entry_b]).unwrap();
        assert_eq!(first, second);
        assert_eq!(first.format, MANAGED_MANIFEST_FORMAT);
        first.verify().unwrap();

        let serialized = serde_json::to_string(&first).unwrap();
        assert!(!serialized.contains("blake3"));
        assert!(!serialized.contains("bytes_base64"));

        let decoded = ManagedManifest::from_json_str(&serialized).unwrap();
        assert_eq!(decoded, first);
        decoded.verify().unwrap();

        let duplicate_key = serialized.replacen(
            r#""kind":"managed_job""#,
            r#""kind":"managed_job","kind":"managed_job""#,
            1,
        );
        assert_eq!(
            ManagedManifest::from_json_str(&duplicate_key)
                .unwrap_err()
                .code(),
            "invalid_json"
        );

        let unknown_field = serialized.replacen(
            r#""kind":"managed_job""#,
            r#""kind":"managed_job","rogue":true"#,
            1,
        );
        assert_eq!(
            ManagedManifest::from_json_str(&unknown_field)
                .unwrap_err()
                .code(),
            "invalid_json"
        );

        let mut tampered = first.clone();
        tampered.entries[0].size = Some(999);
        assert_eq!(
            tampered.verify().unwrap_err().code(),
            "invalid_managed_manifest"
        );
    }

    #[test]
    fn streaming_digest_verification_supports_sha256_only_and_dual_hash_modes() {
        let payload = b"prospective sha256-only payload";
        let sha = sha256_hex(payload);
        let b3 = blake3::hash(payload).to_hex().to_string();

        // Prospective SHA-256-only mode skips BLAKE3 completely.
        let mut mirrored = Vec::new();
        stream_digests(
            &payload[..],
            Some(&mut mirrored),
            payload.len() as u64,
            &sha,
            None,
        )
        .unwrap();
        assert_eq!(mirrored, payload);
        verify_reader_digests(&payload[..], payload.len() as u64, &sha, None).unwrap();
        assert!(
            verify_reader_digests(&payload[..], payload.len() as u64, &"0".repeat(64), None)
                .is_err()
        );

        // Legacy dual-hash mode continues verifying both SHA-256 and BLAKE3.
        verify_reader_digests(&payload[..], payload.len() as u64, &sha, Some(&b3)).unwrap();
        assert!(
            verify_reader_digests(
                &payload[..],
                payload.len() as u64,
                &sha,
                Some(&"f".repeat(64)),
            )
            .is_err()
        );
    }

    #[test]
    fn from_managed_build_verifies_candidate_manifest_and_rejects_symlinks_truncation_and_tampering()
     {
        let root = tempfile::tempdir().unwrap();
        let dataset = Id::new("comments").unwrap();
        let operation = Id::new("op-build").unwrap();
        let policy_id = Id::new("pol-1").unwrap();
        let rules_sha = sha256_hex(b"rules-v1");

        let manifest_path = root.path().join("release-manifest.json");
        let manifest_bytes = br#"{"dataset":"comments","version":"op-build"}"#;
        std::fs::write(&manifest_path, manifest_bytes).unwrap();
        let valid_ref = crate::model::ObjectRef {
            owner: dataset.clone(),
            path: manifest_path.to_string_lossy().into_owned(),
            digest: blake3::hash(manifest_bytes).to_hex().to_string(),
            bytes: manifest_bytes.len() as u64,
        };
        let make_receipt = |manifest: crate::model::ObjectRef| {
            ManagedBuildReceipt::fixture_for_manifest_test(
                dataset.clone(),
                operation.clone(),
                policy_id.clone(),
                rules_sha.clone(),
                Some(crate::model::VersionRef {
                    dataset: dataset.clone(),
                    version: operation.clone(),
                    manifest,
                }),
            )
        };

        // 1. Valid candidate manifest succeeds and seals pure SHA-256 identity.
        let sealed = make_receipt(valid_ref.clone())
            .to_sha256_manifest()
            .unwrap();
        sealed.verify().unwrap();
        assert_eq!(sealed.kind, "managed_build");
        let manifest_entry = sealed
            .entries
            .iter()
            .find(|entry| entry.role == "release_manifest")
            .unwrap();
        assert_eq!(manifest_entry.sha256, sha256_hex(manifest_bytes));
        assert_eq!(manifest_entry.size, Some(manifest_bytes.len() as u64));
        assert!(!serde_json::to_string(&sealed).unwrap().contains("blake3"));

        // 2. Symlink path is refused fail-closed even when targeting valid bytes.
        #[cfg(unix)]
        {
            let link_path = root.path().join("manifest-symlink.json");
            std::os::unix::fs::symlink(&manifest_path, &link_path).unwrap();
            let mut symlink_ref = valid_ref.clone();
            symlink_ref.path = link_path.to_string_lossy().into_owned();
            assert_eq!(
                make_receipt(symlink_ref)
                    .to_sha256_manifest()
                    .unwrap_err()
                    .code(),
                "invalid_managed_manifest"
            );
        }

        // 3. Oversized declared manifest is refused fail-closed before reading.
        let mut oversized_ref = valid_ref.clone();
        oversized_ref.bytes = (crate::budget::Limits::default().max_metadata_bytes as u64) + 1;
        assert_eq!(
            make_receipt(oversized_ref)
                .to_sha256_manifest()
                .unwrap_err()
                .code(),
            "invalid_managed_manifest"
        );

        // 4. Empty candidate BLAKE3 digest is refused fail-closed.
        let mut empty_digest_ref = valid_ref.clone();
        empty_digest_ref.digest.clear();
        assert_eq!(
            make_receipt(empty_digest_ref)
                .to_sha256_manifest()
                .unwrap_err()
                .code(),
            "invalid_managed_manifest"
        );

        // 5. Same-length tampered bytes (mismatched BLAKE3) are refused fail-closed.
        let mut tampered_bytes = manifest_bytes.to_vec();
        tampered_bytes[0] ^= 0x01;
        std::fs::write(&manifest_path, &tampered_bytes).unwrap();
        assert_eq!(
            make_receipt(valid_ref.clone())
                .to_sha256_manifest()
                .unwrap_err()
                .code(),
            "invalid_managed_manifest"
        );

        // 6. Truncated manifest (size mismatch) is refused fail-closed.
        std::fs::write(&manifest_path, &manifest_bytes[..5]).unwrap();
        assert_eq!(
            make_receipt(valid_ref)
                .to_sha256_manifest()
                .unwrap_err()
                .code(),
            "invalid_managed_manifest"
        );
    }
}
