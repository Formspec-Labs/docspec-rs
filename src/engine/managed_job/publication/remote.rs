//! Shared remote publication & guarded CAS pointer lifecycle for whole-job releases.
// Rust guideline compliant 2026-02-21

use super::*;

pub(crate) const REMOTE_INTENT_PREFIX: &str = "job-remote-pub-intent/";
pub(crate) const REMOTE_STATE_PREFIX: &str = "job-remote-pub-state/";

const REQUIRED_CATALOG_ARTIFACTS: [&str; 3] = [
    "catalog.ddk.json",
    "catalog.lock.json",
    "catalog.report.json",
];
const SECRET_KEYS: [&str; 3] = [
    "s3.access-key-id",
    "s3.secret-access-key",
    "s3.session-token",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum RemotePublicationCommand {
    Publish(Box<RemotePublicationRequest>),
    Restore(Box<RemoteRestoreRequest>),
    Inspect {
        dataset: Id,
        operation: Id,
    },
    Reconcile {
        dataset: Id,
        operation: Id,
        destination: RemoteDestinationConfig,
    },
    VerifyReadback {
        destination: RemoteDestinationConfig,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_etag: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_release_id: Option<String>,
        /// When `true`, downloads and hashes every catalog artifact and Parquet member via `GET`.
        #[serde(default)]
        deep_audit: bool,
    },
    PruneOrphans {
        dataset: Id,
        destination: RemoteDestinationConfig,
        candidate_keys: Vec<String>,
        #[serde(default)]
        apply: bool,
        #[serde(default)]
        refuse_protected: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteDestinationConfig {
    pub owned_prefix: String,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    #[serde(default)]
    pub secret_env: BTreeMap<String, String>,
    pub release_prefix: String,
    pub pointer_key: String,
}

impl RemoteDestinationConfig {
    fn sanitized(&self) -> SanitizedRemoteDestination {
        let properties = self
            .properties
            .iter()
            .filter(|(k, _)| !SECRET_KEYS.contains(&k.as_str()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        SanitizedRemoteDestination {
            owned_prefix: self.owned_prefix.clone(),
            properties,
            release_prefix: self.release_prefix.clone(),
            pointer_key: self.pointer_key.clone(),
        }
    }

    fn validate_paths(&self) -> Result<()> {
        if !self.owned_prefix.starts_with("s3://")
            || !relative_key_valid(&self.release_prefix)
            || !relative_key_valid(&self.pointer_key)
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn remote_uri(&self, key: &str) -> Result<String> {
        if !relative_key_valid(key) {
            return Err(invalid());
        }
        Ok(format!(
            "{}/{}",
            self.owned_prefix.trim_end_matches('/'),
            key.trim_start_matches('/')
        ))
    }

    #[cfg(feature = "remote")]
    fn resolve_objects(&self) -> Result<crate::storage::remote::RemoteObjects> {
        let props = self
            .properties
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let secrets = self
            .secret_env
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        crate::storage::remote::remote_objects(&self.owned_prefix, props, secrets)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SanitizedRemoteDestination {
    pub owned_prefix: String,
    pub properties: BTreeMap<String, String>,
    pub release_prefix: String,
    pub pointer_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteCatalogArtifact {
    pub name: String,
    pub remote_key: String,
    pub content_type: String,
    pub size: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blake3: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_base64: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PinnedRemoteCatalogArtifact {
    pub name: String,
    pub remote_key: String,
    pub content_type: String,
    pub size: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blake3: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteTableMember {
    pub output_name: String,
    #[serde(default)]
    pub partition_values: BTreeMap<String, String>,
    pub object: ObjectRef,
    pub remote_key: String,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blake3: Option<String>,
    pub md5: String,
    pub rows: u64,
    pub size: u64,
    pub content_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteLogicalTable {
    pub table_name: String,
    #[serde(default)]
    pub partition_keys: Vec<String>,
    pub members: Vec<RemoteTableMember>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExpectedRemotePointer {
    Absent,
    Present {
        etag: String,
        sha256: String,
        size: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemotePointerInput {
    pub content_type: String,
    pub cache_control: String,
    pub bytes_base64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemotePublicationRequest {
    pub dataset: Id,
    pub operation: Id,
    pub candidate: JobCandidateRef,
    pub job_request_digest: String,
    pub policy_id: Id,
    pub accepted_qualification: String,
    pub expected_epoch: u64,
    pub expected_selection_revision: i64,
    pub destination: RemoteDestinationConfig,
    pub release_id: String,
    pub catalog_artifacts: Vec<RemoteCatalogArtifact>,
    pub logical_tables: Vec<RemoteLogicalTable>,
    #[serde(default)]
    pub private_outputs: Vec<String>,
    pub expected_pointer: ExpectedRemotePointer,
    pub pointer: RemotePointerInput,
    /// When `true`, performs full-body `GET` SHA-256 and BLAKE3 readback instead of `HEAD` checks.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deep_audit: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteRestoreRequest {
    pub dataset: Id,
    pub operation: Id,
    pub source_operation: Id,
    pub expected_epoch: u64,
    pub destination: RemoteDestinationConfig,
    pub release_id: String,
    pub expected_pointer: ExpectedRemotePointer,
    pub pointer: RemotePointerInput,
    /// When `true`, downloads and hashes every catalog artifact and Parquet member via `GET`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deep_audit: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemotePublicationPhase {
    Planned,
    Uploading,
    PointerPending,
    Unconfirmed,
    Committed,
    Superseded,
    NotFound,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemotePublicationIntent {
    pub operation: Id,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_operation: Option<Id>,
    pub dataset: Id,
    pub request_digest: String,
    pub candidate: JobCandidateRef,
    pub job_request_digest: String,
    pub policy_id: Id,
    pub accepted_qualification: String,
    pub epoch: u64,
    pub destination: SanitizedRemoteDestination,
    pub release_id: String,
    pub catalog_artifacts: Vec<PinnedRemoteCatalogArtifact>,
    pub logical_tables: Vec<RemoteLogicalTable>,
    pub expected_pointer: ExpectedRemotePointer,
    pub pointer_pin: PublicationPointerPin,
    pub pointer_sha256: String,
    pub pointer_size: u64,
    pub protected_objects: Vec<ObjectRef>,
    pub protected_remote_uris: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemotePublicationState {
    pub operation: Id,
    pub attempt_id: Id,
    pub phase: RemotePublicationPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_etag: Option<String>,
    #[serde(default)]
    pub reconciled: bool,
    #[serde(default)]
    pub uploaded_keys: Vec<String>,
    #[serde(default)]
    pub reused_keys: Vec<String>,
    #[serde(default)]
    pub protected_remote_uris: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_code: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadbackCatalogArtifact {
    pub name: String,
    pub remote_key: String,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blake3: Option<String>,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadbackLogicalTable {
    pub table_name: String,
    pub partition_keys: Vec<String>,
    pub members: Vec<ReadbackTableMember>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadbackTableMember {
    pub output_name: String,
    pub partition_values: BTreeMap<String, String>,
    pub remote_key: String,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blake3: Option<String>,
    pub md5: String,
    pub rows: u64,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteReadbackReport {
    pub pointer_uri: String,
    pub etag: Option<String>,
    pub pointer_sha256: String,
    pub pointer_bytes: u64,
    pub release_id: String,
    pub catalog_artifacts: Vec<ReadbackCatalogArtifact>,
    pub logical_tables: Vec<ReadbackLogicalTable>,
    pub verified_object_count: usize,
}

#[derive(Debug, Serialize)]
pub struct RemotePublicationReceipt {
    pub dataset: Id,
    pub operation: Id,
    pub status: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub release_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pointer_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub committed_etag: Option<String>,
    pub reconciled: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub uploaded_keys: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub reused_keys: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub protected_uris: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub deleted_keys: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub readback: Option<RemoteReadbackReport>,
    #[serde(skip)]
    _memory: Option<tokio::sync::OwnedSemaphorePermit>,
}

fn remote_key_component(value: &str) -> bool {
    !value.is_empty()
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-=".contains(&byte))
}

fn relative_key_valid(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with('/')
        && !value.ends_with('/')
        && value.split('/').all(remote_key_component)
}

fn release_scoped_key(release_prefix: &str, release_id: &str, remote_key: &str) -> bool {
    relative_key_valid(remote_key)
        && remote_key.starts_with(&format!("{release_prefix}/{release_id}/"))
}

fn conflict_error(message: &str) -> Error {
    Error::refusal("remote_conflict", message)
}

fn unconfirmed_error(message: &str) -> Error {
    Error::refusal("remote_unconfirmed", message)
}

fn decode_pointer_bytes(input: &RemotePointerInput) -> Result<(Vec<u8>, String, u64)> {
    if !header(&input.content_type) || !header(&input.cache_control) {
        return Err(invalid());
    }
    let bytes = STANDARD
        .decode(&input.bytes_base64)
        .map_err(|_| invalid())?;
    if bytes.is_empty() || STANDARD.encode(&bytes) != input.bytes_base64 {
        return Err(invalid());
    }
    let digest = sha256(&bytes);
    let size = bytes.len() as u64;
    Ok((bytes, digest, size))
}

fn validate_expected_pointer(expected: &ExpectedRemotePointer) -> Result<()> {
    match expected {
        ExpectedRemotePointer::Absent => Ok(()),
        ExpectedRemotePointer::Present {
            etag,
            sha256: s,
            size,
        } => {
            if !header(etag) || !valid_sha256(s) || *size == 0 {
                return Err(invalid());
            }
            Ok(())
        }
    }
}

fn live_matches_expected(
    live: Option<&(Vec<u8>, Option<String>)>,
    expected: &ExpectedRemotePointer,
) -> bool {
    match (live, expected) {
        (None, ExpectedRemotePointer::Absent) => true,
        (
            Some((bytes, Some(live_etag))),
            ExpectedRemotePointer::Present {
                etag,
                sha256: s,
                size,
            },
        ) => live_etag == etag && bytes.len() as u64 == *size && sha256(bytes) == *s,
        _ => false,
    }
}

fn live_matches_target(
    live: Option<&(Vec<u8>, Option<String>)>,
    target_sha256: &str,
    target_size: u64,
) -> bool {
    let Some((bytes, Some(_))) = live else {
        return false;
    };
    bytes.len() as u64 == target_size && sha256(bytes) == target_sha256
}

fn optional_blake3_matches(entry: &serde_json::Value, expected: Option<&str>) -> bool {
    match (entry.get("blake3"), expected) {
        (None, None) | (Some(serde_json::Value::Null), None) => true,
        (Some(value), Some(exp)) => value.as_str() == Some(exp),
        _ => false,
    }
}

fn verify_pointer_binds_release(
    pointer_bytes: &[u8],
    release_id: &str,
    catalog_pins: &[PinnedRemoteCatalogArtifact],
    logical_tables: &[RemoteLogicalTable],
    catalog_contents: &BTreeMap<String, Vec<u8>>,
) -> Result<()> {
    let doc: serde_json::Value = serde_json::from_slice(pointer_bytes).map_err(|_| invalid())?;
    let obj = doc.as_object().ok_or_else(invalid)?;
    if obj.get("release_id").and_then(|v| v.as_str()) != Some(release_id) {
        return Err(invalid());
    }
    let (manifest_doc, manifest_key): (serde_json::Value, Option<&str>) =
        if let Some(rm) = obj.get("release_manifest") {
            let key = rm
                .get("remote_key")
                .and_then(|v| v.as_str())
                .ok_or_else(invalid)?;
            let pin = catalog_pins
                .iter()
                .find(|c| c.remote_key == key)
                .ok_or_else(invalid)?;
            if rm.get("sha256").and_then(|v| v.as_str()) != Some(pin.sha256.as_str())
                || !optional_blake3_matches(rm, pin.blake3.as_deref())
                || rm.get("size").and_then(|v| v.as_u64()) != Some(pin.size)
            {
                return Err(invalid());
            }
            let raw = catalog_contents.get(key).ok_or_else(invalid)?;
            (
                serde_json::from_slice(raw).map_err(|_| invalid())?,
                Some(key),
            )
        } else {
            (doc.clone(), None)
        };
    let mobj = manifest_doc.as_object().ok_or_else(invalid)?;
    if let Some(m_rel) = mobj.get("release_id").and_then(|v| v.as_str())
        && m_rel != release_id
    {
        return Err(invalid());
    }
    let ptr_catalog = mobj
        .get("catalog_artifacts")
        .and_then(|v| v.as_array())
        .ok_or_else(invalid)?;
    let expected_catalog: BTreeMap<&str, (&str, Option<&str>, u64)> = catalog_pins
        .iter()
        .filter(|c| manifest_key != Some(c.remote_key.as_str()))
        .map(|c| {
            (
                c.remote_key.as_str(),
                (c.sha256.as_str(), c.blake3.as_deref(), c.size),
            )
        })
        .collect();
    if ptr_catalog.len() != expected_catalog.len() {
        return Err(invalid());
    }
    for entry in ptr_catalog {
        let key = entry
            .get("remote_key")
            .and_then(|v| v.as_str())
            .ok_or_else(invalid)?;
        let &(exp_sha, exp_b3, exp_size) = expected_catalog.get(key).ok_or_else(invalid)?;
        if entry.get("sha256").and_then(|v| v.as_str()) != Some(exp_sha)
            || !optional_blake3_matches(entry, exp_b3)
            || entry.get("size").and_then(|v| v.as_u64()) != Some(exp_size)
        {
            return Err(invalid());
        }
    }
    let ptr_tables = mobj
        .get("logical_tables")
        .and_then(|v| v.as_array())
        .ok_or_else(invalid)?;
    if ptr_tables.len() != logical_tables.len() {
        return Err(invalid());
    }
    for (pt, lt) in ptr_tables.iter().zip(logical_tables.iter()) {
        if pt.get("table_name").and_then(|v| v.as_str()) != Some(lt.table_name.as_str()) {
            return Err(invalid());
        }
        let pm = pt
            .get("members")
            .and_then(|v| v.as_array())
            .ok_or_else(invalid)?;
        if pm.len() != lt.members.len() {
            return Err(invalid());
        }
        for (p_m, m) in pm.iter().zip(lt.members.iter()) {
            if p_m.get("remote_key").and_then(|v| v.as_str()) != Some(m.remote_key.as_str())
                || p_m.get("sha256").and_then(|v| v.as_str()) != Some(m.sha256.as_str())
                || !optional_blake3_matches(p_m, m.blake3.as_deref())
                || p_m.get("size").and_then(|v| v.as_u64()) != Some(m.size)
                || p_m.get("rows").and_then(|v| v.as_u64()) != Some(m.rows)
            {
                return Err(invalid());
            }
        }
    }
    Ok(())
}

fn load_catalog_artifact_bytes(
    artifact: &RemoteCatalogArtifact,
    budget: &Budget,
) -> Result<Vec<u8>> {
    if !header(&artifact.content_type)
        || !valid_sha256(&artifact.sha256)
        || !artifact.blake3.as_deref().is_none_or(valid_sha256)
    {
        return Err(invalid());
    }
    let bytes = match (&artifact.path, &artifact.bytes_base64) {
        (Some(path), None) => {
            let job_art = JobArtifact {
                path: path.clone(),
                sha256: artifact.sha256.clone(),
            };
            read_artifact_sized(&job_art, Some(artifact.size), budget)?.value
        }
        (None, Some(b64)) => {
            let raw = STANDARD.decode(b64).map_err(|_| invalid())?;
            if raw.len() as u64 != artifact.size || sha256(&raw) != artifact.sha256 {
                return Err(invalid());
            }
            raw
        }
        _ => return Err(invalid()),
    };
    if bytes.len() as u64 != artifact.size
        || sha256(&bytes) != artifact.sha256
        || artifact
            .blake3
            .as_deref()
            .is_some_and(|b3| blake3::hash(&bytes).to_hex().as_str() != b3)
    {
        return Err(invalid());
    }
    Ok(bytes)
}

type PreparedCatalogArtifacts = (Vec<PinnedRemoteCatalogArtifact>, BTreeMap<String, Vec<u8>>);

fn is_unified_sha256_manifest_bytes(raw: &[u8], release_id: &str) -> bool {
    let Ok(doc) = serde_json::from_slice::<serde_json::Value>(raw) else {
        return false;
    };
    let Some(format) = doc.get("format").and_then(serde_json::Value::as_str) else {
        return false;
    };
    if format != crate::engine::MANAGED_MANIFEST_FORMAT {
        return false;
    }
    if let Ok(manifest) = serde_json::from_value::<crate::engine::ManagedManifest>(doc.clone()) {
        return manifest.verify().is_ok();
    }
    doc.get("release_id").and_then(serde_json::Value::as_str) == Some(release_id)
        && doc
            .get("logical_tables")
            .and_then(serde_json::Value::as_array)
            .is_some()
}

fn validate_catalog_artifacts(
    artifacts: &[RemoteCatalogArtifact],
    release_prefix: &str,
    release_id: &str,
    budget: &Budget,
) -> Result<PreparedCatalogArtifacts> {
    if artifacts.is_empty() {
        return Err(invalid());
    }
    let mut names = BTreeSet::new();
    let mut remote_keys = BTreeSet::new();
    let mut pins = Vec::with_capacity(artifacts.len());
    let mut contents = BTreeMap::new();
    for art in artifacts {
        if art.name.is_empty()
            || art.name.starts_with('/')
            || art.name.split('/').any(|part| !component(part))
            || !names.insert(art.name.as_str())
            || !release_scoped_key(release_prefix, release_id, &art.remote_key)
            || !remote_keys.insert(art.remote_key.as_str())
        {
            return Err(invalid());
        }
        let raw = load_catalog_artifact_bytes(art, budget)?;
        contents.insert(art.remote_key.clone(), raw);
        pins.push(PinnedRemoteCatalogArtifact {
            name: art.name.clone(),
            remote_key: art.remote_key.clone(),
            content_type: art.content_type.clone(),
            size: art.size,
            sha256: art.sha256.clone(),
            blake3: art.blake3.clone(),
        });
    }
    let has_legacy_ddk = artifacts.iter().any(|art| {
        REQUIRED_CATALOG_ARTIFACTS
            .iter()
            .any(|req| art.name == *req || art.name.ends_with(&format!("/{req}")))
    });
    let has_unified_manifest = !has_legacy_ddk
        && artifacts.iter().any(|art| {
            (art.name == "manifest.json" || art.name.ends_with("/manifest.json"))
                && contents
                    .get(&art.remote_key)
                    .is_some_and(|raw| is_unified_sha256_manifest_bytes(raw, release_id))
        });
    if !has_unified_manifest {
        for required in REQUIRED_CATALOG_ARTIFACTS {
            let present = artifacts
                .iter()
                .any(|art| art.name == required || art.name.ends_with(&format!("/{required}")));
            if !present {
                return Err(Error::refusal(
                    "publication_intent_mismatch",
                    format!("remote publication requires frozen catalog artifact {required}"),
                ));
            }
        }
    }
    Ok((pins, contents))
}

fn validate_logical_tables(
    tables: &[RemoteLogicalTable],
    private_outputs: &[String],
    manifest: &Manifest,
    dataset: &Id,
    release_prefix: &str,
    release_id: &str,
    used_remote_keys: &mut BTreeSet<String>,
) -> Result<()> {
    if tables.is_empty() {
        return Err(invalid());
    }
    let manifest_outputs: BTreeMap<&str, &CompletedOutput> = manifest
        .outputs
        .iter()
        .map(|o| (o.name.as_str(), o))
        .collect();
    let private_set: BTreeSet<&str> = private_outputs.iter().map(String::as_str).collect();
    let mut seen_outputs = BTreeSet::new();
    let mut seen_tables = BTreeSet::new();
    for table in tables {
        if table.table_name.is_empty()
            || !component(&table.table_name)
            || !seen_tables.insert(table.table_name.as_str())
            || table.members.is_empty()
        {
            return Err(invalid());
        }
        let expected_keys: BTreeSet<&str> =
            table.partition_keys.iter().map(String::as_str).collect();
        if expected_keys.len() != table.partition_keys.len() {
            return Err(invalid());
        }
        let mut seen_partitions = BTreeSet::new();
        for member in &table.members {
            if private_set.contains(member.output_name.as_str())
                || !seen_outputs.insert(member.output_name.clone())
                || !release_scoped_key(release_prefix, release_id, &member.remote_key)
                || !used_remote_keys.insert(member.remote_key.clone())
                || !header(&member.content_type)
                || !valid_sha256(&member.sha256)
                || !member.blake3.as_deref().is_none_or(valid_sha256)
            {
                return Err(invalid());
            }
            let member_keys: BTreeSet<&str> =
                member.partition_values.keys().map(String::as_str).collect();
            if member_keys != expected_keys {
                return Err(Error::refusal(
                    "publication_intent_mismatch",
                    "logical table member partition keys do not match table declaration",
                ));
            }
            if !seen_partitions.insert(member.partition_values.clone()) {
                return Err(Error::refusal(
                    "publication_intent_mismatch",
                    "duplicate partition values in remote logical table",
                ));
            }
            let completed = manifest_outputs
                .get(member.output_name.as_str())
                .ok_or_else(invalid)?;
            if completed.completion != member.object
                || completed.completion.owner != *dataset
                || member
                    .blake3
                    .as_deref()
                    .is_some_and(|b3| completed.completion.digest != b3)
                || completed.sha256 != member.sha256
                || completed.md5 != member.md5
                || completed.rows != member.rows
                || completed.size != member.size
            {
                return Err(invalid());
            }
            let file_meta = std::fs::symlink_metadata(&completed.completion.path)?;
            if file_meta.file_type().is_symlink() || !file_meta.file_type().is_file() {
                return Err(invalid());
            }
        }
    }
    for name in manifest_outputs.keys() {
        if !seen_outputs.contains(*name) && !private_set.contains(*name) {
            return Err(Error::refusal(
                "publication_intent_mismatch",
                format!(
                    "accepted whole-job output {name} missing from remote logical table inventory"
                ),
            ));
        }
    }
    Ok(())
}

fn parse_optional_blake3(entry: &serde_json::Value) -> Result<Option<String>> {
    match entry.get("blake3") {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .filter(|digest| valid_sha256(digest))
            .map(|digest| Some(digest.to_owned()))
            .ok_or_else(invalid),
    }
}

fn check_catalog_list_has_required(
    doc: &serde_json::Value,
    artifacts: &[ReadbackCatalogArtifact],
) -> Result<()> {
    let has_legacy_ddk = artifacts.iter().any(|art| {
        REQUIRED_CATALOG_ARTIFACTS
            .iter()
            .any(|req| art.name == *req || art.name.ends_with(&format!("/{req}")))
    });
    if !has_legacy_ddk
        && doc.get("format").and_then(serde_json::Value::as_str)
            == Some(crate::engine::MANAGED_MANIFEST_FORMAT)
    {
        return Ok(());
    }
    for required in REQUIRED_CATALOG_ARTIFACTS {
        let found = artifacts
            .iter()
            .any(|a| a.name == required || a.name.ends_with(&format!("/{required}")));
        if !found {
            return Err(Error::refusal(
                "remote_readback",
                format!("remote readback missing frozen catalog artifact {required}"),
            ));
        }
    }
    Ok(())
}

fn parse_readback_manifest(
    doc: &serde_json::Value,
    destination: &RemoteDestinationConfig,
) -> Result<(
    String,
    Vec<ReadbackCatalogArtifact>,
    Vec<ReadbackLogicalTable>,
)> {
    let release_id = doc
        .get("release_id")
        .and_then(|v| v.as_str())
        .filter(|s| valid_sha256(s))
        .ok_or_else(|| {
            Error::refusal(
                "remote_readback",
                "pointer/manifest missing valid release_id",
            )
        })?
        .to_owned();
    let cats_val = doc
        .get("catalog_artifacts")
        .and_then(|v| v.as_array())
        .ok_or_else(|| {
            Error::refusal(
                "remote_readback",
                "pointer/manifest missing catalog_artifacts",
            )
        })?;
    let mut cats = Vec::with_capacity(cats_val.len());
    for entry in cats_val {
        let name = entry
            .get("name")
            .and_then(|v| v.as_str())
            .ok_or_else(invalid)?
            .to_owned();
        let remote_key = entry
            .get("remote_key")
            .and_then(|v| v.as_str())
            .ok_or_else(invalid)?
            .to_owned();
        let sha256_s = entry
            .get("sha256")
            .and_then(|v| v.as_str())
            .ok_or_else(invalid)?
            .to_owned();
        let blake3_s = parse_optional_blake3(entry)?;
        let size = entry
            .get("size")
            .and_then(|v| v.as_u64())
            .ok_or_else(invalid)?;
        destination.remote_uri(&remote_key)?;
        cats.push(ReadbackCatalogArtifact {
            name,
            remote_key,
            sha256: sha256_s,
            blake3: blake3_s,
            size,
        });
    }
    check_catalog_list_has_required(doc, &cats)?;
    let tables_val = doc
        .get("logical_tables")
        .and_then(|v| v.as_array())
        .ok_or_else(|| {
            Error::refusal("remote_readback", "pointer/manifest missing logical_tables")
        })?;
    let mut tables = Vec::with_capacity(tables_val.len());
    for entry in tables_val {
        let table_name = entry
            .get("table_name")
            .and_then(|v| v.as_str())
            .ok_or_else(invalid)?
            .to_owned();
        let partition_keys = entry
            .get("partition_keys")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .map(|v| v.as_str().map(str::to_owned).ok_or_else(invalid))
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();
        let members_val = entry
            .get("members")
            .and_then(|v| v.as_array())
            .ok_or_else(invalid)?;
        let mut members = Vec::with_capacity(members_val.len());
        for m in members_val {
            let output_name = m
                .get("output_name")
                .and_then(|v| v.as_str())
                .ok_or_else(invalid)?
                .to_owned();
            let partition_values = m
                .get("partition_values")
                .map(|v| serde_json::from_value::<BTreeMap<String, String>>(v.clone()))
                .transpose()?
                .unwrap_or_default();
            let remote_key = m
                .get("remote_key")
                .and_then(|v| v.as_str())
                .ok_or_else(invalid)?
                .to_owned();
            destination.remote_uri(&remote_key)?;
            let sha256_s = m
                .get("sha256")
                .and_then(|v| v.as_str())
                .ok_or_else(invalid)?
                .to_owned();
            let blake3_s = parse_optional_blake3(m)?;
            let md5 = m
                .get("md5")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            let rows = m.get("rows").and_then(|v| v.as_u64()).unwrap_or(0);
            let size = m.get("size").and_then(|v| v.as_u64()).ok_or_else(invalid)?;
            members.push(ReadbackTableMember {
                output_name,
                partition_values,
                remote_key,
                sha256: sha256_s,
                blake3: blake3_s,
                md5,
                rows,
                size,
            });
        }
        tables.push(ReadbackLogicalTable {
            table_name,
            partition_keys,
            members,
        });
    }
    Ok((release_id, cats, tables))
}

pub(in crate::engine::managed_job) fn intent_roots(
    key: &str,
    json: &str,
    table: &str,
    budget: &Budget,
) -> Result<Vec<ObjectRef>> {
    let _memory = budget.reserve(json.len().saturating_mul(8).saturating_add(4096))?;
    let operation = key.strip_prefix(REMOTE_INTENT_PREFIX).ok_or_else(invalid)?;
    let intent: RemotePublicationIntent = serde_json::from_str(json)?;
    if intent.operation.as_str() != operation
        || crate::catalog::lifecycle_ident(&intent.dataset).to_string() != table
    {
        return Err(mismatch());
    }
    Ok(intent.protected_objects)
}

pub(in crate::engine::managed_job) fn validate_state_record(
    key: &str,
    json: &str,
    budget: &Budget,
) -> Result<()> {
    let _memory = budget.reserve(json.len().saturating_mul(8).saturating_add(1024))?;
    let operation = key.strip_prefix(REMOTE_STATE_PREFIX).ok_or_else(invalid)?;
    let state: RemotePublicationState = serde_json::from_str(json)?;
    if state.operation.as_str() != operation {
        return Err(mismatch());
    }
    Ok(())
}

fn sanitized_publish_digest(request: &RemotePublicationRequest) -> Result<String> {
    let mut clone = request.clone();
    clone.destination.properties = clone.destination.sanitized().properties;
    clone.destination.secret_env.clear();
    // Audit verbosity does not alter the publication intent's logical identity.
    clone.deep_audit = false;
    json_identity(&clone)
}

fn sanitized_restore_digest(request: &RemoteRestoreRequest) -> Result<String> {
    let mut clone = request.clone();
    clone.destination.properties = clone.destination.sanitized().properties;
    clone.destination.secret_env.clear();
    clone.deep_audit = false;
    json_identity(&clone)
}

impl RemotePublicationReceipt {
    fn from_state(intent: &RemotePublicationIntent, state: &RemotePublicationState) -> Self {
        let status = match state.phase {
            RemotePublicationPhase::Committed => "committed",
            RemotePublicationPhase::Unconfirmed => "unconfirmed",
            RemotePublicationPhase::Superseded => "superseded",
            RemotePublicationPhase::PointerPending => "pointer_pending",
            RemotePublicationPhase::Uploading => "uploading",
            RemotePublicationPhase::Planned => "planned",
            RemotePublicationPhase::NotFound => "not_found",
        }
        .to_owned();
        let pointer_uri = format!(
            "{}/{}",
            intent.destination.owned_prefix.trim_end_matches('/'),
            intent.destination.pointer_key.trim_start_matches('/')
        );
        Self {
            dataset: intent.dataset.clone(),
            operation: intent.operation.clone(),
            status,
            kind: intent.kind.clone(),
            release_id: Some(intent.release_id.clone()),
            pointer_uri: Some(pointer_uri),
            committed_etag: state.committed_etag.clone(),
            reconciled: state.reconciled,
            uploaded_keys: state.uploaded_keys.clone(),
            reused_keys: state.reused_keys.clone(),
            protected_uris: state.protected_remote_uris.clone(),
            deleted_keys: Vec::new(),
            readback: None,
            _memory: None,
        }
    }
}

impl Engine {
    /// Executes one shared remote publication, CAS pointer swap, reconciliation,
    /// restore, orphan cleanup, or readback verification command.
    pub async fn remote_publication(
        &self,
        command: RemotePublicationCommand,
    ) -> Result<RemotePublicationReceipt> {
        self.require_local()?;
        match command {
            RemotePublicationCommand::Publish(request) => self.remote_publish(*request).await,
            RemotePublicationCommand::Restore(request) => self.remote_restore(*request).await,
            RemotePublicationCommand::Inspect { dataset, operation } => {
                self.remote_inspect(dataset, operation).await
            }
            RemotePublicationCommand::Reconcile {
                dataset,
                operation,
                destination,
            } => self.remote_reconcile(dataset, operation, destination).await,
            RemotePublicationCommand::VerifyReadback {
                destination,
                expected_etag,
                expected_release_id,
                deep_audit,
            } => {
                self.remote_verify_readback(
                    destination,
                    expected_etag,
                    expected_release_id,
                    deep_audit,
                )
                .await
            }
            RemotePublicationCommand::PruneOrphans {
                dataset,
                destination,
                candidate_keys,
                apply,
                refuse_protected,
            } => {
                self.remote_prune_orphans(
                    dataset,
                    destination,
                    candidate_keys,
                    apply,
                    refuse_protected,
                )
                .await
            }
        }
    }

    /// Parses and admits bounded JSON bytes for [`Self::remote_publication`].
    pub async fn remote_publication_bytes(
        &self,
        bytes: Vec<u8>,
    ) -> Result<RemotePublicationReceipt> {
        self.require_local()?;
        let budget = &self.inner.lifecycle.budget;
        if bytes.len() > budget.limits.max_metadata_bytes {
            return Err(capacity());
        }
        let memory = budget.reserve(bytes.len().saturating_mul(32).saturating_add(4096))?;
        let command: RemotePublicationCommand = serde_json::from_slice(&bytes)?;
        drop(bytes);
        self.admit_disk_work(
            memory,
            worker::DiskAdmission::Shared,
            move |engine| async move { engine.remote_publication(command).await },
        )
        .await
    }

    async fn load_remote_pub_pair(
        &self,
        dataset: &Id,
        operation: &Id,
    ) -> Result<Option<(RemotePublicationIntent, RemotePublicationState)>> {
        let view = match self.existing_lifecycle_view(dataset).await {
            Ok(view) => view,
            Err(error) if error.code() == "no_release" => return Ok(None),
            Err(error) => return Err(error),
        };
        let rows = self.inner.lifecycle.rows(&view).await?;
        let intent_key = format!("{REMOTE_INTENT_PREFIX}{operation}");
        let state_key = format!("{REMOTE_STATE_PREFIX}{operation}");
        let Some((_, _, intent)): Option<(i64, usize, RemotePublicationIntent)> =
            rows.get_record(&intent_key)?
        else {
            return Ok(None);
        };
        let (_, _, state): (i64, usize, RemotePublicationState) =
            rows.get_record(&state_key)?.ok_or_else(invalid)?;
        Ok(Some((intent, state)))
    }

    async fn commit_remote_state(
        &self,
        dataset: &Id,
        state: &RemotePublicationState,
    ) -> Result<()> {
        let lock = self.lock(dataset).await;
        let _guard = lock.lock().await;
        let view = self.existing_lifecycle_view(dataset).await?;
        let state_key = format!("{REMOTE_STATE_PREFIX}{}", state.operation);
        let changes = vec![record(&state_key, state)?];
        self.commit_or_compact_job_changes(dataset, &view, changes)
            .await
    }

    async fn remote_inspect(&self, dataset: Id, operation: Id) -> Result<RemotePublicationReceipt> {
        match self.load_remote_pub_pair(&dataset, &operation).await? {
            Some((intent, state)) => Ok(RemotePublicationReceipt::from_state(&intent, &state)),
            None => Ok(RemotePublicationReceipt {
                dataset,
                operation,
                status: "not_found".into(),
                kind: "inspect".into(),
                release_id: None,
                pointer_uri: None,
                committed_etag: None,
                reconciled: false,
                uploaded_keys: Vec::new(),
                reused_keys: Vec::new(),
                protected_uris: Vec::new(),
                deleted_keys: Vec::new(),
                readback: None,
                _memory: None,
            }),
        }
    }

    #[cfg(not(feature = "remote"))]
    async fn remote_publish(
        &self,
        _request: RemotePublicationRequest,
    ) -> Result<RemotePublicationReceipt> {
        Err(Error::refusal(
            "remote_feature",
            "remote publication requires the remote feature",
        ))
    }

    #[cfg(not(feature = "remote"))]
    async fn remote_restore(
        &self,
        _request: RemoteRestoreRequest,
    ) -> Result<RemotePublicationReceipt> {
        Err(Error::refusal(
            "remote_feature",
            "remote restore requires the remote feature",
        ))
    }

    #[cfg(not(feature = "remote"))]
    async fn remote_reconcile(
        &self,
        _dataset: Id,
        _operation: Id,
        _destination: RemoteDestinationConfig,
    ) -> Result<RemotePublicationReceipt> {
        Err(Error::refusal(
            "remote_feature",
            "remote reconciliation requires the remote feature",
        ))
    }

    #[cfg(not(feature = "remote"))]
    async fn remote_verify_readback(
        &self,
        _destination: RemoteDestinationConfig,
        _expected_etag: Option<String>,
        _expected_release_id: Option<String>,
        _deep_audit: bool,
    ) -> Result<RemotePublicationReceipt> {
        Err(Error::refusal(
            "remote_feature",
            "remote verification requires the remote feature",
        ))
    }

    #[cfg(not(feature = "remote"))]
    async fn remote_prune_orphans(
        &self,
        _dataset: Id,
        _destination: RemoteDestinationConfig,
        _candidate_keys: Vec<String>,
        _apply: bool,
        _refuse_protected: bool,
    ) -> Result<RemotePublicationReceipt> {
        Err(Error::refusal(
            "remote_feature",
            "remote orphan pruning requires the remote feature",
        ))
    }

    #[cfg(feature = "remote")]
    async fn remote_publish(
        &self,
        request: RemotePublicationRequest,
    ) -> Result<RemotePublicationReceipt> {
        let budget = &self.inner.lifecycle.budget;
        request.destination.validate_paths()?;
        validate_expected_pointer(&request.expected_pointer)?;
        if !valid_sha256(&request.release_id) {
            return Err(invalid());
        }
        let (pointer_bytes, pointer_sha256, pointer_size) = decode_pointer_bytes(&request.pointer)?;
        let (catalog_pins, catalog_contents) = validate_catalog_artifacts(
            &request.catalog_artifacts,
            &request.destination.release_prefix,
            &request.release_id,
            budget,
        )?;
        let remote = request.destination.resolve_objects()?;
        let request_digest = sanitized_publish_digest(&request)?;

        let existing = self
            .load_remote_pub_pair(&request.dataset, &request.operation)
            .await?;
        let (intent, mut state) = if let Some((saved_intent, saved_state)) = existing {
            if saved_intent.request_digest != request_digest || saved_intent.kind != "publish" {
                return Err(invalid());
            }
            match saved_state.phase {
                RemotePublicationPhase::Committed => {
                    return Ok(RemotePublicationReceipt::from_state(
                        &saved_intent,
                        &saved_state,
                    ));
                }
                RemotePublicationPhase::Superseded => {
                    return Err(conflict_error(
                        "publication attempt was superseded by an intervening release",
                    ));
                }
                RemotePublicationPhase::PointerPending | RemotePublicationPhase::Unconfirmed => {
                    return self
                        .reconcile_or_finish_pointer(
                            &remote,
                            &saved_intent,
                            saved_state,
                            Some((pointer_bytes, &request.pointer)),
                            budget,
                        )
                        .await;
                }
                RemotePublicationPhase::Planned | RemotePublicationPhase::Uploading => {
                    let pointer_uri = request
                        .destination
                        .remote_uri(&request.destination.pointer_key)?;
                    let live = remote.read_bytes_with_etag(&pointer_uri, budget).await?;
                    if live_matches_target(
                        live.as_ref(),
                        &saved_intent.pointer_sha256,
                        saved_intent.pointer_size,
                    ) {
                        let mut finished = saved_state;
                        finished.phase = RemotePublicationPhase::Committed;
                        finished.reconciled = true;
                        finished.committed_etag = live.and_then(|(_, etag)| etag);
                        self.commit_remote_state(&saved_intent.dataset, &finished)
                            .await?;
                        return Ok(RemotePublicationReceipt::from_state(
                            &saved_intent,
                            &finished,
                        ));
                    }
                    if !live_matches_expected(live.as_ref(), &saved_intent.expected_pointer) {
                        let mut sup = saved_state;
                        sup.phase = RemotePublicationPhase::Superseded;
                        sup.last_error_code = Some("remote_conflict".into());
                        self.commit_remote_state(&saved_intent.dataset, &sup)
                            .await?;
                        return Err(conflict_error(
                            "intervening remote pointer write conflicts with resumed publication",
                        ));
                    }
                    (saved_intent, saved_state)
                }
                RemotePublicationPhase::NotFound => return Err(invalid()),
            }
        } else {
            let mut protected_objects = Vec::new();
            {
                let lock = self.lock(&request.dataset).await;
                let _guard = lock.lock().await;
                let view = self
                    .existing_lifecycle_view(&request.dataset)
                    .await
                    .map_err(|error| {
                        if error.code() == "no_release" {
                            stale()
                        } else {
                            error
                        }
                    })?;
                let rows = self.inner.lifecycle.rows(&view).await?;
                let op = &request.operation;
                let selected_key = format!("job-selected/{op}");
                let accepted_key = format!("job-accepted/{op}/{}", request.policy_id);
                let result_key = format!("job-result/{op}");
                let _decoded = rows.reserve_decoded(
                    budget,
                    &["authority", &selected_key, &accepted_key, &result_key],
                )?;
                let (_, _, authority): (_, _, Authority) =
                    rows.get_record("authority")?.ok_or_else(stale)?;
                if authority.epoch != request.expected_epoch
                    || !authority
                        .job_profile
                        .as_deref()
                        .is_some_and(known_job_profile)
                    || authority.job_selected.as_ref() != Some(&request.candidate)
                    || authority.selection_revision != Some(request.expected_selection_revision)
                    || authority.selected.is_some()
                    || authority.release.is_some()
                    || request.candidate.dataset != request.dataset
                    || request.candidate.operation != *op
                {
                    return Err(stale());
                }
                let (selected_revision, _, selected): (_, _, qualification::Selected) =
                    rows.get_record(&selected_key)?.ok_or_else(stale)?;
                if selected_revision != request.expected_selection_revision
                    || selected.request_digest != request.job_request_digest
                    || selected.candidate != request.candidate
                    || selected.policy_id != request.policy_id
                    || selected.accepted_qualification != request.accepted_qualification
                {
                    return Err(stale());
                }
                let (accepted_revision, _, accepted): (_, _, qualification::Accepted) =
                    rows.get_record(&accepted_key)?.ok_or_else(stale)?;
                self.check_operation_available(&view, op).await?;
                let (_, _, completed): (_, _, execution::Completion) =
                    rows.get_record(&result_key)?.ok_or_else(stale)?;
                if completed.candidate != request.candidate
                    || completed.manifest.reference != request.candidate.manifest
                {
                    return Err(invalid());
                }
                let manifest_bytes = witness_bytes(&completed.manifest, budget)?;
                let manifest: Manifest = serde_json::from_slice(&manifest_bytes.value)?;
                qualification::validate_publication_acceptance(
                    &accepted,
                    &selected,
                    &native_record(&view, accepted_key.clone(), accepted_revision),
                    &manifest.view_set_digest,
                )?;
                let mut used_keys: BTreeSet<String> =
                    catalog_pins.iter().map(|c| c.remote_key.clone()).collect();
                validate_logical_tables(
                    &request.logical_tables,
                    &request.private_outputs,
                    &manifest,
                    &request.dataset,
                    &request.destination.release_prefix,
                    &request.release_id,
                    &mut used_keys,
                )?;
                verify_pointer_binds_release(
                    &pointer_bytes,
                    &request.release_id,
                    &catalog_pins,
                    &request.logical_tables,
                    &catalog_contents,
                )?;
                self.check_job_evidence_object(&rows, &view, &request.candidate.manifest)?;
                protected_objects.push(request.candidate.manifest.clone());
                for table in &request.logical_tables {
                    for member in &table.members {
                        self.check_job_evidence_object(&rows, &view, &member.object)?;
                        protected_objects.push(member.object.clone());
                    }
                }
            }

            let pointer_uri = request
                .destination
                .remote_uri(&request.destination.pointer_key)?;
            let live = remote.read_bytes_with_etag(&pointer_uri, budget).await?;
            if !live_matches_expected(live.as_ref(), &request.expected_pointer) {
                return Err(conflict_error(
                    "remote pointer does not match expected precondition before publication",
                ));
            }

            let mut protected_remote_uris = Vec::new();
            for c in &catalog_pins {
                protected_remote_uris.push(request.destination.remote_uri(&c.remote_key)?);
            }
            for table in &request.logical_tables {
                for member in &table.members {
                    protected_remote_uris.push(request.destination.remote_uri(&member.remote_key)?);
                }
            }

            let new_intent = RemotePublicationIntent {
                operation: request.operation.clone(),
                kind: "publish".into(),
                source_operation: None,
                dataset: request.dataset.clone(),
                request_digest,
                candidate: request.candidate.clone(),
                job_request_digest: request.job_request_digest.clone(),
                policy_id: request.policy_id.clone(),
                accepted_qualification: request.accepted_qualification.clone(),
                epoch: request.expected_epoch,
                destination: request.destination.sanitized(),
                release_id: request.release_id.clone(),
                catalog_artifacts: catalog_pins.clone(),
                logical_tables: request.logical_tables.clone(),
                expected_pointer: request.expected_pointer.clone(),
                pointer_pin: PublicationPointerPin {
                    content_type: request.pointer.content_type.clone(),
                    cache_control: request.pointer.cache_control.clone(),
                    bytes: PublicationBytePin {
                        sha256: pointer_sha256.clone(),
                        size: pointer_size,
                    },
                },
                pointer_sha256: pointer_sha256.clone(),
                pointer_size,
                protected_objects,
                protected_remote_uris: protected_remote_uris.clone(),
            };
            let new_state = RemotePublicationState {
                operation: request.operation.clone(),
                attempt_id: Id::new(uuid::Uuid::new_v4().simple().to_string())?,
                phase: RemotePublicationPhase::Planned,
                committed_etag: None,
                reconciled: false,
                uploaded_keys: Vec::new(),
                reused_keys: Vec::new(),
                protected_remote_uris,
                last_error_code: None,
            };
            let lock = self.lock(&request.dataset).await;
            let _guard = lock.lock().await;
            let view = self.existing_lifecycle_view(&request.dataset).await?;
            let intent_key = format!("{REMOTE_INTENT_PREFIX}{}", request.operation);
            let state_key = format!("{REMOTE_STATE_PREFIX}{}", request.operation);
            let changes = vec![
                record(&intent_key, &new_intent)?,
                record(&state_key, &new_state)?,
            ];
            self.commit_or_compact_job_changes(&request.dataset, &view, changes)
                .await?;
            (new_intent, new_state)
        };

        state.phase = RemotePublicationPhase::Uploading;
        self.commit_remote_state(&intent.dataset, &state).await?;

        let mut uploaded_keys = Vec::new();
        let mut reused_keys = Vec::new();
        for pin in &intent.catalog_artifacts {
            let uri = request.destination.remote_uri(&pin.remote_key)?;
            let raw = catalog_contents.get(&pin.remote_key).ok_or_else(invalid)?;
            let expected = ObjectRef {
                owner: intent.dataset.clone(),
                path: uri,
                digest: pin.blake3.clone().unwrap_or_default(),
                bytes: pin.size,
            };
            let fresh = remote
                .create_immutable_bytes_if_absent_with_audit(
                    &expected,
                    &pin.sha256,
                    raw.clone(),
                    &pin.content_type,
                    Some("public, max-age=31536000, immutable"),
                    budget,
                    request.deep_audit,
                )
                .await?;
            if fresh {
                uploaded_keys.push(pin.remote_key.clone());
            } else {
                reused_keys.push(pin.remote_key.clone());
            }
        }
        for table in &intent.logical_tables {
            for member in &table.members {
                let uri = request.destination.remote_uri(&member.remote_key)?;
                let expected = ObjectRef {
                    owner: intent.dataset.clone(),
                    path: uri,
                    digest: member.blake3.clone().unwrap_or_default(),
                    bytes: member.size,
                };
                let source = PathBuf::from(&member.object.path);
                let fresh = remote
                    .upload_immutable_file_if_absent_with_audit(
                        &expected,
                        &member.sha256,
                        Some(member.md5.as_str()),
                        source,
                        budget,
                        request.deep_audit,
                    )
                    .await?;
                if fresh {
                    uploaded_keys.push(member.remote_key.clone());
                } else {
                    reused_keys.push(member.remote_key.clone());
                }
            }
        }

        state.uploaded_keys = uploaded_keys;
        state.reused_keys = reused_keys;
        self.execute_cas_pointer_swap(
            &remote,
            &intent,
            state,
            pointer_bytes,
            &request.pointer,
            budget,
        )
        .await
    }

    #[cfg(feature = "remote")]
    async fn remote_restore(
        &self,
        request: RemoteRestoreRequest,
    ) -> Result<RemotePublicationReceipt> {
        let budget = &self.inner.lifecycle.budget;
        request.destination.validate_paths()?;
        validate_expected_pointer(&request.expected_pointer)?;
        if request.operation == request.source_operation || !valid_sha256(&request.release_id) {
            return Err(invalid());
        }
        let (pointer_bytes, pointer_sha256, pointer_size) = decode_pointer_bytes(&request.pointer)?;
        let remote = request.destination.resolve_objects()?;
        let request_digest = sanitized_restore_digest(&request)?;

        if let Some((saved_intent, saved_state)) = self
            .load_remote_pub_pair(&request.dataset, &request.operation)
            .await?
        {
            if saved_intent.request_digest != request_digest || saved_intent.kind != "restore" {
                return Err(invalid());
            }
            match saved_state.phase {
                RemotePublicationPhase::Committed => {
                    return Ok(RemotePublicationReceipt::from_state(
                        &saved_intent,
                        &saved_state,
                    ));
                }
                RemotePublicationPhase::Superseded => {
                    return Err(conflict_error(
                        "restore attempt was superseded by an intervening release",
                    ));
                }
                _ => {
                    return self
                        .reconcile_or_finish_pointer(
                            &remote,
                            &saved_intent,
                            saved_state,
                            Some((pointer_bytes, &request.pointer)),
                            budget,
                        )
                        .await;
                }
            }
        }

        let Some((src_intent, src_state)) = self
            .load_remote_pub_pair(&request.dataset, &request.source_operation)
            .await?
        else {
            return Err(Error::refusal(
                "not_found",
                "restore source operation does not exist",
            ));
        };
        if src_state.phase != RemotePublicationPhase::Committed
            || src_intent.release_id != request.release_id
            || src_intent.destination.owned_prefix != request.destination.owned_prefix
        {
            return Err(invalid());
        }
        {
            let lock = self.lock(&request.dataset).await;
            let _guard = lock.lock().await;
            let view = self.existing_lifecycle_view(&request.dataset).await?;
            let rows = self.inner.lifecycle.rows(&view).await?;
            let (_, _, authority): (_, _, Authority) =
                rows.get_record("authority")?.ok_or_else(stale)?;
            if authority.epoch != request.expected_epoch {
                return Err(stale());
            }
        }
        let pointer_uri = request
            .destination
            .remote_uri(&request.destination.pointer_key)?;
        let live = remote.read_bytes_with_etag(&pointer_uri, budget).await?;
        if !live_matches_expected(live.as_ref(), &request.expected_pointer) {
            return Err(conflict_error(
                "live pointer changed before restore precondition check",
            ));
        }

        let pointer_manifest_key: Option<String> =
            serde_json::from_slice::<serde_json::Value>(&pointer_bytes)
                .ok()
                .and_then(|doc| {
                    doc.get("release_manifest")
                        .and_then(|rm| rm.get("remote_key"))
                        .and_then(|v| v.as_str())
                        .map(str::to_owned)
                });
        let mut catalog_contents = BTreeMap::new();
        let mut reused_keys = Vec::new();
        for pin in &src_intent.catalog_artifacts {
            let uri = request.destination.remote_uri(&pin.remote_key)?;
            let expected = ObjectRef {
                owner: src_intent.dataset.clone(),
                path: uri.clone(),
                digest: pin.blake3.clone().unwrap_or_default(),
                bytes: pin.size,
            };
            if pointer_manifest_key.as_deref() == Some(pin.remote_key.as_str()) {
                // Download the referenced release manifest once and verify size and digests in memory.
                let Some((bytes, _)) = remote.read_bytes_with_etag(&uri, budget).await? else {
                    return Err(Error::refusal(
                        "remote_read",
                        format!(
                            "restore target catalog artifact {} is missing remotely",
                            pin.remote_key
                        ),
                    ));
                };
                if bytes.len() as u64 != pin.size
                    || sha256(&bytes) != pin.sha256
                    || pin
                        .blake3
                        .as_deref()
                        .is_some_and(|b3| blake3::hash(&bytes).to_hex().as_str() != b3)
                {
                    return Err(Error::refusal(
                        "object_changed",
                        "remote object differs from retained object identity",
                    ));
                }
                catalog_contents.insert(pin.remote_key.clone(), bytes);
            } else {
                let present = if request.deep_audit {
                    remote
                        .verify_if_present_with_sha256(&expected, &pin.sha256, budget)
                        .await?
                        .is_some()
                } else {
                    remote
                        .stat_if_present(&expected, None, budget)
                        .await?
                        .is_some()
                };
                if !present {
                    return Err(Error::refusal(
                        "remote_read",
                        format!(
                            "restore target catalog artifact {} is missing remotely",
                            pin.remote_key
                        ),
                    ));
                }
            }
            reused_keys.push(pin.remote_key.clone());
        }
        for table in &src_intent.logical_tables {
            for member in &table.members {
                let uri = request.destination.remote_uri(&member.remote_key)?;
                let expected = ObjectRef {
                    owner: src_intent.dataset.clone(),
                    path: uri,
                    digest: member.blake3.clone().unwrap_or_default(),
                    bytes: member.size,
                };
                let present = if request.deep_audit {
                    remote
                        .verify_if_present_with_sha256(&expected, &member.sha256, budget)
                        .await?
                        .is_some()
                } else {
                    remote
                        .stat_if_present(&expected, Some(member.md5.as_str()), budget)
                        .await?
                        .is_some()
                };
                if !present {
                    return Err(Error::refusal(
                        "remote_read",
                        format!(
                            "restore target member {} is missing remotely",
                            member.remote_key
                        ),
                    ));
                }
                reused_keys.push(member.remote_key.clone());
            }
        }
        verify_pointer_binds_release(
            &pointer_bytes,
            &request.release_id,
            &src_intent.catalog_artifacts,
            &src_intent.logical_tables,
            &catalog_contents,
        )?;

        let new_intent = RemotePublicationIntent {
            operation: request.operation.clone(),
            kind: "restore".into(),
            source_operation: Some(request.source_operation.clone()),
            dataset: request.dataset.clone(),
            request_digest,
            candidate: src_intent.candidate.clone(),
            job_request_digest: src_intent.job_request_digest.clone(),
            policy_id: src_intent.policy_id.clone(),
            accepted_qualification: src_intent.accepted_qualification.clone(),
            epoch: request.expected_epoch,
            destination: request.destination.sanitized(),
            release_id: request.release_id.clone(),
            catalog_artifacts: src_intent.catalog_artifacts.clone(),
            logical_tables: src_intent.logical_tables.clone(),
            expected_pointer: request.expected_pointer.clone(),
            pointer_pin: PublicationPointerPin {
                content_type: request.pointer.content_type.clone(),
                cache_control: request.pointer.cache_control.clone(),
                bytes: PublicationBytePin {
                    sha256: pointer_sha256.clone(),
                    size: pointer_size,
                },
            },
            pointer_sha256,
            pointer_size,
            protected_objects: src_intent.protected_objects.clone(),
            protected_remote_uris: src_intent.protected_remote_uris.clone(),
        };
        let state = RemotePublicationState {
            operation: request.operation.clone(),
            attempt_id: Id::new(uuid::Uuid::new_v4().simple().to_string())?,
            phase: RemotePublicationPhase::Planned,
            committed_etag: None,
            reconciled: false,
            uploaded_keys: Vec::new(),
            reused_keys,
            protected_remote_uris: src_intent.protected_remote_uris.clone(),
            last_error_code: None,
        };
        {
            let lock = self.lock(&request.dataset).await;
            let _guard = lock.lock().await;
            let view = self.existing_lifecycle_view(&request.dataset).await?;
            let intent_key = format!("{REMOTE_INTENT_PREFIX}{}", request.operation);
            let state_key = format!("{REMOTE_STATE_PREFIX}{}", request.operation);
            let changes = vec![
                record(&intent_key, &new_intent)?,
                record(&state_key, &state)?,
            ];
            self.commit_or_compact_job_changes(&request.dataset, &view, changes)
                .await?;
        }

        self.execute_cas_pointer_swap(
            &remote,
            &new_intent,
            state,
            pointer_bytes,
            &request.pointer,
            budget,
        )
        .await
    }

    #[cfg(feature = "remote")]
    async fn execute_cas_pointer_swap(
        &self,
        remote: &crate::storage::remote::RemoteObjects,
        intent: &RemotePublicationIntent,
        mut state: RemotePublicationState,
        pointer_bytes: Vec<u8>,
        pointer_input: &RemotePointerInput,
        budget: &Budget,
    ) -> Result<RemotePublicationReceipt> {
        let pointer_uri = format!(
            "{}/{}",
            intent.destination.owned_prefix.trim_end_matches('/'),
            intent.destination.pointer_key.trim_start_matches('/')
        );
        state.phase = RemotePublicationPhase::PointerPending;
        self.commit_remote_state(&intent.dataset, &state).await?;

        let expected_etag = match &intent.expected_pointer {
            ExpectedRemotePointer::Absent => None,
            ExpectedRemotePointer::Present { etag, .. } => Some(etag.as_str()),
        };
        match remote
            .put_conditional_bytes(
                &pointer_uri,
                pointer_bytes,
                &pointer_input.content_type,
                Some(&pointer_input.cache_control),
                expected_etag,
                budget,
            )
            .await
        {
            Ok(new_etag) => {
                state.phase = RemotePublicationPhase::Committed;
                state.committed_etag = Some(new_etag);
                state.last_error_code = None;
                self.commit_remote_state(&intent.dataset, &state).await?;
                Ok(RemotePublicationReceipt::from_state(intent, &state))
            }
            Err(error) if error.code() == "remote_unconfirmed" => {
                state.phase = RemotePublicationPhase::Unconfirmed;
                state.last_error_code = Some("remote_unconfirmed".into());
                self.commit_remote_state(&intent.dataset, &state).await?;
                Err(error)
            }
            Err(error) if error.code() == "remote_conflict" => {
                state.phase = RemotePublicationPhase::Superseded;
                state.last_error_code = Some("remote_conflict".into());
                self.commit_remote_state(&intent.dataset, &state).await?;
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    #[cfg(feature = "remote")]
    async fn reconcile_or_finish_pointer(
        &self,
        remote: &crate::storage::remote::RemoteObjects,
        intent: &RemotePublicationIntent,
        mut state: RemotePublicationState,
        retry_pointer: Option<(Vec<u8>, &RemotePointerInput)>,
        budget: &Budget,
    ) -> Result<RemotePublicationReceipt> {
        let pointer_uri = format!(
            "{}/{}",
            intent.destination.owned_prefix.trim_end_matches('/'),
            intent.destination.pointer_key.trim_start_matches('/')
        );
        let live = remote.read_bytes_with_etag(&pointer_uri, budget).await?;
        if live_matches_target(live.as_ref(), &intent.pointer_sha256, intent.pointer_size) {
            state.phase = RemotePublicationPhase::Committed;
            state.reconciled = true;
            state.committed_etag = live.and_then(|(_, etag)| etag);
            state.last_error_code = None;
            self.commit_remote_state(&intent.dataset, &state).await?;
            return Ok(RemotePublicationReceipt::from_state(intent, &state));
        }
        if live_matches_expected(live.as_ref(), &intent.expected_pointer) {
            if let Some((pointer_bytes, pointer_input)) = retry_pointer {
                return self
                    .execute_cas_pointer_swap(
                        remote,
                        intent,
                        state,
                        pointer_bytes,
                        pointer_input,
                        budget,
                    )
                    .await;
            }
            return Err(unconfirmed_error(
                "remote pointer still holds predecessor value; safe to retry original CAS write",
            ));
        }
        state.phase = RemotePublicationPhase::Superseded;
        state.last_error_code = Some("remote_conflict".into());
        self.commit_remote_state(&intent.dataset, &state).await?;
        Err(conflict_error(
            "intervening successor advanced remote pointer; stale attempt refused",
        ))
    }

    #[cfg(feature = "remote")]
    async fn remote_reconcile(
        &self,
        dataset: Id,
        operation: Id,
        destination: RemoteDestinationConfig,
    ) -> Result<RemotePublicationReceipt> {
        let budget = &self.inner.lifecycle.budget;
        destination.validate_paths()?;
        let remote = destination.resolve_objects()?;
        let Some((intent, state)) = self.load_remote_pub_pair(&dataset, &operation).await? else {
            return Err(Error::refusal(
                "not_found",
                "no remote publication attempt found",
            ));
        };
        if intent.destination != destination.sanitized() {
            return Err(invalid());
        }
        match state.phase {
            RemotePublicationPhase::Committed => {
                Ok(RemotePublicationReceipt::from_state(&intent, &state))
            }
            RemotePublicationPhase::Superseded => Err(conflict_error(
                "remote publication attempt was superseded by another release",
            )),
            _ => {
                self.reconcile_or_finish_pointer(&remote, &intent, state, None, budget)
                    .await
            }
        }
    }

    #[cfg(feature = "remote")]
    async fn remote_verify_readback(
        &self,
        destination: RemoteDestinationConfig,
        expected_etag: Option<String>,
        expected_release_id: Option<String>,
        deep_audit: bool,
    ) -> Result<RemotePublicationReceipt> {
        let budget = &self.inner.lifecycle.budget;
        destination.validate_paths()?;
        let remote = destination.resolve_objects()?;
        let pointer_uri = destination.remote_uri(&destination.pointer_key)?;
        let Some((ptr_bytes, etag)) = remote.read_bytes_with_etag(&pointer_uri, budget).await?
        else {
            return Err(Error::refusal(
                "remote_read",
                "live remote pointer is absent",
            ));
        };
        if let Some(exp) = &expected_etag
            && etag.as_deref() != Some(exp.as_str())
        {
            return Err(conflict_error(
                "live remote pointer ETag differs from expectation",
            ));
        }
        let pointer_sha256 = sha256(&ptr_bytes);
        let pointer_bytes = ptr_bytes.len() as u64;
        let ptr_doc: serde_json::Value =
            serde_json::from_slice(&ptr_bytes).map_err(|_| invalid())?;
        let mut verified = 0usize;
        let manifest_doc = if let Some(rm) = ptr_doc.get("release_manifest") {
            let key = rm
                .get("remote_key")
                .and_then(|v| v.as_str())
                .ok_or_else(invalid)?;
            let uri = destination.remote_uri(key)?;
            let exp_blake3 = parse_optional_blake3(rm)?;
            let exp_bytes = rm
                .get("size")
                .and_then(|v| v.as_u64())
                .ok_or_else(invalid)?;
            let exp_sha = rm
                .get("sha256")
                .and_then(|v| v.as_str())
                .ok_or_else(invalid)?;
            // Fetch the referenced release manifest once and verify size and digests in memory.
            let (raw, _) = remote
                .read_bytes_with_etag(&uri, budget)
                .await?
                .ok_or_else(|| {
                    Error::refusal("remote_read", "referenced release manifest missing")
                })?;
            if raw.len() as u64 != exp_bytes
                || sha256(&raw) != exp_sha
                || exp_blake3
                    .as_deref()
                    .is_some_and(|b3| blake3::hash(&raw).to_hex().as_str() != b3)
            {
                return Err(Error::refusal(
                    "object_changed",
                    "remote object differs from retained object identity",
                ));
            }
            verified += 1;
            serde_json::from_slice(&raw).map_err(|_| invalid())?
        } else {
            ptr_doc
        };
        let (release_id, catalog_artifacts, logical_tables) =
            parse_readback_manifest(&manifest_doc, &destination)?;
        if let Some(exp_rel) = &expected_release_id
            && &release_id != exp_rel
        {
            return Err(conflict_error("live release_id differs from expectation"));
        }

        let readback_owner = Id::new("remote-readback").unwrap();
        for cat in &catalog_artifacts {
            let uri = destination.remote_uri(&cat.remote_key)?;
            let expected = ObjectRef {
                owner: readback_owner.clone(),
                path: uri,
                digest: cat.blake3.clone().unwrap_or_default(),
                bytes: cat.size,
            };
            let present = if deep_audit {
                remote
                    .verify_if_present_with_sha256(&expected, &cat.sha256, budget)
                    .await?
                    .is_some()
            } else {
                remote
                    .stat_if_present(&expected, None, budget)
                    .await?
                    .is_some()
            };
            if !present {
                return Err(Error::refusal(
                    "remote_read",
                    format!("remote catalog artifact {} missing", cat.remote_key),
                ));
            }
            verified += 1;
        }
        for table in &logical_tables {
            for member in &table.members {
                let uri = destination.remote_uri(&member.remote_key)?;
                let expected = ObjectRef {
                    owner: readback_owner.clone(),
                    path: uri,
                    digest: member.blake3.clone().unwrap_or_default(),
                    bytes: member.size,
                };
                let md5_opt = (!member.md5.is_empty()).then_some(member.md5.as_str());
                let present = if deep_audit {
                    remote
                        .verify_if_present_with_sha256(&expected, &member.sha256, budget)
                        .await?
                        .is_some()
                } else {
                    remote
                        .stat_if_present(&expected, md5_opt, budget)
                        .await?
                        .is_some()
                };
                if !present {
                    return Err(Error::refusal(
                        "remote_read",
                        format!("remote member {} missing", member.remote_key),
                    ));
                }
                verified += 1;
            }
        }
        Ok(RemotePublicationReceipt {
            dataset: readback_owner,
            operation: Id::new("verify-readback").unwrap(),
            status: "verified".into(),
            kind: "readback".into(),
            release_id: Some(release_id.clone()),
            pointer_uri: Some(pointer_uri.clone()),
            committed_etag: etag.clone(),
            reconciled: false,
            uploaded_keys: Vec::new(),
            reused_keys: Vec::new(),
            protected_uris: Vec::new(),
            deleted_keys: Vec::new(),
            readback: Some(RemoteReadbackReport {
                pointer_uri,
                etag,
                pointer_sha256,
                pointer_bytes,
                release_id,
                catalog_artifacts,
                logical_tables,
                verified_object_count: verified,
            }),
            _memory: None,
        })
    }

    #[cfg(feature = "remote")]
    async fn remote_prune_orphans(
        &self,
        dataset: Id,
        destination: RemoteDestinationConfig,
        candidate_keys: Vec<String>,
        apply: bool,
        refuse_protected: bool,
    ) -> Result<RemotePublicationReceipt> {
        let budget = &self.inner.lifecycle.budget;
        destination.validate_paths()?;
        let remote = destination.resolve_objects()?;
        let mut protected_uris = BTreeSet::new();
        let pointer_uri = destination.remote_uri(&destination.pointer_key)?;
        protected_uris.insert(pointer_uri.clone());

        if let Some((ptr_bytes, _)) = remote.read_bytes_with_etag(&pointer_uri, budget).await?
            && let Ok(ptr_doc) = serde_json::from_slice::<serde_json::Value>(&ptr_bytes)
        {
            if let Some(rm) = ptr_doc.get("release_manifest")
                && let Some(rm_key) = rm.get("remote_key").and_then(|v| v.as_str())
                && let Ok(uri) = destination.remote_uri(rm_key)
            {
                protected_uris.insert(uri.clone());
                if let Ok(Some((raw, _))) = remote.read_bytes_with_etag(&uri, budget).await
                    && let Ok(mdoc) = serde_json::from_slice::<serde_json::Value>(&raw)
                    && let Ok((_, cats, tables)) = parse_readback_manifest(&mdoc, &destination)
                {
                    for cat in cats {
                        if let Ok(u) = destination.remote_uri(&cat.remote_key) {
                            protected_uris.insert(u);
                        }
                    }
                    for table in tables {
                        for m in table.members {
                            if let Ok(u) = destination.remote_uri(&m.remote_key) {
                                protected_uris.insert(u);
                            }
                        }
                    }
                }
            }
            if let Ok((_, cats, tables)) = parse_readback_manifest(&ptr_doc, &destination) {
                for cat in cats {
                    if let Ok(u) = destination.remote_uri(&cat.remote_key) {
                        protected_uris.insert(u);
                    }
                }
                for table in tables {
                    for m in table.members {
                        if let Ok(u) = destination.remote_uri(&m.remote_key) {
                            protected_uris.insert(u);
                        }
                    }
                }
            }
        }

        if let Ok(view) = self.existing_lifecycle_view(&dataset).await {
            let rows = self.inner.lifecycle.rows(&view).await?;
            for (key, revision, json) in rows.prefix(REMOTE_INTENT_PREFIX) {
                if record_retired(&rows, &view, key, revision, budget)? {
                    continue;
                }
                let intent: RemotePublicationIntent = serde_json::from_str(json)?;
                let state_key = format!("{REMOTE_STATE_PREFIX}{}", intent.operation);
                if let Ok(Some((_, _, state))) =
                    rows.get_record::<RemotePublicationState>(&state_key)
                    && matches!(
                        state.phase,
                        RemotePublicationPhase::Superseded | RemotePublicationPhase::NotFound
                    )
                {
                    continue;
                }
                if intent.destination.owned_prefix == destination.owned_prefix {
                    protected_uris.extend(intent.protected_remote_uris);
                }
            }
        }

        let mut protected_hits = Vec::new();
        let mut orphans = Vec::new();
        for key in &candidate_keys {
            let uri = destination.remote_uri(key)?;
            if protected_uris.contains(&uri) {
                protected_hits.push(uri);
            } else {
                orphans.push((key.clone(), uri));
            }
        }
        if refuse_protected && !protected_hits.is_empty() {
            return Err(Error::refusal(
                "protected_object",
                "orphan cleanup refused because candidates include active or restorable release objects",
            ));
        }

        let mut deleted = Vec::new();
        if apply {
            for (key, uri) in orphans {
                if remote.delete_orphan_uri(&uri, budget).await? {
                    deleted.push(key);
                }
            }
        }
        Ok(RemotePublicationReceipt {
            dataset,
            operation: Id::new("prune-orphans").unwrap(),
            status: if apply { "pruned" } else { "dry_run" }.into(),
            kind: "prune_orphans".into(),
            release_id: None,
            pointer_uri: Some(pointer_uri),
            committed_etag: None,
            reconciled: false,
            uploaded_keys: Vec::new(),
            reused_keys: Vec::new(),
            protected_uris: protected_hits,
            deleted_keys: deleted,
            readback: None,
            _memory: None,
        })
    }
}
