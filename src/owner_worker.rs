// Rust guideline compliant 2026-02-21
//! Persistent JSON-lines stdio catalog owner worker (`docspec owner-worker`).
//!
//! Serves startup-pinned Parquet row-group pagination (`read_page`) and checked
//! in-process DataFusion SQL recipe queries (`run_query`) in `ddk-exact-json-v1`
//! format without external Python or DuckDB processes.

pub mod ad_hoc_sql;
pub mod exact;
pub mod sql_params;

use crate::budget::{Budget, Limits};
use arrow::datatypes::SchemaRef;
use exact::{BridgeError, ExactBudget};
use futures::TryStreamExt;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelector,
};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::{File, Metadata, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

const MAX_LINE_BYTES: usize = 256 * 1024;
const MAX_INITIALIZED_LINE_BYTES: usize = 8 * 1024 * 1024;
const MAX_DIGEST_CACHE: usize = 4096;
const MAX_PARQUET_META_CACHE: usize = 4096;
const MAX_KEPT_OPEN_SHARDS: usize = 64;
const MAX_SQL_CACHE: usize = 256;
const IO_BUF_BYTES: usize = 64 * 1024;
const DEFAULT_VERIFY_DIGEST_MAX_BYTES: u64 = 256 << 20;
const LOCK_MAX_BYTES: u64 = 16 << 20;
const CATALOG_MAX_BYTES: u64 = 64 << 20;
const SQL_COMPANION_MAX_BYTES: u64 = 16 << 20;
const DEFAULT_QUERY_TIMEOUT_SEC: f64 = 15.0;

/// Default owner resource profile matching `docspec-owner-bridge.py:DEFAULT_DOCSPEC_LIMITS`.
fn default_owner_limits() -> Limits {
    Limits {
        batch_rows: 8192,
        compute_threads: 2,
        max_batch_bytes: 8 << 20,
        max_metadata_bytes: 2 << 20,
        memory_bytes: 256 << 20,
        scratch_bytes: 64 << 20,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct StatSig {
    dev: u64,
    ino: u64,
    size: u64,
    mtime_ns: i64,
    ctime_ns: i64,
}

type FileCacheKey = (PathBuf, StatSig);

fn stat_signature(meta: &Metadata) -> StatSig {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        StatSig {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.len(),
            mtime_ns: meta.mtime_nsec(),
            ctime_ns: meta.ctime_nsec(),
        }
    }
    #[cfg(not(unix))]
    {
        let mtime_ns = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .and_then(|d| i64::try_from(d.as_nanos()).ok())
            .unwrap_or(0);
        StatSig {
            dev: 0,
            ino: 0,
            size: meta.len(),
            mtime_ns,
            ctime_ns: mtime_ns,
        }
    }
}

/// Bounded generic LRU cache keyed by canonical `(PathBuf, StatSig)`.
#[derive(Debug)]
struct LruCache<K, V> {
    capacity: usize,
    tick: u64,
    by_key: BTreeMap<K, (u64, V)>,
    order: BTreeMap<u64, K>,
}

impl<K: Ord + Clone, V: Clone> LruCache<K, V> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            tick: 0,
            by_key: BTreeMap::new(),
            order: BTreeMap::new(),
        }
    }

    fn get(&mut self, key: &K) -> Option<V> {
        let (_, val) = self.by_key.get(key)?;
        let cloned = val.clone();
        self.insert(key.clone(), cloned.clone());
        Some(cloned)
    }

    fn insert(&mut self, key: K, value: V) {
        self.tick = self.tick.saturating_add(1);
        let now = self.tick;
        if let Some((old_tick, _)) = self.by_key.insert(key.clone(), (now, value)) {
            self.order.remove(&old_tick);
        }
        self.order.insert(now, key);
        while self.by_key.len() > self.capacity {
            let Some((oldest_tick, oldest_key)) =
                self.order.iter().next().map(|(t, k)| (*t, k.clone()))
            else {
                break;
            };
            self.order.remove(&oldest_tick);
            self.by_key.remove(&oldest_key);
        }
    }
}

fn is_lower_hex_64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn sha256_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn sha256_file(path: &Path) -> Result<String, BridgeError> {
    let mut file = File::open(path).map_err(|err| {
        BridgeError::new(
            "evidence_refused",
            format!("Unable to open file for SHA-256 verification: {err}"),
            404,
        )
    })?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; IO_BUF_BYTES];
    loop {
        let n = file.read(&mut buf).map_err(|err| {
            BridgeError::new(
                "owner_unavailable",
                format!("I/O error while hashing {}: {err}", path.display()),
                503,
            )
        })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn read_bounded_file(
    path: &Path,
    max_bytes: u64,
    missing_code: &'static str,
    missing_status: u16,
    budget_code: &'static str,
) -> Result<(Metadata, Vec<u8>), BridgeError> {
    let file = File::open(path).map_err(|err| {
        BridgeError::new(
            missing_code,
            format!("Unable to open {}: {err}", path.display()),
            missing_status,
        )
    })?;
    let meta = file.metadata().map_err(|err| {
        BridgeError::new(
            missing_code,
            format!("Unable to stat {}: {err}", path.display()),
            missing_status,
        )
    })?;
    if !meta.is_file() {
        return Err(BridgeError::new(
            missing_code,
            format!("Expected regular file at {}", path.display()),
            missing_status,
        ));
    }
    if meta.len() > max_bytes {
        return Err(BridgeError::new(
            budget_code,
            format!(
                "File {} exceeds byte budget ({max_bytes} bytes).",
                path.display()
            ),
            413,
        ));
    }
    let cap = usize::try_from(meta.len()).unwrap_or(0);
    let mut out = Vec::with_capacity(cap);
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut out)
        .map_err(|err| {
            BridgeError::new(
                "owner_unavailable",
                format!("Failed reading {}: {err}", path.display()),
                503,
            )
        })?;
    if (out.len() as u64) > max_bytes {
        return Err(BridgeError::new(
            budget_code,
            format!(
                "File {} grew past byte budget ({max_bytes} bytes).",
                path.display()
            ),
            413,
        ));
    }
    Ok((meta, out))
}

fn is_within_roots(path: &Path, roots: &[PathBuf]) -> bool {
    roots
        .iter()
        .any(|root| path == root || path.starts_with(root))
}

fn resolve_uri_or_path(raw: &str) -> Result<PathBuf, BridgeError> {
    if raw.starts_with("file://") {
        let parsed = url::Url::parse(raw).map_err(|_| {
            BridgeError::new(
                "evidence_refused",
                "Invalid file:// URI in owner request.",
                409,
            )
        })?;
        if parsed.scheme() != "file" {
            return Err(BridgeError::new(
                "evidence_refused",
                "Only local file:// URIs are permitted.",
                409,
            ));
        }
        match parsed.host_str() {
            None | Some("") | Some("localhost") => {}
            Some(_) => {
                return Err(BridgeError::new(
                    "evidence_refused",
                    "Only local file:// URIs are permitted.",
                    409,
                ));
            }
        }
        return parsed.to_file_path().map_err(|()| {
            BridgeError::new(
                "evidence_refused",
                "Only local file:// URIs are permitted.",
                409,
            )
        });
    }
    Ok(PathBuf::from(raw))
}

fn resolve_uri_or_path_from_dir(raw: &str, base_dir: &Path) -> Result<PathBuf, BridgeError> {
    let candidate = resolve_uri_or_path(raw)?;
    if candidate.is_absolute() {
        Ok(candidate)
    } else {
        Ok(base_dir.join(candidate))
    }
}

fn check_permitted_file(raw: &str, roots: &[PathBuf]) -> Result<(PathBuf, Metadata), BridgeError> {
    let candidate = resolve_uri_or_path(raw)?;
    if !candidate.is_absolute() {
        return Err(BridgeError::new(
            "evidence_refused",
            "Owner file paths must be absolute.",
            409,
        ));
    }
    let resolved = std::fs::canonicalize(&candidate).map_err(|err| {
        BridgeError::new(
            "evidence_refused",
            format!("Permitted file is unavailable: {err}"),
            404,
        )
    })?;
    if !is_within_roots(&resolved, roots) {
        return Err(BridgeError::new(
            "evidence_refused",
            "Target file is outside configured permittedRoots.",
            409,
        ));
    }
    let meta = std::fs::metadata(&resolved).map_err(|err| {
        BridgeError::new(
            "evidence_refused",
            format!("Permitted file metadata is unavailable: {err}"),
            404,
        )
    })?;
    if !meta.is_file() {
        return Err(BridgeError::new(
            "evidence_refused",
            "Target path is not a regular file.",
            409,
        ));
    }
    Ok((resolved, meta))
}

fn check_registration_file(
    raw: &str,
    field: &str,
    roots: &[PathBuf],
) -> Result<PathBuf, BridgeError> {
    let candidate = Path::new(raw);
    if !candidate.is_absolute() {
        return Err(BridgeError::new(
            "invalid_registration",
            format!("{field} must be an absolute file path."),
            400,
        ));
    }
    let resolved = std::fs::canonicalize(candidate).map_err(|_| {
        BridgeError::new(
            "invalid_registration",
            "Catalog and lock files must exist.",
            400,
        )
    })?;
    if !is_within_roots(&resolved, roots) {
        return Err(BridgeError::new(
            "evidence_refused",
            format!("{field} is outside configured permittedRoots."),
            409,
        ));
    }
    Ok(resolved)
}

fn verify_retain_receipts_dir(raw_retain: &str, roots: &[PathBuf]) -> Result<PathBuf, BridgeError> {
    let candidate = Path::new(raw_retain);
    if !candidate.is_absolute() {
        return Err(BridgeError::new(
            "invalid_registration",
            "retainReceiptsDir must be an absolute directory path.",
            400,
        ));
    }
    if candidate
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return Err(BridgeError::new(
            "invalid_registration",
            "retainReceiptsDir must not contain parent-directory traversal components.",
            400,
        ));
    }
    let existing_ancestor = candidate
        .ancestors()
        .find(|anc| anc.symlink_metadata().is_ok())
        .ok_or_else(|| {
            BridgeError::new(
                "invalid_registration",
                format!("retainReceiptsDir has no existing ancestor: {raw_retain:?}"),
                400,
            )
        })?;
    let canon_ancestor = std::fs::canonicalize(existing_ancestor).map_err(|err| {
        BridgeError::new(
            "invalid_registration",
            format!("Unable to resolve retainReceiptsDir ancestor: {err}"),
            400,
        )
    })?;
    if !is_within_roots(&canon_ancestor, roots) {
        return Err(BridgeError::new(
            "evidence_refused",
            "retainReceiptsDir is outside configured permittedRoots.",
            409,
        ));
    }
    std::fs::create_dir_all(candidate).map_err(|err| {
        BridgeError::new(
            "invalid_registration",
            format!("Unable to create retainReceiptsDir {raw_retain:?}: {err}"),
            400,
        )
    })?;
    let canon = std::fs::canonicalize(candidate).map_err(|err| {
        BridgeError::new(
            "invalid_registration",
            format!("Unable to resolve retainReceiptsDir {raw_retain:?}: {err}"),
            400,
        )
    })?;
    if !is_within_roots(&canon, roots) {
        return Err(BridgeError::new(
            "evidence_refused",
            "retainReceiptsDir resolved outside configured permittedRoots.",
            409,
        ));
    }
    Ok(canon)
}

fn lock_output_entries(lock_doc: &Value) -> Option<&Vec<Value>> {
    lock_doc
        .get("extensions")
        .and_then(Value::as_object)
        .and_then(|ext| ext.get("urn:ddk:catalog:output-set"))
        .and_then(Value::as_array)
        .or_else(|| lock_doc.get("files").and_then(Value::as_array))
}

fn verify_lock_binds_catalog(
    lock_doc: &Value,
    lock_dir: &Path,
    catalog_path: &Path,
    actual_catalog_sha: &str,
) -> Result<(), BridgeError> {
    if lock_doc.get("kind").and_then(Value::as_str) != Some("lock") {
        return Err(BridgeError::new(
            "invalid_registration",
            "catalog.lock.json kind must be \"lock\".",
            400,
        ));
    }
    let Some(entries) = lock_output_entries(lock_doc) else {
        return Err(BridgeError::new(
            "integrity_mismatch",
            "catalog.lock.json does not contain a catalog output-set manifest.",
            409,
        ));
    };
    let catalog_entries: Vec<&Map<String, Value>> = entries
        .iter()
        .filter_map(Value::as_object)
        .filter(|e| e.get("role").and_then(Value::as_str) == Some("catalog"))
        .collect();
    if catalog_entries.len() != 1 {
        return Err(BridgeError::new(
            "integrity_mismatch",
            "catalog.lock.json does not uniquely pin a catalog.ddk.json digest.",
            409,
        ));
    }
    let pinned_entry = catalog_entries[0];
    let Some(pinned_sha) = pinned_entry.get("sha256").and_then(Value::as_str) else {
        return Err(BridgeError::new(
            "integrity_mismatch",
            "catalog.lock.json catalog entry is missing sha256.",
            409,
        ));
    };
    if pinned_sha != actual_catalog_sha {
        return Err(BridgeError::new(
            "integrity_mismatch",
            "The catalog.ddk.json digest differs from catalog.lock.json.",
            409,
        ));
    }
    if let Some(rel_path) = pinned_entry.get("path").and_then(Value::as_str) {
        let resolved = resolve_uri_or_path_from_dir(rel_path, lock_dir)?;
        let canon = std::fs::canonicalize(&resolved).map_err(|_| {
            BridgeError::new(
                "integrity_mismatch",
                "Pinned catalog path in catalog.lock.json does not exist.",
                409,
            )
        })?;
        if canon != catalog_path {
            return Err(BridgeError::new(
                "integrity_mismatch",
                "catalogPath differs from the catalog path pinned in catalog.lock.json.",
                409,
            ));
        }
    }
    Ok(())
}

fn lock_recipe_sha<'a>(lock_doc: &'a Value, sql_rel: &str) -> Result<&'a str, BridgeError> {
    let Some(entries) = lock_output_entries(lock_doc) else {
        return Err(BridgeError::new(
            "native_scope_refused",
            "CATALOG-RECIPE-INTEGRITY: Lock manifest has no companion inventory.",
            409,
        ));
    };
    let matches: Vec<&Map<String, Value>> = entries
        .iter()
        .filter_map(Value::as_object)
        .filter(|f| {
            f.get("role").and_then(Value::as_str) == Some("recipe")
                && f.get("path").and_then(Value::as_str) == Some(sql_rel)
        })
        .collect();
    if matches.len() != 1 {
        return Err(BridgeError::new(
            "native_scope_refused",
            "CATALOG-RECIPE-INTEGRITY: The SQL has no unique lock companion entry.",
            409,
        ));
    }
    matches[0]
        .get("sha256")
        .and_then(Value::as_str)
        .filter(|s| is_lower_hex_64(s))
        .ok_or_else(|| {
            BridgeError::new(
                "integrity_mismatch",
                "Lock companion SQL entry has an invalid SHA-256 digest.",
                409,
            )
        })
}

fn verify_version_file_binding(
    ver_doc: &Map<String, Value>,
    catalog_doc: &Value,
    lock_doc: &Value,
    catalog_dir: &Path,
    lock_dir: &Path,
    file_path: &Path,
    expected_sha: &str,
) -> Result<(), BridgeError> {
    if let Some(ref_obj) = ver_doc.get("reference").and_then(Value::as_object)
        && ref_obj.get("scheme").and_then(Value::as_str)
            == Some("urn:ddk:version:local-file-sha256")
    {
        let val_obj = ref_obj
            .get("value")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                BridgeError::new(
                    "binding_mismatch",
                    "Version local-file-sha256 reference is missing value object.",
                    409,
                )
            })?;
        let raw_loc = val_obj
            .get("location")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                BridgeError::new(
                    "binding_mismatch",
                    "Version local-file-sha256 reference is missing location.",
                    409,
                )
            })?;
        let pinned_sha = val_obj
            .get("sha256")
            .and_then(Value::as_str)
            .filter(|s| is_lower_hex_64(s))
            .ok_or_else(|| {
                BridgeError::new(
                    "binding_mismatch",
                    "Version local-file-sha256 reference is missing valid sha256.",
                    409,
                )
            })?;
        let candidate = resolve_uri_or_path_from_dir(raw_loc, catalog_dir)?;
        let pinned_path = std::fs::canonicalize(&candidate).map_err(|_| {
            BridgeError::new(
                "binding_mismatch",
                "Pinned version reference file does not exist.",
                409,
            )
        })?;
        if pinned_path != file_path {
            return Err(BridgeError::new(
                "binding_mismatch",
                "Input file path disagrees with catalog version reference.",
                409,
            ));
        }
        if pinned_sha != expected_sha {
            return Err(BridgeError::new(
                "integrity_mismatch",
                "Input SHA-256 disagrees with catalog version reference.",
                409,
            ));
        }
        return Ok(());
    }

    let ver_id = ver_doc.get("id").and_then(Value::as_str).unwrap_or("");
    let mut rep_ids: BTreeSet<&str> = BTreeSet::new();
    let mut multi_member_reps: BTreeSet<&str> = BTreeSet::new();
    if let Some(reps) = catalog_doc.get("representations").and_then(Value::as_array) {
        for r in reps.iter().filter_map(Value::as_object) {
            if r.get("version").and_then(Value::as_str) != Some(ver_id) {
                continue;
            }
            if let Some(rid) = r.get("id").and_then(Value::as_str) {
                rep_ids.insert(rid);
                if r.get("members")
                    .and_then(Value::as_array)
                    .is_some_and(|m| m.len() > 1)
                {
                    multi_member_reps.insert(rid);
                }
            }
        }
    }

    let mut shards_per_ident: BTreeMap<&str, usize> = BTreeMap::new();
    let mut pinned_entries: Vec<(&str, PathBuf, &str)> = Vec::new();
    if let Some(lock_files) = lock_doc.get("files").and_then(Value::as_array) {
        for entry in lock_files.iter().filter_map(Value::as_object) {
            if entry.get("role").and_then(Value::as_str) != Some("data") {
                continue;
            }
            let Some(ident) = entry.get("identity").and_then(Value::as_str) else {
                continue;
            };
            if ident != ver_id && !rep_ids.contains(ident) {
                continue;
            }
            let count = shards_per_ident.entry(ident).or_insert(0);
            *count += 1;
            if *count > 1 || multi_member_reps.contains(ident) {
                return Err(BridgeError::new(
                    "binding_mismatch",
                    "Input version or representation has multiple data shards; single-file recipe binding cannot partially bind a multi-shard dataset.",
                    409,
                ));
            }
            let raw_loc = entry.get("path").and_then(Value::as_str).ok_or_else(|| {
                BridgeError::new(
                    "integrity_mismatch",
                    "Lock data entry is missing path.",
                    409,
                )
            })?;
            let pinned_sha = entry
                .get("sha256")
                .and_then(Value::as_str)
                .filter(|s| is_lower_hex_64(s))
                .ok_or_else(|| {
                    BridgeError::new(
                        "integrity_mismatch",
                        "Lock data entry is missing a valid 64-character lowercase hex sha256.",
                        409,
                    )
                })?;
            let candidate = resolve_uri_or_path_from_dir(raw_loc, lock_dir)?;
            let pinned_path = std::fs::canonicalize(&candidate).map_err(|_| {
                BridgeError::new(
                    "binding_mismatch",
                    "Pinned lock data file does not exist.",
                    409,
                )
            })?;
            pinned_entries.push((ident, pinned_path, pinned_sha));
        }
    }

    if let Some((_, ver_path, _)) = pinned_entries.iter().find(|(id, _, _)| *id == ver_id)
        && ver_path != file_path
    {
        return Err(BridgeError::new(
            "binding_mismatch",
            "Input file path disagrees with version data entry in catalog.lock.json.",
            409,
        ));
    }

    let matching_file: Vec<&(&str, PathBuf, &str)> = pinned_entries
        .iter()
        .filter(|(_, p, _)| p == file_path)
        .collect();
    if matching_file.is_empty() {
        return Err(BridgeError::new(
            "binding_mismatch",
            "Input file is not pinned by the bound catalog version or lock.",
            409,
        ));
    }
    if matching_file.iter().any(|(_, _, sha)| *sha != expected_sha) {
        return Err(BridgeError::new(
            "integrity_mismatch",
            "Input SHA-256 disagrees with lock data entry.",
            409,
        ));
    }
    Ok(())
}

fn schemas_match_across_shards(first: &SchemaRef, candidate: &SchemaRef) -> bool {
    if first.fields().len() != candidate.fields().len() {
        return false;
    }
    first
        .fields()
        .iter()
        .zip(candidate.fields().iter())
        .all(|(a, b)| {
            a.name() == b.name()
                && a.data_type() == b.data_type()
                && a.is_nullable() == b.is_nullable()
        })
}

struct ScratchDirGuard {
    path: PathBuf,
}

impl Drop for ScratchDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct TempReceiptGuard {
    path: PathBuf,
    armed: bool,
}

impl TempReceiptGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempReceiptGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

fn create_worker_temp_dir() -> Result<PathBuf, std::io::Error> {
    let base = std::env::temp_dir();
    let candidate = base.join(format!(
        "ddk-owner-worker-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&candidate)?;
    std::fs::canonicalize(&candidate)
}

fn merge_docspec_limits(
    base: &Limits,
    overrides: &Map<String, Value>,
) -> Result<Limits, BridgeError> {
    let mut merged = base.clone();
    for (key, val) in overrides {
        let parse_usize = |field: &str| -> Result<usize, BridgeError> {
            let raw = val.as_u64().ok_or_else(|| {
                BridgeError::new(
                    "invalid_registration",
                    format!("docspecLimits.{field} must be a positive integer."),
                    400,
                )
            })?;
            usize::try_from(raw).map_err(|_| {
                BridgeError::new(
                    "invalid_registration",
                    format!("docspecLimits.{field} overflows host usize."),
                    400,
                )
            })
        };
        match key.as_str() {
            "batch_rows" => merged.batch_rows = parse_usize("batch_rows")?,
            "compute_threads" => merged.compute_threads = parse_usize("compute_threads")?,
            "max_batch_bytes" => merged.max_batch_bytes = parse_usize("max_batch_bytes")?,
            "max_metadata_bytes" => merged.max_metadata_bytes = parse_usize("max_metadata_bytes")?,
            "memory_bytes" => merged.memory_bytes = parse_usize("memory_bytes")?,
            "scratch_bytes" => {
                merged.scratch_bytes = val.as_u64().ok_or_else(|| {
                    BridgeError::new(
                        "invalid_registration",
                        "docspecLimits.scratch_bytes must be a non-negative integer.",
                        400,
                    )
                })?;
            }
            other => {
                return Err(BridgeError::new(
                    "invalid_registration",
                    format!("Unknown docspecLimits key: {other:?}."),
                    400,
                ));
            }
        }
    }
    Budget::new(merged.clone()).map_err(|err| {
        BridgeError::new(
            "invalid_registration",
            format!("Invalid docspecLimits configuration: {err}"),
            400,
        )
    })?;
    Ok(merged)
}

fn map_job_error(err: crate::Error) -> BridgeError {
    if matches!(
        err.code(),
        "capacity" | "metadata_capacity" | "disk_capacity" | "request_timeout"
    ) || err.message().contains("Resources exhausted")
    {
        return BridgeError::new("native_read_unknown", format!("{}: {err}", err.code()), 408);
    }
    BridgeError::new("native_read_refused", format!("{}: {err}", err.code()), 409)
}

#[derive(Debug, Clone)]
struct LockDataPin {
    sha256: String,
    byte_size: Option<u64>,
    identities: BTreeSet<String>,
    conflicted: bool,
}

#[derive(Debug, Clone)]
struct CatalogVersionMeta {
    rep_ids: BTreeSet<String>,
    local_file_pin: Option<(PathBuf, String)>,
    rep_member_paths: BTreeSet<PathBuf>,
}

struct CachedParquetMeta {
    arrow_meta: ArrowReaderMetadata,
    schema: SchemaRef,
    num_rows: usize,
    total_row_groups: usize,
    _permits: Vec<tokio::sync::OwnedSemaphorePermit>,
}

struct VerifiedShard {
    path: PathBuf,
    sig: StatSig,
    start: usize,
    end: usize,
    cached_meta: Arc<CachedParquetMeta>,
    opened_file: Option<File>,
}

#[derive(Debug, Default, Clone)]
struct ReadTelemetry {
    row_groups_read: usize,
    total_row_groups: usize,
    rows_decoded: usize,
    pages_scanned: usize,
    bytes_scanned: u64,
}

struct SliceTarget {
    shard_start: usize,
    target_start: usize,
    target_end: usize,
    batch_size: usize,
}

struct SliceSink<'a> {
    budget: &'a Budget,
    limits: &'a Limits,
    exact_budget: &'a mut ExactBudget,
    telemetry: &'a mut ReadTelemetry,
    rows: &'a mut Vec<Value>,
    row_positions: &'a mut Vec<usize>,
}

fn load_and_admit_parquet_meta(
    path: &Path,
    sig: StatSig,
    budget: &Budget,
) -> Result<(Arc<CachedParquetMeta>, File), BridgeError> {
    let mut file = File::open(path).map_err(|err| {
        BridgeError::new(
            "evidence_refused",
            format!("Permitted file is unavailable: {err}"),
            404,
        )
    })?;
    let open_meta = file.metadata().map_err(|err| {
        BridgeError::new(
            "owner_unavailable",
            format!("Unable to stat opened Parquet shard: {err}"),
            503,
        )
    })?;
    if stat_signature(&open_meta) != sig {
        return Err(BridgeError::new(
            "integrity_mismatch",
            "Parquet shard changed on disk during verification.",
            409,
        ));
    }

    let len = open_meta.len();
    if len < 12 {
        return Err(map_job_error(crate::Error::refusal(
            "invalid_parquet",
            "Parquet file is smaller than header/footer minimum size.",
        )));
    }
    let mut trailer = [0u8; 8];
    file.seek(SeekFrom::End(-8))
        .and_then(|_| file.read_exact(&mut trailer))
        .map_err(|err| {
            BridgeError::new(
                "owner_schema_mismatch",
                format!("Unable to read Parquet trailer: {err}"),
                422,
            )
        })?;
    if &trailer[4..8] != b"PAR1" {
        return Err(map_job_error(crate::Error::refusal(
            "invalid_parquet",
            "Parquet file missing PAR1 trailer magic.",
        )));
    }
    let footer_len = u32::from_le_bytes([trailer[0], trailer[1], trailer[2], trailer[3]]) as usize;
    let footer_start = len
        .checked_sub(8)
        .and_then(|end| end.checked_sub(u64::try_from(footer_len).ok()?))
        .ok_or_else(|| {
            map_job_error(crate::Error::refusal(
                "invalid_parquet",
                "Parquet footer length exceeds file size.",
            ))
        })?;
    if footer_len > budget.limits.max_metadata_bytes {
        return Err(map_job_error(crate::Error::refusal(
            "metadata_capacity",
            "Parquet footer exceeds max_metadata_bytes allowance.",
        )));
    }

    let transport = usize::try_from(len.min(2 << 20)).map_err(|_| {
        map_job_error(crate::Error::refusal(
            "capacity",
            "metadata transport limit",
        ))
    })?;
    let initial_charge = footer_len
        .checked_mul(16)
        .and_then(|size| size.checked_add(transport))
        .ok_or_else(|| {
            map_job_error(crate::Error::refusal(
                "capacity",
                "metadata capacity overflow",
            ))
        })?;
    let footer_permit = budget.reserve(initial_charge).map_err(map_job_error)?;
    let mut permits = vec![footer_permit];

    let mut encoded = vec![0u8; footer_len];
    file.seek(SeekFrom::Start(footer_start))
        .and_then(|_| file.read_exact(&mut encoded))
        .map_err(|err| {
            BridgeError::new(
                "owner_schema_mismatch",
                format!("Unable to read Parquet footer: {err}"),
                422,
            )
        })?;
    let footer_meta = ParquetMetaDataReader::decode_metadata(&encoded).map_err(|err| {
        BridgeError::new(
            "owner_schema_mismatch",
            format!("Unable to decode Parquet footer metadata: {err}"),
            422,
        )
    })?;

    let mut index_min = u64::MAX;
    let mut index_max = 0u64;
    for col in footer_meta.row_groups().iter().flat_map(|rg| rg.columns()) {
        for (off, len_opt) in [
            (col.column_index_offset(), col.column_index_length()),
            (col.offset_index_offset(), col.offset_index_length()),
        ] {
            if let (Some(o), Some(l)) = (off, len_opt) {
                let start = u64::try_from(o).map_err(|_| {
                    map_job_error(crate::Error::refusal(
                        "invalid_parquet",
                        "negative page index offset",
                    ))
                })?;
                let span = u64::try_from(l).map_err(|_| {
                    map_job_error(crate::Error::refusal(
                        "invalid_parquet",
                        "negative page index length",
                    ))
                })?;
                let end = start.checked_add(span).ok_or_else(|| {
                    map_job_error(crate::Error::refusal(
                        "invalid_parquet",
                        "page index range overflow",
                    ))
                })?;
                if end > footer_start {
                    return Err(map_job_error(crate::Error::refusal(
                        "invalid_parquet",
                        "Parquet page index overlaps footer.",
                    )));
                }
                index_min = index_min.min(start);
                index_max = index_max.max(end);
            }
        }
    }
    if index_max > index_min {
        let index_span = usize::try_from(index_max - index_min).map_err(|_| {
            map_job_error(crate::Error::refusal(
                "metadata_capacity",
                "index span overflow",
            ))
        })?;
        if footer_len.saturating_add(index_span) > budget.limits.max_metadata_bytes {
            return Err(map_job_error(crate::Error::refusal(
                "metadata_capacity",
                "Parquet footer and page index exceed max_metadata_bytes allowance.",
            )));
        }
        let index_permit = budget
            .reserve(index_span.saturating_mul(2))
            .map_err(map_job_error)?;
        permits.push(index_permit);
    }

    let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
    let arrow_meta = if index_max > index_min {
        let mut reader = ParquetMetaDataReader::new_with_metadata(footer_meta)
            .with_page_index_policy(PageIndexPolicy::Optional);
        reader.read_page_indexes(&file).map_err(|err| {
            BridgeError::new(
                "owner_schema_mismatch",
                format!("Unable to read Parquet page index: {err}"),
                422,
            )
        })?;
        let meta = reader.finish().map_err(|err| {
            BridgeError::new(
                "owner_schema_mismatch",
                format!("Unable to finish Parquet metadata: {err}"),
                422,
            )
        })?;
        ArrowReaderMetadata::try_new(Arc::new(meta), options).map_err(|err| {
            BridgeError::new(
                "owner_schema_mismatch",
                format!("Unable to construct Parquet metadata: {err}"),
                422,
            )
        })?
    } else {
        ArrowReaderMetadata::try_new(Arc::new(footer_meta), options).map_err(|err| {
            BridgeError::new(
                "owner_schema_mismatch",
                format!("Unable to construct Parquet metadata: {err}"),
                422,
            )
        })?
    };
    let num_rows_i64 = arrow_meta.metadata().file_metadata().num_rows();
    let num_rows = usize::try_from(num_rows_i64).map_err(|_| {
        BridgeError::new(
            "owner_schema_mismatch",
            "Parquet metadata reported negative row count.",
            422,
        )
    })?;
    let schema = arrow_meta.schema().clone();
    let total_row_groups = arrow_meta.metadata().num_row_groups();
    file.seek(SeekFrom::Start(0)).map_err(|err| {
        BridgeError::new(
            "owner_unavailable",
            format!("Unable to rewind Parquet file handle: {err}"),
            503,
        )
    })?;

    Ok((
        Arc::new(CachedParquetMeta {
            arrow_meta,
            schema,
            num_rows,
            total_row_groups,
            _permits: permits,
        }),
        file,
    ))
}

fn read_single_parquet_slice(
    path: &Path,
    shard_sig: StatSig,
    cached_meta: &CachedParquetMeta,
    opened_file: Option<File>,
    span: SliceTarget,
    sink: &mut SliceSink<'_>,
) -> Result<(), BridgeError> {
    let SliceTarget {
        shard_start,
        target_start,
        target_end,
        batch_size,
    } = span;
    let file = match opened_file {
        Some(mut existing) => {
            existing.seek(SeekFrom::Start(0)).map_err(|err| {
                BridgeError::new(
                    "owner_unavailable",
                    format!("Unable to rewind Parquet shard handle: {err}"),
                    503,
                )
            })?;
            existing
        }
        None => {
            let f = File::open(path).map_err(|err| {
                BridgeError::new(
                    "evidence_refused",
                    format!("Permitted file is unavailable: {err}"),
                    404,
                )
            })?;
            let open_meta = f.metadata().map_err(|err| {
                BridgeError::new(
                    "owner_unavailable",
                    format!("Unable to stat opened Parquet shard: {err}"),
                    503,
                )
            })?;
            if stat_signature(&open_meta) != shard_sig {
                return Err(BridgeError::new(
                    "integrity_mismatch",
                    "Parquet shard changed on disk before page decode.",
                    409,
                ));
            }
            f
        }
    };

    let builder =
        ParquetRecordBatchReaderBuilder::new_with_metadata(file, cached_meta.arrow_meta.clone());
    let metadata = cached_meta.arrow_meta.metadata();
    let num_total_rgs = cached_meta.total_row_groups;
    sink.telemetry.total_row_groups = sink
        .telemetry
        .total_row_groups
        .saturating_add(num_total_rgs);

    let mut rg_cursor = shard_start;
    let mut selected_rgs = Vec::new();
    let mut selectors = Vec::new();
    let mut rg_spans = Vec::new();

    for (rg_idx, rg_meta) in metadata.row_groups().iter().enumerate() {
        let rg_rows = usize::try_from(rg_meta.num_rows()).map_err(|_| {
            BridgeError::new(
                "owner_schema_mismatch",
                "Parquet row-group reported negative row count.",
                422,
            )
        })?;
        if rg_rows == 0 {
            continue;
        }
        let rg_start = rg_cursor;
        let rg_end = rg_start.saturating_add(rg_rows);
        rg_cursor = rg_end;

        if rg_end <= target_start || rg_start >= target_end {
            continue;
        }

        selected_rgs.push(rg_idx);
        let needed_start = rg_start.max(target_start);
        let needed_end = rg_end.min(target_end);
        let rg_needed_start = needed_start.saturating_sub(rg_start);
        let rg_needed_end = needed_end.saturating_sub(rg_start);
        rg_spans.push((rg_idx, rg_needed_start, rg_needed_end));

        if rg_needed_start > 0 {
            selectors.push(RowSelector::skip(rg_needed_start));
        }
        let select_count = rg_needed_end.saturating_sub(rg_needed_start);
        if select_count > 0 {
            selectors.push(RowSelector::select(select_count));
        }
        let trailing = rg_rows.saturating_sub(rg_needed_end);
        if trailing > 0 {
            selectors.push(RowSelector::skip(trailing));
        }
    }

    if selected_rgs.is_empty() {
        return Ok(());
    }

    sink.telemetry.row_groups_read = sink
        .telemetry
        .row_groups_read
        .saturating_add(selected_rgs.len());

    if let Some(page_index) = metadata
        .page_index()
        .filter(|index| index.has_offset_indexes())
    {
        for &(rg_idx, rg_needed_start, rg_needed_end) in &rg_spans {
            let rg_meta = metadata.row_group(rg_idx);
            let rg_rows = usize::try_from(rg_meta.num_rows()).unwrap_or(0);
            let rg_offsets = (0..rg_meta.num_columns())
                .filter_map(|column| page_index.offset_index(rg_idx, column));
            for col_off in rg_offsets {
                let page_locations = col_off.page_locations();
                for (p_idx, loc) in page_locations.iter().enumerate() {
                    let p_start = usize::try_from(loc.first_row_index).unwrap_or(0);
                    let p_end = page_locations
                        .get(p_idx + 1)
                        .and_then(|n| usize::try_from(n.first_row_index).ok())
                        .unwrap_or(rg_rows);
                    if p_end > rg_needed_start && p_start < rg_needed_end {
                        sink.telemetry.pages_scanned =
                            sink.telemetry.pages_scanned.saturating_add(1);
                        sink.telemetry.bytes_scanned = sink.telemetry.bytes_scanned.saturating_add(
                            u64::try_from(loc.compressed_page_size.max(0)).unwrap_or(0),
                        );
                    }
                }
            }
        }
    } else {
        for &rg_idx in &selected_rgs {
            let rg_meta = metadata.row_group(rg_idx);
            sink.telemetry.pages_scanned = sink
                .telemetry
                .pages_scanned
                .saturating_add(rg_meta.columns().len());
            sink.telemetry.bytes_scanned = sink
                .telemetry
                .bytes_scanned
                .saturating_add(u64::try_from(rg_meta.compressed_size().max(0)).unwrap_or(0));
        }
    }

    let selection = RowSelection::from(selectors);
    let reader = builder
        .with_row_groups(selected_rgs)
        .with_row_selection(selection)
        .with_batch_size(batch_size)
        .build()
        .map_err(|err| {
            BridgeError::new(
                "owner_schema_mismatch",
                format!("Unable to build Parquet batch reader: {err}"),
                422,
            )
        })?;

    let mut current_pos = target_start.max(shard_start);
    for batch_res in reader {
        let batch = batch_res.map_err(|err| {
            BridgeError::new(
                "owner_schema_mismatch",
                format!("Unable to decode Parquet record batch: {err}"),
                422,
            )
        })?;
        let batch_bytes = batch.get_array_memory_size();
        if batch_bytes > sink.limits.max_batch_bytes {
            return Err(map_job_error(crate::Error::refusal(
                "capacity",
                format!(
                    "Decoded Parquet batch ({batch_bytes} bytes) exceeds max_batch_bytes ({})",
                    sink.limits.max_batch_bytes
                ),
            )));
        }
        let _batch_permit = sink.budget.reserve(batch_bytes).map_err(map_job_error)?;

        let b_len = batch.num_rows();
        sink.telemetry.rows_decoded = sink.telemetry.rows_decoded.saturating_add(b_len);

        for r_idx in 0..b_len {
            if current_pos >= target_end {
                break;
            }
            let row_val = exact::encode_batch_row(&batch, r_idx, sink.exact_budget)?;
            sink.rows.push(row_val);
            sink.row_positions.push(current_pos);
            current_pos += 1;
        }
    }

    Ok(())
}

type IdentityShardMap = HashMap<String, BTreeMap<PathBuf, (Option<String>, Option<u64>)>>;

struct LoadedCatalogRef<'a> {
    catalog_doc: &'a Value,
    lock_doc: &'a Value,
    catalog_dir: &'a Path,
    lock_dir: &'a Path,
}

/// Stateful per-process owner worker handling `init`, `read_page`, `run_query`, and `ping`.
struct OwnerWorker {
    runtime: tokio::runtime::Handle,
    initialized: bool,
    base_limits: Limits,
    limits: Limits,
    shared_budget: Option<Budget>,
    query_timeout: Duration,
    engine_info: Value,
    catalog_path: Option<PathBuf>,
    catalog_dir: Option<PathBuf>,
    catalog_sha256: Option<String>,
    catalog_doc: Option<Value>,
    lock_path: Option<PathBuf>,
    lock_sha256: Option<String>,
    lock_doc: Option<Value>,
    permitted_roots: Vec<PathBuf>,
    lock_data_pins: HashMap<PathBuf, LockDataPin>,
    lock_identity_shards: IdentityShardMap,
    catalog_versions: HashMap<String, CatalogVersionMeta>,
    multi_member_reps: BTreeSet<String>,
    retain_receipts_dir: Option<PathBuf>,
    worker_temp_dir: Option<PathBuf>,
    digest_cache: LruCache<FileCacheKey, String>,
    parquet_meta_cache: LruCache<FileCacheKey, Arc<CachedParquetMeta>>,
    sql_cache: LruCache<FileCacheKey, Arc<str>>,
    next_query_seq: u64,
    next_receipt_seq: u64,
}

impl Drop for OwnerWorker {
    fn drop(&mut self) {
        if let Some(dir) = &self.worker_temp_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

impl OwnerWorker {
    fn new(cli_limits: Option<Limits>, runtime: tokio::runtime::Handle) -> Self {
        let base_limits = cli_limits.unwrap_or_else(default_owner_limits);
        Self {
            runtime,
            initialized: false,
            limits: base_limits.clone(),
            base_limits,
            shared_budget: None,
            query_timeout: Duration::from_secs_f64(DEFAULT_QUERY_TIMEOUT_SEC),
            engine_info: Value::Null,
            catalog_path: None,
            catalog_dir: None,
            catalog_sha256: None,
            catalog_doc: None,
            lock_path: None,
            lock_sha256: None,
            lock_doc: None,
            permitted_roots: Vec::new(),
            lock_data_pins: HashMap::new(),
            lock_identity_shards: HashMap::new(),
            catalog_versions: HashMap::new(),
            multi_member_reps: BTreeSet::new(),
            retain_receipts_dir: None,
            worker_temp_dir: None,
            digest_cache: LruCache::new(MAX_DIGEST_CACHE),
            parquet_meta_cache: LruCache::new(MAX_PARQUET_META_CACHE),
            sql_cache: LruCache::new(MAX_SQL_CACHE),
            next_query_seq: 0,
            next_receipt_seq: 0,
        }
    }

    fn ensure_worker_temp_dir(&mut self) -> Result<PathBuf, BridgeError> {
        if let Some(existing) = &self.worker_temp_dir {
            return Ok(existing.clone());
        }
        let created = create_worker_temp_dir().map_err(|err| {
            BridgeError::new(
                "owner_unavailable",
                format!("Unable to create owner worker scratch root: {err}"),
                503,
            )
        })?;
        self.worker_temp_dir = Some(created.clone());
        Ok(created)
    }

    fn verify_cached_digest(
        &mut self,
        path: &Path,
        meta: &Metadata,
        expected_sha256: &str,
        max_bytes: u64,
        mismatch_message: &'static str,
    ) -> Result<StatSig, BridgeError> {
        let sig = stat_signature(meta);
        let cache_key = (path.to_path_buf(), sig);
        if let Some(cached) = self.digest_cache.get(&cache_key) {
            if cached != expected_sha256 {
                return Err(BridgeError::new(
                    "integrity_mismatch",
                    mismatch_message,
                    409,
                ));
            }
            return Ok(sig);
        }
        if sig.size > max_bytes {
            return Err(BridgeError::new(
                "adapter_budget",
                "Parquet file exceeds verifyDigestMaxBytes budget.",
                413,
            ));
        }
        let actual = sha256_file(path)?;
        self.digest_cache.insert(cache_key, actual.clone());
        if actual != expected_sha256 {
            return Err(BridgeError::new(
                "integrity_mismatch",
                mismatch_message,
                409,
            ));
        }
        Ok(sig)
    }

    fn verify_shard_pin_and_version(
        &self,
        resolved: &Path,
        expected_sha: &str,
        actual_size: u64,
        require_admitted_pin: bool,
        version_id: Option<&str>,
    ) -> Result<(), BridgeError> {
        let pin_opt = self.lock_data_pins.get(resolved);
        if require_admitted_pin {
            if self.lock_doc.is_none() || self.catalog_doc.is_none() {
                return Err(BridgeError::new(
                    "binding_mismatch",
                    "Admitted shard read requires loaded catalog and lock documents.",
                    409,
                ));
            }
            if pin_opt.is_none() {
                return Err(BridgeError::new(
                    "binding_mismatch",
                    "Parquet shard is not pinned in catalog.lock.json for admitted read.",
                    409,
                ));
            }
        }
        if let Some(pin) = pin_opt {
            if pin.conflicted || pin.sha256 != expected_sha {
                return Err(BridgeError::new(
                    "integrity_mismatch",
                    "Parquet shard SHA-256 disagrees with catalog lock.",
                    409,
                ));
            }
            if let Some(pinned_size) = pin.byte_size
                && actual_size != pinned_size
            {
                return Err(BridgeError::new(
                    "integrity_mismatch",
                    "Parquet shard byteSize disagrees with catalog lock.",
                    409,
                ));
            }
        }

        if let Some(ver_id) = version_id {
            let ver_meta = self.catalog_versions.get(ver_id).ok_or_else(|| {
                BridgeError::new(
                    "binding_mismatch",
                    format!("Unknown admitted version {ver_id:?} in catalog."),
                    409,
                )
            })?;
            if let Some((ref p_path, ref p_sha)) = ver_meta.local_file_pin {
                if resolved != p_path {
                    return Err(BridgeError::new(
                        "binding_mismatch",
                        format!("Parquet shard path disagrees with catalog version {ver_id:?}."),
                        409,
                    ));
                }
                if expected_sha != p_sha {
                    return Err(BridgeError::new(
                        "integrity_mismatch",
                        format!("Parquet shard SHA-256 disagrees with catalog version {ver_id:?}."),
                        409,
                    ));
                }
            } else {
                let matched_lock_ident = pin_opt.is_some_and(|pin| {
                    pin.identities.contains(ver_id)
                        || pin
                            .identities
                            .iter()
                            .any(|id| ver_meta.rep_ids.contains(id))
                });
                let matched_rep_member = ver_meta.rep_member_paths.contains(resolved);
                if !matched_lock_ident && !matched_rep_member {
                    return Err(BridgeError::new(
                        "binding_mismatch",
                        format!("Parquet shard is not bound to catalog version {ver_id:?}."),
                        409,
                    ));
                }
            }
        }
        Ok(())
    }

    fn build_lock_and_catalog_indexes(
        catalog_doc: &Value,
        catalog_dir: &Path,
        lock_doc: &Value,
        lock_dir: &Path,
    ) -> (
        HashMap<PathBuf, LockDataPin>,
        IdentityShardMap,
        HashMap<String, CatalogVersionMeta>,
        BTreeSet<String>,
    ) {
        let mut lock_data_pins: HashMap<PathBuf, LockDataPin> = HashMap::new();
        let mut lock_identity_shards: IdentityShardMap = HashMap::new();

        let files_arr = lock_doc.get("files").and_then(Value::as_array);
        let output_set_arr = lock_doc
            .get("extensions")
            .and_then(Value::as_object)
            .and_then(|ext| ext.get("urn:ddk:catalog:output-set"))
            .and_then(Value::as_array);

        for arr in [files_arr, output_set_arr].into_iter().flatten() {
            for entry in arr.iter().filter_map(Value::as_object) {
                if entry.get("role").and_then(Value::as_str) != Some("data") {
                    continue;
                }
                let Some(raw_path) = entry.get("path").and_then(Value::as_str) else {
                    continue;
                };
                let Ok(candidate) = resolve_uri_or_path_from_dir(raw_path, lock_dir) else {
                    continue;
                };
                let Ok(canon) = std::fs::canonicalize(&candidate) else {
                    continue;
                };
                let valid_sha = entry
                    .get("sha256")
                    .and_then(Value::as_str)
                    .filter(|s| is_lower_hex_64(s))
                    .map(str::to_owned);
                let byte_size = entry.get("byteSize").and_then(Value::as_u64);
                let identity = entry.get("identity").and_then(Value::as_str);

                if let Some(ident) = identity {
                    lock_identity_shards
                        .entry(ident.to_owned())
                        .or_default()
                        .insert(canon.clone(), (valid_sha.clone(), byte_size));
                }

                match lock_data_pins.get_mut(&canon) {
                    Some(existing) => {
                        match &valid_sha {
                            Some(sha) if sha == &existing.sha256 => {}
                            _ => existing.conflicted = true,
                        }
                        if existing.byte_size.is_some()
                            && byte_size.is_some()
                            && existing.byte_size != byte_size
                        {
                            existing.conflicted = true;
                        } else if existing.byte_size.is_none() {
                            existing.byte_size = byte_size;
                        }
                        if let Some(ident) = identity {
                            existing.identities.insert(ident.to_owned());
                        }
                    }
                    None => {
                        let mut identities = BTreeSet::new();
                        if let Some(ident) = identity {
                            identities.insert(ident.to_owned());
                        }
                        lock_data_pins.insert(
                            canon,
                            LockDataPin {
                                conflicted: valid_sha.is_none(),
                                sha256: valid_sha.unwrap_or_default(),
                                byte_size,
                                identities,
                            },
                        );
                    }
                }
            }
        }

        let mut catalog_versions: HashMap<String, CatalogVersionMeta> = HashMap::new();
        if let Some(vers) = catalog_doc.get("versions").and_then(Value::as_array) {
            for v in vers.iter().filter_map(Value::as_object) {
                let Some(ver_id) = v.get("id").and_then(Value::as_str) else {
                    continue;
                };
                let mut local_file_pin = None;
                if let Some(ref_obj) = v.get("reference").and_then(Value::as_object)
                    && ref_obj.get("scheme").and_then(Value::as_str)
                        == Some("urn:ddk:version:local-file-sha256")
                    && let Some(val_obj) = ref_obj.get("value").and_then(Value::as_object)
                    && let Some(raw_loc) = val_obj.get("location").and_then(Value::as_str)
                    && let Some(p_sha) = val_obj
                        .get("sha256")
                        .and_then(Value::as_str)
                        .filter(|s| is_lower_hex_64(s))
                    && let Ok(cand) = resolve_uri_or_path_from_dir(raw_loc, catalog_dir)
                    && let Ok(canon) = std::fs::canonicalize(&cand)
                {
                    local_file_pin = Some((canon, p_sha.to_owned()));
                }
                catalog_versions.insert(
                    ver_id.to_owned(),
                    CatalogVersionMeta {
                        rep_ids: BTreeSet::new(),
                        local_file_pin,
                        rep_member_paths: BTreeSet::new(),
                    },
                );
            }
        }

        let mut multi_member_reps = BTreeSet::new();
        if let Some(reps) = catalog_doc.get("representations").and_then(Value::as_array) {
            for r in reps.iter().filter_map(Value::as_object) {
                let Some(ver_id) = r.get("version").and_then(Value::as_str) else {
                    continue;
                };
                let Some(rep_id) = r.get("id").and_then(Value::as_str) else {
                    continue;
                };
                let Some(ver_meta) = catalog_versions.get_mut(ver_id) else {
                    continue;
                };
                ver_meta.rep_ids.insert(rep_id.to_owned());
                let rep_base_dir = r
                    .get("location")
                    .and_then(Value::as_str)
                    .and_then(|loc| resolve_uri_or_path_from_dir(loc, catalog_dir).ok())
                    .unwrap_or_else(|| catalog_dir.to_path_buf());
                if let Some(members) = r.get("members").and_then(Value::as_array) {
                    if members.len() > 1 {
                        multi_member_reps.insert(rep_id.to_owned());
                    }
                    for m in members {
                        let raw_loc = m
                            .as_object()
                            .and_then(|o| {
                                o.get("location")
                                    .or_else(|| o.get("path"))
                                    .and_then(Value::as_str)
                            })
                            .or_else(|| m.as_str());
                        if let Some(loc) = raw_loc
                            && let Ok(cand) = resolve_uri_or_path_from_dir(loc, &rep_base_dir)
                            && let Ok(canon) = std::fs::canonicalize(&cand)
                        {
                            ver_meta.rep_member_paths.insert(canon);
                        }
                    }
                } else if rep_base_dir.is_file()
                    && let Ok(canon) = std::fs::canonicalize(&rep_base_dir)
                {
                    ver_meta.rep_member_paths.insert(canon);
                }
            }
        }

        (
            lock_data_pins,
            lock_identity_shards,
            catalog_versions,
            multi_member_reps,
        )
    }

    fn retain_json_receipt(
        &mut self,
        file_prefix: &str,
        payload: &Value,
    ) -> Result<Option<Value>, BridgeError> {
        let Some(retain_dir) = &self.retain_receipts_dir else {
            return Ok(None);
        };
        let mut receipt_bytes = serde_json::to_vec_pretty(payload).map_err(|err| {
            BridgeError::new(
                "owner_unavailable",
                format!("Failed to serialize receipt: {err}"),
                503,
            )
        })?;
        receipt_bytes.push(b'\n');
        let receipt_sha = sha256_bytes(&receipt_bytes);

        let temp_path = retain_dir.join(format!(
            ".{file_prefix}-{}-{}.tmp",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let mut temp_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
            .map_err(|err| {
                BridgeError::new(
                    "owner_unavailable",
                    format!("Failed creating temporary receipt: {err}"),
                    503,
                )
            })?;
        let mut temp_guard = TempReceiptGuard::new(temp_path.clone());
        temp_file.write_all(&receipt_bytes).map_err(|err| {
            BridgeError::new(
                "owner_unavailable",
                format!("Failed writing temporary receipt: {err}"),
                503,
            )
        })?;
        temp_file.sync_all().map_err(|err| {
            BridgeError::new(
                "owner_unavailable",
                format!("Failed syncing temporary receipt: {err}"),
                503,
            )
        })?;
        drop(temp_file);

        let receipt_path = loop {
            self.next_receipt_seq = self.next_receipt_seq.saturating_add(1);
            let candidate =
                retain_dir.join(format!("{file_prefix}-{}.json", self.next_receipt_seq));
            match std::fs::hard_link(&temp_path, &candidate) {
                Ok(()) => break candidate,
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => {
                    return Err(BridgeError::new(
                        "owner_unavailable",
                        format!("Failed publishing retained receipt: {err}"),
                        503,
                    ));
                }
            }
        };
        let _ = std::fs::remove_file(&temp_path);
        temp_guard.disarm();
        File::open(retain_dir)
            .and_then(|dir_fd| dir_fd.sync_all())
            .map_err(|err| {
                BridgeError::new(
                    "owner_unavailable",
                    format!("Failed syncing retained receipt directory: {err}"),
                    503,
                )
            })?;

        let canon_receipt = std::fs::canonicalize(&receipt_path).unwrap_or(receipt_path);
        Ok(Some(json!({
            "path": canon_receipt,
            "sha256": receipt_sha,
        })))
    }

    fn load_verified_sql(
        &mut self,
        sql_path: &Path,
        expected_sha256: &str,
    ) -> Result<Arc<str>, BridgeError> {
        let meta = std::fs::metadata(sql_path).map_err(|_| {
            BridgeError::new(
                "integrity_mismatch",
                "Recipe SQL companion file is missing.",
                409,
            )
        })?;
        if !meta.is_file() {
            return Err(BridgeError::new(
                "integrity_mismatch",
                "Recipe SQL companion file is missing.",
                409,
            ));
        }
        let cache_key = (sql_path.to_path_buf(), stat_signature(&meta));
        if let Some(cached_digest) = self.digest_cache.get(&cache_key) {
            if cached_digest != expected_sha256 {
                return Err(BridgeError::new(
                    "integrity_mismatch",
                    "Recipe SQL companion digest mismatch.",
                    409,
                ));
            }
            if let Some(cached_sql) = self.sql_cache.get(&cache_key) {
                return Ok(cached_sql);
            }
        }

        let (read_meta, bytes) = read_bounded_file(
            sql_path,
            SQL_COMPANION_MAX_BYTES,
            "integrity_mismatch",
            409,
            "adapter_budget",
        )?;
        let read_key = (sql_path.to_path_buf(), stat_signature(&read_meta));
        let actual_sha = sha256_bytes(&bytes);
        self.digest_cache
            .insert(read_key.clone(), actual_sha.clone());
        if actual_sha != expected_sha256 {
            return Err(BridgeError::new(
                "integrity_mismatch",
                "Recipe SQL companion digest mismatch.",
                409,
            ));
        }
        let sql_str = String::from_utf8(bytes).map_err(|_| {
            BridgeError::new(
                "integrity_mismatch",
                "Recipe SQL companion file is not valid UTF-8.",
                409,
            )
        })?;
        let arc_sql: Arc<str> = Arc::from(sql_str);
        self.sql_cache.insert(read_key, Arc::clone(&arc_sql));
        Ok(arc_sql)
    }

    fn init(&mut self, params: &Map<String, Value>) -> Result<Value, BridgeError> {
        if self.initialized {
            return Err(BridgeError::new(
                "invalid_registration",
                "Owner worker is already initialized.",
                409,
            ));
        }

        let raw_roots = params
            .get("permittedRoots")
            .and_then(Value::as_array)
            .filter(|arr| !arr.is_empty())
            .ok_or_else(|| {
                BridgeError::new(
                    "invalid_registration",
                    "DocSpecCatalogOwner requires at least one permittedRoot.",
                    400,
                )
            })?;

        let mut resolved_roots = Vec::with_capacity(raw_roots.len());
        for item in raw_roots {
            let raw_root = item.as_str().ok_or_else(|| {
                BridgeError::new(
                    "invalid_registration",
                    "Every permittedRoot must be an absolute directory path.",
                    400,
                )
            })?;
            let candidate = Path::new(raw_root);
            if !candidate.is_absolute() {
                return Err(BridgeError::new(
                    "invalid_registration",
                    "Every permittedRoot must be an absolute directory path.",
                    400,
                ));
            }
            let canon = std::fs::canonicalize(candidate).map_err(|_| {
                BridgeError::new(
                    "invalid_registration",
                    format!("Permitted root does not exist: {raw_root}"),
                    400,
                )
            })?;
            let meta = std::fs::metadata(&canon).map_err(|_| {
                BridgeError::new(
                    "invalid_registration",
                    format!("Permitted root does not exist: {raw_root}"),
                    400,
                )
            })?;
            if !meta.is_dir() {
                return Err(BridgeError::new(
                    "invalid_registration",
                    format!("Permitted root is not a directory: {raw_root}"),
                    400,
                ));
            }
            if !resolved_roots.contains(&canon) {
                resolved_roots.push(canon);
            }
        }

        let catalog_raw = params
            .get("catalogPath")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                BridgeError::new("invalid_registration", "catalogPath is required.", 400)
            })?;
        let lock_raw = params
            .get("lockPath")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                BridgeError::new("invalid_registration", "lockPath is required.", 400)
            })?;
        let expected_lock_sha = params
            .get("expectedLockSha256")
            .and_then(Value::as_str)
            .filter(|s| is_lower_hex_64(s))
            .ok_or_else(|| {
                BridgeError::new(
                    "invalid_registration",
                    "expectedLockSha256 must be a 64-character lowercase hex SHA-256 digest.",
                    400,
                )
            })?;

        let catalog_path = check_registration_file(catalog_raw, "catalogPath", &resolved_roots)?;
        let lock_path = check_registration_file(lock_raw, "lockPath", &resolved_roots)?;

        let (lock_meta, lock_bytes) = read_bounded_file(
            &lock_path,
            LOCK_MAX_BYTES,
            "invalid_registration",
            400,
            "adapter_budget",
        )?;
        let actual_lock_sha = sha256_bytes(&lock_bytes);
        if actual_lock_sha != expected_lock_sha {
            return Err(BridgeError::new(
                "integrity_mismatch",
                "The catalog.lock.json digest differs from lockSha256.",
                409,
            ));
        }

        let (catalog_meta, catalog_bytes) = read_bounded_file(
            &catalog_path,
            CATALOG_MAX_BYTES,
            "invalid_registration",
            400,
            "adapter_budget",
        )?;
        let actual_catalog_sha = sha256_bytes(&catalog_bytes);

        let lock_doc: Value = serde_json::from_slice(&lock_bytes).map_err(|err| {
            BridgeError::new(
                "invalid_registration",
                format!("Invalid catalog.lock.json JSON: {err}"),
                400,
            )
        })?;
        if !lock_doc.is_object() {
            return Err(BridgeError::new(
                "invalid_registration",
                "catalog.lock.json root must be a JSON object.",
                400,
            ));
        }
        let catalog_doc: Value = serde_json::from_slice(&catalog_bytes).map_err(|err| {
            BridgeError::new(
                "invalid_registration",
                format!("Invalid catalog.ddk.json JSON: {err}"),
                400,
            )
        })?;
        if !catalog_doc.is_object() {
            return Err(BridgeError::new(
                "invalid_registration",
                "catalog.ddk.json root must be a JSON object.",
                400,
            ));
        }

        let lock_dir = lock_path.parent().map(Path::to_path_buf).ok_or_else(|| {
            BridgeError::new(
                "invalid_registration",
                "lockPath must have a parent directory.",
                400,
            )
        })?;
        verify_lock_binds_catalog(&lock_doc, &lock_dir, &catalog_path, &actual_catalog_sha)?;

        let catalog_dir = catalog_path
            .parent()
            .map(Path::to_path_buf)
            .ok_or_else(|| {
                BridgeError::new(
                    "invalid_registration",
                    "catalogPath must have a parent directory.",
                    400,
                )
            })?;

        self.digest_cache.insert(
            (lock_path.clone(), stat_signature(&lock_meta)),
            actual_lock_sha.clone(),
        );
        self.digest_cache.insert(
            (catalog_path.clone(), stat_signature(&catalog_meta)),
            actual_catalog_sha.clone(),
        );

        // Seed companion SQL digests and text cache only for lock-verified recipe entries
        if let Some(files) = catalog_doc.get("files").and_then(Value::as_array) {
            for entry in files {
                if entry.get("role").and_then(Value::as_str) == Some("recipe")
                    && let Some(rel) = entry.get("path").and_then(Value::as_str)
                    && let Some(cat_sha) = entry
                        .get("sha256")
                        .and_then(Value::as_str)
                        .filter(|s| is_lower_hex_64(s))
                    && lock_recipe_sha(&lock_doc, rel).ok() == Some(cat_sha)
                    && let Ok(comp_path) = std::fs::canonicalize(catalog_dir.join(rel))
                    && comp_path.starts_with(&catalog_dir)
                    && is_within_roots(&comp_path, &resolved_roots)
                    && let Ok((comp_meta, comp_bytes)) = read_bounded_file(
                        &comp_path,
                        SQL_COMPANION_MAX_BYTES,
                        "invalid_registration",
                        400,
                        "adapter_budget",
                    )
                {
                    let comp_sha = sha256_bytes(&comp_bytes);
                    if comp_sha == cat_sha {
                        let comp_key = (comp_path, stat_signature(&comp_meta));
                        self.digest_cache.insert(comp_key.clone(), comp_sha);
                        if let Ok(comp_str) = String::from_utf8(comp_bytes) {
                            self.sql_cache.insert(comp_key, Arc::from(comp_str));
                        }
                    }
                }
            }
        }

        // Verify current running DocSpec executable (refusing non-self docspecBinary paths)
        let current_exe = std::env::current_exe()
            .and_then(std::fs::canonicalize)
            .map_err(|err| {
                BridgeError::new(
                    "owner_unavailable",
                    format!("Unable to resolve current docspec executable: {err}"),
                    503,
                )
            })?;

        if let Some(raw_bin) = params
            .get("docspecBinary")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            let candidate = Path::new(raw_bin);
            if !candidate.is_absolute() {
                return Err(BridgeError::new(
                    "invalid_registration",
                    "docspecBinary must be an absolute path.",
                    400,
                ));
            }
            let resolved = std::fs::canonicalize(candidate).map_err(|err| {
                BridgeError::new(
                    "owner_unavailable",
                    format!("DocSpec binary is unavailable: {err}"),
                    503,
                )
            })?;
            let meta = std::fs::metadata(&resolved).map_err(|err| {
                BridgeError::new(
                    "owner_unavailable",
                    format!("DocSpec binary is unavailable: {err}"),
                    503,
                )
            })?;
            if !meta.is_file() {
                return Err(BridgeError::new(
                    "owner_unavailable",
                    format!(
                        "DocSpec binary is not a regular file: {}",
                        resolved.display()
                    ),
                    503,
                ));
            }
            if resolved != current_exe {
                return Err(BridgeError::new(
                    "evidence_refused",
                    "docspecBinary must identify the active docspec owner-worker executable.",
                    409,
                ));
            }
        }

        let actual_bin_sha = sha256_file(&current_exe)?;
        if let Some(expected_bin_val) = params.get("docspecSha256").filter(|v| !v.is_null()) {
            let expected_bin_sha = expected_bin_val.as_str().unwrap_or("");
            if !expected_bin_sha.is_empty() {
                if !is_lower_hex_64(expected_bin_sha) {
                    return Err(BridgeError::new(
                        "invalid_registration",
                        "docspecSha256 must be a 64-character lowercase hex SHA-256 digest.",
                        400,
                    ));
                }
                if actual_bin_sha != expected_bin_sha {
                    return Err(BridgeError::new(
                        "integrity_mismatch",
                        "The selected DocSpec binary SHA-256 differs from docspecSha256.",
                        409,
                    ));
                }
            }
        }

        let merged_limits =
            if let Some(limits_obj) = params.get("docspecLimits").and_then(Value::as_object) {
                merge_docspec_limits(&self.base_limits, limits_obj)?
            } else {
                Budget::new(self.base_limits.clone()).map_err(|err| {
                    BridgeError::new(
                        "invalid_registration",
                        format!("Invalid base limits: {err}"),
                        400,
                    )
                })?;
                self.base_limits.clone()
            };

        let timeout_sec = match params.get("docspecTimeoutSec") {
            None | Some(Value::Null) => DEFAULT_QUERY_TIMEOUT_SEC,
            Some(v) => {
                let secs = v.as_f64().ok_or_else(|| {
                    BridgeError::new(
                        "invalid_registration",
                        "docspecTimeoutSec must be a positive number.",
                        400,
                    )
                })?;
                if !secs.is_finite() || secs <= 0.0 {
                    return Err(BridgeError::new(
                        "invalid_registration",
                        "docspecTimeoutSec must be a positive finite number.",
                        400,
                    ));
                }
                secs
            }
        };

        let retain_receipts_dir = if let Some(raw_retain) = params
            .get("retainReceiptsDir")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            Some(verify_retain_receipts_dir(raw_retain, &resolved_roots)?)
        } else {
            None
        };

        let (lock_data_pins, lock_identity_shards, catalog_versions, multi_member_reps) =
            Self::build_lock_and_catalog_indexes(&catalog_doc, &catalog_dir, &lock_doc, &lock_dir);
        let shared_budget = Budget::new(merged_limits.clone()).map_err(map_job_error)?;

        let engine_info = json!({
            "id": "docspec",
            "version": env!("CARGO_PKG_VERSION"),
            "binarySha256": actual_bin_sha,
        });

        self.permitted_roots = resolved_roots;
        self.catalog_path = Some(catalog_path);
        self.catalog_dir = Some(catalog_dir);
        self.catalog_sha256 = Some(actual_catalog_sha);
        self.catalog_doc = Some(catalog_doc);
        self.lock_path = Some(lock_path);
        self.lock_sha256 = Some(actual_lock_sha.clone());
        self.lock_doc = Some(lock_doc);
        self.lock_data_pins = lock_data_pins;
        self.lock_identity_shards = lock_identity_shards;
        self.catalog_versions = catalog_versions;
        self.multi_member_reps = multi_member_reps;
        self.limits = merged_limits;
        self.shared_budget = Some(shared_budget);
        self.query_timeout = Duration::from_secs_f64(timeout_sec);
        self.retain_receipts_dir = retain_receipts_dir;
        self.engine_info = engine_info.clone();
        self.initialized = true;

        Ok(json!({
            "runtime": "docspec-native-rust",
            "lockSha256": actual_lock_sha,
            "engine": engine_info,
        }))
    }

    fn read_page(&mut self, params: &Map<String, Value>) -> Result<Value, BridgeError> {
        if !self.initialized {
            return Err(BridgeError::new(
                "owner_unavailable",
                "Owner worker is not initialized.",
                503,
            ));
        }

        let shards = params
            .get("shards")
            .and_then(Value::as_array)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                BridgeError::new(
                    "page_budget",
                    "Invalid Parquet shard pagination parameters.",
                    400,
                )
            })?;

        let offset_u64 = params
            .get("offset")
            .and_then(Value::as_u64)
            .ok_or_else(|| {
                BridgeError::new(
                    "page_budget",
                    "Invalid Parquet shard pagination parameters.",
                    400,
                )
            })?;
        let offset = usize::try_from(offset_u64).map_err(|_| {
            BridgeError::new(
                "page_budget",
                "Invalid Parquet shard pagination parameters.",
                400,
            )
        })?;

        let limit_u64 = params.get("limit").and_then(Value::as_u64).ok_or_else(|| {
            BridgeError::new(
                "page_budget",
                "Invalid Parquet shard pagination parameters.",
                400,
            )
        })?;
        if !(1..=100).contains(&limit_u64) {
            return Err(BridgeError::new(
                "page_budget",
                "Invalid Parquet shard pagination parameters.",
                400,
            ));
        }
        let limit = limit_u64 as usize;

        let verify_max = match params.get("verifyDigestMaxBytes") {
            None | Some(Value::Null) => DEFAULT_VERIFY_DIGEST_MAX_BYTES,
            Some(v) => v.as_u64().ok_or_else(|| {
                BridgeError::new(
                    "page_budget",
                    "verifyDigestMaxBytes must be a non-negative integer.",
                    400,
                )
            })?,
        };

        let request_admitted = params
            .get("admittedVersion")
            .and_then(|v| {
                if let Some(b) = v.as_bool() {
                    Some(b)
                } else if v.as_str().is_some() {
                    Some(true)
                } else {
                    None
                }
            })
            .or_else(|| params.get("admitted").and_then(Value::as_bool))
            .or_else(|| params.get("skipRehash").and_then(Value::as_bool))
            .or_else(|| params.get("authoritative").and_then(Value::as_bool))
            .unwrap_or(false);

        let request_version_id = params
            .get("versionId")
            .and_then(Value::as_str)
            .or_else(|| params.get("admittedVersion").and_then(Value::as_str));

        if let Some(vid) = request_version_id
            && !self.catalog_versions.contains_key(vid)
        {
            return Err(BridgeError::new(
                "binding_mismatch",
                format!("Unknown admitted version {vid:?} in catalog."),
                409,
            ));
        }

        let budget = self
            .shared_budget
            .clone()
            .unwrap_or(Budget::new(self.limits.clone()).map_err(map_job_error)?);
        let exact_max_bytes = self.limits.max_batch_bytes.min(exact::MAX_EXACT_PAGE_BYTES);

        let roots = self.permitted_roots.clone();
        let target_start = offset;
        let requested_end = offset.saturating_add(limit);
        let mut verified_shards: Vec<VerifiedShard> = Vec::with_capacity(shards.len());
        let mut first_schema: Option<SchemaRef> = None;
        let mut expected_cursor = 0usize;
        let mut total_rgs = 0usize;
        let mut kept_open_files = 0usize;

        for shard_val in shards {
            let shard = shard_val.as_object().ok_or_else(|| {
                BridgeError::new(
                    "page_budget",
                    "Each shard specification must be an object.",
                    400,
                )
            })?;
            let raw_path = shard
                .get("path")
                .and_then(Value::as_str)
                .ok_or_else(|| BridgeError::new("page_budget", "Shard path is required.", 400))?;
            let role = shard.get("role").and_then(Value::as_str).unwrap_or("");
            let is_external_observed = role == "external-observed";

            let expected_sha = shard
                .get("footerSha256")
                .or_else(|| shard.get("sha256"))
                .and_then(Value::as_str)
                .filter(|s| is_lower_hex_64(s))
                .ok_or_else(|| {
                    BridgeError::new(
                        "integrity_mismatch",
                        "Parquet shard requires a 64-character lowercase hex sha256 digest.",
                        409,
                    )
                })?;

            let shard_admitted = shard
                .get("admittedVersion")
                .and_then(|v| {
                    if let Some(b) = v.as_bool() {
                        Some(b)
                    } else if v.as_str().is_some() {
                        Some(true)
                    } else {
                        None
                    }
                })
                .or_else(|| shard.get("admitted").and_then(Value::as_bool))
                .or_else(|| shard.get("skipRehash").and_then(Value::as_bool))
                .or_else(|| shard.get("authoritative").and_then(Value::as_bool))
                .unwrap_or(request_admitted);
            let shard_version_id = shard
                .get("versionId")
                .and_then(Value::as_str)
                .or_else(|| shard.get("admittedVersion").and_then(Value::as_str))
                .or(request_version_id);

            let is_remote = raw_path.starts_with("http://")
                || raw_path.starts_with("https://")
                || raw_path.starts_with("s3://");

            if is_remote && raw_path.starts_with("s3://") {
                return Err(BridgeError::new(
                    "unsupported_scheme",
                    "s3:// URIs are not supported for external inspection",
                    400,
                ));
            }

            let (resolved, meta) = if is_external_observed && is_remote {
                let expected_etag = shard.get("etag").and_then(Value::as_str);
                let bytes = self
                    .runtime
                    .block_on(async {
                        crate::storage::external_overlay::fetch_remote_parquet_bytes(
                            raw_path,
                            expected_etag,
                        )
                        .await
                    })
                    .map_err(|e| {
                        if e.code() == "upstream_mutated" {
                            BridgeError::new(
                                "upstream_mutated",
                                format!("Upstream shard {raw_path:?} was mutated (HTTP 412)"),
                                412,
                            )
                        } else {
                            BridgeError::new(e.code(), format!("{e}"), 502)
                        }
                    })?;

                let temp_dir = self.ensure_worker_temp_dir()?;
                let staged_path = temp_dir.join(format!("remote_{expected_sha}.parquet"));
                std::fs::write(&staged_path, &bytes).map_err(|e| {
                    BridgeError::new(
                        "owner_unavailable",
                        format!("Failed to write staged remote shard: {e}"),
                        500,
                    )
                })?;
                let meta = std::fs::metadata(&staged_path).map_err(|e| {
                    BridgeError::new(
                        "owner_unavailable",
                        format!("Failed to read staged metadata: {e}"),
                        500,
                    )
                })?;
                (staged_path, meta)
            } else {
                check_permitted_file(raw_path, &roots)?
            };

            if let Some(byte_size_val) = shard.get("byteSize").filter(|v| !v.is_null()) {
                let expected_size = byte_size_val.as_u64().ok_or_else(|| {
                    BridgeError::new(
                        "integrity_mismatch",
                        "Parquet shard byteSize disagrees with file size.",
                        409,
                    )
                })?;
                if meta.len() != expected_size {
                    return Err(BridgeError::new(
                        "integrity_mismatch",
                        "Parquet shard byteSize disagrees with file size.",
                        409,
                    ));
                }
            }

            self.verify_shard_pin_and_version(
                &resolved,
                expected_sha,
                meta.len(),
                shard_admitted && !is_external_observed,
                if is_external_observed {
                    None
                } else {
                    shard_version_id
                },
            )?;

            let sig = if is_external_observed {
                let (_, footer_sha, _) =
                    crate::storage::external_overlay::read_local_parquet_footer(&resolved)
                        .map_err(|e| {
                            BridgeError::new(
                                "integrity_mismatch",
                                format!("Failed to read Parquet footer: {e}"),
                                409,
                            )
                        })?;
                if footer_sha != expected_sha {
                    return Err(BridgeError::new(
                        "integrity_mismatch",
                        "Parquet footer bytes differ from catalog footer SHA-256.",
                        409,
                    ));
                }
                stat_signature(&meta)
            } else if shard_admitted {
                let sig = stat_signature(&meta);
                let cache_key = (resolved.clone(), sig);
                if let Some(cached) = self.digest_cache.get(&cache_key)
                    && cached != expected_sha
                {
                    return Err(BridgeError::new(
                        "integrity_mismatch",
                        "Parquet file bytes differ from catalog SHA-256.",
                        409,
                    ));
                }
                sig
            } else {
                self.verify_cached_digest(
                    &resolved,
                    &meta,
                    expected_sha,
                    verify_max,
                    "Parquet file bytes differ from catalog SHA-256.",
                )?
            };

            let cache_key = (resolved.clone(), sig);
            let (cached_meta, mut opened_file) =
                if let Some(existing) = self.parquet_meta_cache.get(&cache_key) {
                    (Arc::clone(&existing), None)
                } else {
                    let (loaded, file) = load_and_admit_parquet_meta(&resolved, sig, &budget)?;
                    self.parquet_meta_cache
                        .insert(cache_key, Arc::clone(&loaded));
                    (loaded, Some(file))
                };

            let num_rows = cached_meta.num_rows;
            let shard_schema = cached_meta.schema.clone();
            total_rgs = total_rgs.saturating_add(cached_meta.total_row_groups);

            if let Some(ref base_schema) = first_schema {
                if !schemas_match_across_shards(base_schema, &shard_schema) {
                    return Err(BridgeError::new(
                        "owner_schema_mismatch",
                        "Parquet shard schema disagrees with initial shard schema.",
                        422,
                    ));
                }
            } else {
                first_schema = Some(shard_schema);
            }

            if let Some(row_count_val) = shard.get("rowCount").filter(|v| !v.is_null()) {
                let expected_rows = row_count_val
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| {
                        BridgeError::new(
                            "binding_mismatch",
                            "Parquet shard rowCount disagrees with footer metadata.",
                            409,
                        )
                    })?;
                if num_rows != expected_rows {
                    return Err(BridgeError::new(
                        "binding_mismatch",
                        "Parquet shard rowCount disagrees with footer metadata.",
                        409,
                    ));
                }
            }

            if let Some(range_val) = shard.get("rowRange").filter(|v| !v.is_null()) {
                let range_arr = range_val
                    .as_array()
                    .filter(|a| a.len() == 2)
                    .ok_or_else(|| {
                        BridgeError::new(
                            "binding_mismatch",
                            "Parquet shard rowRange is not contiguous with metadata.",
                            409,
                        )
                    })?;
                let r_start = range_arr[0]
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| {
                        BridgeError::new(
                            "binding_mismatch",
                            "Parquet shard rowRange is not contiguous with metadata.",
                            409,
                        )
                    })?;
                let r_end = range_arr[1]
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| {
                        BridgeError::new(
                            "binding_mismatch",
                            "Parquet shard rowRange is not contiguous with metadata.",
                            409,
                        )
                    })?;
                if r_start != expected_cursor || r_end < r_start || (r_end - r_start) != num_rows {
                    return Err(BridgeError::new(
                        "binding_mismatch",
                        "Parquet shard rowRange is not contiguous with metadata.",
                        409,
                    ));
                }
            }

            let shard_start = expected_cursor;
            expected_cursor = expected_cursor.saturating_add(num_rows);
            let overlaps_window =
                !(expected_cursor <= target_start || shard_start >= requested_end);
            if !overlaps_window || kept_open_files >= MAX_KEPT_OPEN_SHARDS {
                opened_file = None;
            } else if opened_file.is_some() {
                kept_open_files += 1;
            }
            verified_shards.push(VerifiedShard {
                path: resolved,
                sig,
                start: shard_start,
                end: expected_cursor,
                cached_meta,
                opened_file,
            });
        }

        let total = expected_cursor;
        let schema_ref = first_schema.ok_or_else(|| {
            BridgeError::new(
                "page_budget",
                "At least one Parquet shard is required.",
                400,
            )
        })?;
        let schema_summary: Vec<Value> = schema_ref
            .fields()
            .iter()
            .map(|field| {
                json!({
                    "name": field.name(),
                    "type": field.data_type().to_string(),
                    "nullable": field.is_nullable(),
                })
            })
            .collect();

        if offset >= total {
            let empty_telemetry = json!({
                "rowGroupsRead": 0,
                "totalRowGroups": total_rgs,
                "rowsDecoded": 0,
                "pagesScanned": 0,
                "bytesScanned": 0,
            });
            let receipt_payload = json!({
                "kind": "docspec-owner-read-receipt",
                "offset": offset,
                "limit": limit,
                "total": total,
                "returned": 0,
                "hasMore": false,
                "telemetry": empty_telemetry,
                "engine": self.engine_info,
            });
            let retained_record = self.retain_json_receipt("read-receipt", &receipt_payload)?;
            let mut response = Map::new();
            response.insert("rows".to_owned(), Value::Array(Vec::new()));
            response.insert("rowPositions".to_owned(), Value::Array(Vec::new()));
            response.insert("total".to_owned(), Value::from(total));
            response.insert("hasMore".to_owned(), Value::Bool(false));
            response.insert(
                "rowOrder".to_owned(),
                Value::String("source-row".to_owned()),
            );
            response.insert("schema".to_owned(), Value::Array(schema_summary));
            response.insert("telemetry".to_owned(), empty_telemetry);
            if let Some(record_obj) = retained_record {
                response.insert("record".to_owned(), record_obj);
            }
            return Ok(Value::Object(response));
        }

        let target_end = requested_end.min(total);
        let max_reader_rows = self.limits.batch_rows.clamp(1, 2048);
        let batch_size = (limit * 2).clamp(1, max_reader_rows);
        let mut rows: Vec<Value> = Vec::with_capacity(target_end - target_start);
        let mut row_positions: Vec<usize> = Vec::with_capacity(target_end - target_start);
        let mut exact_budget = ExactBudget::admitted(budget.clone(), exact_max_bytes);
        let mut telemetry = ReadTelemetry::default();

        for shard in verified_shards {
            if shard.end <= target_start || shard.start >= target_end {
                continue;
            }

            read_single_parquet_slice(
                &shard.path,
                shard.sig,
                &shard.cached_meta,
                shard.opened_file,
                SliceTarget {
                    shard_start: shard.start,
                    target_start,
                    target_end,
                    batch_size,
                },
                &mut SliceSink {
                    budget: &budget,
                    limits: &self.limits,
                    exact_budget: &mut exact_budget,
                    telemetry: &mut telemetry,
                    rows: &mut rows,
                    row_positions: &mut row_positions,
                },
            )?;
        }

        let has_more = offset + rows.len() < total;
        let telemetry_val = json!({
            "rowGroupsRead": telemetry.row_groups_read,
            "totalRowGroups": telemetry.total_row_groups,
            "rowsDecoded": telemetry.rows_decoded,
            "pagesScanned": telemetry.pages_scanned,
            "bytesScanned": telemetry.bytes_scanned,
        });
        let receipt_payload = json!({
            "kind": "docspec-owner-read-receipt",
            "offset": offset,
            "limit": limit,
            "total": total,
            "returned": rows.len(),
            "hasMore": has_more,
            "telemetry": telemetry_val,
            "engine": self.engine_info,
        });
        let retained_record = self.retain_json_receipt("read-receipt", &receipt_payload)?;

        let mut response = Map::new();
        response.insert("rows".to_owned(), Value::Array(rows));
        response.insert(
            "rowPositions".to_owned(),
            Value::Array(row_positions.into_iter().map(Value::from).collect()),
        );
        response.insert("total".to_owned(), Value::from(total));
        response.insert("hasMore".to_owned(), Value::Bool(has_more));
        response.insert(
            "rowOrder".to_owned(),
            Value::String("source-row".to_owned()),
        );
        response.insert("schema".to_owned(), Value::Array(schema_summary));
        response.insert("telemetry".to_owned(), telemetry_val);
        if let Some(record_obj) = retained_record {
            response.insert("record".to_owned(), record_obj);
        }
        Ok(Value::Object(response))
    }
}

fn parse_admitted_flag(obj: &Map<String, Value>, default: bool) -> bool {
    obj.get("admittedVersion")
        .and_then(|v| {
            if let Some(b) = v.as_bool() {
                Some(b)
            } else if v.as_str().is_some() {
                Some(true)
            } else {
                None
            }
        })
        .or_else(|| obj.get("admitted").and_then(Value::as_bool))
        .or_else(|| obj.get("skipRehash").and_then(Value::as_bool))
        .or_else(|| obj.get("authoritative").and_then(Value::as_bool))
        .unwrap_or(default)
}

async fn register_parquet_shards(
    job: &crate::job::Job,
    scratch_dir: &Path,
    idx: usize,
    table_name: &str,
    shard_paths: &[PathBuf],
    disclosed_cols: Option<&[String]>,
) -> Result<(), BridgeError> {
    let raw_name_owned;
    let register_name = if disclosed_cols.is_some() {
        raw_name_owned = format!("__raw_{idx}_{table_name}");
        raw_name_owned.as_str()
    } else {
        table_name
    };

    if shard_paths.len() == 1 {
        job.register_parquet(register_name, &shard_paths[0])
            .await
            .map_err(map_job_error)?;
    } else {
        let dir = scratch_dir.join(format!("_input_{idx}"));
        std::fs::create_dir_all(&dir).map_err(|err| {
            BridgeError::new(
                "owner_unavailable",
                format!("Unable to prepare multi-shard directory: {err}"),
                503,
            )
        })?;
        for (s_idx, src) in shard_paths.iter().enumerate() {
            let link_path = dir.join(format!("{s_idx:06}.parquet"));
            if std::fs::hard_link(src, &link_path).is_err() {
                #[cfg(unix)]
                {
                    std::os::unix::fs::symlink(src, &link_path).map_err(|err| {
                        BridgeError::new(
                            "owner_unavailable",
                            format!("Unable to link shard file for multi-shard query: {err}"),
                            503,
                        )
                    })?;
                }
                #[cfg(not(unix))]
                {
                    return Err(BridgeError::new(
                        "owner_unavailable",
                        "Unable to hard-link multi-shard Parquet input.",
                        503,
                    ));
                }
            }
        }
        job.register_parquet(register_name, &dir)
            .await
            .map_err(map_job_error)?;
    }

    if let Some(cols) = disclosed_cols {
        if cols.is_empty() {
            return Err(BridgeError::new(
                "native_scope_refused",
                format!("Disclosed column set for table {table_name:?} cannot be empty."),
                409,
            ));
        }
        let proj = cols
            .iter()
            .map(|c| ad_hoc_sql::quote_sql_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let view_sql = format!(
            "SELECT {proj} FROM {}",
            ad_hoc_sql::quote_sql_ident(register_name)
        );
        job.register_view(table_name, &view_sql)
            .await
            .map_err(map_job_error)?;
    }
    Ok(())
}

impl OwnerWorker {
    fn resolve_and_verify_query_input(
        &mut self,
        input_name: &str,
        spec: &Map<String, Value>,
        ver_doc: &Map<String, Value>,
        loaded: &LoadedCatalogRef<'_>,
        request_admitted: bool,
        verify_max: u64,
    ) -> Result<(Vec<PathBuf>, Value), BridgeError> {
        let roots = self.permitted_roots.clone();
        let ver_id = ver_doc.get("id").and_then(Value::as_str).unwrap_or("");
        let resolved_ver_id = ver_doc.get("id").and_then(Value::as_str);
        let spec_ver_id = spec.get("versionId").and_then(Value::as_str);
        if resolved_ver_id != spec_ver_id {
            return Err(BridgeError::new(
                "binding_mismatch",
                format!("Input {input_name:?} resolved a different version."),
                409,
            ));
        }
        let input_admitted = parse_admitted_flag(spec, request_admitted);

        if let Some(shards_val) = spec.get("shards").or_else(|| spec.get("files")) {
            let shard_arr = shards_val
                .as_array()
                .filter(|a| !a.is_empty())
                .ok_or_else(|| {
                    BridgeError::new(
                        "recipe_inputs",
                        format!("Input {input_name:?} shards must be a non-empty array."),
                        409,
                    )
                })?;

            let mut shard_paths = Vec::with_capacity(shard_arr.len());
            let mut shard_receipts = Vec::with_capacity(shard_arr.len());
            let mut seen_paths = BTreeSet::new();
            let mut has_external_observed = false;

            for shard_val in shard_arr {
                let shard_obj = shard_val.as_object().ok_or_else(|| {
                    BridgeError::new(
                        "recipe_inputs",
                        format!("Input {input_name:?} shard entry must be an object."),
                        409,
                    )
                })?;
                let raw_path = shard_obj
                    .get("path")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        BridgeError::new(
                            "evidence_refused",
                            format!("Input {input_name:?} shard is missing path."),
                            409,
                        )
                    })?;
                let role = shard_obj.get("role").and_then(Value::as_str).unwrap_or("");
                let is_external_observed = role == "external-observed";
                if is_external_observed {
                    has_external_observed = true;
                }

                let expected_sha = shard_obj
                    .get("footerSha256")
                    .or_else(|| shard_obj.get("sha256"))
                    .and_then(Value::as_str)
                    .filter(|s| is_lower_hex_64(s))
                    .ok_or_else(|| {
                        BridgeError::new(
                            "integrity_mismatch",
                            format!(
                                "Input {input_name:?} shard requires a 64-character lowercase hex sha256 digest."
                            ),
                            409,
                        )
                    })?;
                let shard_admitted = parse_admitted_flag(shard_obj, input_admitted);

                let is_remote = raw_path.starts_with("http://")
                    || raw_path.starts_with("https://")
                    || raw_path.starts_with("s3://");

                if is_remote && raw_path.starts_with("s3://") {
                    return Err(BridgeError::new(
                        "unsupported_scheme",
                        "s3:// URIs are not supported for external inspection",
                        400,
                    ));
                }

                let (file_path, meta) = if is_external_observed && is_remote {
                    let expected_etag = shard_obj.get("etag").and_then(Value::as_str);
                    let bytes = self
                        .runtime
                        .block_on(async {
                            crate::storage::external_overlay::fetch_remote_parquet_bytes(
                                raw_path,
                                expected_etag,
                            )
                            .await
                        })
                        .map_err(|e| {
                            if e.code() == "upstream_mutated" {
                                BridgeError::new(
                                    "upstream_mutated",
                                    format!("Upstream shard {raw_path:?} was mutated (HTTP 412)"),
                                    412,
                                )
                            } else {
                                BridgeError::new(e.code(), format!("{e}"), 502)
                            }
                        })?;

                    let temp_dir = self.ensure_worker_temp_dir()?;
                    let staged_path = temp_dir.join(format!("remote_{expected_sha}.parquet"));
                    std::fs::write(&staged_path, &bytes).map_err(|e| {
                        BridgeError::new(
                            "owner_unavailable",
                            format!("Failed to write staged remote shard: {e}"),
                            500,
                        )
                    })?;
                    let meta = std::fs::metadata(&staged_path).map_err(|e| {
                        BridgeError::new(
                            "owner_unavailable",
                            format!("Failed to read staged metadata: {e}"),
                            500,
                        )
                    })?;
                    (staged_path, meta)
                } else {
                    check_permitted_file(raw_path, &roots)?
                };

                if let Some(byte_size_val) = shard_obj.get("byteSize").filter(|v| !v.is_null()) {
                    let expected_size = byte_size_val.as_u64().ok_or_else(|| {
                        BridgeError::new(
                            "integrity_mismatch",
                            "Parquet shard byteSize disagrees with file size.",
                            409,
                        )
                    })?;
                    if meta.len() != expected_size {
                        return Err(BridgeError::new(
                            "integrity_mismatch",
                            "Parquet shard byteSize disagrees with file size.",
                            409,
                        ));
                    }
                }

                if !seen_paths.insert(file_path.clone()) {
                    return Err(BridgeError::new(
                        "binding_mismatch",
                        format!("Input {input_name:?} contains duplicate shard path."),
                        409,
                    ));
                }

                self.verify_shard_pin_and_version(
                    &file_path,
                    expected_sha,
                    meta.len(),
                    shard_admitted && !is_external_observed,
                    if is_external_observed {
                        None
                    } else {
                        Some(ver_id)
                    },
                )?;

                if is_external_observed {
                    let (_, footer_sha, _) =
                        crate::storage::external_overlay::read_local_parquet_footer(&file_path)
                            .map_err(|e| {
                                BridgeError::new(
                                    "integrity_mismatch",
                                    format!("Failed to read Parquet footer: {e}"),
                                    409,
                                )
                            })?;
                    if footer_sha != expected_sha {
                        return Err(BridgeError::new(
                            "integrity_mismatch",
                            "Parquet footer bytes differ from catalog footer SHA-256.",
                            409,
                        ));
                    }
                } else if shard_admitted {
                    let sig = stat_signature(&meta);
                    let cache_key = (file_path.clone(), sig);
                    if let Some(cached) = self.digest_cache.get(&cache_key)
                        && cached != expected_sha
                    {
                        return Err(BridgeError::new(
                            "integrity_mismatch",
                            "Parquet file bytes differ from catalog SHA-256.",
                            409,
                        ));
                    }
                } else {
                    self.verify_cached_digest(
                        &file_path,
                        &meta,
                        expected_sha,
                        verify_max,
                        "Parquet file bytes differ from catalog SHA-256.",
                    )?;
                }

                shard_receipts.push(json!({
                    "path": file_path.to_string_lossy().into_owned(),
                    "sha256": expected_sha,
                }));
                shard_paths.push(file_path);
            }

            if !has_external_observed {
                // Ensure supplied multi-shard set matches the complete pinned shard set for the version/rep
                let ver_meta = self.catalog_versions.get(ver_id).ok_or_else(|| {
                    BridgeError::new(
                        "binding_mismatch",
                        format!("Unknown version {ver_id:?} in catalog."),
                        409,
                    )
                })?;
                let mut candidate_sets: Vec<BTreeSet<PathBuf>> = Vec::new();
                if let Some((ref p_path, _)) = ver_meta.local_file_pin {
                    candidate_sets.push(BTreeSet::from([p_path.clone()]));
                }
                if let Some(shards) = self.lock_identity_shards.get(ver_id)
                    && !shards.is_empty()
                {
                    candidate_sets.push(shards.keys().cloned().collect());
                }
                for rep_id in &ver_meta.rep_ids {
                    if let Some(shards) = self.lock_identity_shards.get(rep_id)
                        && !shards.is_empty()
                    {
                        candidate_sets.push(shards.keys().cloned().collect());
                    }
                }
                if !ver_meta.rep_member_paths.is_empty() {
                    candidate_sets.push(ver_meta.rep_member_paths.clone());
                }
                if !candidate_sets.iter().any(|s| s == &seen_paths) {
                    return Err(BridgeError::new(
                        "binding_mismatch",
                        format!(
                            "Input {input_name:?} shards do not match the complete pinned shard set for version {ver_id:?}."
                        ),
                        409,
                    ));
                }
            }

            let mut entry = Map::new();
            entry.insert("name".to_owned(), Value::String(input_name.to_owned()));
            if let Some(vid) = spec_ver_id {
                entry.insert("versionId".to_owned(), Value::String(vid.to_owned()));
            }
            entry.insert("shards".to_owned(), Value::Array(shard_receipts));
            return Ok((shard_paths, Value::Object(entry)));
        }

        let raw_path = spec.get("path").and_then(Value::as_str).ok_or_else(|| {
            BridgeError::new(
                "evidence_refused",
                format!("Input {input_name:?} is missing path."),
                409,
            )
        })?;
        let expected_sha = spec
            .get("sha256")
            .and_then(Value::as_str)
            .filter(|s| is_lower_hex_64(s))
            .ok_or_else(|| {
                BridgeError::new(
                    "integrity_mismatch",
                    format!(
                        "Input {input_name:?} requires a 64-character lowercase hex sha256 digest."
                    ),
                    409,
                )
            })?;

        let (file_path, meta) = check_permitted_file(raw_path, &roots)?;
        verify_version_file_binding(
            ver_doc,
            loaded.catalog_doc,
            loaded.lock_doc,
            loaded.catalog_dir,
            loaded.lock_dir,
            &file_path,
            expected_sha,
        )?;
        self.verify_shard_pin_and_version(
            &file_path,
            expected_sha,
            meta.len(),
            input_admitted,
            Some(ver_id),
        )?;
        if input_admitted {
            let sig = stat_signature(&meta);
            let cache_key = (file_path.clone(), sig);
            if let Some(cached) = self.digest_cache.get(&cache_key)
                && cached != expected_sha
            {
                return Err(BridgeError::new(
                    "integrity_mismatch",
                    "Parquet file bytes differ from catalog SHA-256.",
                    409,
                ));
            }
        } else {
            self.verify_cached_digest(
                &file_path,
                &meta,
                expected_sha,
                verify_max,
                "Parquet file bytes differ from catalog SHA-256.",
            )?;
        }

        let mut entry = Map::new();
        entry.insert("name".to_owned(), Value::String(input_name.to_owned()));
        if let Some(vid) = spec_ver_id {
            entry.insert("versionId".to_owned(), Value::String(vid.to_owned()));
        }
        entry.insert(
            "path".to_owned(),
            Value::String(file_path.to_string_lossy().into_owned()),
        );
        entry.insert("sha256".to_owned(), Value::String(expected_sha.to_owned()));
        Ok((vec![file_path], Value::Object(entry)))
    }

    fn revalidate_catalog_and_lock(
        &mut self,
    ) -> Result<(PathBuf, Value, PathBuf, Value), BridgeError> {
        if let (Some(lock_path), Some(lock_sha)) =
            (self.lock_path.clone(), self.lock_sha256.clone())
        {
            let lock_meta = std::fs::metadata(&lock_path).map_err(|_| {
                BridgeError::new(
                    "integrity_mismatch",
                    "The catalog.lock.json file is missing.",
                    409,
                )
            })?;
            self.verify_cached_digest(
                &lock_path,
                &lock_meta,
                &lock_sha,
                LOCK_MAX_BYTES,
                "The catalog.lock.json digest differs from lockSha256.",
            )?;
        }
        if let (Some(cat_path), Some(cat_sha)) =
            (self.catalog_path.clone(), self.catalog_sha256.clone())
        {
            let cat_meta = std::fs::metadata(&cat_path).map_err(|_| {
                BridgeError::new(
                    "integrity_mismatch",
                    "The catalog.ddk.json file is missing.",
                    409,
                )
            })?;
            self.verify_cached_digest(
                &cat_path,
                &cat_meta,
                &cat_sha,
                CATALOG_MAX_BYTES,
                "The catalog.ddk.json digest differs from startup digest.",
            )?;
        }

        let catalog_dir = self.catalog_dir.clone().ok_or_else(|| {
            BridgeError::new("owner_unavailable", "Catalog directory unavailable.", 503)
        })?;
        let catalog_doc = self.catalog_doc.clone().ok_or_else(|| {
            BridgeError::new("owner_unavailable", "Catalog document unavailable.", 503)
        })?;
        let lock_doc = self.lock_doc.clone().ok_or_else(|| {
            BridgeError::new("owner_unavailable", "Lock document unavailable.", 503)
        })?;
        let lock_dir = self
            .lock_path
            .as_deref()
            .and_then(Path::parent)
            .ok_or_else(|| {
                BridgeError::new("owner_unavailable", "Lock directory unavailable.", 503)
            })?
            .to_path_buf();
        Ok((catalog_dir, catalog_doc, lock_dir, lock_doc))
    }

    fn execute_query_in_job(
        &mut self,
        verified_inputs: Vec<(String, Vec<PathBuf>, Option<Vec<String>>)>,
        bound_sql: String,
        bound_values: Vec<(String, datafusion::common::ScalarValue)>,
        limit: usize,
        wrap_limit: bool,
        run_explain: bool,
    ) -> Result<(Vec<Value>, Option<Vec<String>>), BridgeError> {
        let fetch_limit = wrap_limit.then(|| limit.saturating_add(1));
        let worker_temp_root = self.ensure_worker_temp_dir()?;
        self.next_query_seq = self.next_query_seq.saturating_add(1);
        let scratch_dir = worker_temp_root.join(format!("query-scratch-{}", self.next_query_seq));
        std::fs::create_dir_all(&scratch_dir).map_err(|err| {
            BridgeError::new(
                "owner_unavailable",
                format!("Unable to create query scratch directory: {err}"),
                503,
            )
        })?;

        let limits = self.limits.clone();
        let timeout_dur = self.query_timeout;
        let runtime = self.runtime.clone();

        runtime.block_on(async move {
            tokio::time::timeout(timeout_dur, async move {
                let _scratch_guard = ScratchDirGuard {
                    path: scratch_dir.clone(),
                };
                let job = crate::job::Job::new(limits.clone(), scratch_dir.clone())
                    .map_err(map_job_error)?;
                let exact_max_bytes = limits.max_batch_bytes.min(exact::MAX_EXACT_PAGE_BYTES);

                for (idx, (input_name, shard_paths, disclosed_cols)) in
                    verified_inputs.into_iter().enumerate()
                {
                    register_parquet_shards(
                        &job,
                        &scratch_dir,
                        idx,
                        &input_name,
                        &shard_paths,
                        disclosed_cols.as_deref(),
                    )
                    .await?;
                }

                let plan_lines = if run_explain {
                    let explain_sql = format!("EXPLAIN {bound_sql}");
                    let frame = job.sql(&explain_sql).await.map_err(map_job_error)?;
                    let batches = frame
                        .collect()
                        .await
                        .map_err(|df_err| map_job_error(crate::Error::from(df_err)))?;
                    let mut lines = Vec::new();
                    for batch in batches {
                        for r in 0..batch.num_rows() {
                            let val = exact::encode_batch_row(
                                &batch,
                                r,
                                &mut ExactBudget::admitted(job.budget().clone(), exact_max_bytes),
                            )?;
                            if let Some(plan_str) = val.get("plan").and_then(Value::as_str) {
                                lines.push(plan_str.to_owned());
                            } else {
                                lines.push(val.to_string());
                            }
                        }
                    }
                    Some(lines)
                } else {
                    None
                };

                let mut stream = job
                    .execute_bound_sql_stream(&bound_sql, bound_values, fetch_limit)
                    .await
                    .map_err(map_job_error)?;

                let mut exact_budget = ExactBudget::admitted(job.budget().clone(), exact_max_bytes);
                let mut out_rows = Vec::with_capacity(limit.min(1024).saturating_add(1));
                'batches: while let Some(batch) = stream
                    .try_next()
                    .await
                    .map_err(|df_err| map_job_error(crate::Error::from(df_err)))?
                {
                    for r_idx in 0..batch.num_rows() {
                        let row_val = exact::encode_batch_row(&batch, r_idx, &mut exact_budget)?;
                        out_rows.push(row_val);
                        if out_rows.len() > limit {
                            break 'batches;
                        }
                    }
                }
                Ok::<(Vec<Value>, Option<Vec<String>>), BridgeError>((out_rows, plan_lines))
            })
            .await
            .map_err(|_| {
                BridgeError::new(
                    "native_read_unknown",
                    "DocSpec query execution timed out.",
                    408,
                )
            })?
        })
    }

    fn run_query(&mut self, params: &Map<String, Value>) -> Result<Value, BridgeError> {
        if !self.initialized {
            return Err(BridgeError::new(
                "owner_unavailable",
                "Owner worker is not initialized.",
                503,
            ));
        }

        let recipe_id = params
            .get("recipeId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| BridgeError::new("invalid_request", "recipeId is required.", 400))?;
        let expected_sql_sha = params
            .get("expectedSqlSha256")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                BridgeError::new("invalid_request", "expectedSqlSha256 is required.", 400)
            })?;
        if !is_lower_hex_64(expected_sql_sha) {
            return Err(BridgeError::new(
                "integrity_mismatch",
                "expectedSqlSha256 must be a 64-character lowercase hex digest.",
                409,
            ));
        }
        let limit_u64 = params.get("limit").and_then(Value::as_u64).ok_or_else(|| {
            BridgeError::new("page_budget", "limit must be a positive integer.", 400)
        })?;
        if limit_u64 == 0 {
            return Err(BridgeError::new(
                "page_budget",
                "limit must be at least 1.",
                400,
            ));
        }
        let limit = usize::try_from(limit_u64)
            .map_err(|_| BridgeError::new("page_budget", "limit overflows usize.", 400))?;
        let wrap_limit = match params.get("wrapLimit") {
            None | Some(Value::Null) => true,
            Some(v) => v.as_bool().ok_or_else(|| {
                BridgeError::new("invalid_request", "wrapLimit must be a boolean.", 400)
            })?,
        };
        let release_id = params
            .get("releaseId")
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_str().ok_or_else(|| {
                    BridgeError::new("invalid_request", "releaseId must be a string.", 400)
                })
            })
            .transpose()?;
        let versions_arg = params
            .get("versions")
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_object().ok_or_else(|| {
                    BridgeError::new("invalid_request", "versions must be an object.", 400)
                })
            })
            .transpose()?;
        let input_specs = params
            .get("inputs")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                BridgeError::new("invalid_request", "inputs object is required.", 400)
            })?;
        let empty_map = Map::new();
        let raw_parameters = match params.get("parameters") {
            None | Some(Value::Null) => &empty_map,
            Some(v) => v.as_object().ok_or_else(|| {
                BridgeError::new("invalid_parameters", "parameters must be an object.", 400)
            })?,
        };
        let raw_numeric = match params.get("rawNumericParameters") {
            None | Some(Value::Null) => &empty_map,
            Some(v) => v.as_object().ok_or_else(|| {
                BridgeError::new(
                    "invalid_parameters",
                    "rawNumericParameters must be an object.",
                    400,
                )
            })?,
        };
        let verify_max = match params.get("verifyDigestMaxBytes") {
            None | Some(Value::Null) => DEFAULT_VERIFY_DIGEST_MAX_BYTES,
            Some(v) => v.as_u64().ok_or_else(|| {
                BridgeError::new(
                    "page_budget",
                    "verifyDigestMaxBytes must be a non-negative integer.",
                    400,
                )
            })?,
        };

        let request_admitted = parse_admitted_flag(params, false);

        // Re-verify stat-cached SHA-256 of lockPath and catalogPath
        let (catalog_dir, catalog_doc, lock_dir, lock_doc) = self.revalidate_catalog_and_lock()?;

        let recipe_doc = catalog_doc
            .get("recipes")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .filter_map(Value::as_object)
                    .find(|r| r.get("id").and_then(Value::as_str) == Some(recipe_id))
            })
            .ok_or_else(|| {
                BridgeError::new(
                    "unknown_recipe",
                    format!("Recipe {recipe_id:?} is absent from catalog."),
                    404,
                )
            })?;

        let sql_rel = recipe_doc
            .get("sql")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                BridgeError::new(
                    "integrity_mismatch",
                    "Recipe SQL companion path is missing.",
                    409,
                )
            })?;

        // Check unique companion entry in BOTH catalog.files AND catalog.lock.json
        let matching_files: Vec<&Map<String, Value>> = catalog_doc
            .get("files")
            .and_then(Value::as_array)
            .map(|files| {
                files
                    .iter()
                    .filter_map(Value::as_object)
                    .filter(|f| {
                        f.get("role").and_then(Value::as_str) == Some("recipe")
                            && f.get("path").and_then(Value::as_str) == Some(sql_rel)
                    })
                    .collect()
            })
            .unwrap_or_default();
        if matching_files.len() != 1 {
            return Err(BridgeError::new(
                "native_scope_refused",
                "CATALOG-RECIPE-INTEGRITY: The SQL has no unique companion inventory entry.",
                409,
            ));
        }
        let catalog_sql_sha = matching_files[0]
            .get("sha256")
            .and_then(Value::as_str)
            .unwrap_or("");
        let locked_sql_sha = lock_recipe_sha(&lock_doc, sql_rel)?;
        if catalog_sql_sha != expected_sql_sha || locked_sql_sha != expected_sql_sha {
            return Err(BridgeError::new(
                "integrity_mismatch",
                "Recipe SQL companion digest mismatch.",
                409,
            ));
        }

        let roots = self.permitted_roots.clone();
        let sql_file = std::fs::canonicalize(catalog_dir.join(sql_rel)).map_err(|_| {
            BridgeError::new(
                "integrity_mismatch",
                "Recipe SQL companion file is missing.",
                409,
            )
        })?;
        if !sql_file.starts_with(&catalog_dir) || !is_within_roots(&sql_file, &roots) {
            return Err(BridgeError::new(
                "evidence_refused",
                "Recipe SQL companion escapes catalog directory or permittedRoots.",
                409,
            ));
        }
        let raw_sql = self.load_verified_sql(&sql_file, expected_sql_sha)?;

        let started = Instant::now();

        // Validate parameters against recipe JSON Schema
        let (norm_params, norm_lexemes) =
            sql_params::normalize_incoming_parameters(raw_parameters, raw_numeric)?;
        sql_params::validate_parameters_schema(
            &norm_params,
            &norm_lexemes,
            recipe_doc.get("parameters"),
        )?;

        // Validate releaseId vs versions and recipe relationships against catalog_doc
        if release_id.is_some() == versions_arg.is_some() {
            return Err(BridgeError::new(
                "native_scope_refused",
                "CATALOG-BINDING-UNRESOLVED: Supply one exact release, selection, or version mapping.",
                409,
            ));
        }

        let recipe_inputs = recipe_doc
            .get("inputs")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                BridgeError::new(
                    "native_scope_refused",
                    "Recipe inputs mapping is missing.",
                    409,
                )
            })?;
        let mut local_aliases: BTreeMap<String, String> = BTreeMap::new();
        for (input_name, alias_val) in recipe_inputs {
            let Some(alias_str) = alias_val.as_str() else {
                return Err(BridgeError::new(
                    "native_scope_refused",
                    format!(
                        "CATALOG-BINDING-UNRESOLVED: Peer catalog binding for {input_name:?} is unsupported in single-catalog owner."
                    ),
                    409,
                ));
            };
            local_aliases.insert(input_name.clone(), alias_str.to_owned());
        }

        let catalog_versions_arr = catalog_doc
            .get("versions")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                BridgeError::new(
                    "native_scope_refused",
                    "Catalog versions list is missing.",
                    409,
                )
            })?;
        let mut versions_by_id: BTreeMap<&str, &Map<String, Value>> = BTreeMap::new();
        for ver_val in catalog_versions_arr {
            let ver_obj = ver_val.as_object().ok_or_else(|| {
                BridgeError::new(
                    "native_scope_refused",
                    "Invalid catalog version entry.",
                    409,
                )
            })?;
            let ver_id = ver_obj.get("id").and_then(Value::as_str).ok_or_else(|| {
                BridgeError::new(
                    "native_scope_refused",
                    "Catalog version entry is missing id.",
                    409,
                )
            })?;
            if versions_by_id.insert(ver_id, ver_obj).is_some() {
                return Err(BridgeError::new(
                    "native_scope_refused",
                    "CATALOG-BINDING-UNRESOLVED: Dataset version identifiers are ambiguous.",
                    409,
                ));
            }
        }

        let empty_vec = Vec::new();
        let catalog_releases_arr = catalog_doc
            .get("releases")
            .and_then(Value::as_array)
            .unwrap_or(&empty_vec);
        for rel_val in catalog_releases_arr {
            if let Some(members) = rel_val.get("members").and_then(Value::as_array) {
                for m in members {
                    let Some(m_id) = m.as_str() else {
                        return Err(BridgeError::new(
                            "native_scope_refused",
                            "CATALOG-BINDING-UNRESOLVED: Release member must be a string id.",
                            409,
                        ));
                    };
                    if !versions_by_id.contains_key(m_id) {
                        return Err(BridgeError::new(
                            "native_scope_refused",
                            "CATALOG-BINDING-UNRESOLVED: A release includes an unresolved version.",
                            409,
                        ));
                    }
                }
            }
        }

        let mut bound_versions: BTreeMap<String, &Map<String, Value>> = BTreeMap::new();
        if let Some(rel_id) = release_id {
            let matching_releases: Vec<&Map<String, Value>> = catalog_releases_arr
                .iter()
                .filter_map(Value::as_object)
                .filter(|r| r.get("id").and_then(Value::as_str) == Some(rel_id))
                .collect();
            if matching_releases.len() != 1 {
                return Err(BridgeError::new(
                    "native_scope_refused",
                    format!("CATALOG-BINDING-UNRESOLVED: Expected one release for {rel_id:?}."),
                    409,
                ));
            }
            let members = matching_releases[0]
                .get("members")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    BridgeError::new(
                        "native_scope_refused",
                        "CATALOG-BINDING-UNRESOLVED: Release members list is missing.",
                        409,
                    )
                })?;
            for (input_name, ds_alias) in &local_aliases {
                let candidates: Vec<&Map<String, Value>> = members
                    .iter()
                    .filter_map(Value::as_str)
                    .filter_map(|m_id| versions_by_id.get(m_id).copied())
                    .filter(|v| v.get("dataset").and_then(Value::as_str) == Some(ds_alias.as_str()))
                    .collect();
                if candidates.len() != 1 {
                    return Err(BridgeError::new(
                        "native_scope_refused",
                        format!(
                            "CATALOG-BINDING-UNRESOLVED: Release {rel_id:?} needs one version of {ds_alias:?}."
                        ),
                        409,
                    ));
                }
                bound_versions.insert(input_name.clone(), candidates[0]);
            }
        } else if let Some(ver_map) = versions_arg {
            let expected_keys: BTreeSet<&str> = local_aliases.keys().map(String::as_str).collect();
            let supplied_keys: BTreeSet<&str> = ver_map.keys().map(String::as_str).collect();
            if expected_keys != supplied_keys {
                return Err(BridgeError::new(
                    "native_scope_refused",
                    "CATALOG-BINDING-UNRESOLVED: Supply an exact version for every required input.",
                    409,
                ));
            }
            for (input_name, ds_alias) in &local_aliases {
                let ver_id = ver_map
                    .get(input_name)
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        BridgeError::new(
                            "native_scope_refused",
                            "CATALOG-BINDING-UNRESOLVED: Version id must be a string.",
                            409,
                        )
                    })?;
                let ver_doc = versions_by_id.get(ver_id).copied().ok_or_else(|| {
                    BridgeError::new(
                        "native_scope_refused",
                        format!(
                            "CATALOG-BINDING-UNRESOLVED: Expected one dataset version for {ver_id:?}."
                        ),
                        409,
                    )
                })?;
                if ver_doc.get("dataset").and_then(Value::as_str) != Some(ds_alias.as_str()) {
                    return Err(BridgeError::new(
                        "native_scope_refused",
                        format!(
                            "CATALOG-VERSION-MISMATCH: Version {ver_id:?} does not bind {ds_alias:?}."
                        ),
                        409,
                    ));
                }
                bound_versions.insert(input_name.clone(), ver_doc);
            }
        }

        // Enforce recipe relationships
        if let Some(rel_ids) = recipe_doc.get("relationships").and_then(Value::as_array) {
            let catalog_rels = catalog_doc
                .get("relationships")
                .and_then(Value::as_array)
                .unwrap_or(&empty_vec);
            for rel_id_val in rel_ids {
                let rel_id = rel_id_val.as_str().ok_or_else(|| {
                    BridgeError::new(
                        "native_scope_refused",
                        "Invalid relationship id in recipe.",
                        409,
                    )
                })?;
                let matches: Vec<&Map<String, Value>> = catalog_rels
                    .iter()
                    .filter_map(Value::as_object)
                    .filter(|r| r.get("id").and_then(Value::as_str) == Some(rel_id))
                    .collect();
                if matches.len() != 1 {
                    return Err(BridgeError::new(
                        "native_scope_refused",
                        format!(
                            "CATALOG-BINDING-UNRESOLVED: Expected one relationship for {rel_id:?}."
                        ),
                        409,
                    ));
                }
                let rel_doc = matches[0];
                let scope = rel_doc.get("scope").and_then(Value::as_str).unwrap_or("");
                let has_external_target = rel_doc
                    .get("target")
                    .and_then(Value::as_object)
                    .is_some_and(|t| t.contains_key("external"));
                if matches!(scope, "external" | "declared") || has_external_target {
                    return Err(BridgeError::new(
                        "native_scope_refused",
                        "CATALOG-BINDING-UNRESOLVED: The recipe uses a relationship with unsupported scope.",
                        409,
                    ));
                }
                if scope == "same_release" && release_id.is_none() {
                    return Err(BridgeError::new(
                        "native_scope_refused",
                        "CATALOG-RELEASE-SCOPE: The recipe needs one exact release for its relationship.",
                        409,
                    ));
                }
            }
        }

        // Check withheld references on bound versions
        for ver_doc in bound_versions.values() {
            let withheld_flag =
                ver_doc.get("referenceDisclosure").and_then(Value::as_str) == Some("withheld");
            let missing_ref = matches!(ver_doc.get("reference"), None | Some(Value::Null));
            if withheld_flag || missing_ref {
                return Err(BridgeError::new(
                    "native_scope_refused",
                    "CATALOG-VERSION-WITHHELD: The exact native reference is unavailable in this catalog view.",
                    409,
                ));
            }
        }

        // Verify bound_versions match input_specs keys, versionIds, and pinned paths/hashes
        let bound_keys: BTreeSet<&str> = bound_versions.keys().map(String::as_str).collect();
        let spec_keys: BTreeSet<&str> = input_specs.keys().map(String::as_str).collect();
        if bound_keys != spec_keys {
            return Err(BridgeError::new(
                "recipe_inputs",
                "Resolved recipe inputs differ from requested bindings.",
                409,
            ));
        }

        let mut verified_inputs: Vec<(String, Vec<PathBuf>, Option<Vec<String>>)> =
            Vec::with_capacity(bound_versions.len());
        let mut receipt_inputs: Vec<Value> = Vec::with_capacity(bound_versions.len());

        for (input_name, ver_doc) in &bound_versions {
            let spec = input_specs
                .get(input_name)
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    BridgeError::new(
                        "recipe_inputs",
                        format!("Input specification for {input_name:?} must be an object."),
                        409,
                    )
                })?;
            let loaded = LoadedCatalogRef {
                catalog_doc: &catalog_doc,
                lock_doc: &lock_doc,
                catalog_dir: &catalog_dir,
                lock_dir: &lock_dir,
            };
            let (shard_paths, receipt_entry) = self.resolve_and_verify_query_input(
                input_name,
                spec,
                ver_doc,
                &loaded,
                request_admitted,
                verify_max,
            )?;
            receipt_inputs.push(receipt_entry);
            verified_inputs.push((input_name.clone(), shard_paths, None));
        }

        // Tokenize and bind SQL parameters natively (zero literal interpolation)
        let parameter_order: Option<Vec<String>> = match recipe_doc.get("parameterOrder") {
            None | Some(Value::Null) => None,
            Some(Value::Array(arr)) => {
                let mut order = Vec::with_capacity(arr.len());
                for item in arr {
                    let s = item.as_str().ok_or_else(|| {
                        BridgeError::new(
                            "invalid_parameters",
                            "recipe.parameterOrder entries must be strings.",
                            400,
                        )
                    })?;
                    order.push(s.to_owned());
                }
                Some(order)
            }
            Some(_) => {
                return Err(BridgeError::new(
                    "invalid_parameters",
                    "recipe.parameterOrder must be an array of strings.",
                    400,
                ));
            }
        };

        let (bound_sql, bound_values) = sql_params::prepare_sql_parameters(
            &raw_sql,
            &norm_params,
            &norm_lexemes,
            recipe_doc.get("parameters"),
            parameter_order.as_deref(),
        )?;

        let (mut encoded_rows, _plan) = self.execute_query_in_job(
            verified_inputs,
            bound_sql,
            bound_values,
            limit,
            wrap_limit,
            false,
        )?;

        let has_more = encoded_rows.len() > limit;
        if has_more {
            encoded_rows.truncate(limit);
        }
        let returned_count = encoded_rows.len();
        let row_positions: Vec<usize> = (0..returned_count).collect();
        let elapsed_ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;

        let receipt_payload = json!({
            "kind": "docspec-owner-query-receipt",
            "recipeId": recipe_id,
            "sqlSha256": expected_sql_sha,
            "inputs": receipt_inputs,
            "returned": returned_count,
            "hasMore": has_more,
            "engine": self.engine_info,
        });
        let retained_record = self.retain_json_receipt("query-receipt", &receipt_payload)?;

        let mut response = Map::new();
        response.insert("rows".to_owned(), Value::Array(encoded_rows));
        response.insert(
            "rowPositions".to_owned(),
            Value::Array(row_positions.into_iter().map(Value::from).collect()),
        );
        response.insert("hasMore".to_owned(), Value::Bool(has_more));
        if !has_more {
            response.insert("total".to_owned(), Value::from(returned_count));
        }
        response.insert(
            "sqlSha256".to_owned(),
            Value::String(expected_sql_sha.to_owned()),
        );
        response.insert("elapsedMs".to_owned(), json!(elapsed_ms));
        response.insert("engine".to_owned(), self.engine_info.clone());
        if let Some(record_obj) = retained_record {
            response.insert("record".to_owned(), record_obj);
        }
        Ok(Value::Object(response))
    }

    fn run_sql(&mut self, params: &Map<String, Value>) -> Result<Value, BridgeError> {
        if !self.initialized {
            return Err(BridgeError::new(
                "owner_unavailable",
                "Owner worker is not initialized.",
                503,
            ));
        }

        let sql_text = params
            .get("sql")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                BridgeError::new("invalid_request", "sql query string is required.", 400)
            })?;
        if u64::try_from(sql_text.len()).unwrap_or(u64::MAX) > SQL_COMPANION_MAX_BYTES {
            return Err(BridgeError::new(
                "request_budget",
                "SQL query exceeds byte budget.",
                413,
            ));
        }

        let limit_u64 = params.get("limit").and_then(Value::as_u64).ok_or_else(|| {
            BridgeError::new("page_budget", "limit must be a positive integer.", 400)
        })?;
        if limit_u64 == 0 {
            return Err(BridgeError::new(
                "page_budget",
                "limit must be at least 1.",
                400,
            ));
        }
        let limit = usize::try_from(limit_u64)
            .map_err(|_| BridgeError::new("page_budget", "limit overflows usize.", 400))?;
        let wrap_limit = match params.get("wrapLimit") {
            None | Some(Value::Null) => true,
            Some(v) => v.as_bool().ok_or_else(|| {
                BridgeError::new("invalid_request", "wrapLimit must be a boolean.", 400)
            })?,
        };
        let run_explain = params
            .get("explain")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let request_admitted = parse_admitted_flag(params, false);
        let verify_max = match params.get("verifyDigestMaxBytes") {
            None | Some(Value::Null) => DEFAULT_VERIFY_DIGEST_MAX_BYTES,
            Some(v) => v.as_u64().ok_or_else(|| {
                BridgeError::new(
                    "page_budget",
                    "verifyDigestMaxBytes must be a non-negative integer.",
                    400,
                )
            })?,
        };
        let input_specs = params
            .get("inputs")
            .and_then(Value::as_object)
            .filter(|m| !m.is_empty())
            .ok_or_else(|| {
                BridgeError::new("invalid_request", "inputs object must not be empty.", 400)
            })?;

        let started = Instant::now();
        let (catalog_dir, catalog_doc, lock_dir, lock_doc) = self.revalidate_catalog_and_lock()?;

        let allowed_tables: BTreeSet<String> = input_specs.keys().cloned().collect();
        let (clean_sql, referenced_tables_lower) =
            ad_hoc_sql::validate_readonly_sql(sql_text, &allowed_tables)?;

        let mut versions_by_id: BTreeMap<&str, &Map<String, Value>> = BTreeMap::new();
        if let Some(vers) = catalog_doc.get("versions").and_then(Value::as_array) {
            for v in vers.iter().filter_map(Value::as_object) {
                if let Some(vid) = v.get("id").and_then(Value::as_str) {
                    versions_by_id.insert(vid, v);
                }
            }
        }
        let mut datasets_by_alias: BTreeMap<&str, &Map<String, Value>> = BTreeMap::new();
        if let Some(ds_arr) = catalog_doc.get("datasets").and_then(Value::as_array) {
            for ds in ds_arr.iter().filter_map(Value::as_object) {
                if let Some(alias) = ds.get("alias").and_then(Value::as_str) {
                    datasets_by_alias.insert(alias, ds);
                }
                if let Some(id) = ds.get("id").and_then(Value::as_str) {
                    datasets_by_alias.insert(id, ds);
                }
            }
        }

        let mut verified_inputs: Vec<(String, Vec<PathBuf>, Option<Vec<String>>)> =
            Vec::with_capacity(input_specs.len());
        let mut receipt_inputs: Vec<Value> = Vec::with_capacity(input_specs.len());

        for (table_alias, spec_val) in input_specs {
            let spec = spec_val.as_object().ok_or_else(|| {
                BridgeError::new(
                    "recipe_inputs",
                    format!("Input specification for {table_alias:?} must be an object."),
                    409,
                )
            })?;
            let ver_id = spec
                .get("versionId")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    BridgeError::new(
                        "native_scope_refused",
                        format!("Table {table_alias:?} requires an explicit versionId binding."),
                        409,
                    )
                })?;
            let ver_doc = versions_by_id.get(ver_id).copied().ok_or_else(|| {
                BridgeError::new(
                    "native_scope_refused",
                    format!("CATALOG-BINDING-UNRESOLVED: Unknown version {ver_id:?}."),
                    409,
                )
            })?;

            let withheld_ref =
                ver_doc.get("referenceDisclosure").and_then(Value::as_str) == Some("withheld");
            let missing_ref = matches!(ver_doc.get("reference"), None | Some(Value::Null));
            let dataset_withheld = ver_doc
                .get("dataset")
                .and_then(Value::as_str)
                .and_then(|ds_key| datasets_by_alias.get(ds_key).copied())
                .is_some_and(|ds| ds.get("disclosure").and_then(Value::as_str) == Some("withheld"));
            if withheld_ref || missing_ref || dataset_withheld {
                return Err(BridgeError::new(
                    "native_scope_refused",
                    format!(
                        "CATALOG-VERSION-WITHHELD: Table {table_alias:?} is withheld in this catalog view."
                    ),
                    409,
                ));
            }

            let disclosed_cols = match spec.get("columns") {
                None | Some(Value::Null) => None,
                Some(Value::Array(arr)) => {
                    let mut cols = Vec::with_capacity(arr.len());
                    for item in arr {
                        let c = item.as_str().ok_or_else(|| {
                            BridgeError::new(
                                "invalid_request",
                                format!("columns for {table_alias:?} must be strings."),
                                400,
                            )
                        })?;
                        cols.push(c.to_owned());
                    }
                    Some(cols)
                }
                Some(_) => {
                    return Err(BridgeError::new(
                        "invalid_request",
                        format!("columns for {table_alias:?} must be an array."),
                        400,
                    ));
                }
            };

            let loaded = LoadedCatalogRef {
                catalog_doc: &catalog_doc,
                lock_doc: &lock_doc,
                catalog_dir: &catalog_dir,
                lock_dir: &lock_dir,
            };
            let (shard_paths, receipt_entry) = self.resolve_and_verify_query_input(
                table_alias,
                spec,
                ver_doc,
                &loaded,
                request_admitted,
                verify_max,
            )?;

            if referenced_tables_lower.contains(&table_alias.to_ascii_lowercase())
                || disclosed_cols.is_some()
            {
                receipt_inputs.push(receipt_entry);
                verified_inputs.push((table_alias.clone(), shard_paths, disclosed_cols));
            }
        }

        let (mut encoded_rows, plan_lines) = self.execute_query_in_job(
            verified_inputs,
            clean_sql.clone(),
            Vec::new(),
            limit,
            wrap_limit,
            run_explain,
        )?;

        let has_more = encoded_rows.len() > limit;
        if has_more {
            encoded_rows.truncate(limit);
        }
        let returned_count = encoded_rows.len();
        let row_positions: Vec<usize> = (0..returned_count).collect();
        let elapsed_ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
        let sql_sha = sha256_bytes(clean_sql.as_bytes());

        let receipt_payload = json!({
            "kind": "docspec-owner-sql-receipt",
            "sqlSha256": sql_sha,
            "inputs": receipt_inputs,
            "returned": returned_count,
            "hasMore": has_more,
            "engine": self.engine_info,
        });
        let retained_record = self.retain_json_receipt("sql-receipt", &receipt_payload)?;

        let mut response = Map::new();
        response.insert("rows".to_owned(), Value::Array(encoded_rows));
        response.insert(
            "rowPositions".to_owned(),
            Value::Array(row_positions.into_iter().map(Value::from).collect()),
        );
        response.insert("hasMore".to_owned(), Value::Bool(has_more));
        if !has_more {
            response.insert("total".to_owned(), Value::from(returned_count));
        }
        response.insert("sqlSha256".to_owned(), Value::String(sql_sha));
        response.insert("elapsedMs".to_owned(), json!(elapsed_ms));
        response.insert("engine".to_owned(), self.engine_info.clone());
        if let Some(lines) = plan_lines {
            response.insert(
                "plan".to_owned(),
                Value::Array(lines.into_iter().map(Value::String).collect()),
            );
        }
        if let Some(record_obj) = retained_record {
            response.insert("record".to_owned(), record_obj);
        }
        Ok(Value::Object(response))
    }

    fn handle_line(&mut self, line: &[u8]) -> Value {
        let parsed: Value = match serde_json::from_slice(line) {
            Ok(v) => v,
            Err(err) => {
                return json!({
                    "id": Value::Null,
                    "ok": false,
                    "error": {
                        "code": "invalid_request",
                        "message": format!("Malformed JSON request: {err}"),
                        "status": 400,
                    }
                });
            }
        };
        let Some(msg_obj) = parsed.as_object() else {
            return json!({
                "id": Value::Null,
                "ok": false,
                "error": {
                    "code": "invalid_request",
                    "message": "Worker request must be a JSON object.",
                    "status": 400,
                }
            });
        };
        let req_id = msg_obj.get("id").cloned().unwrap_or(Value::Null);
        let method = msg_obj.get("method").and_then(Value::as_str);
        let empty_params = Map::new();
        let params_res = match msg_obj.get("params") {
            None | Some(Value::Null) => Ok(&empty_params),
            Some(v) => v.as_object().ok_or_else(|| {
                BridgeError::new("invalid_request", "Worker params must be an object.", 400)
            }),
        };

        let outcome = match (method, params_res) {
            (_, Err(err)) => Err(err),
            (Some("init"), Ok(params)) => self.init(params),
            (Some("read_page"), Ok(params)) => self.read_page(params),
            (Some("run_query"), Ok(params)) => self.run_query(params),
            (Some("run_sql"), Ok(params)) => self.run_sql(params),
            (Some("ping"), Ok(_)) => Ok(json!({ "ok": true })),
            (Some(other), Ok(_)) => Err(BridgeError::new(
                "invalid_request",
                format!("Unknown worker method: {other:?}"),
                400,
            )),
            (None, Ok(_)) => Err(BridgeError::new(
                "invalid_request",
                "Worker request method is required.",
                400,
            )),
        };

        match outcome {
            Ok(result) => json!({
                "id": req_id,
                "ok": true,
                "result": result,
            }),
            Err(err) => json!({
                "id": req_id,
                "ok": false,
                "error": {
                    "code": err.code,
                    "message": err.message,
                    "status": err.status,
                }
            }),
        }
    }
}

enum BoundedLine {
    Eof,
    Line,
    Oversized,
}

fn read_bounded_line(
    reader: &mut impl BufRead,
    max_bytes: usize,
    out: &mut Vec<u8>,
) -> std::io::Result<BoundedLine> {
    out.clear();
    let mut oversized = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if out.is_empty() && !oversized {
                return Ok(BoundedLine::Eof);
            }
            return Ok(if oversized {
                BoundedLine::Oversized
            } else {
                BoundedLine::Line
            });
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let chunk = &available[..=pos];
            if !oversized {
                if out.len() + chunk.len() > max_bytes {
                    oversized = true;
                    out.clear();
                } else {
                    out.extend_from_slice(chunk);
                }
            }
            reader.consume(pos + 1);
            return Ok(if oversized {
                BoundedLine::Oversized
            } else {
                BoundedLine::Line
            });
        }
        let len = available.len();
        if !oversized {
            if out.len() + len > max_bytes {
                oversized = true;
                out.clear();
            } else {
                out.extend_from_slice(available);
            }
        }
        reader.consume(len);
    }
}

fn write_json_line(writer: &mut impl Write, value: &Value) -> std::io::Result<()> {
    serde_json::to_writer(&mut *writer, value).map_err(std::io::Error::other)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

/// Runs the persistent blocking `stdin -> stdout` JSON-lines owner worker loop until `stdin` EOF.
///
/// # Errors
/// Returns standard I/O errors encountered when reading `stdin` or flushing `stdout`.
pub fn serve_stdio(
    cli_limits: Option<Limits>,
    runtime: tokio::runtime::Handle,
) -> std::io::Result<()> {
    let mut worker = OwnerWorker::new(cli_limits, runtime);
    let stdin = std::io::stdin();
    let stdout = std::io::stdout();
    let mut reader = BufReader::with_capacity(IO_BUF_BYTES, stdin.lock());
    let mut writer = BufWriter::with_capacity(IO_BUF_BYTES, stdout.lock());
    let mut line_buf = Vec::with_capacity(4096);

    loop {
        let max_line = if worker.initialized {
            MAX_INITIALIZED_LINE_BYTES
        } else {
            MAX_LINE_BYTES
        };
        match read_bounded_line(&mut reader, max_line, &mut line_buf)? {
            BoundedLine::Eof => break,
            BoundedLine::Oversized => {
                let err_resp = json!({
                    "id": Value::Null,
                    "ok": false,
                    "error": {
                        "code": "request_budget",
                        "message": "Worker request exceeded line budget.",
                        "status": 413,
                    }
                });
                write_json_line(&mut writer, &err_resp)?;
            }
            BoundedLine::Line => {
                if line_buf.iter().all(u8::is_ascii_whitespace) {
                    continue;
                }
                let resp = worker.handle_line(&line_buf);
                write_json_line(&mut writer, &resp)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parquet_meta_cache_budget_retention_and_eviction() {
        let budget = Arc::new(Budget::new(Limits::default()).unwrap());
        let initial_avail = budget.available_bytes();

        let temp_dir = tempfile::tempdir().unwrap();
        let test_file = temp_dir.path().join("test.parquet");

        use arrow::array::Int32Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let file = std::fs::File::create(&test_file).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let meta = std::fs::metadata(&test_file).unwrap();
        let sig = stat_signature(&meta);

        let (cached, _f) = load_and_admit_parquet_meta(&test_file, sig, &budget).unwrap();
        let held_avail = budget.available_bytes();
        assert!(
            held_avail < initial_avail,
            "budget permits must be held while CachedParquetMeta exists"
        );

        let mut cache = LruCache::new(1);
        let cache_key = (test_file.clone(), sig);
        cache.insert(cache_key.clone(), Arc::clone(&cached));
        let charge_file1 = initial_avail - held_avail;
        drop(cached);

        assert_eq!(
            budget.available_bytes(),
            held_avail,
            "budget permits must remain held while cached in LRU"
        );

        // Create second parquet file to trigger LRU eviction of the first file
        let test_file2 = temp_dir.path().join("test2.parquet");
        let file2 = std::fs::File::create(&test_file2).unwrap();
        let mut writer2 = parquet::arrow::ArrowWriter::try_new(file2, schema, None).unwrap();
        writer2.write(&batch).unwrap();
        writer2.close().unwrap();

        let meta2 = std::fs::metadata(&test_file2).unwrap();
        let sig2 = stat_signature(&meta2);
        let (cached2, _f2) = load_and_admit_parquet_meta(&test_file2, sig2, &budget).unwrap();
        let avail_with_both = budget.available_bytes();
        let cache_key2 = (test_file2.clone(), sig2);

        // Inserting the second item into a capacity-1 cache MUST evict the first item
        cache.insert(cache_key2, Arc::clone(&cached2));
        drop(cached2);

        // The first file's permit must have been released upon eviction
        assert_eq!(
            budget.available_bytes(),
            avail_with_both + charge_file1,
            "eviction of first file from cache must release its budget permits"
        );

        drop(cache);
        assert_eq!(
            budget.available_bytes(),
            initial_avail,
            "dropping cache must release all remaining budget permits"
        );
    }
}
