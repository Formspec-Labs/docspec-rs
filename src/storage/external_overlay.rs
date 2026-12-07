//! External Lake Overlay: zero-copy observed Parquet footer inspection and HTTP ETag checks.
// Rust guideline compliant 2026-02-21

use crate::{Error, Result};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionBound {
    pub min: String,
    pub max: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContractColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
    pub nullable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalInspectionResult {
    pub format: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stat_sig: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    pub footer_sha256: String,
    pub byte_size: u64,
    pub row_count: usize,
    pub row_group_count: usize,
    pub partition_bounds: BTreeMap<String, PartitionBound>,
    pub columns: Vec<ContractColumn>,
    pub json_schema: Value,
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn format_data_type(dt: &DataType) -> String {
    match dt {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string".to_string(),
        DataType::Boolean => "boolean".to_string(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            "integer".to_string()
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            "integer".to_string()
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => "number".to_string(),
        DataType::Date32 | DataType::Date64 => "date".to_string(),
        DataType::Timestamp(_, _) => "timestamp".to_string(),
        _ => "string".to_string(),
    }
}

fn build_json_schema(schema: &Schema) -> Value {
    let mut props = Map::new();
    let mut required = Vec::new();

    for field in schema.fields() {
        let field_type = format_data_type(field.data_type());
        let prop = json!({
            "type": field_type
        });
        props.insert(field.name().clone(), prop);
        if !field.is_nullable() {
            required.push(Value::String(field.name().clone()));
        }
    }

    let mut schema_val = json!({
        "type": "object",
        "properties": props
    });
    if !required.is_empty() {
        schema_val["required"] = Value::Array(required);
    }
    schema_val
}

/// Computes POSIX stat signature `dev:ino:size:mtime_ns:ctime_ns` for local files.
pub fn compute_stat_sig(path: &Path) -> Result<String> {
    let meta = std::fs::metadata(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(format!(
            "{}:{}:{}:{}:{}",
            meta.dev(),
            meta.ino(),
            meta.len(),
            meta.mtime_nsec(),
            meta.ctime_nsec()
        ))
    }
    #[cfg(not(unix))]
    {
        let mtime = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        Ok(format!("0:0:{}:{}:{}", meta.len(), mtime, mtime))
    }
}

/// Reads only the footer bytes of a local Parquet file without reading row groups,
/// and returns the decoded ParquetMetaData and the SHA-256 digest of the footer bytes.
pub fn read_local_parquet_footer(path: &Path) -> Result<(ParquetMetaData, String, u64)> {
    let mut f = File::open(path)?;
    let file_len = f.metadata()?.len();
    if file_len < 12 {
        return Err(Error::refusal(
            "invalid_parquet",
            format!("File is too small to be Parquet: {path:?}"),
        ));
    }

    f.seek(SeekFrom::End(-8))?;
    let mut tail = [0u8; 8];
    f.read_exact(&mut tail)?;

    if &tail[4..8] != b"PAR1" {
        return Err(Error::refusal(
            "invalid_parquet",
            format!("Invalid Parquet magic bytes in {path:?}"),
        ));
    }

    let footer_len = u32::from_le_bytes(tail[0..4].try_into().unwrap()) as u64;
    if footer_len + 8 > file_len {
        return Err(Error::refusal(
            "invalid_parquet",
            format!("Parquet footer length exceeds file size in {path:?}"),
        ));
    }

    let footer_start = file_len - 8 - footer_len;
    f.seek(SeekFrom::Start(footer_start))?;
    let mut footer_bytes = vec![0u8; footer_len as usize];
    f.read_exact(&mut footer_bytes)?;

    let footer_sha256 = sha256_hex(&footer_bytes);
    let metadata = ParquetMetaDataReader::decode_metadata(&footer_bytes).map_err(|e| {
        Error::refusal(
            "invalid_parquet",
            format!("Failed to decode Parquet footer in {path:?}: {e}"),
        )
    })?;

    Ok((metadata, footer_sha256, file_len))
}

/// Inspects an external Parquet dataset without downloading row groups.
/// Supports both local paths and remote HTTP/HTTPS URLs.
pub async fn inspect_external(
    path_or_uri: &str,
    etag: Option<&str>,
    permitted_roots: &[PathBuf],
) -> Result<ExternalInspectionResult> {
    let is_remote = path_or_uri.starts_with("http://")
        || path_or_uri.starts_with("https://")
        || path_or_uri.starts_with("s3://");

    if path_or_uri.starts_with("s3://") {
        return Err(Error::refusal(
            "unsupported_scheme",
            "s3:// URIs are not supported for direct overlay inspection",
        ));
    }

    if is_remote {
        inspect_remote_external(path_or_uri, etag).await
    } else {
        inspect_local_external(path_or_uri, permitted_roots)
    }
}

fn inspect_local_external(
    raw_path: &str,
    permitted_roots: &[PathBuf],
) -> Result<ExternalInspectionResult> {
    let candidate = PathBuf::from(raw_path);
    let canonical = std::fs::canonicalize(&candidate).map_err(|e| {
        Error::refusal(
            "file_unavailable",
            format!("External path unavailable: {e}"),
        )
    })?;

    if !permitted_roots.is_empty() {
        let mut within = false;
        for root in permitted_roots {
            if let Ok(croot) = std::fs::canonicalize(root)
                && canonical.starts_with(&croot)
            {
                within = true;
                break;
            }
        }
        if !within {
            return Err(Error::refusal(
                "evidence_refused",
                format!("External file {raw_path:?} is outside permitted roots"),
            ));
        }
    }

    let stat_sig = compute_stat_sig(&canonical)?;
    let (meta, footer_sha256, byte_size) = read_local_parquet_footer(&canonical)?;

    let (arrow_schema, partition_bounds, columns) = extract_metadata_details(&meta, raw_path)?;
    let json_schema = build_json_schema(&arrow_schema);

    Ok(ExternalInspectionResult {
        format: "parquet".to_string(),
        path: canonical.to_string_lossy().to_string(),
        stat_sig: Some(stat_sig),
        etag: None,
        footer_sha256,
        byte_size,
        row_count: meta.file_metadata().num_rows() as usize,
        row_group_count: meta.num_row_groups(),
        partition_bounds,
        columns,
        json_schema,
    })
}

#[allow(unused_variables)]
async fn inspect_remote_external(
    uri: &str,
    expected_etag: Option<&str>,
) -> Result<ExternalInspectionResult> {
    // For remote HTTP/HTTPS URIs: fetch footer via HTTP Range request
    #[cfg(feature = "remote")]
    {
        use reqwest_rest::header::{HeaderMap, HeaderValue, RANGE};
        let client = crate::storage::remote::tls::client_builder()
            .and_then(crate::storage::remote::tls::build_client)
            .map_err(|e| {
                Error::refusal("http_client", format!("Failed to create HTTP client: {e}"))
            })?;

        // 1. HEAD request for Content-Length and ETag
        let mut head_req = client.head(uri);
        if let Some(exp) = expected_etag
            && let Ok(hv) = HeaderValue::from_str(exp)
        {
            head_req = head_req.header(reqwest_rest::header::IF_MATCH, hv);
        }
        let head_resp = head_req.send().await.map_err(|e| {
            Error::refusal(
                "remote_fetch",
                format!("HEAD request failed for {uri}: {e}"),
            )
        })?;

        if head_resp.status() == reqwest_rest::StatusCode::PRECONDITION_FAILED {
            return Err(Error::refusal(
                "upstream_mutated",
                "Remote object was mutated (HTTP 412 Precondition Failed)",
            ));
        }

        if !head_resp.status().is_success() {
            return Err(Error::refusal(
                "remote_fetch",
                format!("HEAD failed with status {}", head_resp.status()),
            ));
        }

        let headers = head_resp.headers();
        let content_length = headers
            .get(reqwest_rest::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| {
                Error::refusal("remote_fetch", "Missing Content-Length in HEAD response")
            })?;

        let etag = headers
            .get(reqwest_rest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());

        if let Some(exp) = expected_etag
            && let Some(ref actual) = etag
            && actual.trim_matches('"') != exp.trim_matches('"')
        {
            return Err(Error::refusal(
                "upstream_mutated",
                format!("ETag mismatch: expected {exp}, got {actual}"),
            ));
        }

        // 2. Fetch last 64 KiB for footer
        let range_len = 65536_u64.min(content_length);
        let range_start = content_length - range_len;

        let mut req_headers = HeaderMap::new();
        let range_val = format!("bytes={}-{}", range_start, content_length - 1);
        req_headers.insert(RANGE, HeaderValue::from_str(&range_val).unwrap());
        if let Some(ref et) = etag
            && let Ok(hv) = HeaderValue::from_str(et)
        {
            req_headers.insert(reqwest_rest::header::IF_MATCH, hv);
        }

        let range_resp = client
            .get(uri)
            .headers(req_headers)
            .send()
            .await
            .map_err(|e| {
                Error::refusal(
                    "remote_fetch",
                    format!("Range request failed for {uri}: {e}"),
                )
            })?;

        if range_resp.status() == reqwest_rest::StatusCode::PRECONDITION_FAILED {
            return Err(Error::refusal(
                "upstream_mutated",
                "Remote object was mutated (HTTP 412 Precondition Failed)",
            ));
        }

        if !range_resp.status().is_success() {
            return Err(Error::refusal(
                "remote_fetch",
                format!("Range request failed with status {}", range_resp.status()),
            ));
        }

        let range_bytes = range_resp.bytes().await.map_err(|e| {
            Error::refusal("remote_fetch", format!("Failed to read range bytes: {e}"))
        })?;

        if range_bytes.len() < 8 {
            return Err(Error::refusal("invalid_parquet", "Tail response too small"));
        }

        let tail_slice = &range_bytes[range_bytes.len() - 8..];
        if &tail_slice[4..8] != b"PAR1" {
            return Err(Error::refusal("invalid_parquet", "Invalid magic bytes"));
        }

        let footer_len = u32::from_le_bytes(tail_slice[0..4].try_into().unwrap()) as usize;
        let footer_bytes = if footer_len + 8 <= range_bytes.len() {
            let start = range_bytes.len() - 8 - footer_len;
            range_bytes[start..range_bytes.len() - 8].to_vec()
        } else {
            if (footer_len as u64)
                .checked_add(8)
                .is_none_or(|n| n > content_length)
            {
                return Err(Error::refusal(
                    "invalid_parquet",
                    "Parquet footer length exceeds file size",
                ));
            }
            // Need a separate range request for the larger footer
            let f_start = content_length - 8 - (footer_len as u64);
            let f_end = content_length - 8 - 1;
            let mut sec_headers = HeaderMap::new();
            sec_headers.insert(
                RANGE,
                HeaderValue::from_str(&format!("bytes={f_start}-{f_end}")).unwrap(),
            );
            if let Some(ref et) = etag
                && let Ok(hv) = HeaderValue::from_str(et)
            {
                sec_headers.insert(reqwest_rest::header::IF_MATCH, hv);
            }
            let full_footer_resp =
                client
                    .get(uri)
                    .headers(sec_headers)
                    .send()
                    .await
                    .map_err(|e| {
                        Error::refusal(
                            "remote_fetch",
                            format!("Full footer range request failed: {e}"),
                        )
                    })?;
            if full_footer_resp.status() == reqwest_rest::StatusCode::PRECONDITION_FAILED {
                return Err(Error::refusal(
                    "upstream_mutated",
                    "Remote object was mutated (HTTP 412 Precondition Failed)",
                ));
            }
            if !full_footer_resp.status().is_success() {
                return Err(Error::refusal(
                    "remote_fetch",
                    format!(
                        "Full footer range request failed with status {}",
                        full_footer_resp.status()
                    ),
                ));
            }
            full_footer_resp
                .bytes()
                .await
                .map_err(|e| Error::refusal("remote_fetch", format!("Failed to read footer: {e}")))?
                .to_vec()
        };

        let footer_sha256 = sha256_hex(&footer_bytes);
        let meta = ParquetMetaDataReader::decode_metadata(&footer_bytes).map_err(|e| {
            Error::refusal(
                "invalid_parquet",
                format!("Failed to decode Parquet metadata: {e}"),
            )
        })?;

        let (arrow_schema, partition_bounds, columns) = extract_metadata_details(&meta, uri)?;
        let json_schema = build_json_schema(&arrow_schema);

        Ok(ExternalInspectionResult {
            format: "parquet".to_string(),
            path: uri.to_string(),
            stat_sig: None,
            etag,
            footer_sha256,
            byte_size: content_length,
            row_count: meta.file_metadata().num_rows() as usize,
            row_group_count: meta.num_row_groups(),
            partition_bounds,
            columns,
            json_schema,
        })
    }
    #[cfg(not(feature = "remote"))]
    {
        Err(Error::refusal(
            "feature_required",
            "Remote HTTP/S3 external inspection requires the 'remote' feature",
        ))
    }
}

/// Fetches an entire remote Parquet object into memory with If-Match validation.
#[cfg(feature = "remote")]
pub async fn fetch_remote_parquet_bytes(uri: &str, expected_etag: Option<&str>) -> Result<Vec<u8>> {
    if uri.starts_with("s3://") {
        return Err(Error::refusal(
            "unsupported_scheme",
            "s3:// URIs are not supported for direct overlay inspection",
        ));
    }
    use reqwest_rest::header::{HeaderMap, HeaderValue};
    let client = crate::storage::remote::tls::client_builder()
        .and_then(crate::storage::remote::tls::build_client)
        .map_err(|e| Error::refusal("http_client", format!("Failed to create HTTP client: {e}")))?;

    let mut req_headers = HeaderMap::new();
    if let Some(et) = expected_etag
        && let Ok(hv) = HeaderValue::from_str(et)
    {
        req_headers.insert(reqwest_rest::header::IF_MATCH, hv);
    }

    let resp = client
        .get(uri)
        .headers(req_headers)
        .send()
        .await
        .map_err(|e| {
            Error::refusal("remote_fetch", format!("GET request failed for {uri}: {e}"))
        })?;

    if resp.status() == reqwest_rest::StatusCode::PRECONDITION_FAILED {
        return Err(Error::refusal(
            "upstream_mutated",
            "Remote object was mutated (HTTP 412 Precondition Failed)",
        ));
    }

    if !resp.status().is_success() {
        return Err(Error::refusal(
            "remote_fetch",
            format!("GET request failed with status {}", resp.status()),
        ));
    }

    let bytes = resp
        .bytes()
        .await
        .map_err(|e| Error::refusal("remote_fetch", format!("Failed to read bytes: {e}")))?;
    Ok(bytes.to_vec())
}

#[cfg(not(feature = "remote"))]
pub async fn fetch_remote_parquet_bytes(
    _uri: &str,
    _expected_etag: Option<&str>,
) -> Result<Vec<u8>> {
    Err(Error::refusal(
        "feature_required",
        "Remote HTTP/S3 external inspection requires the 'remote' feature",
    ))
}

fn bound_min(a: &str, b: &str) -> String {
    if let (Ok(ai), Ok(bi)) = (a.parse::<i64>(), b.parse::<i64>()) {
        if ai <= bi {
            a.to_string()
        } else {
            b.to_string()
        }
    } else if let (Ok(af), Ok(bf)) = (a.parse::<f64>(), b.parse::<f64>()) {
        if af <= bf {
            a.to_string()
        } else {
            b.to_string()
        }
    } else if a <= b {
        a.to_string()
    } else {
        b.to_string()
    }
}

fn bound_max(a: &str, b: &str) -> String {
    if let (Ok(ai), Ok(bi)) = (a.parse::<i64>(), b.parse::<i64>()) {
        if ai >= bi {
            a.to_string()
        } else {
            b.to_string()
        }
    } else if let (Ok(af), Ok(bf)) = (a.parse::<f64>(), b.parse::<f64>()) {
        if af >= bf {
            a.to_string()
        } else {
            b.to_string()
        }
    } else if a >= b {
        a.to_string()
    } else {
        b.to_string()
    }
}

fn extract_metadata_details(
    meta: &ParquetMetaData,
    path_str: &str,
) -> Result<(
    SchemaRef,
    BTreeMap<String, PartitionBound>,
    Vec<ContractColumn>,
)> {
    let schema_descr = meta.file_metadata().schema_descr();
    let arrow_schema = Arc::new(parquet::arrow::parquet_to_arrow_schema(
        schema_descr,
        meta.file_metadata().key_value_metadata(),
    )?);

    let mut columns = Vec::new();
    for f in arrow_schema.fields() {
        columns.push(ContractColumn {
            name: f.name().clone(),
            data_type: format_data_type(f.data_type()),
            nullable: f.is_nullable(),
        });
    }

    let mut partition_bounds: BTreeMap<String, PartitionBound> = BTreeMap::new();
    let target_partition_cols = ["agency_code", "docket_id", "year", "month"];

    for &col_name in &target_partition_cols {
        if let Ok(col_idx) = arrow_schema.index_of(col_name) {
            let mut global_min: Option<String> = None;
            let mut global_max: Option<String> = None;

            for rg in meta.row_groups() {
                if let Some(stats) = rg.column(col_idx).statistics() {
                    let min_str = match stats {
                        parquet::file::statistics::Statistics::ByteArray(s) => s
                            .min_bytes_opt()
                            .and_then(|b| std::str::from_utf8(b).ok())
                            .map(|s| s.to_string()),
                        parquet::file::statistics::Statistics::Int64(s) => {
                            s.min_opt().map(|v| v.to_string())
                        }
                        parquet::file::statistics::Statistics::Int32(s) => {
                            s.min_opt().map(|v| v.to_string())
                        }
                        _ => None,
                    };
                    let max_str = match stats {
                        parquet::file::statistics::Statistics::ByteArray(s) => s
                            .max_bytes_opt()
                            .and_then(|b| std::str::from_utf8(b).ok())
                            .map(|s| s.to_string()),
                        parquet::file::statistics::Statistics::Int64(s) => {
                            s.max_opt().map(|v| v.to_string())
                        }
                        parquet::file::statistics::Statistics::Int32(s) => {
                            s.max_opt().map(|v| v.to_string())
                        }
                        _ => None,
                    };

                    if let Some(m) = min_str {
                        global_min = match global_min {
                            None => Some(m),
                            Some(cur) => Some(bound_min(&m, &cur)),
                        };
                    }
                    if let Some(m) = max_str {
                        global_max = match global_max {
                            None => Some(m),
                            Some(cur) => Some(bound_max(&m, &cur)),
                        };
                    }
                }
            }

            if let (Some(min), Some(max)) = (global_min, global_max) {
                partition_bounds.insert(col_name.to_string(), PartitionBound { min, max });
            }
        }
    }

    // Also check if path carries partition key segments: e.g. "agency_code=XYZ/docket_id=123"
    for part in path_str.split('/') {
        if let Some((k, v)) = part.split_once('=')
            && target_partition_cols.contains(&k)
        {
            partition_bounds.insert(
                k.to_string(),
                PartitionBound {
                    min: v.to_string(),
                    max: v.to_string(),
                },
            );
        }
    }

    Ok((arrow_schema, partition_bounds, columns))
}
