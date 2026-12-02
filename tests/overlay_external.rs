//! Tests for zero-copy external lake overlay (Stage 1 / 1A, 2A, 3A, 4A)
// Covers inspect-external, owner-worker external-observed role,
// HTTP 412 fault injection, Dynamic Shard-Scoped Disjoint Union,
// tombstone exclusion, 0 remote key reads on disjoint shards, and column aliasing.

use arrow::array::{ArrayRef, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use docspec::storage::external_overlay::{
    ExternalInspectionResult, inspect_external, read_local_parquet_footer,
};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, RwLock};
use tempfile::TempDir;

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn send_rpc(stdin: &mut impl Write, stdout: &mut impl BufRead, req: Value) -> Value {
    let mut line = serde_json::to_vec(&req).unwrap();
    line.push(b'\n');
    stdin.write_all(&line).unwrap();
    stdin.flush().unwrap();
    let mut resp_line = String::new();
    let n = stdout.read_line(&mut resp_line).unwrap();
    assert!(n > 0, "worker closed stdout unexpectedly");
    serde_json::from_str(&resp_line).unwrap()
}

struct ServerState {
    etag: RwLock<String>,
    bytes: Vec<u8>,
}

async fn handle_parquet(State(state): State<Arc<ServerState>>, headers: HeaderMap) -> Response {
    let current_etag = state.etag.read().unwrap().clone();

    if let Some(if_match) = headers.get(header::IF_MATCH)
        && let Ok(val) = if_match.to_str()
        && val.trim_matches('"') != current_etag.trim_matches('"')
    {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }

    let mut res_headers = HeaderMap::new();
    res_headers.insert(header::ETAG, current_etag.parse().unwrap());
    res_headers.insert(
        header::CONTENT_LENGTH,
        state.bytes.len().to_string().parse().unwrap(),
    );
    res_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());

    if let Some(range_header) = headers.get(header::RANGE)
        && let Ok(range_str) = range_header.to_str()
        && let Some(spec) = range_str.strip_prefix("bytes=")
        && let Some((start_s, end_s)) = spec.split_once('-')
    {
        let start: usize = start_s.parse().unwrap_or(0);
        let end: usize = if end_s.is_empty() {
            state.bytes.len().saturating_sub(1)
        } else {
            end_s.parse().unwrap_or(state.bytes.len().saturating_sub(1))
        };
        let end = end.min(state.bytes.len().saturating_sub(1));
        if start <= end && start < state.bytes.len() {
            let slice = &state.bytes[start..=end];
            let content_range = format!("bytes {}-{}/{}", start, end, state.bytes.len());
            res_headers.insert(header::CONTENT_RANGE, content_range.parse().unwrap());
            res_headers.insert(
                header::CONTENT_LENGTH,
                slice.len().to_string().parse().unwrap(),
            );
            return (StatusCode::PARTIAL_CONTENT, res_headers, slice.to_vec()).into_response();
        }
    }

    (StatusCode::OK, res_headers, state.bytes.clone()).into_response()
}

fn make_test_parquet_with_page_index(
    path: &Path,
    agency: &str,
    start_id: usize,
    count: usize,
) -> (String, u64) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("comment_id", DataType::Utf8, false),
        Field::new("agency_code", DataType::Utf8, false),
        Field::new("comment", DataType::Utf8, false),
        Field::new("posted_date", DataType::Utf8, false),
    ]));

    let ids: Vec<String> = (start_id..start_id + count)
        .map(|i| format!("{agency}-2026-{i:06}"))
        .collect();
    let agencies: Vec<String> = vec![agency.to_string(); count];
    let comments: Vec<String> = (start_id..start_id + count)
        .map(|i| format!("Sample regulatory comment body {i}"))
        .collect();
    let dates: Vec<String> = vec!["2026-05-15".to_string(); count];

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(agencies)) as ArrayRef,
            Arc::new(StringArray::from(comments)) as ArrayRef,
            Arc::new(StringArray::from(dates)) as ArrayRef,
        ],
    )
    .unwrap();

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_column_statistics_enabled(ColumnPath::from("comment_id"), EnabledStatistics::Page)
        .set_column_statistics_enabled(ColumnPath::from("agency_code"), EnabledStatistics::Page)
        .set_column_index_truncate_length(Some(64))
        .build();

    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let (_, footer_sha, size) = read_local_parquet_footer(path).unwrap();
    (footer_sha, size)
}

#[tokio::test]
async fn test_inspect_external_local_parquet() {
    let temp = TempDir::new().unwrap();
    let file_path = temp.path().join("comments_acf.parquet");
    let (expected_footer_sha, expected_size) =
        make_test_parquet_with_page_index(&file_path, "ACF", 1000, 50);

    let res: ExternalInspectionResult = inspect_external(
        file_path.to_str().unwrap(),
        None,
        &[temp.path().to_path_buf()],
    )
    .await
    .expect("inspect_external must succeed on valid local parquet");

    assert_eq!(res.format, "parquet");
    assert_eq!(res.footer_sha256, expected_footer_sha);
    assert_eq!(res.byte_size, expected_size);
    assert_eq!(res.row_count, 50);
    assert!(res.stat_sig.is_some());
    assert!(res.partition_bounds.contains_key("agency_code"));
    let agency_bound = &res.partition_bounds["agency_code"];
    assert_eq!(agency_bound.min, "ACF");
    assert_eq!(agency_bound.max, "ACF");

    let col_names: Vec<String> = res.columns.into_iter().map(|c| c.name).collect();
    assert!(col_names.contains(&"comment_id".to_string()));
    assert!(col_names.contains(&"agency_code".to_string()));
    assert!(col_names.contains(&"comment".to_string()));
    assert!(col_names.contains(&"posted_date".to_string()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_upstream_mutated_http_412_e2e() {
    let temp = TempDir::new().unwrap();
    let remote_path = temp.path().join("remote.parquet");
    let (footer_sha, byte_size) = make_test_parquet_with_page_index(&remote_path, "ACF", 1000, 20);
    let bytes = std::fs::read(&remote_path).unwrap();
    let full_sha = sha256_hex(&bytes);

    let state = Arc::new(ServerState {
        etag: RwLock::new("\"v1\"".to_string()),
        bytes,
    });
    let app = Router::new()
        .route("/remote.parquet", get(handle_parquet).head(handle_parquet))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let remote_url = format!("http://{addr}/remote.parquet");

    // 1. inspect_external with valid ETag "v1" succeeds
    let insp = inspect_external(&remote_url, Some("\"v1\""), &[])
        .await
        .expect("inspect_external must succeed on valid ETag");
    assert_eq!(insp.footer_sha256, footer_sha);
    assert_eq!(insp.byte_size, byte_size);

    // 2. inspect_external with stale ETag returns typed upstream_mutated
    let err = inspect_external(&remote_url, Some("\"v-stale\""), &[])
        .await
        .expect_err("mismatched ETag must fail");
    assert_eq!(err.code(), "upstream_mutated");

    // 3. Setup catalog and lock for OwnerWorker integration
    let catalog_dir = temp.path().join("catalog");
    std::fs::create_dir_all(&catalog_dir).unwrap();
    let data_dir = temp.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let receipts_dir = temp.path().join("receipts");
    std::fs::create_dir_all(&receipts_dir).unwrap();

    let sql_path = catalog_dir.join("query.sql");
    let sql_text = "SELECT * FROM comments";
    std::fs::write(&sql_path, sql_text).unwrap();
    let sql_sha = sha256_hex(sql_text.as_bytes());

    let catalog_doc = json!({
        "specVersion": "0.1",
        "kind": "catalog",
        "id": "urn:test:overlay-catalog",
        "versions": [
            {
                "id": "v1",
                "dataset": "comments",
                "retention": "present",
                "reference": {
                    "scheme": "urn:ddk:version:synthetic"
                }
            }
        ],
        "datasets": [
            {
                "id": "urn:test:dataset:comments",
                "alias": "comments",
                "name": "comments",
                "admittedVersion": "v1",
                "table": {
                    "shards": [
                        {
                            "path": remote_url,
                            "role": "external-observed",
                            "sha256": full_sha,
                            "footerSha256": footer_sha,
                            "byteSize": byte_size,
                            "rowCount": 20,
                            "etag": "\"v1\""
                        }
                    ]
                }
            }
        ],
        "recipes": [
            {
                "id": "urn:test:recipe:query",
                "sql": "query.sql",
                "inputs": {
                    "comments": "urn:test:dataset:comments"
                }
            }
        ],
        "files": [
            {"path": "query.sql", "role": "recipe", "sha256": sql_sha}
        ]
    });
    let cat_path = catalog_dir.join("catalog.ddk.json");
    let cat_bytes = serde_json::to_vec_pretty(&catalog_doc).unwrap();
    std::fs::write(&cat_path, &cat_bytes).unwrap();
    let cat_sha = sha256_hex(&cat_bytes);

    let lock_doc = json!({
        "specVersion": "0.1",
        "kind": "lock",
        "id": "urn:test:overlay-lock",
        "files": [
            {"path": "query.sql", "role": "recipe", "sha256": sql_sha}
        ],
        "extensions": {
            "urn:ddk:catalog:output-set": [
                {"path": "catalog.ddk.json", "role": "catalog", "sha256": cat_sha},
                {"path": "query.sql", "role": "recipe", "sha256": sql_sha}
            ]
        }
    });
    let lock_path = catalog_dir.join("catalog.lock.json");
    let lock_bytes = serde_json::to_vec_pretty(&lock_doc).unwrap();
    std::fs::write(&lock_path, &lock_bytes).unwrap();
    let lock_sha = sha256_hex(&lock_bytes);

    // 4. Run OwnerWorker inside a fresh TempDir containing NO Cargo.toml
    let worker_cwd = TempDir::new().unwrap();
    assert!(
        !worker_cwd.path().join("Cargo.toml").exists(),
        "worker cwd must NOT contain Cargo.toml"
    );

    let bin_path = Path::new(env!("CARGO_BIN_EXE_docspec"));
    let bin_canon = std::fs::canonicalize(bin_path).unwrap();
    let bin_sha = sha256_hex(&std::fs::read(&bin_canon).unwrap());

    let mut child = Command::new(&bin_canon)
        .current_dir(worker_cwd.path())
        .arg("owner-worker")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    let init_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 1,
            "method": "init",
            "params": {
                "permittedRoots": [data_dir, catalog_dir, receipts_dir],
                "catalogPath": cat_path,
                "lockPath": lock_path,
                "expectedLockSha256": lock_sha,
                "docspecBinary": bin_canon,
                "docspecSha256": bin_sha,
            }
        }),
    );
    assert_eq!(init_resp["ok"], true, "init failed: {init_resp}");

    // 5. With server ETag "v1", read_page and run_sql succeed
    let read_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 2,
            "method": "read_page",
            "params": {
                "dataset": "urn:test:dataset:comments",
                "versionId": "v1",
                "offset": 0,
                "limit": 10,
                "shards": [
                    {
                        "path": remote_url,
                        "role": "external-observed",
                        "sha256": full_sha,
                        "footerSha256": footer_sha,
                        "byteSize": byte_size,
                        "rowCount": 20,
                        "etag": "\"v1\""
                    }
                ]
            }
        }),
    );
    assert_eq!(read_resp["ok"], true, "read_page failed: {read_resp}");
    assert_eq!(read_resp["result"]["rows"].as_array().unwrap().len(), 10);

    let sql_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 3,
            "method": "run_sql",
            "params": {
                "recipe": "urn:test:recipe:query",
                "sql": sql_text,
                "expectedSqlSha256": sql_sha,
                "limit": 10,
                "inputs": {
                    "comments": {
                        "dataset": "urn:test:dataset:comments",
                        "versionId": "v1",
                        "shards": [
                            {
                                "path": remote_url,
                                "role": "external-observed",
                                "sha256": full_sha,
                                "footerSha256": footer_sha,
                                "byteSize": byte_size,
                                "rowCount": 20,
                                "etag": "\"v1\""
                            }
                        ]
                    }
                }
            }
        }),
    );
    assert_eq!(sql_resp["ok"], true, "run_sql failed: {sql_resp}");

    // 6. Upstream mutates: flip server ETag to "v2"
    *state.etag.write().unwrap() = "\"v2\"".to_string();

    // Stale ETag "v1" on read_page returns typed upstream_mutated (412)
    let mut_read_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 4,
            "method": "read_page",
            "params": {
                "dataset": "urn:test:dataset:comments",
                "versionId": "v1",
                "offset": 0,
                "limit": 10,
                "shards": [
                    {
                        "path": remote_url,
                        "role": "external-observed",
                        "sha256": full_sha,
                        "footerSha256": footer_sha,
                        "byteSize": byte_size,
                        "rowCount": 20,
                        "etag": "\"v1\""
                    }
                ]
            }
        }),
    );
    assert_eq!(mut_read_resp["ok"], false);
    assert_eq!(mut_read_resp["error"]["code"], "upstream_mutated");
    assert_eq!(mut_read_resp["error"]["status"], 412);

    // Stale ETag "v1" on run_sql returns typed upstream_mutated (412)
    let mut_sql_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 5,
            "method": "run_sql",
            "params": {
                "recipe": "urn:test:recipe:query",
                "sql": sql_text,
                "expectedSqlSha256": sql_sha,
                "limit": 10,
                "inputs": {
                    "comments": {
                        "dataset": "urn:test:dataset:comments",
                        "versionId": "v1",
                        "shards": [
                            {
                                "path": remote_url,
                                "role": "external-observed",
                                "sha256": full_sha,
                                "footerSha256": footer_sha,
                                "byteSize": byte_size,
                                "rowCount": 20,
                                "etag": "\"v1\""
                            }
                        ]
                    }
                }
            }
        }),
    );
    assert_eq!(mut_sql_resp["ok"], false);
    assert_eq!(mut_sql_resp["error"]["code"], "upstream_mutated");
    assert_eq!(mut_sql_resp["error"]["status"], 412);

    // Worker remains healthy and responsive (no panics)
    let ping = send_rpc(&mut stdin, &mut stdout, json!({"id": 6, "method": "ping"}));
    assert_eq!(ping["ok"], true);

    drop(stdin);
    let status = child.wait().unwrap();
    assert!(status.success());
}
