// Rust guideline compliant 2026-02-21
//! Integration tests for bounded Parquet RowSelection, page decoding,
//! diagnostic telemetry counters, and authoritative admitted version contracts
//! in `docspec owner-worker` (dr-agq0, ddk-eu0k).

use arrow::{
    array::{ArrayRef, Decimal128Array, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
};

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn sha256_file_hex(path: &Path) -> String {
    sha256_hex(&std::fs::read(path).unwrap())
}

fn send_rpc(
    stdin: &mut std::process::ChildStdin,
    stdout: &mut BufReader<std::process::ChildStdout>,
    req: Value,
) -> Value {
    let line = format!("{}\n", serde_json::to_string(&req).unwrap());
    stdin.write_all(line.as_bytes()).unwrap();
    stdin.flush().unwrap();
    let mut resp_line = String::new();
    stdout.read_line(&mut resp_line).unwrap();
    serde_json::from_str(&resp_line).unwrap()
}

fn write_test_parquet(
    path: &Path,
    row_count: usize,
    rows_per_group: Option<usize>,
    page_row_limit: Option<usize>,
) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
        Field::new("amount", DataType::Decimal128(38, 4), false),
    ]));

    let ids: Vec<i64> = (0..row_count as i64).collect();
    let labels: Vec<String> = (0..row_count).map(|i| format!("row-{i:06}")).collect();
    let amounts: Vec<i128> = (0..row_count as i128).map(|i| i * 10000 + 5000).collect();

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from_iter_values(labels)) as ArrayRef,
            Arc::new(
                Decimal128Array::from(amounts)
                    .with_precision_and_scale(38, 4)
                    .unwrap(),
            ) as ArrayRef,
        ],
    )
    .unwrap();

    let mut props_builder = WriterProperties::builder();
    if let Some(rpg) = rows_per_group {
        props_builder = props_builder.set_max_row_group_row_count(Some(rpg));
    }
    if let Some(prl) = page_row_limit {
        props_builder = props_builder.set_data_page_row_count_limit(prl);
    }
    let props = props_builder.build();

    let file = File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn spawn_test_worker(
    catalog_dir: &Path,
    data_dir: &Path,
    receipts_dir: Option<&Path>,
    catalog_doc: &Value,
    lock_doc: &Value,
) -> (
    std::process::Child,
    std::process::ChildStdin,
    BufReader<std::process::ChildStdout>,
) {
    let catalog_path = catalog_dir.join("catalog.ddk.json");
    let catalog_bytes = serde_json::to_vec_pretty(catalog_doc).unwrap();
    std::fs::write(&catalog_path, &catalog_bytes).unwrap();
    let catalog_sha = sha256_hex(&catalog_bytes);

    let mut lock_doc_obj = lock_doc.clone();
    if let Some(files) = lock_doc_obj.get_mut("files").and_then(Value::as_array_mut)
        && !files
            .iter()
            .any(|e| e.get("role").and_then(Value::as_str) == Some("catalog"))
    {
        files.push(json!({
            "path": "catalog.ddk.json",
            "role": "catalog",
            "sha256": catalog_sha,
        }));
    }

    let lock_path = catalog_dir.join("catalog.lock.json");
    let lock_bytes = serde_json::to_vec_pretty(&lock_doc_obj).unwrap();
    std::fs::write(&lock_path, &lock_bytes).unwrap();
    let lock_sha = sha256_hex(&lock_bytes);

    let bin_path = Path::new(env!("CARGO_BIN_EXE_docspec"));
    let bin_canon = std::fs::canonicalize(bin_path).unwrap();
    let bin_sha = sha256_file_hex(&bin_canon);

    let mut child = Command::new(bin_path)
        .arg("owner-worker")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    let mut permitted_roots = vec![
        std::fs::canonicalize(data_dir).unwrap(),
        std::fs::canonicalize(catalog_dir).unwrap(),
    ];
    if let Some(r) = receipts_dir {
        std::fs::create_dir_all(r).unwrap();
        permitted_roots.push(std::fs::canonicalize(r).unwrap());
    }

    let mut init_params = json!({
        "permittedRoots": permitted_roots,
        "catalogPath": catalog_path,
        "lockPath": lock_path,
        "expectedLockSha256": lock_sha,
        "docspecBinary": bin_canon,
        "docspecSha256": bin_sha,
    });
    if let Some(r) = receipts_dir {
        init_params["retainReceiptsDir"] = json!(r);
    }

    let init_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 1,
            "method": "init",
            "params": init_params,
        }),
    );
    assert_eq!(init_resp["ok"], true, "init failed: {init_resp}");

    (child, stdin, stdout)
}

#[test]
fn test_owner_mid_file_page_read_single_large_row_group_bounds_decoding() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("data");
    let catalog_dir = root.path().join("catalog");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&catalog_dir).unwrap();

    // 5,000 rows in 1 single row group, but page_row_limit = 100 -> ~50 data pages per column!
    let parquet_path = data_dir.join("single_large_rg.parquet");
    write_test_parquet(&parquet_path, 5000, None, Some(100));
    let file_sha = sha256_file_hex(&parquet_path);
    let file_len = std::fs::metadata(&parquet_path).unwrap().len();

    let catalog_doc = json!({
        "specVersion": "0.1",
        "kind": "catalog",
        "id": "urn:test:catalog:single-large",
        "version": "1.0.0",
        "datasets": [{"id": "urn:ds:items", "alias": "items"}],
        "versions": [{
            "id": "urn:ver:items:1",
            "dataset": "items",
            "retention": "present",
            "reference": {
                "scheme": "urn:ddk:version:local-file-sha256",
                "value": {
                    "location": parquet_path,
                    "sha256": file_sha,
                }
            }
        }],
    });
    let lock_doc = json!({
        "specVersion": "0.1",
        "kind": "lock",
        "id": "urn:test:catalog:single-large:lock",
        "files": [{
            "path": parquet_path,
            "role": "data",
            "sha256": file_sha,
            "byteSize": file_len,
            "identity": "urn:ver:items:1"
        }]
    });

    let (mut child, mut stdin, mut stdout) =
        spawn_test_worker(&catalog_dir, &data_dir, None, &catalog_doc, &lock_doc);

    // Read mid-file page: offset = 2550, limit = 10
    let page_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 10,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len,
                    "rowCount": 5000,
                    "rowRange": [0, 5000]
                }],
                "offset": 2550,
                "limit": 10,
            }
        }),
    );

    assert_eq!(page_resp["ok"], true, "page_resp failed: {page_resp}");
    let res = &page_resp["result"];
    assert_eq!(res["total"], 5000);
    assert_eq!(res["hasMore"], true);
    assert_eq!(
        res["rowPositions"],
        json!([2550, 2551, 2552, 2553, 2554, 2555, 2556, 2557, 2558, 2559])
    );

    let rows = res["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 10);
    for (i, row) in rows.iter().enumerate() {
        let expected_id = 2550 + i;
        assert_eq!(row["id"], json!({ "$number": expected_id.to_string() }));
        assert_eq!(row["label"], json!(format!("row-{expected_id:06}")));
        let expected_amt = format!("{}.5000", expected_id);
        assert_eq!(row["amount"], json!({ "$number": expected_amt }));
    }

    // Verify diagnostic counters prove bounded decoding!
    let telemetry = &res["telemetry"];
    assert_eq!(telemetry["rowGroupsRead"], 1);
    assert_eq!(telemetry["totalRowGroups"], 1);
    // Crucial: rowsDecoded MUST be 10, NOT 2560! Preceding rows were NOT decoded.
    assert_eq!(
        telemetry["rowsDecoded"], 10,
        "rowsDecoded must equal requested limit, not all preceding rows!"
    );
    // pagesScanned should be bounded to the overlapping page(s): ~1 page per column (3 columns = 3 pages)
    let pages_scanned = telemetry["pagesScanned"].as_u64().unwrap();
    assert!(
        pages_scanned <= 6,
        "pagesScanned ({pages_scanned}) must be small, not scanning all 150 pages!"
    );
    let bytes_scanned = telemetry["bytesScanned"].as_u64().unwrap();
    assert!(
        bytes_scanned > 0 && bytes_scanned < file_len,
        "bytesScanned ({bytes_scanned}) must be bounded to overlapping pages, less than file_len ({file_len})"
    );

    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn test_owner_row_group_pruning_and_boundary_spans() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("data");
    let catalog_dir = root.path().join("catalog");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&catalog_dir).unwrap();

    // 5,000 rows across 5 row groups of 1,000 rows each
    let parquet_path = data_dir.join("multi_rg.parquet");
    write_test_parquet(&parquet_path, 5000, Some(1000), Some(200));
    let file_sha = sha256_file_hex(&parquet_path);
    let file_len = std::fs::metadata(&parquet_path).unwrap().len();

    let catalog_doc = json!({
        "specVersion": "0.1",
        "kind": "catalog",
        "id": "urn:test:catalog:multi-rg",
        "version": "1.0.0",
        "datasets": [{"id": "urn:ds:items", "alias": "items"}],
        "versions": [{
            "id": "urn:ver:items:1",
            "dataset": "items",
            "retention": "present",
        }],
    });
    let lock_doc = json!({
        "specVersion": "0.1",
        "kind": "lock",
        "id": "urn:test:catalog:multi-rg:lock",
        "files": []
    });

    let (mut child, mut stdin, mut stdout) =
        spawn_test_worker(&catalog_dir, &data_dir, None, &catalog_doc, &lock_doc);

    // 1. Read inside row group 2 (rows 2000..3000): offset = 2400, limit = 20
    let page1 = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 21,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len,
                    "rowCount": 5000,
                    "rowRange": [0, 5000]
                }],
                "offset": 2400,
                "limit": 20,
            }
        }),
    );
    assert_eq!(page1["ok"], true);
    assert_eq!(page1["result"]["telemetry"]["rowGroupsRead"], 1);
    assert_eq!(page1["result"]["telemetry"]["totalRowGroups"], 5);
    assert_eq!(page1["result"]["telemetry"]["rowsDecoded"], 20);
    assert_eq!(page1["result"]["rows"].as_array().unwrap().len(), 20);
    assert_eq!(page1["result"]["rowPositions"].as_array().unwrap()[0], 2400);
    assert_eq!(
        page1["result"]["rowPositions"].as_array().unwrap()[19],
        2419
    );

    // 2. Read spanning across row group boundary: offset = 1990, limit = 20
    // (10 rows in RG 1: 1990..2000, 10 rows in RG 2: 2000..2010)
    let page2 = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 22,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len,
                    "rowCount": 5000,
                    "rowRange": [0, 5000]
                }],
                "offset": 1990,
                "limit": 20,
            }
        }),
    );
    assert_eq!(page2["ok"], true);
    assert_eq!(page2["result"]["telemetry"]["rowGroupsRead"], 2);
    assert_eq!(page2["result"]["telemetry"]["totalRowGroups"], 5);
    assert_eq!(page2["result"]["telemetry"]["rowsDecoded"], 20);
    let rows2 = page2["result"]["rows"].as_array().unwrap();
    assert_eq!(rows2.len(), 20);
    assert_eq!(page2["result"]["rowPositions"].as_array().unwrap()[0], 1990);
    assert_eq!(
        page2["result"]["rowPositions"].as_array().unwrap()[19],
        2009
    );
    assert_eq!(rows2[0]["id"], json!({ "$number": "1990" }));
    assert_eq!(rows2[9]["id"], json!({ "$number": "1999" }));
    assert_eq!(rows2[10]["id"], json!({ "$number": "2000" }));
    assert_eq!(rows2[19]["id"], json!({ "$number": "2009" }));

    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn test_owner_multi_shard_pruning_and_boundary() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("data");
    let catalog_dir = root.path().join("catalog");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&catalog_dir).unwrap();

    let shard0_path = data_dir.join("shard0.parquet");
    let shard1_path = data_dir.join("shard1.parquet");
    let shard2_path = data_dir.join("shard2.parquet");

    write_test_parquet(&shard0_path, 100, Some(50), Some(25));
    write_test_parquet(&shard1_path, 100, Some(50), Some(25));
    write_test_parquet(&shard2_path, 100, Some(50), Some(25));

    let s0_sha = sha256_file_hex(&shard0_path);
    let s1_sha = sha256_file_hex(&shard1_path);
    let s2_sha = sha256_file_hex(&shard2_path);
    let s0_len = std::fs::metadata(&shard0_path).unwrap().len();
    let s1_len = std::fs::metadata(&shard1_path).unwrap().len();
    let s2_len = std::fs::metadata(&shard2_path).unwrap().len();

    let shards_spec = json!([
        {
            "path": shard0_path,
            "sha256": s0_sha,
            "byteSize": s0_len,
            "rowCount": 100,
            "rowRange": [0, 100]
        },
        {
            "path": shard1_path,
            "sha256": s1_sha,
            "byteSize": s1_len,
            "rowCount": 100,
            "rowRange": [100, 200]
        },
        {
            "path": shard2_path,
            "sha256": s2_sha,
            "byteSize": s2_len,
            "rowCount": 100,
            "rowRange": [200, 300]
        }
    ]);

    let catalog_doc = json!({
        "specVersion": "0.1",
        "kind": "catalog",
        "id": "urn:test:catalog:multi-shard",
        "version": "1.0.0",
        "datasets": [{"id": "urn:ds:items", "alias": "items"}],
        "versions": [],
    });
    let lock_doc = json!({
        "specVersion": "0.1",
        "kind": "lock",
        "id": "urn:test:catalog:multi-shard:lock",
        "files": []
    });

    let (mut child, mut stdin, mut stdout) =
        spawn_test_worker(&catalog_dir, &data_dir, None, &catalog_doc, &lock_doc);

    // Read within shard 1: offset = 125, limit = 10
    let page1 = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 31,
            "method": "read_page",
            "params": {
                "shards": shards_spec,
                "offset": 125,
                "limit": 10,
            }
        }),
    );
    assert_eq!(page1["ok"], true);
    assert_eq!(page1["result"]["total"], 300);
    assert_eq!(page1["result"]["telemetry"]["rowsDecoded"], 10);
    assert_eq!(
        page1["result"]["rowPositions"],
        json!([125, 126, 127, 128, 129, 130, 131, 132, 133, 134])
    );

    // Read spanning across shard 0 and shard 1: offset = 95, limit = 10
    let page2 = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 32,
            "method": "read_page",
            "params": {
                "shards": shards_spec,
                "offset": 95,
                "limit": 10,
            }
        }),
    );
    assert_eq!(page2["ok"], true);
    assert_eq!(page2["result"]["telemetry"]["rowsDecoded"], 10);
    assert_eq!(
        page2["result"]["rowPositions"],
        json!([95, 96, 97, 98, 99, 100, 101, 102, 103, 104])
    );

    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn test_owner_authoritative_admitted_version_and_skip_rehash() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("data");
    let catalog_dir = root.path().join("catalog");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&catalog_dir).unwrap();

    let parquet_path = data_dir.join("admitted.parquet");
    write_test_parquet(&parquet_path, 500, Some(250), Some(100));
    let file_sha = sha256_file_hex(&parquet_path);
    let file_len = std::fs::metadata(&parquet_path).unwrap().len();

    let catalog_doc = json!({
        "specVersion": "0.1",
        "kind": "catalog",
        "id": "urn:test:catalog:admitted",
        "version": "1.0.0",
        "datasets": [{"id": "urn:ds:items", "alias": "items"}],
        "versions": [{
            "id": "urn:ver:items:admitted:1",
            "dataset": "items",
            "retention": "present",
            "reference": {
                "scheme": "urn:ddk:version:local-file-sha256",
                "value": {
                    "location": parquet_path,
                    "sha256": file_sha,
                }
            }
        }],
    });
    let lock_doc = json!({
        "specVersion": "0.1",
        "kind": "lock",
        "id": "urn:test:catalog:admitted:lock",
        "files": [{
            "path": parquet_path,
            "role": "data",
            "sha256": file_sha,
            "byteSize": file_len,
            "identity": "urn:ver:items:admitted:1"
        }]
    });

    let (mut child, mut stdin, mut stdout) =
        spawn_test_worker(&catalog_dir, &data_dir, None, &catalog_doc, &lock_doc);

    // 4a. External / un-admitted read with tiny verifyDigestMaxBytes=50 (< file_len) is refused with 413 adapter_budget
    let unadmitted_refused = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 41,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len,
                    "rowCount": 500,
                    "rowRange": [0, 500]
                }],
                "offset": 0,
                "limit": 10,
                "verifyDigestMaxBytes": 50,
            }
        }),
    );
    assert_eq!(unadmitted_refused["ok"], false);
    assert_eq!(unadmitted_refused["error"]["code"], "adapter_budget");
    assert_eq!(unadmitted_refused["error"]["status"], 413);

    // 4b. With authoritative admittedVersion: true, it skips rehash and succeeds under the same verifyDigestMaxBytes!
    let admitted_ok = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 42,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len,
                    "rowCount": 500,
                    "rowRange": [0, 500],
                    "admittedVersion": true,
                }],
                "offset": 0,
                "limit": 10,
                "verifyDigestMaxBytes": 50,
            }
        }),
    );
    assert_eq!(admitted_ok["ok"], true, "admitted_ok failed: {admitted_ok}");
    assert_eq!(admitted_ok["result"]["rows"].as_array().unwrap().len(), 10);

    // 4c. Top-level skipRehash: true also succeeds
    let skip_rehash_ok = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 43,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len,
                    "rowCount": 500,
                    "rowRange": [0, 500],
                }],
                "offset": 0,
                "limit": 10,
                "skipRehash": true,
                "verifyDigestMaxBytes": 50,
            }
        }),
    );
    assert_eq!(skip_rehash_ok["ok"], true);

    // 4d. Changed file / wrong byteSize is refused with 409 integrity_mismatch even with admittedVersion
    let bad_size_refused = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 44,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len + 10,
                    "rowCount": 500,
                    "rowRange": [0, 500],
                    "admittedVersion": true,
                }],
                "offset": 0,
                "limit": 10,
            }
        }),
    );
    assert_eq!(bad_size_refused["ok"], false);
    assert_eq!(bad_size_refused["error"]["code"], "integrity_mismatch");
    assert_eq!(bad_size_refused["error"]["status"], 409);

    // 4e. Wrong digest is refused with 409 integrity_mismatch even with admittedVersion
    let wrong_digest_refused = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 45,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": "0".repeat(64),
                    "byteSize": file_len,
                    "rowCount": 500,
                    "rowRange": [0, 500],
                    "admittedVersion": true,
                }],
                "offset": 0,
                "limit": 10,
            }
        }),
    );
    assert_eq!(wrong_digest_refused["ok"], false);
    assert_eq!(wrong_digest_refused["error"]["code"], "integrity_mismatch");
    assert_eq!(wrong_digest_refused["error"]["status"], 409);

    // 4f. Unknown versionId is refused with 409 binding_mismatch
    let unknown_ver_refused = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 46,
            "method": "read_page",
            "params": {
                "versionId": "urn:ver:items:does-not-exist",
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len,
                    "rowCount": 500,
                    "rowRange": [0, 500],
                }],
                "offset": 0,
                "limit": 10,
            }
        }),
    );
    assert_eq!(unknown_ver_refused["ok"], false);
    assert_eq!(unknown_ver_refused["error"]["code"], "binding_mismatch");
    assert_eq!(unknown_ver_refused["error"]["status"], 409);

    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn test_owner_read_page_receipt_retention() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("data");
    let catalog_dir = root.path().join("catalog");
    let receipts_dir = root.path().join("receipts");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&catalog_dir).unwrap();
    std::fs::create_dir_all(&receipts_dir).unwrap();

    let parquet_path = data_dir.join("receipt_test.parquet");
    write_test_parquet(&parquet_path, 200, Some(100), Some(50));
    let file_sha = sha256_file_hex(&parquet_path);
    let file_len = std::fs::metadata(&parquet_path).unwrap().len();

    let catalog_doc = json!({
        "specVersion": "0.1",
        "kind": "catalog",
        "id": "urn:test:catalog:receipts",
        "version": "1.0.0",
        "datasets": [{"id": "urn:ds:items", "alias": "items"}],
        "versions": [],
    });
    let lock_doc = json!({
        "specVersion": "0.1",
        "kind": "lock",
        "id": "urn:test:catalog:receipts:lock",
        "files": []
    });

    let (mut child, mut stdin, mut stdout) = spawn_test_worker(
        &catalog_dir,
        &data_dir,
        Some(&receipts_dir),
        &catalog_doc,
        &lock_doc,
    );

    let page_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 51,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len,
                    "rowCount": 200,
                    "rowRange": [0, 200]
                }],
                "offset": 50,
                "limit": 15,
            }
        }),
    );

    assert_eq!(page_resp["ok"], true);
    let res = &page_resp["result"];
    let record = &res["record"];
    assert!(
        record.is_object(),
        "record must be present when retainReceiptsDir is configured"
    );
    let receipt_path_str = record["path"].as_str().unwrap();
    let receipt_sha_str = record["sha256"].as_str().unwrap();

    let receipt_bytes = std::fs::read(receipt_path_str).unwrap();
    assert_eq!(sha256_hex(&receipt_bytes), receipt_sha_str);

    let receipt_json: Value = serde_json::from_slice(&receipt_bytes).unwrap();
    assert_eq!(receipt_json["kind"], "docspec-owner-read-receipt");
    assert_eq!(receipt_json["offset"], 50);
    assert_eq!(receipt_json["limit"], 15);
    assert_eq!(receipt_json["returned"], 15);
    assert_eq!(receipt_json["total"], 200);
    assert_eq!(receipt_json["telemetry"]["rowsDecoded"], 15);
    assert_eq!(receipt_json["telemetry"]["rowGroupsRead"], 1);

    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn test_owner_read_page_boundary_and_empty_conditions() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("data");
    let catalog_dir = root.path().join("catalog");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&catalog_dir).unwrap();

    let parquet_path = data_dir.join("boundary.parquet");
    write_test_parquet(&parquet_path, 100, Some(50), Some(25));
    let file_sha = sha256_file_hex(&parquet_path);
    let file_len = std::fs::metadata(&parquet_path).unwrap().len();

    let catalog_doc = json!({
        "specVersion": "0.1",
        "kind": "catalog",
        "id": "urn:test:catalog:boundary",
        "version": "1.0.0",
        "datasets": [{"id": "urn:ds:items", "alias": "items"}],
        "versions": [],
    });
    let lock_doc = json!({
        "specVersion": "0.1",
        "kind": "lock",
        "id": "urn:test:catalog:boundary:lock",
        "files": []
    });

    let (mut child, mut stdin, mut stdout) =
        spawn_test_worker(&catalog_dir, &data_dir, None, &catalog_doc, &lock_doc);

    // Read offset >= total (offset 100 on 100-row file)
    let empty_page = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 61,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len,
                    "rowCount": 100,
                    "rowRange": [0, 100]
                }],
                "offset": 100,
                "limit": 10,
            }
        }),
    );
    assert_eq!(empty_page["ok"], true);
    assert_eq!(empty_page["result"]["rows"], json!([]));
    assert_eq!(empty_page["result"]["rowPositions"], json!([]));
    assert_eq!(empty_page["result"]["hasMore"], false);

    // Read partial tail: offset 95, limit 10 -> returns 5 rows
    let tail_page = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 62,
            "method": "read_page",
            "params": {
                "shards": [{
                    "path": parquet_path,
                    "sha256": file_sha,
                    "byteSize": file_len,
                    "rowCount": 100,
                    "rowRange": [0, 100]
                }],
                "offset": 95,
                "limit": 10,
            }
        }),
    );
    assert_eq!(tail_page["ok"], true);
    assert_eq!(tail_page["result"]["rows"].as_array().unwrap().len(), 5);
    assert_eq!(
        tail_page["result"]["rowPositions"],
        json!([95, 96, 97, 98, 99])
    );
    assert_eq!(tail_page["result"]["hasMore"], false);

    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn test_admitted_version_refuses_unpinned_wrong_version_and_prevents_cache_poisoning() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("data");
    let catalog_dir = root.path().join("catalog");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&catalog_dir).unwrap();

    let p1 = data_dir.join("pinned.parquet");
    let p2 = data_dir.join("unpinned.parquet");
    let p_forged = data_dir.join("forged.parquet");
    write_test_parquet(&p1, 10, None, None);
    write_test_parquet(&p2, 10, None, None);
    write_test_parquet(&p_forged, 10, None, None);

    let sha1 = sha256_file_hex(&p1);
    let len1 = std::fs::metadata(&p1).unwrap().len();
    let sha2 = sha256_file_hex(&p2);
    let len2 = std::fs::metadata(&p2).unwrap().len();
    let len_forged = std::fs::metadata(&p_forged).unwrap().len();
    let forged_sha = "a".repeat(64);

    let catalog_doc = json!({
        "specVersion": "0.1",
        "kind": "catalog",
        "id": "urn:test:catalog:blocker1",
        "version": "1.0.0",
        "datasets": [{"id": "urn:ds:items", "alias": "items"}],
        "versions": [
            {
                "id": "urn:ver:items:1",
                "dataset": "items",
                "retention": "present",
                "reference": {
                    "scheme": "urn:ddk:version:local-file-sha256",
                    "value": { "location": p1, "sha256": sha1 }
                }
            },
            {
                "id": "urn:ver:items:2",
                "dataset": "items",
                "retention": "present",
                "reference": {
                    "scheme": "urn:ddk:version:local-file-sha256",
                    "value": { "location": p2, "sha256": sha2 }
                }
            },
            {
                "id": "urn:ver:items:forged",
                "dataset": "items",
                "retention": "present",
                "reference": { "scheme": "urn:ddk:version:synthetic" }
            }
        ],
        "representations": [{
            "id": "urn:rep:items:forged:parquet",
            "version": "urn:ver:items:forged",
            "format": "parquet",
            "members": [{ "location": p_forged, "sha256": forged_sha, "byteSize": len_forged }]
        }]
    });
    let catalog_bytes = serde_json::to_vec_pretty(&catalog_doc).unwrap();
    let catalog_sha = sha256_bytes_hex(&catalog_bytes);
    let lock_doc = json!({
        "specVersion": "0.1",
        "kind": "lock",
        "id": "urn:test:catalog:blocker1:lock",
        "extensions": {
            "urn:ddk:catalog:output-set": [
                {
                    "path": "catalog.ddk.json",
                    "role": "catalog",
                    "sha256": catalog_sha
                },
                {
                    "path": p1,
                    "role": "data",
                    "sha256": sha1,
                    "byteSize": len1,
                    "identity": "urn:ver:items:1"
                },
                {
                    "path": p_forged,
                    "role": "data",
                    "sha256": forged_sha,
                    "byteSize": len_forged,
                    "identity": "urn:ver:items:forged"
                }
            ]
        },
        "files": []
    });

    let (mut child, mut stdin, mut stdout) =
        spawn_test_worker(&catalog_dir, &data_dir, None, &catalog_doc, &lock_doc);

    // 1. Unpinned shard with admittedVersion/skipRehash MUST be refused.
    let unpinned_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 10,
            "method": "read_page",
            "params": {
                "admittedVersion": true,
                "skipRehash": true,
                "versionId": "urn:ver:items:2",
                "shards": [{ "path": p2, "sha256": sha2, "byteSize": len2 }],
                "offset": 0,
                "limit": 5
            }
        }),
    );
    assert_eq!(
        unpinned_resp["ok"], false,
        "unpinned admitted read must fail"
    );

    // 2. Pinned shard under wrong versionId MUST be refused.
    let wrong_ver_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 11,
            "method": "read_page",
            "params": {
                "admittedVersion": true,
                "versionId": "urn:ver:items:2",
                "shards": [{ "path": p1, "sha256": sha1, "byteSize": len1 }],
                "offset": 0,
                "limit": 5
            }
        }),
    );
    assert_eq!(wrong_ver_resp["ok"], false, "wrong versionId must fail");

    // 3. Forged sha256 on p1 with skipRehash: true MUST fail lock check AND cannot poison cache.
    let bad_sha = "f".repeat(64);
    let forged_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 12,
            "method": "read_page",
            "params": {
                "skipRehash": true,
                "versionId": "urn:ver:items:1",
                "shards": [{ "path": p1, "sha256": bad_sha, "byteSize": len1 }],
                "offset": 0,
                "limit": 5
            }
        }),
    );
    assert_eq!(
        forged_resp["ok"], false,
        "forged sha with skipRehash must fail"
    );

    // 4. Even if lock had a stale/forged digest and admittedVersion: true used it via lock-only admission,
    // digest_cache MUST NOT be poisoned for subsequent non-admitted calls!
    let admitted_forged = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 13,
            "method": "read_page",
            "params": {
                "admittedVersion": true,
                "versionId": "urn:ver:items:forged",
                "shards": [{ "path": p_forged, "sha256": forged_sha, "byteSize": len_forged }],
                "offset": 0,
                "limit": 5
            }
        }),
    );
    assert_eq!(
        admitted_forged["ok"], true,
        "lock-pinned admitted read should pass: {admitted_forged}"
    );

    let non_admitted_after = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 14,
            "method": "read_page",
            "params": {
                "admittedVersion": false,
                "shards": [{ "path": p_forged, "sha256": forged_sha, "byteSize": len_forged }],
                "offset": 0,
                "limit": 5
            }
        }),
    );
    assert_eq!(
        non_admitted_after["ok"], false,
        "subsequent non-admitted call must rehash disk instead of trusting lock-only digest: {non_admitted_after}"
    );
    assert_eq!(non_admitted_after["error"]["code"], "integrity_mismatch");

    // 5. Admitted read with matching versionId + lock pin succeeds cleanly.
    let ok_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 15,
            "method": "read_page",
            "params": {
                "admittedVersion": true,
                "versionId": "urn:ver:items:1",
                "shards": [{ "path": p1, "sha256": sha1, "byteSize": len1 }],
                "offset": 0,
                "limit": 3
            }
        }),
    );
    assert_eq!(ok_resp["ok"], true, "valid admitted read failed: {ok_resp}");
    assert_eq!(ok_resp["result"]["rows"].as_array().unwrap().len(), 3);

    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn test_large_2048_shard_read_page_oob_receipts_zero_row_groups_and_missing_offset_index() {
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Compression;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::fs::File;
    use std::io::{BufRead, Write};
    use std::process::{Command, Stdio};
    use std::sync::Arc;

    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("data");
    let catalog_dir = root.path().join("catalog");
    let receipts_dir = root.path().join("receipts");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&catalog_dir).unwrap();

    // Verify pre-init oversized (>256 KiB) line is STILL rejected before init!
    {
        let bin_path = Path::new(env!("CARGO_BIN_EXE_docspec"));
        let mut child = Command::new(bin_path)
            .arg("owner-worker")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut pre_in = child.stdin.take().unwrap();
        let mut pre_out = std::io::BufReader::new(child.stdout.take().unwrap());
        let big_pad = "x".repeat(300 * 1024);
        let pre_req =
            format!("{{\"id\":1,\"method\":\"ping\",\"params\":{{\"pad\":\"{big_pad}\"}}}}\n");
        pre_in.write_all(pre_req.as_bytes()).unwrap();
        pre_in.flush().unwrap();
        let mut line = String::new();
        pre_out.read_line(&mut line).unwrap();
        let err_val: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(err_val["ok"], false);
        assert_eq!(err_val["error"]["status"], 413);
        drop(pre_in);
        let _ = child.wait();
    }

    // Create 2,048 hardlinked shards + 0-row Parquet + interior 0-row RG + missing-offset-index Parquet.
    let base_shard = data_dir.join("base_shard.parquet");
    write_test_parquet(&base_shard, 2, None, None);
    let base_sha = sha256_file_hex(&base_shard);
    let base_len = std::fs::metadata(&base_shard).unwrap().len();

    let empty_parquet = data_dir.join("empty.parquet");
    {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let file = File::create(&empty_parquet).unwrap();
        let writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.close().unwrap();
    }
    let empty_sha = sha256_file_hex(&empty_parquet);
    let empty_len = std::fs::metadata(&empty_parquet).unwrap().len();

    let interior_empty_rg_parquet = data_dir.join("interior_empty_rg.parquet");
    {
        let schema = Arc::new(parse_message_type("message schema { REQUIRED INT64 id; }").unwrap());
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .build(),
        );
        let file = File::create(&interior_empty_rg_parquet).unwrap();
        let mut fw = SerializedFileWriter::new(file, schema, props).unwrap();
        for chunk in [vec![0_i64, 1, 2, 3, 4], Vec::new(), vec![5_i64, 6, 7, 8, 9]] {
            let mut rg = fw.next_row_group().unwrap();
            let mut col = rg.next_column().unwrap().unwrap();
            if !chunk.is_empty() {
                col.typed::<Int64Type>()
                    .write_batch(&chunk, None, None)
                    .unwrap();
            }
            col.close().unwrap();
            rg.close().unwrap();
        }
        fw.close().unwrap();
    }
    let interior_sha = sha256_file_hex(&interior_empty_rg_parquet);
    let interior_len = std::fs::metadata(&interior_empty_rg_parquet).unwrap().len();

    let no_oi_parquet = data_dir.join("no_offset_index.parquet");
    {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let props = WriterProperties::builder()
            .set_offset_index_disabled(true)
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let file = File::create(&no_oi_parquet).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).unwrap();
        for start in [0_i64, 10_i64, 20_i64] {
            let ids: Vec<i64> = (start..start + 10).collect();
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))])
                .unwrap();
            writer.write(&batch).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
    }
    let no_oi_sha = sha256_file_hex(&no_oi_parquet);
    let no_oi_len = std::fs::metadata(&no_oi_parquet).unwrap().len();

    let mut lock_outputs = Vec::with_capacity(2051);
    let mut shards_2048 = Vec::with_capacity(2048);
    let shards_dir = data_dir.join("s2048");
    std::fs::create_dir_all(&shards_dir).unwrap();
    for i in 0..2048usize {
        let p = shards_dir.join(format!("part-{i:04}.parquet"));
        std::fs::hard_link(&base_shard, &p).unwrap();
        let start = i * 2;
        lock_outputs.push(json!({
            "path": p,
            "role": "data",
            "sha256": base_sha,
            "byteSize": base_len,
            "identity": "urn:ver:many:1"
        }));
        shards_2048.push(json!({
            "path": p,
            "sha256": base_sha,
            "byteSize": base_len,
            "rowCount": 2,
            "rowRange": [start, start + 2]
        }));
    }
    for (p, sha, len, vid) in [
        (&empty_parquet, &empty_sha, empty_len, "urn:ver:empty:1"),
        (
            &interior_empty_rg_parquet,
            &interior_sha,
            interior_len,
            "urn:ver:int0:1",
        ),
        (&no_oi_parquet, &no_oi_sha, no_oi_len, "urn:ver:nooi:1"),
    ] {
        lock_outputs.push(json!({
            "path": p,
            "role": "data",
            "sha256": sha,
            "byteSize": len,
            "identity": vid
        }));
    }

    let catalog_doc = json!({
        "specVersion": "0.1",
        "kind": "catalog",
        "id": "urn:test:catalog:warning4",
        "version": "1.0.0",
        "datasets": [{"id": "urn:ds:items", "alias": "items"}],
        "versions": [
            {"id": "urn:ver:many:1", "dataset": "items", "retention": "present", "reference": {"scheme": "urn:ddk:version:synthetic"}},
            {"id": "urn:ver:empty:1", "dataset": "items", "retention": "present", "reference": {"scheme": "urn:ddk:version:synthetic"}},
            {"id": "urn:ver:int0:1", "dataset": "items", "retention": "present", "reference": {"scheme": "urn:ddk:version:synthetic"}},
            {"id": "urn:ver:nooi:1", "dataset": "items", "retention": "present", "reference": {"scheme": "urn:ddk:version:synthetic"}}
        ]
    });
    let lock_doc = json!({
        "specVersion": "0.1",
        "kind": "lock",
        "id": "urn:test:catalog:warning4:lock",
        "files": lock_outputs
    });

    let (mut child, mut stdin, mut stdout) = spawn_test_worker(
        &catalog_dir,
        &data_dir,
        Some(&receipts_dir),
        &catalog_doc,
        &lock_doc,
    );

    // 1. 2,048-shard RPC (>256 KiB JSONL line) succeeds cleanly post-init & reads bounded window.
    let many_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 20,
            "method": "read_page",
            "params": {
                "admittedVersion": true,
                "versionId": "urn:ver:many:1",
                "shards": shards_2048,
                "offset": 1,
                "limit": 4
            }
        }),
    );
    assert_eq!(
        many_resp["ok"], true,
        "2048-shard read_page failed: {many_resp}"
    );
    assert_eq!(many_resp["result"]["total"], 4096);
    assert_eq!(many_resp["result"]["rowPositions"], json!([1, 2, 3, 4]));
    assert_eq!(many_resp["result"]["hasMore"], true);

    // 2. offset >= total includes BOTH telemetry and retained receipt record!
    let oob_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 21,
            "method": "read_page",
            "params": {
                "shards": [{ "path": empty_parquet, "sha256": empty_sha, "byteSize": empty_len, "rowCount": 0, "rowRange": [0, 0] }],
                "offset": 0,
                "limit": 5
            }
        }),
    );
    assert_eq!(oob_resp["ok"], true, "0-row empty read failed: {oob_resp}");
    assert_eq!(oob_resp["result"]["rows"], json!([]));
    assert_eq!(oob_resp["result"]["total"], 0);
    assert_eq!(oob_resp["result"]["hasMore"], false);
    assert_eq!(oob_resp["result"]["telemetry"]["rowGroupsRead"], 0);
    assert_eq!(oob_resp["result"]["telemetry"]["rowsDecoded"], 0);
    let rec_path = oob_resp["result"]["record"]["path"]
        .as_str()
        .expect("retained receipt path on OOB");
    assert!(Path::new(rec_path).is_file());

    // 3. Interior 0-row row group is skipped without row misalignment.
    let int0_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 22,
            "method": "read_page",
            "params": {
                "shards": [{ "path": interior_empty_rg_parquet, "sha256": interior_sha, "byteSize": interior_len }],
                "offset": 4,
                "limit": 3
            }
        }),
    );
    assert_eq!(
        int0_resp["ok"], true,
        "interior 0-row RG failed: {int0_resp}"
    );
    assert_eq!(int0_resp["result"]["total"], 10);
    assert_eq!(int0_resp["result"]["rowPositions"], json!([4, 5, 6]));
    let int_ids: Vec<&Value> = int0_resp["result"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| &r["id"])
        .collect();
    assert_eq!(
        int_ids,
        vec![
            &json!({"$number": "4"}),
            &json!({"$number": "5"}),
            &json!({"$number": "6"})
        ]
    );

    // 4. Missing offset index falls back cleanly while still pruning/tracking telemetry.
    let no_oi_resp = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 23,
            "method": "read_page",
            "params": {
                "shards": [{ "path": no_oi_parquet, "sha256": no_oi_sha, "byteSize": no_oi_len }],
                "offset": 12,
                "limit": 4
            }
        }),
    );
    assert_eq!(
        no_oi_resp["ok"], true,
        "missing-offset-index read failed: {no_oi_resp}"
    );
    assert_eq!(
        no_oi_resp["result"]["rowPositions"],
        json!([12, 13, 14, 15])
    );
    assert_eq!(no_oi_resp["result"]["telemetry"]["rowGroupsRead"], 1);
    assert_eq!(no_oi_resp["result"]["telemetry"]["totalRowGroups"], 3);

    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn test_multi_shard_admitted_run_query_and_bounded_run_sql_with_explain() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("data");
    let catalog_dir = root.path().join("catalog");
    let recipes_dir = catalog_dir.join("recipes");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&recipes_dir).unwrap();

    let s1 = data_dir.join("part1.parquet");
    let s2 = data_dir.join("part2.parquet");
    write_test_parquet(&s1, 10, None, None);
    write_test_parquet(&s2, 15, None, None);
    let sha1 = sha256_file_hex(&s1);
    let len1 = std::fs::metadata(&s1).unwrap().len();
    let sha2 = sha256_file_hex(&s2);
    let len2 = std::fs::metadata(&s2).unwrap().len();

    let sql_path = recipes_dir.join("count_items.sql");
    let sql_text = "SELECT COUNT(*) AS n, SUM(id) AS total_id FROM items WHERE id >= :min_id";
    std::fs::write(&sql_path, sql_text).unwrap();
    let sql_sha = sha256_bytes_hex(sql_text.as_bytes());

    let catalog_doc = json!({
        "specVersion": "0.1",
        "kind": "catalog",
        "id": "urn:test:catalog:multi-sql",
        "version": "1.0.0",
        "datasets": [{ "id": "urn:ds:items", "alias": "items" }],
        "versions": [{
            "id": "urn:ver:items:1",
            "dataset": "items",
            "retention": "present",
            "reference": { "scheme": "urn:ddk:version:synthetic" }
        }],
        "representations": [{
            "id": "urn:rep:items:1:parquet",
            "version": "urn:ver:items:1",
            "format": "parquet",
            "members": [
                { "location": s1, "sha256": sha1, "byteSize": len1 },
                { "location": s2, "sha256": sha2, "byteSize": len2 }
            ]
        }],
        "recipes": [{
            "id": "count_items",
            "sql": "recipes/count_items.sql",
            "inputs": { "items": "items" },
            "parameters": {
                "type": "object",
                "properties": { "min_id": { "type": "integer" } },
                "required": ["min_id"],
                "additionalProperties": false
            }
        }],
        "files": [{
            "path": "recipes/count_items.sql",
            "role": "recipe",
            "sha256": sql_sha
        }]
    });
    let lock_doc = json!({
        "specVersion": "0.1",
        "kind": "lock",
        "id": "urn:test:catalog:multi-sql:lock",
        "files": [
            { "path": "recipes/count_items.sql", "role": "recipe", "sha256": sql_sha },
            { "path": s1, "role": "data", "sha256": sha1, "byteSize": len1, "identity": "urn:ver:items:1" },
            { "path": s2, "role": "data", "sha256": sha2, "byteSize": len2, "identity": "urn:ver:items:1" }
        ]
    });

    let (mut child, mut stdin, mut stdout) =
        spawn_test_worker(&catalog_dir, &data_dir, None, &catalog_doc, &lock_doc);

    // 1. Multi-shard admitted run_query aggregates rows across both shards.
    let rq_ok = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 30,
            "method": "run_query",
            "params": {
                "recipeId": "count_items",
                "expectedSqlSha256": sql_sha,
                "versions": { "items": "urn:ver:items:1" },
                "admittedVersion": true,
                "limit": 10,
                "parameters": { "min_id": 5 },
                "inputs": {
                    "items": {
                        "versionId": "urn:ver:items:1",
                        "shards": [
                            { "path": s1, "sha256": sha1, "byteSize": len1 },
                            { "path": s2, "sha256": sha2, "byteSize": len2 }
                        ]
                    }
                }
            }
        }),
    );
    assert_eq!(rq_ok["ok"], true, "multi-shard run_query failed: {rq_ok}");
    // s1 ids >= 5: 5..10 (5 rows, sum=35); s2 ids >= 5: 5..15 (10 rows, sum=95) => n=15, total_id=130
    assert_eq!(rq_ok["result"]["rows"][0]["n"], json!({"$number": "15"}));
    assert_eq!(
        rq_ok["result"]["rows"][0]["total_id"],
        json!({"$number": "130"})
    );

    // 2. Partial single-shard input on multi-shard representation MUST fail!
    let rq_partial = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 31,
            "method": "run_query",
            "params": {
                "recipeId": "count_items",
                "expectedSqlSha256": sql_sha,
                "versions": { "items": "urn:ver:items:1" },
                "limit": 10,
                "parameters": { "min_id": 0 },
                "inputs": {
                    "items": { "path": s1, "sha256": sha1, "byteSize": len1 }
                }
            }
        }),
    );
    assert_eq!(
        rq_partial["ok"], false,
        "partial shard input must be refused"
    );

    // 3. run_sql with WITH + disclosed columns + EXPLAIN succeeds across multiple shards.
    let sql_ok = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 32,
            "method": "run_sql",
            "params": {
                "sql": "WITH hi AS (SELECT id, label FROM items WHERE id >= 8) SELECT id, label FROM hi ORDER BY id",
                "admittedVersion": true,
                "limit": 20,
                "explain": true,
                "inputs": {
                    "items": {
                        "versionId": "urn:ver:items:1",
                        "columns": ["id", "label"],
                        "shards": [
                            { "path": s1, "sha256": sha1, "byteSize": len1 },
                            { "path": s2, "sha256": sha2, "byteSize": len2 }
                        ]
                    }
                }
            }
        }),
    );
    assert_eq!(sql_ok["ok"], true, "bounded run_sql failed: {sql_ok}");
    assert_eq!(sql_ok["result"]["rows"].as_array().unwrap().len(), 9);
    assert!(!sql_ok["result"]["plan"].as_array().unwrap().is_empty());

    // 4. Selecting withheld column (`amount` excluded by `columns`) MUST be refused!
    let sql_withheld = send_rpc(
        &mut stdin,
        &mut stdout,
        json!({
            "id": 33,
            "method": "run_sql",
            "params": {
                "sql": "SELECT amount FROM items LIMIT 5",
                "limit": 5,
                "inputs": {
                    "items": {
                        "versionId": "urn:ver:items:1",
                        "columns": ["id", "label"],
                        "shards": [
                            { "path": s1, "sha256": sha1, "byteSize": len1 },
                            { "path": s2, "sha256": sha2, "byteSize": len2 }
                        ]
                    }
                }
            }
        }),
    );
    assert_eq!(
        sql_withheld["ok"], false,
        "withheld column selection must fail"
    );

    // 5. Mutating SQL / DDL / raw internal table reference MUST be refused!
    for (idx, bad_sql) in [
        "DROP TABLE items",
        "SELECT * FROM __raw_0_items",
        "SELECT * FROM unregistered_tbl",
    ]
    .iter()
    .enumerate()
    {
        let bad_resp = send_rpc(
            &mut stdin,
            &mut stdout,
            json!({
                "id": 40 + idx,
                "method": "run_sql",
                "params": {
                    "sql": bad_sql,
                    "limit": 5,
                    "inputs": {
                        "items": {
                            "versionId": "urn:ver:items:1",
                            "columns": ["id"],
                            "shards": [
                                { "path": s1, "sha256": sha1, "byteSize": len1 },
                                { "path": s2, "sha256": sha2, "byteSize": len2 }
                            ]
                        }
                    }
                }
            }),
        );
        assert_eq!(bad_resp["ok"], false, "unsafe SQL {bad_sql:?} must fail");
    }

    drop(stdin);
    assert!(child.wait().unwrap().success());
}

fn sha256_bytes_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}
