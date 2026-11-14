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
    let amounts: Vec<i128> = (0..row_count as i128)
        .map(|i| i * 10000 + 5000)
        .collect();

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
    if let Some(files) = lock_doc_obj.get_mut("files").and_then(Value::as_array_mut) {
        if !files.iter().any(|e| e.get("role").and_then(Value::as_str) == Some("catalog")) {
            files.push(json!({
                "path": "catalog.ddk.json",
                "role": "catalog",
                "sha256": catalog_sha,
            }));
        }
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
    assert_eq!(
        page1["result"]["rowPositions"].as_array().unwrap()[0],
        2400
    );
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
    assert_eq!(
        page2["result"]["rowPositions"].as_array().unwrap()[0],
        1990
    );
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
    assert!(record.is_object(), "record must be present when retainReceiptsDir is configured");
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
