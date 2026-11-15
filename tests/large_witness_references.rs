//! Integration tests for bounded ObjectRef large witness references (dr-y2qm).
// Rust guideline compliant 2026-02-21

use base64::Engine;
use docspec::{
    budget::Limits,
    engine::{Engine as DocspecEngine, JobArtifactWitness},
    model::{Id, ObjectRef},
};
use sha2::{Digest, Sha256};

fn limits() -> Limits {
    Limits {
        compute_threads: 2,
        memory_bytes: 128 << 20,
        max_batch_bytes: 2 << 20,
        max_metadata_bytes: 2 << 20,
        batch_rows: 8,
        scratch_bytes: 8 << 20,
    }
}

fn compute_sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn compute_blake3(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

async fn create_test_managed_witness(
    engine: &DocspecEngine,
    root: &std::path::Path,
    dataset: &str,
    operation: &str,
) -> (JobArtifactWitness, Vec<u8>) {
    use std::io::Write as _;

    let source_path = root.join(format!("{dataset}_rows.jsonl"));
    {
        let mut f = std::fs::File::create(&source_path).unwrap();
        let pad = "x".repeat(400);
        for id in 1..=260 {
            writeln!(f, "{{\"id\":{id},\"amount\":10,\"pad\":\"{pad}\"}}").unwrap();
        }
    }
    let source_bytes = std::fs::read(&source_path).unwrap();
    let job_sql_pad = format!("/* {} */ ", "p".repeat(72 * 1024));
    let raw_schema = arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, true),
        arrow::datatypes::Field::new("amount", arrow::datatypes::DataType::Int64, true),
        arrow::datatypes::Field::new("pad", arrow::datatypes::DataType::Utf8, true),
    ]);
    let raw_input = docspec::job::JobInput::JsonLines {
        name: "raw".into(),
        files: vec![docspec::job::JsonLinesFile {
            key: "original".into(),
            path: source_path.clone(),
        }],
        schema: raw_schema,
    };
    let job_spec = serde_json::json!({
        "scratch": root.join(format!("{dataset}_scratch")),
        "inputs": [raw_input],
        "steps": [{
            "name": "material",
            "sql": format!("{job_sql_pad}SELECT id, amount, pad FROM raw"),
            "materialize": true
        }],
        "outputs": [{
            "name": "values",
            "path": root.join(format!("{dataset}_output.parquet")),
            "sql": "SELECT id, amount FROM material",
            "settings": {
                "profile": "whole",
                "row_group_rows": 128,
                "order_by": [{"field": "id"}],
                "columns": [],
                "dictionary_columns": [],
                "delta_columns": [],
                "key_column": null,
                "created_by": "large-witness-test",
                "footer_limit": 65536
            }
        }],
        "queries": [
            {"name": "invariants", "sql": "SELECT COUNT(*) - 260 AS invalid_rows FROM outputs.\"values\""},
            {"name": "metadata", "sql": "SELECT id, pad FROM material ORDER BY id"}
        ]
    });
    let job_artifact = write_json_artifact(&root.join(format!("{dataset}_job.json")), &job_spec);
    let report_sql = "SELECT COUNT(*) - 260 AS invalid_rows FROM outputs.\"values\"";
    let policy_spec = serde_json::json!({
        "id": "policy-one",
        "profile": "urn:docspec:quality:native-sql-zero-counters:1",
        "evaluator": {"id": "urn:docspec:evaluator:native-job-reports", "version": "1"},
        "semantics": {"id": "urn:docspec:semantics:complete-integer-zero-row", "revision": "1"},
        "job_sha256": job_artifact["sha256"],
        "view_names": {
            "inputs": ["raw"],
            "steps": ["material"],
            "outputs": ["values"],
            "reports": ["invariants", "metadata"]
        },
        "required_reports": [{
            "name": "invariants",
            "sql_sha256": compute_sha256(report_sql.as_bytes()),
            "schema_ipc_base64": ipc_schema_base64("invalid_rows")
        }]
    });
    let policy_artifact =
        write_json_artifact(&root.join(format!("{dataset}_policy.json")), &policy_spec);
    let prepare_cmd: docspec::engine::ManagedJobCommand =
        serde_json::from_value(serde_json::json!({
            "action": "prepare",
            "dataset": dataset,
            "operation": operation,
            "definition": format!("{dataset}-v1-{}", "d".repeat(70 * 1024)),
            "job": job_artifact,
            "file_inputs": [{
                "name": "raw",
                "members": [{
                    "key": "original",
                    "sha256": compute_sha256(&source_bytes),
                    "size": source_bytes.len()
                }]
            }],
            "snapshot_inputs": [],
            "policy_id": "policy-one",
            "policy": policy_artifact,
            "expected_epoch": 0,
            "expected_selection": null,
            "producer_adoption": null,
            "producer_records": [],
            "prerequisites": []
        }))
        .unwrap();

    let prepared = engine.managed_job(prepare_cmd).await.unwrap();
    let witness = prepared.completion_manifest.unwrap();
    let content = std::fs::read(&witness.reference.path).unwrap();
    (witness, content)
}

#[tokio::test]
async fn oversized_witness_omits_base64_in_json_and_reads_by_reference() {
    let root = tempfile::tempdir().unwrap();
    let engine = DocspecEngine::open(root.path().join("workspace"), limits())
        .await
        .unwrap();

    let (witness, content) =
        create_test_managed_witness(&engine, root.path(), "native-ds", "op-oversized").await;

    assert!(!witness.is_inline(), "witness must not be inline");
    assert!(witness.size() > 64 * 1024);
    assert_eq!(witness.sha256(), compute_sha256(&content).as_str());

    // 1. Verify JSON serialization omits bytes_base64 entirely
    let serialized_json = serde_json::to_string(&witness).unwrap();
    assert!(
        !serialized_json.contains("bytes_base64"),
        "JSON must not serialize empty bytes_base64: {serialized_json}"
    );
    assert!(
        serialized_json.len() < 512,
        "JSON must be bounded and compact: length is {}",
        serialized_json.len()
    );

    // 2. Verify JSON deserialization preserves empty base64 without error
    let deserialized: JobArtifactWitness = serde_json::from_str(&serialized_json).unwrap();
    assert_eq!(deserialized, witness);
    assert!(!deserialized.is_inline());

    // 3. Verify reading witness bytes through engine
    let read_bytes = engine.read_job_witness(&deserialized).await.unwrap();
    assert_eq!(read_bytes.len(), content.len());
    assert_eq!(read_bytes, content);
}

#[tokio::test]
async fn interrupted_consumer_recovery_reads_retained_witness_without_recomputing() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let engine = DocspecEngine::open(&workspace, limits()).await.unwrap();

    let (witness, manifest_bytes) =
        create_test_managed_witness(&engine, root.path(), "checkpoint-ds", "op-recovery").await;

    // First read
    let read1 = engine.read_job_witness(&witness).await.unwrap();
    assert_eq!(read1, manifest_bytes);

    // Drop engine to simulate crash/shutdown releasing workspace lock
    drop(engine);

    // Simulate consumer crash/restart by opening a new Engine instance on the same workspace
    let recovered_engine = DocspecEngine::open(&workspace, limits()).await.unwrap();
    let read2 = recovered_engine.read_job_witness(&witness).await.unwrap();
    assert_eq!(read2, manifest_bytes);
}

#[tokio::test]
async fn tampered_sha256_digest_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let engine = DocspecEngine::open(root.path().join("workspace"), limits())
        .await
        .unwrap();

    let artifact_path = root.path().join("data.bin");
    let content = b"authentic data bytes";
    std::fs::write(&artifact_path, content).unwrap();

    let mut witness = JobArtifactWitness {
        reference: ObjectRef {
            owner: Id::new("test-owner").unwrap(),
            path: artifact_path.to_string_lossy().into_owned(),
            digest: compute_blake3(content),
            bytes: content.len() as u64,
        },
        sha256: compute_sha256(content),
        bytes_base64: String::new(),
    };

    // Corrupt SHA-256 digest
    witness.sha256 = "0000000000000000000000000000000000000000000000000000000000000000".into();

    let result = engine.read_job_witness(&witness).await;
    assert!(
        result.is_err(),
        "read_job_witness must reject tampered sha256"
    );
}

#[tokio::test]
async fn tampered_blake3_digest_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let engine = DocspecEngine::open(root.path().join("workspace"), limits())
        .await
        .unwrap();

    let artifact_path = root.path().join("data.bin");
    let content = b"authentic data bytes";
    std::fs::write(&artifact_path, content).unwrap();

    let mut witness = JobArtifactWitness {
        reference: ObjectRef {
            owner: Id::new("test-owner").unwrap(),
            path: artifact_path.to_string_lossy().into_owned(),
            digest: compute_blake3(content),
            bytes: content.len() as u64,
        },
        sha256: compute_sha256(content),
        bytes_base64: String::new(),
    };

    // Corrupt BLAKE3 digest
    witness.reference.digest =
        "0000000000000000000000000000000000000000000000000000000000000000".into();

    let result = engine.read_job_witness(&witness).await;
    assert!(
        result.is_err(),
        "read_job_witness must reject tampered blake3"
    );
}

#[tokio::test]
async fn tampered_file_content_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let engine = DocspecEngine::open(root.path().join("workspace"), limits())
        .await
        .unwrap();

    let artifact_path = root.path().join("data.bin");
    let content = b"authentic data bytes";
    std::fs::write(&artifact_path, content).unwrap();

    let witness = JobArtifactWitness {
        reference: ObjectRef {
            owner: Id::new("test-owner").unwrap(),
            path: artifact_path.to_string_lossy().into_owned(),
            digest: compute_blake3(content),
            bytes: content.len() as u64,
        },
        sha256: compute_sha256(content),
        bytes_base64: String::new(),
    };

    // Tamper with file on disk after creating witness
    std::fs::write(&artifact_path, b"tampered data bytes!").unwrap();

    let result = engine.read_job_witness(&witness).await;
    assert!(
        result.is_err(),
        "read_job_witness must reject modified file contents"
    );
}

#[tokio::test]
async fn missing_retained_object_file_returns_error() {
    let root = tempfile::tempdir().unwrap();
    let engine = DocspecEngine::open(root.path().join("workspace"), limits())
        .await
        .unwrap();

    let witness = JobArtifactWitness {
        reference: ObjectRef {
            owner: Id::new("test-owner").unwrap(),
            path: root
                .path()
                .join("nonexistent_file.bin")
                .to_string_lossy()
                .into_owned(),
            digest: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".into(),
            bytes: 100,
        },
        sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".into(),
        bytes_base64: String::new(),
    };

    let result = engine.read_job_witness(&witness).await;
    assert!(
        result.is_err(),
        "read_job_witness must error on missing file"
    );
}

#[tokio::test]
async fn inline_witness_backward_compatibility() {
    let root = tempfile::tempdir().unwrap();
    let engine = DocspecEngine::open(root.path().join("workspace"), limits())
        .await
        .unwrap();

    let content = b"small inline payload";
    let encoded = base64::engine::general_purpose::STANDARD.encode(content);
    let artifact_path = root.path().join("small.bin");
    std::fs::write(&artifact_path, content).unwrap();

    let witness = JobArtifactWitness {
        reference: ObjectRef {
            owner: Id::new("test-owner").unwrap(),
            path: artifact_path.to_string_lossy().into_owned(),
            digest: compute_blake3(content),
            bytes: content.len() as u64,
        },
        sha256: compute_sha256(content),
        bytes_base64: encoded.clone(),
    };

    assert!(witness.is_inline());
    let serialized = serde_json::to_string(&witness).unwrap();
    assert!(serialized.contains("bytes_base64"));

    let read_bytes = engine.read_job_witness(&witness).await.unwrap();
    assert_eq!(read_bytes, content);
}

fn ipc_schema_base64(field_name: &str) -> String {
    let schema = arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new(
        field_name,
        arrow::datatypes::DataType::Int64,
        false,
    )]);
    let mut bytes = Vec::new();
    let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut bytes, &schema).unwrap();
    writer.finish().unwrap();
    drop(writer);
    base64::engine::general_purpose::STANDARD.encode(&bytes)
}

fn write_json_artifact(path: &std::path::Path, value: &serde_json::Value) -> serde_json::Value {
    let bytes = serde_json::to_vec(value).unwrap();
    std::fs::write(path, &bytes).unwrap();
    serde_json::json!({
        "path": path,
        "sha256": compute_sha256(&bytes),
    })
}

#[tokio::test]
async fn e2e_managed_job_externalizes_large_witnesses_and_bounds_receipt_stdout() {
    use std::io::Write as _;

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let mut tight_limits = limits();
    tight_limits.max_metadata_bytes = 2 << 20;
    let engine = DocspecEngine::open(&workspace, tight_limits.clone())
        .await
        .unwrap();

    let source_path = root.path().join("rows.jsonl");
    {
        let mut f = std::fs::File::create(&source_path).unwrap();
        let pad = "x".repeat(400);
        for id in 1..=260 {
            writeln!(f, "{{\"id\":{id},\"amount\":10,\"pad\":\"{pad}\"}}").unwrap();
        }
    }
    let source_bytes = std::fs::read(&source_path).unwrap();
    let job_sql_pad = format!("/* {} */ ", "p".repeat(72 * 1024));
    let raw_schema = arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, true),
        arrow::datatypes::Field::new("amount", arrow::datatypes::DataType::Int64, true),
        arrow::datatypes::Field::new("pad", arrow::datatypes::DataType::Utf8, true),
    ]);
    let raw_input = docspec::job::JobInput::JsonLines {
        name: "raw".into(),
        files: vec![docspec::job::JsonLinesFile {
            key: "original".into(),
            path: source_path.clone(),
        }],
        schema: raw_schema,
    };
    let job_spec = serde_json::json!({
        "scratch": root.path().join("caller-scratch"),
        "inputs": [raw_input],
        "steps": [{
            "name": "material",
            "sql": format!("{job_sql_pad}SELECT id, amount, pad FROM raw"),
            "materialize": true
        }],
        "outputs": [{
            "name": "values",
            "path": root.path().join("caller-output.parquet"),
            "sql": "SELECT id, amount FROM material",
            "settings": {
                "profile": "whole",
                "row_group_rows": 128,
                "order_by": [{"field": "id"}],
                "columns": [],
                "dictionary_columns": [],
                "delta_columns": [],
                "key_column": null,
                "created_by": "large-witness-e2e-test",
                "footer_limit": 65536
            }
        }],
        "queries": [
            {"name": "invariants", "sql": "SELECT COUNT(*) - 260 AS invalid_rows FROM outputs.\"values\""},
            {"name": "metadata", "sql": "SELECT id, pad FROM material ORDER BY id"}
        ]
    });
    let job_artifact = write_json_artifact(&root.path().join("job.json"), &job_spec);
    let report_sql = "SELECT COUNT(*) - 260 AS invalid_rows FROM outputs.\"values\"";
    let policy_spec = serde_json::json!({
        "id": "policy-one",
        "profile": "urn:docspec:quality:native-sql-zero-counters:1",
        "evaluator": {"id": "urn:docspec:evaluator:native-job-reports", "version": "1"},
        "semantics": {"id": "urn:docspec:semantics:complete-integer-zero-row", "revision": "1"},
        "job_sha256": job_artifact["sha256"],
        "view_names": {
            "inputs": ["raw"],
            "steps": ["material"],
            "outputs": ["values"],
            "reports": ["invariants", "metadata"]
        },
        "required_reports": [{
            "name": "invariants",
            "sql_sha256": compute_sha256(report_sql.as_bytes()),
            "schema_ipc_base64": ipc_schema_base64("invalid_rows")
        }]
    });
    let policy_artifact = write_json_artifact(&root.path().join("policy.json"), &policy_spec);
    let prepare_cmd: docspec::engine::ManagedJobCommand =
        serde_json::from_value(serde_json::json!({
            "action": "prepare",
            "dataset": "large-witness-ds",
            "operation": "op-large-witness",
            "definition": format!("large-witness-v1-{}", "d".repeat(70 * 1024)),
            "job": job_artifact,
            "file_inputs": [{
                "name": "raw",
                "members": [{
                    "key": "original",
                    "sha256": compute_sha256(&source_bytes),
                    "size": source_bytes.len()
                }]
            }],
            "snapshot_inputs": [],
            "policy_id": "policy-one",
            "policy": policy_artifact,
            "expected_epoch": 0,
            "expected_selection": null,
            "producer_adoption": null,
            "producer_records": [],
            "prerequisites": []
        }))
        .unwrap();

    let prepared = engine.managed_job(prepare_cmd).await.unwrap();
    assert_eq!(prepared.status, "completed");
    assert!(
        prepared.admitted_request.bytes_base64.is_empty(),
        "request > 64 KiB must omit bytes_base64"
    );
    let manifest_witness = prepared.completion_manifest.as_ref().unwrap();
    assert!(
        manifest_witness.bytes_base64.is_empty(),
        "completion_manifest > 64 KiB must omit bytes_base64"
    );
    assert!(prepared.omitted_bodies.contains(&"reports".to_owned()));
    assert!(
        prepared
            .omitted_bodies
            .contains(&"completion_manifest".to_owned())
    );
    assert!(
        prepared
            .omitted_bodies
            .contains(&"admitted_request".to_owned())
    );
    let receipt_json = serde_json::to_vec(&prepared).unwrap();
    assert!(
        receipt_json.len() < 512 * 1024,
        "ManagedJobReceipt JSON ({} bytes) must stay well under 8 MiB stdout cap",
        receipt_json.len()
    );

    engine.verify_job_witness(manifest_witness).await.unwrap();
    let streamed_path = root.path().join("streamed-manifest.json");
    engine
        .stream_job_witness_to_path(manifest_witness, &streamed_path)
        .await
        .unwrap();
    let read_manifest = engine.read_job_witness(manifest_witness).await.unwrap();
    assert_eq!(std::fs::read(&streamed_path).unwrap(), read_manifest);
    let manifest_doc: serde_json::Value = serde_json::from_slice(&read_manifest).unwrap();
    assert_eq!(
        manifest_doc["reports"][1]["data"].as_array().unwrap().len(),
        260
    );

    // Owner/protection validation rejects forged paths under an existing dataset or workspace.
    let unprotected = root.path().join("unprotected.bin");
    std::fs::write(&unprotected, b"secret").unwrap();
    let forged_owner_witness = JobArtifactWitness {
        reference: ObjectRef {
            owner: Id::new("large-witness-ds").unwrap(),
            path: unprotected.to_string_lossy().into_owned(),
            digest: compute_blake3(b"secret"),
            bytes: 6,
        },
        sha256: compute_sha256(b"secret"),
        bytes_base64: String::new(),
    };
    let err = engine
        .read_job_witness(&forged_owner_witness)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "managed_job_identity");

    let workspace_secret = workspace.join("internal-unprotected.bin");
    std::fs::write(&workspace_secret, b"workspace-secret").unwrap();
    let forged_workspace_witness = JobArtifactWitness {
        reference: ObjectRef {
            owner: Id::new("missing-dataset").unwrap(),
            path: workspace_secret.to_string_lossy().into_owned(),
            digest: compute_blake3(b"workspace-secret"),
            bytes: 16,
        },
        sha256: compute_sha256(b"workspace-secret"),
        bytes_base64: String::new(),
    };
    let err = engine
        .read_job_witness(&forged_workspace_witness)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "managed_job_identity");

    // Regression test for ETL W2 Finding 3.2: read_job_witness refuses when owner dataset
    // lifecycle view is missing even when witness path is outside root or with empty inner.root.
    let outside_temp = tempfile::tempdir().unwrap();
    let outside_secret = outside_temp.path().join("external-secret.bin");
    std::fs::write(&outside_secret, b"outside-root-secret").unwrap();
    let forged_outside_witness = JobArtifactWitness {
        reference: ObjectRef {
            owner: Id::new("nonexistent-dataset").unwrap(),
            path: outside_secret.to_string_lossy().into_owned(),
            digest: compute_blake3(b"outside-root-secret"),
            bytes: 19,
        },
        sha256: compute_sha256(b"outside-root-secret"),
        bytes_base64: String::new(),
    };
    let err_outside = engine
        .read_job_witness(&forged_outside_witness)
        .await
        .unwrap_err();
    assert_eq!(err_outside.code(), "managed_job_identity");
    assert_eq!(
        err_outside.to_string(),
        "managed_job_identity: job witness owner dataset is missing or unprotected"
    );

    // Accept & select still work smoothly on the bounded receipt.
    let accept_cmd: docspec::engine::ManagedJobCommand =
        serde_json::from_value(serde_json::json!({
            "action": "accept",
            "dataset": prepared.dataset,
            "operation": prepared.operation,
            "request_digest": prepared.request_digest,
            "candidate": prepared.candidate,
            "policy_id": prepared.policy_id,
        }))
        .unwrap();
    let accepted = engine.managed_job(accept_cmd).await.unwrap();
    assert_eq!(accepted.status, "completed");

    // Interrupted / cold recovery keeps externalized witnesses readable without recomputing.
    engine.shutdown().await.unwrap();
    drop(engine);
    let recovered = DocspecEngine::open(&workspace, tight_limits).await.unwrap();
    let inspect_cmd: docspec::engine::ManagedJobCommand =
        serde_json::from_value(serde_json::json!({
            "action": "inspect",
            "dataset": prepared.dataset,
            "operation": prepared.operation,
        }))
        .unwrap();
    let reinspected = recovered.managed_job(inspect_cmd).await.unwrap();
    let recovered_manifest = reinspected.completion_manifest.as_ref().unwrap();
    assert!(recovered_manifest.bytes_base64.is_empty());
    recovered
        .verify_job_witness(recovered_manifest)
        .await
        .unwrap();
    assert_eq!(
        recovered
            .read_job_witness(recovered_manifest)
            .await
            .unwrap(),
        read_manifest
    );
}

#[tokio::test]
async fn streaming_witness_exceeding_max_metadata_bytes_and_memory_cap() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let normal_engine = DocspecEngine::open(&workspace, limits()).await.unwrap();

    let (witness, payload) =
        create_test_managed_witness(&normal_engine, root.path(), "streaming-ds", "op-streaming")
            .await;

    drop(normal_engine);

    let mut tight = limits();
    tight.max_metadata_bytes = 256 << 10;
    tight.max_batch_bytes = 256 << 10;
    tight.scratch_bytes = 512 << 10;
    tight.memory_bytes = 8 << 20;
    let engine = DocspecEngine::open(&workspace, tight).await.unwrap();

    engine.verify_job_witness(&witness).await.unwrap();
    let copied = root.path().join("copied-huge-witness.bin");
    engine
        .stream_job_witness_to_path(&witness, &copied)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&copied).unwrap(), payload);

    #[cfg(unix)]
    {
        let symlink_path = root.path().join("symlink-witness.bin");
        std::os::unix::fs::symlink(&witness.reference.path, &symlink_path).unwrap();
        let sym_witness = JobArtifactWitness {
            reference: ObjectRef {
                path: symlink_path.to_string_lossy().into_owned(),
                ..witness.reference.clone()
            },
            ..witness
        };
        let err = engine.verify_job_witness(&sym_witness).await.unwrap_err();
        assert_eq!(err.code(), "invalid_path");
    }
}
