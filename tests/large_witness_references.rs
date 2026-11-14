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
        memory_bytes: 64 << 20,
        max_batch_bytes: 2 << 20,
        max_metadata_bytes: 4 << 20,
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

#[tokio::test]
async fn oversized_witness_omits_base64_in_json_and_reads_by_reference() {
    let root = tempfile::tempdir().unwrap();
    let engine = DocspecEngine::open(root.path().join("workspace"), limits())
        .await
        .unwrap();

    // Create a 100 KiB witness file
    let artifact_path = root.path().join("witness_data.bin");
    let content = vec![0xABu8; 100 * 1024];
    std::fs::write(&artifact_path, &content).unwrap();

    let sha256_digest = compute_sha256(&content);
    let blake3_digest = compute_blake3(&content);

    let witness = JobArtifactWitness {
        reference: ObjectRef {
            owner: Id::new("native-dataset").unwrap(),
            path: artifact_path.to_string_lossy().into_owned(),
            digest: blake3_digest.clone(),
            bytes: content.len() as u64,
        },
        sha256: sha256_digest.clone(),
        bytes_base64: String::new(), // Oversized witness: base64 omitted
    };

    assert!(!witness.is_inline(), "witness must not be inline");
    assert_eq!(witness.size(), 100 * 1024);
    assert_eq!(witness.sha256(), sha256_digest.as_str());
    assert_eq!(witness.object_ref().digest, blake3_digest);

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

    // Store artifact
    let artifact_path = root.path().join("checkpoint_manifest.json");
    let manifest_bytes = br#"{"step":"material","rows":50000,"status":"completed"}"#.to_vec();
    std::fs::write(&artifact_path, &manifest_bytes).unwrap();

    let witness = JobArtifactWitness {
        reference: ObjectRef {
            owner: Id::new("dataset-checkpoint").unwrap(),
            path: artifact_path.to_string_lossy().into_owned(),
            digest: compute_blake3(&manifest_bytes),
            bytes: manifest_bytes.len() as u64,
        },
        sha256: compute_sha256(&manifest_bytes),
        bytes_base64: String::new(),
    };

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
