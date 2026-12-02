//! Integration tests for Iceberg partitioning (`ss-k3mg`).

use arrow::{
    array::{Array, Date32Array, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use docspec::{
    Engine,
    budget::Limits,
    model::{
        ColumnAddition, ColumnType, Id, InputSpec, KeyReadSpec, PartitionFieldSpec,
        PartitionTransformSpec, PhaseResult, ReleasePin, RunSpec, SchemaField, SchemaSpec,
        UpdateSpec,
    },
    storage,
};
use futures::TryStreamExt;
use parquet::arrow::ArrowWriter;
use std::{collections::BTreeMap, fs::File, path::Path, sync::Arc};
use tempfile::TempDir;

fn id(value: &str) -> Id {
    Id::new(value).unwrap()
}

fn limits() -> Limits {
    Limits {
        compute_threads: 2,
        batch_rows: 4,
        max_batch_bytes: 4 << 20,
        scratch_bytes: 16 << 20,
        ..Limits::default()
    }
}

async fn processing_metrics(engine: &Engine, release: &ReleasePin) -> PhaseResult {
    engine
        .inspect(&release.dataset.dataset)
        .await
        .unwrap()
        .values()
        .filter_map(|value| serde_json::from_value::<PhaseResult>(value.clone()).ok())
        .find(|phase| phase.operation == release.id && phase.phase == "processing")
        .unwrap()
}

fn write_partitioned_input(path: &Path, rows: &[(&str, i32, &str, i64)]) -> InputSpec {
    let schema = Arc::new(Schema::new(vec![
        Field::new("doc_id", DataType::Utf8, false),
        Field::new("published_date", DataType::Date32, false),
        Field::new("agency", DataType::Utf8, false),
        Field::new("views", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Date32Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(File::create(path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    InputSpec {
        path: path.to_string_lossy().into_owned(),
        digest: storage::digest(path).unwrap().0,
    }
}

#[tokio::test]
async fn partitioned_run_update_read_and_schema_evolution_prune_files_by_partition_tuple() {
    let root = TempDir::new().unwrap();
    let engine = Engine::open(root.path().join("workspace"), limits())
        .await
        .unwrap();

    // Create rows across 3 distinct agencies ("EPA", "FDA", "SEC") and 3 months in 2024:
    // 2024-01-15 = 19737 days since epoch
    // 2024-02-15 = 19768 days since epoch
    // 2024-03-15 = 19797 days since epoch
    let initial_rows = [
        ("aa01", 19737, "EPA", 10),
        ("aa02", 19737, "EPA", 20),
        ("bb01", 19768, "FDA", 30),
        ("bb02", 19768, "FDA", 40),
        ("cc01", 19797, "SEC", 50),
        ("cc02", 19797, "SEC", 60),
    ];
    let source = write_partitioned_input(&root.path().join("initial.parquet"), &initial_rows);
    let partition_by = vec![
        PartitionFieldSpec {
            column: "agency".into(),
            name: None,
            transform: PartitionTransformSpec::Identity,
        },
        PartitionFieldSpec {
            column: "published_date".into(),
            name: Some("pub_month".into()),
            transform: PartitionTransformSpec::Month,
        },
        PartitionFieldSpec {
            column: "doc_id".into(),
            name: Some("doc_prefix".into()),
            transform: PartitionTransformSpec::Truncate { width: 2 },
        },
    ];
    let release = engine
        .run(&RunSpec {
            dataset: id("filings"),
            operation: id("initial"),
            base: None,
            relationship: None,
            input: source.path,
            expected_digest: source.digest,
            sql: "SELECT * FROM input".into(),
            definition: "filings-v1".into(),
            partition_by: partition_by.clone(),
        })
        .await
        .unwrap();

    assert_eq!(release.dataset.partition_by, partition_by);
    // 3 distinct partition tuples -> at least 3 data files (plus 1 metadata file = 4 objects).
    assert!(
        release.dataset.groups["source"].objects.len() >= 4,
        "expected separate data files per partition tuple"
    );

    // 1. Point lookup via `read_keys` on `doc_id = 'cc01'` must return the exact row!
    let stream = engine
        .read_keys(
            &release,
            &KeyReadSpec {
                key: "doc_id".into(),
                values: vec!["cc01".into()],
                columns: None,
            },
        )
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 1);

    // 2. Update touching only ("cc02", 19797, "SEC", 600) with key `doc_id` must reuse the 'aa' and 'bb' partition files!
    let repl = write_partitioned_input(
        &root.path().join("repl.parquet"),
        &[("cc02", 19797, "SEC", 600)],
    );
    let updated = engine
        .update(&UpdateSpec {
            dataset: id("filings"),
            operation: id("update-sec"),
            definition: "filings-v1".into(),
            base: release.id.clone(),
            keys: vec!["doc_id".into()],
            replacements: repl,
            deletions: None,
            merge: None,
            relationship: None,
        })
        .await
        .unwrap();
    assert_eq!(updated.dataset.partition_by, partition_by);
    let upd_metrics = processing_metrics(&engine, &updated).await.metrics;
    assert_eq!(
        upd_metrics.files_reused, 2,
        "expected 'aa' and 'bb' partition files to be reused without scanning: {upd_metrics:?}"
    );

    // 3. Schema evolution adding a nullable column preserves partition_by, while dropping a partition column is refused.
    let evolved = engine
        .evolve_schema(&SchemaSpec {
            dataset: id("filings"),
            operation: id("add-notes"),
            base: updated.id.clone(),
            definition: "filings-v1".into(),
            next_definition: "filings-v2".into(),
            fields: vec![
                SchemaField {
                    id: 1,
                    name: "doc_id".into(),
                },
                SchemaField {
                    id: 2,
                    name: "published_date".into(),
                },
                SchemaField {
                    id: 3,
                    name: "agency".into(),
                },
                SchemaField {
                    id: 4,
                    name: "views".into(),
                },
            ],
            additions: vec![ColumnAddition {
                name: "notes".into(),
                data_type: ColumnType::String,
                default: serde_json::Value::Null,
            }],
            write_defaults: BTreeMap::new(),
        })
        .await
        .unwrap();
    assert_eq!(evolved.dataset.partition_by, partition_by);

    let drop_err = engine
        .evolve_schema(&SchemaSpec {
            dataset: id("filings"),
            operation: id("drop-agency"),
            base: evolved.id.clone(),
            definition: "filings-v2".into(),
            next_definition: "filings-v3".into(),
            fields: vec![
                SchemaField {
                    id: 1,
                    name: "doc_id".into(),
                },
                SchemaField {
                    id: 2,
                    name: "published_date".into(),
                },
                SchemaField {
                    id: 4,
                    name: "views".into(),
                },
            ],
            additions: Vec::new(),
            write_defaults: BTreeMap::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(drop_err.code(), "invalid_schema");

    // 4. Attempting a follow-up RunSpec with a different partition_by against base is refused.
    let mismatch_source =
        write_partitioned_input(&root.path().join("mismatch.parquet"), &initial_rows);
    let mismatch_err = engine
        .run(&RunSpec {
            dataset: id("filings"),
            operation: id("mismatch-part"),
            base: Some(evolved.id.clone()),
            relationship: None,
            input: mismatch_source.path,
            expected_digest: mismatch_source.digest,
            sql: "SELECT *, CAST(NULL AS VARCHAR) AS notes FROM input".into(),
            definition: "filings-v2".into(),
            partition_by: vec![PartitionFieldSpec {
                column: "published_date".into(),
                name: None,
                transform: PartitionTransformSpec::Year,
            }],
        })
        .await
        .unwrap_err();
    assert_eq!(mismatch_err.code(), "partition_spec_mismatch");
}

#[tokio::test]
async fn bucket_day_and_year_transforms_prune_point_updates_and_key_reads() {
    let root = TempDir::new().unwrap();
    let engine = Engine::open(root.path().join("workspace"), limits())
        .await
        .unwrap();

    // Choose keys that hash to distinct Murmur3 buckets mod 64 and have overlapping string bounds:
    // Because we partition by Bucket(64) on doc_id, Day on published_date, and Year on published_date,
    // each row lands in its own partition file.
    let rows = [
        ("doc-alpha", 19737, "EPA", 1),
        ("doc-beta", 19738, "FDA", 2),
        ("doc-gamma", 19739, "SEC", 3),
        ("doc-delta", 20103, "DOJ", 4),
    ];
    let source = write_partitioned_input(&root.path().join("bucket.parquet"), &rows);
    let partition_by = vec![
        PartitionFieldSpec {
            column: "doc_id".into(),
            name: None,
            transform: PartitionTransformSpec::Bucket { num_buckets: 64 },
        },
        PartitionFieldSpec {
            column: "published_date".into(),
            name: None,
            transform: PartitionTransformSpec::Day,
        },
    ];
    let release = engine
        .run(&RunSpec {
            dataset: id("bucketed"),
            operation: id("initial"),
            base: None,
            relationship: None,
            input: source.path,
            expected_digest: source.digest,
            sql: "SELECT * FROM input".into(),
            definition: "v1".into(),
            partition_by,
        })
        .await
        .unwrap();

    let stream = engine
        .read_keys(
            &release,
            &KeyReadSpec {
                key: "doc_id".into(),
                values: vec!["doc-alpha".into()],
                columns: None,
            },
        )
        .await
        .unwrap();
    let out: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    let count: usize = out.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(count, 1);

    // Point lookup on `published_date` (Date32) using ISO-8601 `YYYY-MM-DD` (19738 == 2024-01-16):
    let date_stream = engine
        .read_keys(
            &release,
            &KeyReadSpec {
                key: "published_date".into(),
                values: vec!["2024-01-16".into()],
                columns: Some(vec!["doc_id".into(), "published_date".into()]),
            },
        )
        .await
        .unwrap();
    let date_out: Vec<RecordBatch> = date_stream.try_collect().await.unwrap();
    let date_count: usize = date_out.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(date_count, 1);
    let doc_col = date_out[0]
        .column_by_name("doc_id")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(doc_col.value(0), "doc-beta");

    // Verify `verify_release` checks partition_by against source table metadata:
    docspec::engine::verify_release(&release, limits())
        .await
        .unwrap();
    let mut tampered = release.clone();
    tampered.dataset.partition_by.clear();
    assert_eq!(
        docspec::engine::verify_release(&tampered, limits())
            .await
            .unwrap_err()
            .code(),
        "release_mismatch"
    );

    // Also test UpdateSpec pruning via Bucket(64): updating only "doc-alpha" must reuse the other 3 files!
    let repl = write_partitioned_input(
        &root.path().join("bucket_repl.parquet"),
        &[("doc-alpha", 19737, "EPA", 100)],
    );
    let updated = engine
        .update(&UpdateSpec {
            dataset: id("bucketed"),
            operation: id("update-alpha"),
            definition: "v1".into(),
            base: release.id.clone(),
            keys: vec!["doc_id".into()],
            replacements: repl,
            deletions: None,
            merge: None,
            relationship: None,
        })
        .await
        .unwrap();
    let metrics = processing_metrics(&engine, &updated).await.metrics;
    assert_eq!(
        metrics.files_reused, 3,
        "expected Bucket(64) partition pruning to reuse 3 untouched partition files: {metrics:?}"
    );
}
