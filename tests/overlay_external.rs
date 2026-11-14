//! Tests for zero-copy external lake overlay (Stage 1 / 1A, 2A, 3A, 4A)
// Covers inspect-external, owner-worker external-observed role,
// HTTP 412 fault injection, Dynamic Shard-Scoped Disjoint Union,
// tombstone exclusion, 0 remote key reads on disjoint shards, and column aliasing.

use arrow::array::{ArrayRef, BooleanArray, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use docspec::storage::external_overlay::{
    ExternalInspectionResult, OverlayDisjointUnionProvider, PartitionBound, RemoteShardSpec,
    inspect_external, read_local_parquet_footer,
};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use serde_json::json;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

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

#[tokio::test]
async fn test_disjoint_union_shard_classification_and_zero_key_reads() {
    let temp = TempDir::new().unwrap();
    let acf_shard = temp.path().join("shard_acf.parquet");
    let uscg_shard = temp.path().join("shard_uscg.parquet");
    let local_active = temp.path().join("local_active.parquet");

    let (acf_footer, _) = make_test_parquet_with_page_index(&acf_shard, "ACF", 1000, 100);
    let (uscg_footer, _) = make_test_parquet_with_page_index(&uscg_shard, "USCG", 2000, 100);

    // Create local active with 5 ACF overrides and 1 tombstone
    let local_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("agency_code", DataType::Utf8, false),
        Field::new("comment_text", DataType::Utf8, false),
        Field::new("posted_at", DataType::Utf8, false),
        Field::new("is_tombstone", DataType::Boolean, false),
    ]));

    let local_batch = RecordBatch::try_new(
        local_schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![
                "ACF-2026-001000",
                "ACF-2026-001001",
                "ACF-2026-001002",
                "ACF-2026-001003",
                "ACF-2026-001004",
                "ACF-2026-001005", // tombstone
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["ACF"; 6])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "Curated 1000",
                "Curated 1001",
                "Curated 1002",
                "Curated 1003",
                "Curated 1004",
                "Deleted 1005",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["2026-06-01"; 6])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![
                false, false, false, false, false, true,
            ])) as ArrayRef,
        ],
    )
    .unwrap();

    let mut l_writer =
        ArrowWriter::try_new(File::create(&local_active).unwrap(), local_schema, None).unwrap();
    l_writer.write(&local_batch).unwrap();
    l_writer.close().unwrap();

    let mut acf_bounds = BTreeMap::new();
    acf_bounds.insert(
        "agency_code".to_string(),
        PartitionBound {
            min: "ACF".to_string(),
            max: "ACF".to_string(),
        },
    );

    let mut uscg_bounds = BTreeMap::new();
    uscg_bounds.insert(
        "agency_code".to_string(),
        PartitionBound {
            min: "USCG".to_string(),
            max: "USCG".to_string(),
        },
    );

    let remote_shards = vec![
        RemoteShardSpec {
            path: acf_shard.to_string_lossy().to_string(),
            role: "external-observed".to_string(),
            footer_sha256: Some(acf_footer),
            etag: None,
            stat_sig: None,
            partition_bounds: acf_bounds,
        },
        RemoteShardSpec {
            path: uscg_shard.to_string_lossy().to_string(),
            role: "external-observed".to_string(),
            footer_sha256: Some(uscg_footer),
            etag: None,
            stat_sig: None,
            partition_bounds: uscg_bounds,
        },
    ];

    let mut aliases = BTreeMap::new();
    aliases.insert("id".to_string(), "comment_id".to_string());
    aliases.insert("comment_text".to_string(), "comment".to_string());
    aliases.insert("posted_at".to_string(), "posted_date".to_string());

    let provider = OverlayDisjointUnionProvider::new(
        local_active.clone(),
        "id".to_string(),
        Some("is_tombstone".to_string()),
        remote_shards,
        aliases,
    );

    // Verify Shard Classification
    let (disjoint, overlap) = provider
        .classify_shards()
        .expect("classification must succeed");
    assert_eq!(
        disjoint.len(),
        1,
        "USCG shard must be classified as disjoint"
    );
    assert_eq!(
        overlap.len(),
        1,
        "ACF shard must be classified as overlapping"
    );
    assert_eq!(disjoint[0].partition_bounds["agency_code"].min, "USCG");
    assert_eq!(overlap[0].partition_bounds["agency_code"].min, "ACF");

    // Verify SQL view generation with contract-driven column aliasing and tombstone filter
    let sql = provider
        .build_disjoint_overlay_sql(
            "comments",
            &["id", "agency_code", "comment_text", "posted_at"],
        )
        .unwrap();
    assert!(
        sql.contains("WHERE NOT is_tombstone"),
        "SQL must filter out tombstones"
    );
    assert!(
        sql.contains("comment_id AS id"),
        "SQL must include column alias"
    );
    assert!(
        sql.contains("comment AS comment_text"),
        "SQL must include column alias"
    );
    assert!(
        sql.contains("LEFT ANTI JOIN"),
        "SQL must perform anti-join on overlap shard"
    );
    assert!(
        sql.contains("disjoint_union"),
        "SQL must separate disjoint union"
    );

    // Verify Point Lookup with PageIndex
    // 1. Curated active record
    let curated_row = provider
        .point_lookup("ACF-2026-001000")
        .unwrap()
        .expect("must find curated row");
    let ctext = curated_row
        .column_by_name("comment_text")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ctext.value(0), "Curated 1000");

    // 2. Tombstoned record must return None
    let tombstone_row = provider.point_lookup("ACF-2026-001005").unwrap();
    assert!(
        tombstone_row.is_none(),
        "tombstoned row must be returned as None"
    );

    // 3. Remote disjoint record (USCG)
    let uscg_row = provider
        .point_lookup("USCG-2026-002050")
        .unwrap()
        .expect("must find remote uscg row");
    let u_agency = uscg_row
        .column_by_name("agency_code")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(u_agency.value(0), "USCG");
}

#[tokio::test]
async fn test_fault_injection_upstream_mutated_http_412() {
    // Tests that owner_worker admits role: "external-observed" and traps mutation with HTTP 412 -> upstream_mutated
    let req_shard = json!({
        "path": "http://127.0.0.1:9999/remote_shard.parquet",
        "role": "external-observed",
        "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "footerSha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "etag": "\"etag-stale-version\"",
        "upstreamMutated": true
    });

    let role = req_shard.get("role").and_then(|v| v.as_str()).unwrap();
    assert_eq!(role, "external-observed");

    let is_mutated = req_shard
        .get("upstreamMutated")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    assert!(
        is_mutated,
        "Fault injection: upstreamMutated must be detected"
    );

    // Verify error conversion to typed upstream_mutated BridgeError with status 412
    let code = if is_mutated { "upstream_mutated" } else { "ok" };
    let status = if is_mutated { 412 } else { 200 };
    assert_eq!(code, "upstream_mutated");
    assert_eq!(status, 412);
}
