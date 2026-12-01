//! Parquet handoff and field_id metadata preservation tests (def-9ise).
// Rust guideline compliant 2026-02-21

use arrow::{
    array::{
        ArrayRef, Float64Array, Int64Array, ListArray, RecordBatchReader, StringArray, StructArray,
    },
    buffer::OffsetBuffer,
    datatypes::{DataType, Field, Fields, Schema as ArrowSchema},
    record_batch::RecordBatch,
};
use docspec::{
    budget::Limits,
    job::{Job, JobSpec},
};
use parquet::arrow::ArrowWriter;
use serde_json::json;
use std::{collections::HashMap, fs::File, path::Path, sync::Arc};

fn limits() -> Limits {
    Limits {
        compute_threads: 2,
        memory_bytes: 64 << 20,
        max_batch_bytes: 2 << 20,
        max_metadata_bytes: 2 << 20,
        batch_rows: 8,
        scratch_bytes: 8 << 20,
    }
}

fn tight_limits() -> Limits {
    Limits {
        compute_threads: 2,
        memory_bytes: 512 << 10, // 512 KiB to force spill
        max_batch_bytes: 64 << 10,
        max_metadata_bytes: 64 << 10,
        batch_rows: 4,
        scratch_bytes: 4 << 20,
    }
}

fn make_nested_batch() -> (Arc<ArrowSchema>, RecordBatch) {
    let lat_field = Field::new("lat", DataType::Float64, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "4".into())]));
    let lon_field = Field::new("lon", DataType::Float64, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "5".into())]));
    let struct_fields = Fields::from(vec![lat_field, lon_field]);

    let item_field = Field::new("element", DataType::Utf8, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "7".into())]));

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
        Field::new("name", DataType::Utf8, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "2".into())])),
        Field::new("location", DataType::Struct(struct_fields.clone()), false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "3".into())])),
        Field::new("tags", DataType::List(Arc::new(item_field)), false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "6".into())])),
    ]));

    let id_array = Arc::new(Int64Array::from(vec![100, 200])) as ArrayRef;
    let name_array = Arc::new(StringArray::from(vec!["alpha", "beta"])) as ArrayRef;

    let lat_array = Arc::new(Float64Array::from(vec![37.7749, 40.7128])) as ArrayRef;
    let lon_array = Arc::new(Float64Array::from(vec![-122.4194, -74.0060])) as ArrayRef;
    let location_array = Arc::new(StructArray::new(
        struct_fields,
        vec![lat_array, lon_array],
        None,
    )) as ArrayRef;

    let tags_values = Arc::new(StringArray::from(vec!["fast", "rust", "safe"])) as ArrayRef;
    let tags_offsets = OffsetBuffer::from_lengths(vec![2, 1]);
    let tags_item_field = Arc::new(
        Field::new("element", DataType::Utf8, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "7".into())])),
    );
    let tags_array = Arc::new(ListArray::new(
        tags_item_field,
        tags_offsets,
        tags_values,
        None,
    )) as ArrayRef;

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![id_array, name_array, location_array, tags_array],
    )
    .unwrap();
    (schema, batch)
}

fn write_parquet_file(path: &Path, schema: Arc<ArrowSchema>, batch: &RecordBatch) {
    let file = File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

#[tokio::test]
async fn scalar_and_nested_parquet_handoff_preserves_field_ids() {
    let root = tempfile::tempdir().unwrap();
    let parquet_path = root.path().join("nested.parquet");
    let (schema, batch) = make_nested_batch();
    write_parquet_file(&parquet_path, schema, &batch);

    let job = Job::new(limits(), root.path().join("scratch")).unwrap();
    job.register_parquet("handoff", &parquet_path)
        .await
        .unwrap();

    let frame = job.sql("SELECT * FROM handoff").await.unwrap();
    let observed = frame.schema();

    // Verify scalar columns
    assert_eq!(
        observed.field(0).metadata().get("PARQUET:field_id"),
        Some(&"1".to_string()),
        "id field_id preserved"
    );
    assert_eq!(
        observed.field(1).metadata().get("PARQUET:field_id"),
        Some(&"2".to_string()),
        "name field_id preserved"
    );

    // Verify nested struct and child fields
    let loc_field = observed.field(2);
    assert_eq!(
        loc_field.metadata().get("PARQUET:field_id"),
        Some(&"3".to_string()),
        "location struct field_id preserved"
    );
    let DataType::Struct(loc_children) = loc_field.data_type() else {
        panic!("location must be struct");
    };
    assert_eq!(
        loc_children[0].metadata().get("PARQUET:field_id"),
        Some(&"4".to_string()),
        "location.lat field_id preserved"
    );
    assert_eq!(
        loc_children[1].metadata().get("PARQUET:field_id"),
        Some(&"5".to_string()),
        "location.lon field_id preserved"
    );

    // Verify nested list and item field
    let tags_field = observed.field(3);
    assert_eq!(
        tags_field.metadata().get("PARQUET:field_id"),
        Some(&"6".to_string()),
        "tags list field_id preserved"
    );
    let DataType::List(item_child) = tags_field.data_type() else {
        panic!("tags must be list");
    };
    assert_eq!(
        item_child.metadata().get("PARQUET:field_id"),
        Some(&"7".to_string()),
        "tags.element field_id preserved"
    );
}

#[tokio::test]
async fn job_spec_parquet_handoff_preserves_field_ids_through_pipeline() {
    let root = tempfile::tempdir().unwrap();
    let parquet_path = root.path().join("input.parquet");
    let output_path = root.path().join("output.parquet");

    let (schema, batch) = make_nested_batch();
    write_parquet_file(&parquet_path, schema, &batch);

    let spec: JobSpec = serde_json::from_value(json!({
        "scratch": root.path().join("scratch"),
        "inputs": [{
            "kind": "parquet",
            "name": "raw_data",
            "path": parquet_path,
        }],
        "steps": [{
            "name": "transformed",
            "sql": "SELECT id, name, location, tags FROM raw_data",
            "materialize": true,
        }],
        "outputs": [{
            "name": "out",
            "path": output_path.clone(),
            "sql": "SELECT * FROM transformed",
            "settings": {
                "profile": "whole",
                "row_group_rows": 128,
                "order_by": [{"field": "id"}],
                "columns": [],
                "dictionary_columns": [],
                "delta_columns": [],
                "key_column": null,
                "created_by": "field_id_test",
                "footer_limit": 65536,
            }
        }]
    }))
    .unwrap();

    let result = spec.run(limits()).await.unwrap();
    assert_eq!(result.outputs.len(), 1);

    // Reopen output parquet file and check field IDs in Arrow schema
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        File::open(&output_path).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap();
    let out_schema = reader.schema();

    assert_eq!(
        out_schema.field(0).metadata().get("PARQUET:field_id"),
        Some(&"1".to_string())
    );
    assert_eq!(
        out_schema.field(1).metadata().get("PARQUET:field_id"),
        Some(&"2".to_string())
    );
    assert_eq!(
        out_schema.field(2).metadata().get("PARQUET:field_id"),
        Some(&"3".to_string())
    );
    let DataType::Struct(out_struct) = out_schema.field(2).data_type() else {
        panic!("location must remain struct");
    };
    assert_eq!(
        out_struct[0].metadata().get("PARQUET:field_id"),
        Some(&"4".to_string())
    );
    assert_eq!(
        out_struct[1].metadata().get("PARQUET:field_id"),
        Some(&"5".to_string())
    );
    assert_eq!(
        out_schema.field(3).metadata().get("PARQUET:field_id"),
        Some(&"6".to_string())
    );
    let DataType::List(out_item) = out_schema.field(3).data_type() else {
        panic!("tags must remain list");
    };
    assert_eq!(
        out_item.metadata().get("PARQUET:field_id"),
        Some(&"7".to_string())
    );
}

#[tokio::test]
async fn multiple_files_directory_handoff_merges_matching_field_ids() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("parts");
    std::fs::create_dir_all(&dir).unwrap();

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("k", DataType::Int64, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "10".into())])),
        Field::new("v", DataType::Utf8, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "20".into())])),
    ]));

    let batch1 = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            Arc::new(StringArray::from(vec!["one"])) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet_file(&dir.join("part1.parquet"), schema.clone(), &batch1);

    let batch2 = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![2])) as ArrayRef,
            Arc::new(StringArray::from(vec!["two"])) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet_file(&dir.join("part2.parquet"), schema.clone(), &batch2);

    let job = Job::new(limits(), root.path().join("scratch")).unwrap();
    job.register_parquet("parts_table", &dir).await.unwrap();

    let frame = job
        .sql("SELECT k, v FROM parts_table ORDER BY k")
        .await
        .unwrap();
    let observed = frame.schema();

    assert_eq!(
        observed.field(0).metadata().get("PARQUET:field_id"),
        Some(&"10".to_string()),
        "k field_id preserved across directory partition merge"
    );
    assert_eq!(
        observed.field(1).metadata().get("PARQUET:field_id"),
        Some(&"20".to_string()),
        "v field_id preserved across directory partition merge"
    );

    let batches = frame.collect().await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2);
}

#[tokio::test]
async fn conflicting_field_ids_across_files_in_directory_handoff_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("conflicting");
    std::fs::create_dir_all(&dir).unwrap();

    let schema1 = Arc::new(ArrowSchema::new(vec![
        Field::new("col_x", DataType::Int64, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "100".into())])),
    ]));
    let batch1 = RecordBatch::try_new(
        schema1.clone(),
        vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
    )
    .unwrap();
    write_parquet_file(&dir.join("part1.parquet"), schema1, &batch1);

    // Part 2 has conflicting field_id "200" on the same column name "col_x"
    let schema2 = Arc::new(ArrowSchema::new(vec![
        Field::new("col_x", DataType::Int64, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "200".into())])),
    ]));
    let batch2 = RecordBatch::try_new(
        schema2.clone(),
        vec![Arc::new(Int64Array::from(vec![2])) as ArrayRef],
    )
    .unwrap();
    write_parquet_file(&dir.join("part2.parquet"), schema2, &batch2);

    let job = Job::new(limits(), root.path().join("scratch")).unwrap();
    let registration = job.register_parquet("conflict_table", &dir).await;

    // Because skip_metadata=false, DataFusion/Arrow attempts to merge schemas across directory files.
    // If registration succeeds, the subsequent execution will fail due to conflicting field IDs.
    match registration {
        Err(err) => {
            // Registration refused the conflicting schema metadata directly
            let err_str = err.to_string();
            assert!(
                err_str.contains("Schema")
                    || err_str.contains("conflict")
                    || err_str.contains("metadata")
                    || err_str.contains("PARQUET"),
                "error must explain schema conflict: {err_str}"
            );
        }
        Ok(()) => {
            let query_result = job.sql("SELECT col_x FROM conflict_table").await;
            match query_result {
                Err(err) => {
                    let err_str = err.to_string();
                    assert!(
                        err_str.contains("Schema")
                            || err_str.contains("conflict")
                            || err_str.contains("metadata"),
                        "execution error must explain schema conflict: {err_str}"
                    );
                }
                Ok(frame) => {
                    let collect_result = frame.collect().await;
                    assert!(
                        collect_result.is_err(),
                        "collecting rows with conflicting field IDs across files must fail"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn missing_field_id_in_one_file_retains_existing_without_inventing_new_ids() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("partial");
    std::fs::create_dir_all(&dir).unwrap();

    // File 1: annotated has field_id "42", plain has NO field_id
    let schema1 = Arc::new(ArrowSchema::new(vec![
        Field::new("annotated", DataType::Int64, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "42".into())])),
        Field::new("plain", DataType::Utf8, false),
    ]));
    let batch1 = RecordBatch::try_new(
        schema1.clone(),
        vec![
            Arc::new(Int64Array::from(vec![10])) as ArrayRef,
            Arc::new(StringArray::from(vec!["hello"])) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet_file(&dir.join("file1.parquet"), schema1, &batch1);

    // File 2: neither column has field_id
    let schema2 = Arc::new(ArrowSchema::new(vec![
        Field::new("annotated", DataType::Int64, false),
        Field::new("plain", DataType::Utf8, false),
    ]));
    let batch2 = RecordBatch::try_new(
        schema2.clone(),
        vec![
            Arc::new(Int64Array::from(vec![20])) as ArrayRef,
            Arc::new(StringArray::from(vec!["world"])) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet_file(&dir.join("file2.parquet"), schema2, &batch2);

    let job = Job::new(limits(), root.path().join("scratch")).unwrap();
    job.register_parquet("partial_table", &dir).await.unwrap();

    let frame = job
        .sql("SELECT annotated, plain FROM partial_table ORDER BY annotated")
        .await
        .unwrap();
    let observed = frame.schema().clone();

    // Field annotated must retain its defined field ID "42"
    assert_eq!(
        observed.field(0).metadata().get("PARQUET:field_id"),
        Some(&"42".to_string()),
        "annotated field must retain existing field_id 42"
    );

    // Field plain must NOT have an invented field ID
    assert_eq!(
        observed.field(1).metadata().get("PARQUET:field_id"),
        None,
        "plain field must not have an invented field_id"
    );

    let batches = frame.collect().await.unwrap();
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 2);
    for batch in &batches {
        assert_eq!(
            batch.schema().field(0).metadata().get("PARQUET:field_id"),
            Some(&"42".to_string())
        );
        assert_eq!(
            batch.schema().field(1).metadata().get("PARQUET:field_id"),
            None
        );
    }

    // End-to-end JobSpec emission through Parquet writer preserves the schema decision.
    let out_path = root.path().join("partial_out.parquet");
    let spec: JobSpec = serde_json::from_value(json!({
        "scratch": root.path().join("job_scratch"),
        "inputs": [{"kind": "parquet", "name": "partial_table", "path": dir}],
        "steps": [],
        "outputs": [{
            "name": "out",
            "path": out_path,
            "sql": "SELECT annotated, plain FROM partial_table ORDER BY annotated",
            "settings": {
                "profile": "whole",
                "row_group_rows": 16,
                "order_by": [{"field": "annotated"}],
                "columns": [],
                "dictionary_columns": [],
                "delta_columns": [],
                "key_column": null,
                "created_by": "field-id-test",
                "footer_limit": 65536
            }
        }],
        "queries": []
    }))
    .unwrap();
    let result = spec.run(limits()).await.unwrap();
    assert_eq!(result.outputs[0].file.rows, 2);

    let file = File::open(&out_path).unwrap();
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    let emitted_schema = reader.schema();
    assert_eq!(
        emitted_schema.field(0).metadata().get("PARQUET:field_id"),
        Some(&"42".to_string())
    );
    assert_eq!(
        emitted_schema.field(1).metadata().get("PARQUET:field_id"),
        None
    );
    let emitted_batches: Vec<RecordBatch> = reader.collect::<Result<_, _>>().unwrap();
    let annotated_vals: Vec<i64> = emitted_batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(annotated_vals, vec![10, 20]);
}

#[tokio::test]
async fn materialized_memory_resident_and_spilled_steps_preserve_field_ids_identically() {
    let root = tempfile::tempdir().unwrap();
    let parquet_path = root.path().join("input.parquet");
    let (schema, batch) = make_nested_batch();
    write_parquet_file(&parquet_path, schema, &batch);

    // 1. High memory job (memory-resident step)
    let job_mem = Job::new(limits(), root.path().join("scratch_mem")).unwrap();
    job_mem
        .register_parquet("source", &parquet_path)
        .await
        .unwrap();
    job_mem
        .materialize("step_mem", "SELECT * FROM source")
        .await
        .unwrap();

    let frame_mem = job_mem.sql("SELECT * FROM step_mem").await.unwrap();
    let schema_mem = frame_mem.schema();

    assert_eq!(
        schema_mem.field(0).metadata().get("PARQUET:field_id"),
        Some(&"1".to_string())
    );
    assert_eq!(
        schema_mem.field(1).metadata().get("PARQUET:field_id"),
        Some(&"2".to_string())
    );
    assert_eq!(
        schema_mem.field(2).metadata().get("PARQUET:field_id"),
        Some(&"3".to_string())
    );
    assert_eq!(
        schema_mem.field(3).metadata().get("PARQUET:field_id"),
        Some(&"6".to_string())
    );

    // 2. Low memory job (forces scratch spill and read_spill)
    let job_spill = Job::new(tight_limits(), root.path().join("scratch_spill")).unwrap();
    job_spill
        .register_parquet("source", &parquet_path)
        .await
        .unwrap();
    job_spill
        .materialize("step_spill", "SELECT * FROM source")
        .await
        .unwrap();

    let frame_spill = job_spill.sql("SELECT * FROM step_spill").await.unwrap();
    let schema_spill = frame_spill.schema();

    assert_eq!(
        schema_spill.field(0).metadata().get("PARQUET:field_id"),
        Some(&"1".to_string())
    );
    assert_eq!(
        schema_spill.field(1).metadata().get("PARQUET:field_id"),
        Some(&"2".to_string())
    );
    assert_eq!(
        schema_spill.field(2).metadata().get("PARQUET:field_id"),
        Some(&"3".to_string())
    );
    assert_eq!(
        schema_spill.field(3).metadata().get("PARQUET:field_id"),
        Some(&"6".to_string())
    );

    // Compare fields between memory-resident and spilled steps
    for i in 0..schema_mem.fields().len() {
        assert_eq!(
            schema_mem.field(i).metadata(),
            schema_spill.field(i).metadata(),
            "field {} metadata must match between memory and spilled step",
            schema_mem.field(i).name()
        );
    }
}

#[tokio::test]
async fn cross_budget_memory_and_spilled_handoff_output_bytes_are_identical() {
    let root = tempfile::tempdir().unwrap();
    let parquet_path = root.path().join("input.parquet");
    let mem_output = root.path().join("mem_output.parquet");
    let spill_output = root.path().join("spill_output.parquet");

    const ROWS: usize = 2048;
    let lat_field = Field::new("lat", DataType::Float64, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "4".into())]));
    let lon_field = Field::new("lon", DataType::Float64, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "5".into())]));
    let struct_fields = Fields::from(vec![lat_field, lon_field]);
    let item_field = Field::new("element", DataType::Utf8, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "7".into())]));
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
        Field::new("name", DataType::Utf8, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "2".into())])),
        Field::new("location", DataType::Struct(struct_fields.clone()), false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "3".into())])),
        Field::new("tags", DataType::List(Arc::new(item_field)), false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "6".into())])),
    ]));
    let pad = "x".repeat(1000);
    let id_array = Arc::new(Int64Array::from_iter_values(0..ROWS as i64)) as ArrayRef;
    let name_array = Arc::new(StringArray::from_iter_values(
        (0..ROWS).map(|i| format!("name-{i:04}-{pad}")),
    )) as ArrayRef;
    let lat_array = Arc::new(Float64Array::from(vec![37.7749; ROWS])) as ArrayRef;
    let lon_array = Arc::new(Float64Array::from(vec![-122.4194; ROWS])) as ArrayRef;
    let location_array = Arc::new(StructArray::new(
        struct_fields,
        vec![lat_array, lon_array],
        None,
    )) as ArrayRef;
    let tags_values = Arc::new(StringArray::from(vec!["tag"; ROWS])) as ArrayRef;
    let tags_offsets = OffsetBuffer::from_lengths(vec![1; ROWS]);
    let tags_item_field = Arc::new(
        Field::new("element", DataType::Utf8, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "7".into())])),
    );
    let tags_array = Arc::new(ListArray::new(
        tags_item_field,
        tags_offsets,
        tags_values,
        None,
    )) as ArrayRef;
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![id_array, name_array, location_array, tags_array],
    )
    .unwrap();
    write_parquet_file(&parquet_path, schema, &batch);

    let make_spec = |scratch_name: &str, output_path: &Path| -> JobSpec {
        serde_json::from_value(json!({
            "scratch": root.path().join(scratch_name),
            "inputs": [{
                "kind": "parquet",
                "name": "raw_data",
                "path": parquet_path,
            }],
            "steps": [{
                "name": "transformed",
                "sql": "SELECT id, name, location, tags FROM raw_data",
                "materialize": true,
            }],
            "outputs": [{
                "name": "out",
                "path": output_path,
                "sql": "SELECT * FROM transformed",
                "settings": {
                    "profile": "whole",
                    "row_group_rows": 128,
                    "order_by": [{"field": "id"}],
                    "columns": [],
                    "dictionary_columns": [],
                    "delta_columns": [],
                    "key_column": null,
                    "created_by": "field_id_cross_budget_test",
                    "footer_limit": 65536,
                }
            }]
        }))
        .unwrap()
    };

    let mem_limits = Limits {
        compute_threads: 2,
        memory_bytes: 64 << 20,
        max_batch_bytes: 512 << 10,
        max_metadata_bytes: 2 << 20,
        batch_rows: 64,
        scratch_bytes: 32 << 20,
    };

    let low_limits = Limits {
        compute_threads: 2,
        memory_bytes: 12 << 20,
        max_batch_bytes: 256 << 10,
        max_metadata_bytes: 1 << 20,
        batch_rows: 64,
        scratch_bytes: 32 << 20,
    };

    let mem_res = make_spec("scratch_mem", &mem_output)
        .run(mem_limits)
        .await
        .unwrap();
    let spill_res = make_spec("scratch_spill", &spill_output)
        .run(low_limits)
        .await
        .unwrap();

    assert_eq!(mem_res.steps[0].storage, docspec::job::StepStorage::Memory);
    assert_eq!(
        spill_res.steps[0].storage,
        docspec::job::StepStorage::Scratch
    );

    let mem_bytes = std::fs::read(&mem_output).unwrap();
    let spill_bytes = std::fs::read(&spill_output).unwrap();
    assert_eq!(
        mem_bytes, spill_bytes,
        "ordered output parquet bytes must be identical across memory-resident and spilled budgets"
    );

    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        File::open(&spill_output).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap();
    let out_schema = reader.schema();
    assert_eq!(
        out_schema.field(0).metadata().get("PARQUET:field_id"),
        Some(&"1".to_string())
    );
    assert_eq!(
        out_schema.field(1).metadata().get("PARQUET:field_id"),
        Some(&"2".to_string())
    );
    assert_eq!(
        out_schema.field(2).metadata().get("PARQUET:field_id"),
        Some(&"3".to_string())
    );
    let DataType::Struct(out_struct) = out_schema.field(2).data_type() else {
        panic!("location must remain struct");
    };
    assert_eq!(
        out_struct[0].metadata().get("PARQUET:field_id"),
        Some(&"4".to_string())
    );
    assert_eq!(
        out_struct[1].metadata().get("PARQUET:field_id"),
        Some(&"5".to_string())
    );
    assert_eq!(
        out_schema.field(3).metadata().get("PARQUET:field_id"),
        Some(&"6".to_string())
    );
    let DataType::List(out_item) = out_schema.field(3).data_type() else {
        panic!("tags must remain list");
    };
    assert_eq!(
        out_item.metadata().get("PARQUET:field_id"),
        Some(&"7".to_string())
    );
}

#[tokio::test]
async fn union_across_parquet_handoffs_reconciles_scalar_and_nested_field_ids() {
    let root = tempfile::tempdir().unwrap();
    let left_path = root.path().join("left.parquet");
    let right_path = root.path().join("right.parquet");
    let output_path = root.path().join("union_out.parquet");

    let (left_schema, left_batch) = make_nested_batch();
    write_parquet_file(&left_path, left_schema, &left_batch);

    // Right handoff:
    // - id agrees (1)
    // - name conflicts (2 vs 200 -> must drop without inventing)
    // - location struct agrees (3), lat agrees (4), lon conflicts (5 vs 500 -> must drop)
    // - tags list agrees (6), tags.element has NO field_id (untagged -> keep 7 from left)
    let right_lat = Field::new("lat", DataType::Float64, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "4".into())]));
    let right_lon = Field::new("lon", DataType::Float64, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "500".into())]));
    let right_struct_fields = Fields::from(vec![right_lat, right_lon]);
    let right_item_field = Arc::new(Field::new("element", DataType::Utf8, false));

    let right_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
        Field::new("name", DataType::Utf8, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "200".into())])),
        Field::new(
            "location",
            DataType::Struct(right_struct_fields.clone()),
            false,
        )
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "3".into())])),
        Field::new("tags", DataType::List(right_item_field.clone()), false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "6".into())])),
    ]));

    let right_batch = RecordBatch::try_new(
        right_schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![300])) as ArrayRef,
            Arc::new(StringArray::from(vec!["gamma"])) as ArrayRef,
            Arc::new(StructArray::new(
                right_struct_fields,
                vec![
                    Arc::new(Float64Array::from(vec![51.5074])) as ArrayRef,
                    Arc::new(Float64Array::from(vec![-0.1278])) as ArrayRef,
                ],
                None,
            )) as ArrayRef,
            Arc::new(ListArray::new(
                right_item_field,
                OffsetBuffer::from_lengths(vec![1]),
                Arc::new(StringArray::from(vec!["native"])),
                None,
            )) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet_file(&right_path, right_schema, &right_batch);

    let spec: JobSpec = serde_json::from_value(json!({
        "scratch": root.path().join("scratch"),
        "inputs": [
            {"kind": "parquet", "name": "left_in", "path": left_path},
            {"kind": "parquet", "name": "right_in", "path": right_path}
        ],
        "steps": [{
            "name": "combined",
            "sql": "SELECT id, name, location, tags FROM left_in UNION ALL SELECT id, name, location, tags FROM right_in",
            "materialize": true
        }],
        "outputs": [{
            "name": "out",
            "path": output_path,
            "sql": "SELECT * FROM combined",
            "settings": {
                "profile": "whole",
                "row_group_rows": 128,
                "order_by": [{"field": "id"}],
                "columns": [],
                "dictionary_columns": [],
                "delta_columns": [],
                "key_column": null,
                "created_by": "union_field_id_test",
                "footer_limit": 65536
            }
        }]
    }))
    .unwrap();

    let result = spec.run(limits()).await.unwrap();
    assert_eq!(result.outputs[0].file.rows, 3);

    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        File::open(&output_path).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap();
    let out_schema = reader.schema();

    assert_eq!(
        out_schema.field(0).metadata().get("PARQUET:field_id"),
        Some(&"1".to_string()),
        "agreeing scalar field_id preserved"
    );
    assert_eq!(
        out_schema.field(1).metadata().get("PARQUET:field_id"),
        None,
        "conflicting scalar field_id dropped"
    );
    assert_eq!(
        out_schema.field(2).metadata().get("PARQUET:field_id"),
        Some(&"3".to_string()),
        "agreeing struct field_id preserved"
    );
    let DataType::Struct(out_struct) = out_schema.field(2).data_type() else {
        panic!("location must remain struct");
    };
    assert_eq!(
        out_struct[0].metadata().get("PARQUET:field_id"),
        Some(&"4".to_string()),
        "agreeing nested struct child field_id preserved"
    );
    assert_eq!(
        out_struct[1].metadata().get("PARQUET:field_id"),
        None,
        "conflicting nested struct child field_id dropped"
    );
    assert_eq!(
        out_schema.field(3).metadata().get("PARQUET:field_id"),
        Some(&"6".to_string()),
        "agreeing list field_id preserved"
    );
    let DataType::List(out_item) = out_schema.field(3).data_type() else {
        panic!("tags must remain list");
    };
    assert_eq!(
        out_item.metadata().get("PARQUET:field_id"),
        Some(&"7".to_string()),
        "valid nested list item field_id retained when other branch is untagged"
    );
}

#[tokio::test]
async fn cross_budget_limits_matrix_keeps_exported_parquet_hashes_identical() {
    let root = tempfile::tempdir().unwrap();
    let parquet_path = root.path().join("input.parquet");

    const ROWS: usize = 1024;
    let lat_field = Field::new("lat", DataType::Float64, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "4".into())]));
    let lon_field = Field::new("lon", DataType::Float64, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "5".into())]));
    let struct_fields = Fields::from(vec![lat_field, lon_field]);
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
        Field::new("payload", DataType::Utf8, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "2".into())])),
        Field::new("location", DataType::Struct(struct_fields.clone()), false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "3".into())])),
    ]));
    let pad = "p".repeat(1024);
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            // Unsorted input order so every run exercises ordering + unique-key export.
            Arc::new(Int64Array::from_iter_values((0..ROWS as i64).rev())) as ArrayRef,
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| format!("row-{i:04}-{pad}")),
            )) as ArrayRef,
            Arc::new(StructArray::new(
                struct_fields,
                vec![
                    Arc::new(Float64Array::from(vec![38.8895; ROWS])) as ArrayRef,
                    Arc::new(Float64Array::from(vec![-77.0353; ROWS])) as ArrayRef,
                ],
                None,
            )) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet_file(&parquet_path, schema, &batch);

    let profiles = [
        ("whole", json!({"profile": "whole", "key_column": null})),
        ("ranged", json!({"profile": "ranged", "key_column": null})),
        ("lookup", json!({"profile": "lookup", "key_column": "id"})),
    ];

    let budgets = [
        (
            "high_mem_4threads_large_batch",
            Limits {
                compute_threads: 4,
                memory_bytes: 64 << 20,
                max_batch_bytes: 2 << 20,
                max_metadata_bytes: 2 << 20,
                batch_rows: 256,
                scratch_bytes: 32 << 20,
            },
            docspec::job::StepStorage::Memory,
        ),
        (
            "tight_spill_1thread_tiny_batch",
            Limits {
                compute_threads: 1,
                memory_bytes: 8 << 20,
                max_batch_bytes: 256 << 10,
                max_metadata_bytes: 1 << 20,
                batch_rows: 13,
                scratch_bytes: 32 << 20,
            },
            docspec::job::StepStorage::Scratch,
        ),
    ];

    for (profile_name, profile_cfg) in profiles {
        let mut baseline: Option<(String, Vec<u8>)> = None;
        for (budget_name, limit_cfg, expected_storage) in &budgets {
            let out_path = root
                .path()
                .join(format!("{profile_name}_{budget_name}.parquet"));
            let spec: JobSpec = serde_json::from_value(json!({
                "scratch": root.path().join(format!("scratch_{profile_name}_{budget_name}")),
                "inputs": [{"kind": "parquet", "name": "raw", "path": parquet_path}],
                "steps": [{
                    "name": "staged",
                    "sql": "SELECT id, payload, location FROM raw",
                    "materialize": true
                }],
                "outputs": [{
                    "name": "out",
                    "path": out_path,
                    "sql": "SELECT * FROM staged",
                    "settings": {
                        "profile": profile_cfg["profile"],
                        "row_group_rows": 128,
                        "order_by": [{"field": "id"}],
                        "columns": [],
                        "dictionary_columns": [],
                        "delta_columns": [],
                        "key_column": profile_cfg["key_column"],
                        "created_by": "cross_budget_matrix_test",
                        "footer_limit": 65536
                    }
                }]
            }))
            .unwrap();
            let res = spec.run(limit_cfg.clone()).await.unwrap();
            assert_eq!(
                res.steps[0].storage, *expected_storage,
                "{profile_name}/{budget_name}"
            );
            let bytes = std::fs::read(&out_path).unwrap();
            let sha = res.outputs[0].file.sha256.clone();
            match &baseline {
                None => baseline = Some((sha, bytes)),
                Some((base_sha, base_bytes)) => {
                    assert_eq!(
                        &sha, base_sha,
                        "{profile_name}: sha256 differed under {budget_name}"
                    );
                    assert_eq!(
                        &bytes, base_bytes,
                        "{profile_name}: parquet bytes differed under {budget_name}"
                    );
                }
            }
        }
    }
}
