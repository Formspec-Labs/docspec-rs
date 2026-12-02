//! Receipt verification rejects changed native payload types even for equal null rows.

#![cfg(unix)]

use super::*;

#[tokio::test]
async fn equal_null_receipts_cannot_hide_a_changed_native_payload_type() {
    let pin_budget = docspec::budget::Budget::new(limits()).unwrap();
    let root = TempDir::new().unwrap();
    let (engine, initial) = fixture(root.path()).await;
    let positions = locations(&engine, &initial).await;
    let expected = vec![(positions[0].1.clone(), None)];
    let attachment = request(root.path(), &initial, "attached-null", &expected, &[]);
    let attached = engine.update_evidence(&attachment).await.unwrap();
    let replacement = request(root.path(), &attached, "replaced-null", &expected, &[]);
    let replaced = engine.update_evidence(&replacement).await.unwrap();
    assert_eq!(receipts(&engine, &attached).await, expected);
    assert_eq!(receipts(&engine, &replaced).await, expected);

    // Use the normal native writer to produce a valid table with identical keys
    // and null values. A union could coerce these null payloads without exposing
    // that the table changed evidence from string to long.
    let typed = engine
        .run(&RunSpec {
            dataset: id("typed-receipts"),
            operation: id("long-payload"),
            base: None,
            relationship: None,
            input: attachment.replacements.path.clone(),
            expected_digest: attachment.replacements.digest.clone(),
            sql: format!(
                "SELECT {SOURCE_FILE}, {SOURCE_ROW}, CAST({EVIDENCE} AS BIGINT) AS {EVIDENCE} FROM input"
            ),
            definition: "typed-receipts-v1".into(),
            partition_by: Vec::new(),
        })
        .await
        .unwrap();
    verify_release(&typed, limits()).await.unwrap();
    let table = &typed.dataset.groups["source"];
    let native = storage::open_pin(table, &pin_budget).await.unwrap();
    let schema =
        iceberg::arrow::schema_to_arrow_schema(native.metadata().current_schema()).unwrap();
    assert_eq!(
        schema.field_with_name(EVIDENCE).unwrap().data_type(),
        &DataType::Int64
    );
    let batches = engine
        .read_group(&typed, "source")
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(
        batches[0]
            .column_by_name(SOURCE_FILE)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        positions[0].1.0
    );
    assert_eq!(
        batches[0]
            .column_by_name(SOURCE_ROW)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        positions[0].1.1
    );
    assert!(batches[0].column_by_name(EVIDENCE).unwrap().is_null(0));

    for (name, original, reason) in [
        (
            "initial-attachment",
            &attached,
            "receipt values changed their complete field types or nullability",
        ),
        (
            "replacement",
            &replaced,
            "receipt schema differs from its retained predecessor",
        ),
    ] {
        let mut forged = original.clone();
        forged.dataset.evidence.as_mut().unwrap().table = table.clone();
        let path = root.path().join(format!("{name}.json"));
        std::fs::write(&path, serde_json::to_vec(&forged.dataset).unwrap()).unwrap();
        let (digest, bytes) = storage::digest(&path).unwrap();
        forged.manifest = docspec::model::ObjectRef {
            owner: forged.dataset.dataset.clone(),
            path: path.to_string_lossy().into_owned(),
            digest,
            bytes,
        };
        let error = verify_release(&forged, limits()).await.unwrap_err();
        assert_eq!(error.code(), "invalid_evidence", "{name}: {error}");
        assert!(error.to_string().contains(reason), "{name}: {error}");
        verify_release(original, limits()).await.unwrap();
    }
}
