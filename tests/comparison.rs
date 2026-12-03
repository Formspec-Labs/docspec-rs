//! Exact comparison expectations use Rust bags and endpoint occurrence addresses.

use super::scalar;

use arrow::{
    array::{Int64Array, StringArray, StructArray},
    record_batch::RecordBatch,
};
use docspec::{
    Engine,
    model::{
        ChangeDescriptor, ComparisonFallback, ComparisonIdentity, ComparisonOptions,
        ComparisonPath, ReleasePin, RunSpec, SchemaField, SchemaSpec, UpdateSpec,
    },
    storage,
};
use futures::TryStreamExt;
use std::collections::BTreeMap;

type Row = (Option<i64>, Option<String>);
type Member = (String, i64, Row);
type Change = (String, Member);

fn members(batch: &RecordBatch, nested: bool) -> Vec<Member> {
    let (files, rows, ids, texts) = if nested {
        let values = batch
            .column_by_name("values")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        (
            batch.column_by_name("file").unwrap(),
            batch.column_by_name("row").unwrap(),
            values.column_by_name("id").unwrap(),
            values.column_by_name("text").unwrap(),
        )
    } else {
        (
            batch.column_by_name(storage::OCCURRENCE_FILE).unwrap(),
            batch.column_by_name(storage::OCCURRENCE_ROW).unwrap(),
            batch.column_by_name("id").unwrap(),
            batch.column_by_name("text").unwrap(),
        )
    };
    files
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .zip(rows.as_any().downcast_ref::<Int64Array>().unwrap().iter())
        .zip(
            ids.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .zip(texts.as_any().downcast_ref::<StringArray>().unwrap().iter()),
        )
        .map(|((file, row), (id, text))| {
            (
                file.unwrap().to_owned(),
                row.unwrap(),
                (id, text.map(str::to_owned)),
            )
        })
        .collect()
}

async fn endpoint(engine: &Engine, release: &ReleasePin) -> Vec<Member> {
    let batches: Vec<RecordBatch> = engine
        .read_source_occurrences(release)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|batch| members(batch, false))
        .collect()
}

async fn changes(
    engine: &Engine,
    before: &ReleasePin,
    after: &ReleasePin,
    options: &ComparisonOptions,
) -> (ChangeDescriptor, Vec<Change>) {
    let mut stream = engine
        .changes(before, after, "source", options)
        .await
        .unwrap();
    let descriptor = serde_json::from_str(&stream.schema().metadata()["docspec.change"]).unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let sides = batch
            .column_by_name("side")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        rows.extend(
            sides
                .iter()
                .zip(members(&batch, true))
                .map(|(side, member)| (side.unwrap().to_owned(), member)),
        );
    }
    rows.sort();
    (descriptor, rows)
}

fn difference<T: Ord + Clone>(before: &[T], after: &[T]) -> BTreeMap<T, i64> {
    let mut counts = BTreeMap::new();
    for (values, weight) in [(before, -1), (after, 1)] {
        for row in values {
            *counts.entry(row.clone()).or_default() += weight;
        }
    }
    counts.retain(|_, count| *count != 0);
    counts
}

async fn schema_edit(engine: &Engine, base: &ReleasePin, fields: &[(i32, &str)]) -> ReleasePin {
    engine
        .evolve_schema(&SchemaSpec {
            dataset: base.dataset.dataset.clone(),
            operation: scalar::id("schema-edit"),
            base: base.id.clone(),
            definition: base.dataset.definition.clone(),
            next_definition: "schema-next".into(),
            fields: fields
                .iter()
                .map(|(id, name)| SchemaField {
                    id: *id,
                    name: (*name).into(),
                })
                .collect(),
            additions: vec![],
            write_defaults: BTreeMap::new(),
        })
        .await
        .unwrap()
}

async fn assert_schema_difference(
    engine: &Engine,
    before: &ReleasePin,
    after: &ReleasePin,
    expected: &BTreeMap<Row, i64>,
    field_ids: &[i32],
    field_names: &[&str],
) {
    for identity in [ComparisonIdentity::Values, ComparisonIdentity::Occurrences] {
        for force_full in [false, true] {
            let options = ComparisonOptions {
                identity,
                force_full,
            };
            let counts = engine
                .compare_with_options(before, after, "source", &options)
                .await
                .unwrap();
            assert!(!counts.same_schema);
            assert!(counts.descriptor.effects.schema_changed);
            assert!(counts.descriptor.comparable_values);
            assert_eq!(counts.descriptor.path, ComparisonPath::Full);
            assert_eq!(
                counts.descriptor.fallback,
                Some(if force_full {
                    ComparisonFallback::Forced
                } else {
                    ComparisonFallback::SchemaChanged
                })
            );
            assert_eq!(counts.descriptor.field_ids, field_ids);
            assert_eq!(
                (counts.added_rows, counts.removed_rows),
                (
                    Some(expected.values().filter(|v| **v > 0).sum::<i64>() as u64),
                    Some(-expected.values().filter(|v| **v < 0).sum::<i64>() as u64),
                )
            );
            let mut stream = engine
                .changes(before, after, "source", &options)
                .await
                .unwrap();
            let descriptor: ChangeDescriptor =
                serde_json::from_str(&stream.schema().metadata()["docspec.change"]).unwrap();
            assert_eq!(descriptor, counts.descriptor);
            let value_schema = stream.schema();
            let arrow::datatypes::DataType::Struct(fields) =
                value_schema.field_with_name("values").unwrap().data_type()
            else {
                panic!("change values must be typed fields");
            };
            assert_eq!(
                fields
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                field_names
            );
            let id_index = field_ids.iter().position(|id| *id == 1).unwrap();
            let text_index = field_ids.iter().position(|id| *id == 2).unwrap();
            let mut actual = BTreeMap::new();
            let mut emitted = [0_u64; 2];
            while let Some(batch) = stream.try_next().await.unwrap() {
                let sides = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let values = batch
                    .column(3)
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap();
                let ids = values
                    .column(id_index)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let texts = values
                    .column(text_index)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for ((side, id), text) in sides.iter().zip(ids.iter()).zip(texts.iter()) {
                    let weight = if side == Some("before") {
                        emitted[1] += 1;
                        -1
                    } else {
                        assert_eq!(side, Some("after"));
                        emitted[0] += 1;
                        1
                    };
                    *actual.entry((id, text.map(str::to_owned))).or_default() += weight;
                }
            }
            actual.retain(|_, count| *count != 0);
            assert_eq!(&actual, expected);
            assert_eq!(
                (Some(emitted[0]), Some(emitted[1])),
                (counts.added_rows, counts.removed_rows)
            );
        }
    }
}

#[tokio::test]
async fn stable_source_ids_compare_renames_reorders_and_reused_display_names() {
    for selected in [
        [(1, "comment_id"), (2, "body \"text\"")],
        [(2, "text"), (1, "id")],
        [(2, "id"), (1, "text")],
    ] {
        let root = tempfile::tempdir().unwrap();
        let (engine, before, _) = scalar::fixture(root.path(), false).await;
        let after = schema_edit(&engine, &before, &selected).await;
        assert_schema_difference(
            &engine,
            &before,
            &after,
            &BTreeMap::new(),
            &[1, 2],
            &["id", "text"],
        )
        .await;
        assert_schema_difference(
            &engine,
            &after,
            &before,
            &BTreeMap::new(),
            &selected.map(|field| field.0),
            &selected.map(|field| field.1),
        )
        .await;
    }
}

#[tokio::test]
async fn coincident_native_ids_do_not_align_unrelated_or_freshly_rebuilt_sources() {
    let pin_budget = docspec::budget::Budget::new(scalar::limits()).unwrap();
    for same_dataset in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (engine, before, original) = scalar::fixture(root.path(), false).await;
        let input = scalar::input(&root.path().join("rebuild.parquet"), &original);
        let fresh = RunSpec {
            dataset: if same_dataset {
                before.dataset.dataset.clone()
            } else {
                scalar::id("unrelated")
            },
            operation: scalar::id("fresh-build"),
            base: None,
            relationship: None,
            input: input.path,
            expected_digest: input.digest,
            sql: "SELECT id AS temperature_c, text AS description FROM input".into(),
            definition: "v1".into(),
            partition_by: Vec::new(),
        };
        if same_dataset {
            let based = RunSpec {
                operation: scalar::id("silent-rename"),
                base: Some(before.id.clone()),
                ..fresh.clone()
            };
            assert_eq!(
                engine.run(&based).await.unwrap_err().code(),
                "schema_mismatch"
            );
            assert_eq!(
                engine.latest(&before.dataset.dataset).await.unwrap(),
                before.clone()
            );
        }
        let after = engine.run(&fresh).await.unwrap();
        // Independent authoring can allocate coincident numbers. A based Build
        // must instead preserve existing meaning and refuses the silent rename.
        for release in [&before, &after] {
            let native = storage::open_pin(&release.dataset.groups["source"], &pin_budget)
                .await
                .unwrap();
            assert_eq!(
                native
                    .metadata()
                    .current_schema()
                    .as_struct()
                    .fields()
                    .iter()
                    .map(|field| field.id)
                    .collect::<Vec<_>>(),
                vec![1, 2]
            );
        }
        for (first, second) in [(&before, &after), (&after, &before)] {
            for identity in [ComparisonIdentity::Values, ComparisonIdentity::Occurrences] {
                for force_full in [false, true] {
                    let options = ComparisonOptions {
                        identity,
                        force_full,
                    };
                    let counts = engine
                        .compare_with_options(first, second, "source", &options)
                        .await
                        .unwrap();
                    assert!(!counts.descriptor.comparable_values);
                    assert!(counts.descriptor.effects.schema_changed);
                    assert_eq!((counts.added_rows, counts.removed_rows), (None, None));
                    assert_eq!(counts.descriptor.path, ComparisonPath::Full);
                    assert_eq!(
                        counts.descriptor.fallback,
                        Some(ComparisonFallback::SchemaChanged)
                    );
                    let error = match engine.changes(first, second, "source", &options).await {
                        Ok(_) => panic!("unqualified field identity must refuse"),
                        Err(error) => error,
                    };
                    assert_eq!(error.code(), "comparison_schema_changed");
                }
            }
        }
    }
}

#[tokio::test]
async fn stable_source_ids_compare_actual_changes_after_rename_and_reorder() {
    let root = tempfile::tempdir().unwrap();
    let (engine, before, original) = scalar::fixture(root.path(), false).await;
    let replacements = vec![(Some(1), Some("changed".into())), (Some(0), None)];
    let updated = engine
        .update(&UpdateSpec {
            dataset: before.dataset.dataset.clone(),
            operation: scalar::id("value-update"),
            definition: "v1".into(),
            base: before.id.clone(),
            keys: vec!["id".into()],
            replacements: scalar::input(&root.path().join("replacements.parquet"), &replacements),
            deletions: None,
            merge: None,
            relationship: None,
        })
        .await
        .unwrap();
    // Names deliberately switch identities while root order also changes.
    let after = schema_edit(&engine, &updated, &[(2, "id"), (1, "text")]).await;
    let removed = original
        .into_iter()
        .filter(|row| matches!(row.0, Some(0 | 1)))
        .collect::<Vec<_>>();
    let expected = difference(&removed, &replacements);
    assert_eq!(removed.len(), 3);
    assert_schema_difference(
        &engine,
        &before,
        &after,
        &expected,
        &[1, 2],
        &["id", "text"],
    )
    .await;
    assert_schema_difference(
        &engine,
        &after,
        &before,
        &difference(&replacements, &removed),
        &[2, 1],
        &["id", "text"],
    )
    .await;
}

#[tokio::test]
async fn streaming_values_and_occurrences_match_independent_bags_in_both_directions() {
    let root = tempfile::tempdir().unwrap();
    let (engine, before, original) = scalar::fixture(root.path(), false).await;
    let old = endpoint(&engine, &before).await;
    // Identical duplicates, null and empty values, shrinkage, insertion, and a
    // same-value replacement whose birth identity still changes.
    let replacements = vec![
        (Some(1), Some("duplicate".into())),
        (Some(1), Some("duplicate".into())),
        (None, None),
        (Some(4096), Some(String::new())),
    ];
    let after = engine
        .update(&UpdateSpec {
            dataset: before.dataset.dataset.clone(),
            operation: scalar::id("changes"),
            definition: "v1".into(),
            base: before.id.clone(),
            keys: vec!["id".into()],
            replacements: scalar::input(&root.path().join("replacements.parquet"), &replacements),
            deletions: None,
            merge: None,
            relationship: None,
        })
        .await
        .unwrap();
    let mut expected_values = original
        .iter()
        .filter(|row| row.0.is_some() && row.0 != Some(1))
        .cloned()
        .collect::<Vec<_>>();
    expected_values.extend(replacements);
    let new = endpoint(&engine, &after).await;
    assert!(
        difference(
            &expected_values,
            &new.iter().map(|row| row.2.clone()).collect::<Vec<_>>()
        )
        .is_empty()
    );

    for (first, second, first_members, second_members, first_values, second_values) in [
        (&before, &after, &old, &new, &original, &expected_values),
        (&after, &before, &new, &old, &expected_values, &original),
    ] {
        for identity in [ComparisonIdentity::Values, ComparisonIdentity::Occurrences] {
            let options = ComparisonOptions {
                identity,
                force_full: false,
            };
            let (description, rows) = changes(&engine, first, second, &options).await;
            assert_eq!(description.before, first.version_ref());
            assert_eq!(description.after, second.version_ref());
            assert_eq!(description.identity, identity);
            if first.id == before.id {
                assert_eq!(description.path, ComparisonPath::ForwardChanges);
                assert_eq!(description.fallback, None);
            } else {
                assert_eq!(description.path, ComparisonPath::Full);
                assert_eq!(description.fallback, Some(ComparisonFallback::NotForward));
            }
            assert_eq!(description.field_ids, vec![1, 2]);
            for (side, member) in &rows {
                assert!(
                    if side == "before" {
                        first_members
                    } else {
                        second_members
                    }
                    .contains(member)
                );
            }
            let actual_before = rows
                .iter()
                .filter(|row| row.0 == "before")
                .map(|row| row.1.clone())
                .collect::<Vec<_>>();
            let actual_after = rows
                .iter()
                .filter(|row| row.0 == "after")
                .map(|row| row.1.clone())
                .collect::<Vec<_>>();
            if identity == ComparisonIdentity::Values {
                let a = actual_before
                    .iter()
                    .map(|row| row.2.clone())
                    .collect::<Vec<_>>();
                let b = actual_after
                    .iter()
                    .map(|row| row.2.clone())
                    .collect::<Vec<_>>();
                assert_eq!(difference(&a, &b), difference(first_values, second_values));
                assert!(
                    a.iter().all(|row| !b.contains(row)),
                    "equal values must cancel"
                );
            } else {
                assert_eq!(
                    difference(&actual_before, &actual_after),
                    difference(first_members, second_members)
                );
                assert!(actual_before.iter().all(|row| !actual_after.contains(row)));
            }
            let counts = engine
                .compare_with_options(first, second, "source", &options)
                .await
                .unwrap();
            assert_eq!(counts.descriptor, description);
            assert_eq!(counts.added_rows, Some(actual_after.len() as u64));
            assert_eq!(counts.removed_rows, Some(actual_before.len() as u64));
        }
    }
}

#[tokio::test]
async fn unchanged_pins_skip_payloads_and_force_full_preserves_read_failures() {
    let root = tempfile::tempdir().unwrap();
    let (engine, before, _) = scalar::fixture(root.path(), false).await;
    let payload = before.dataset.groups["source"]
        .objects
        .iter()
        .find(|object| object.path.ends_with(".parquet"))
        .unwrap();
    std::fs::write(&payload.path, b"broken").unwrap();
    let (description, rows) =
        changes(&engine, &before, &before, &ComparisonOptions::default()).await;
    assert_eq!(description.path, ComparisonPath::Unchanged);
    assert!(description.fallback.is_none());
    assert!(rows.is_empty());
    let forced = engine
        .changes(
            &before,
            &before,
            "source",
            &ComparisonOptions {
                force_full: true,
                ..Default::default()
            },
        )
        .await;
    match forced {
        Err(_) => {}
        Ok(stream) => assert!(stream.try_collect::<Vec<_>>().await.is_err()),
    }
}

#[tokio::test]
async fn schema_changes_are_explicit_in_counts_and_refused_for_streams() {
    let root = tempfile::tempdir().unwrap();
    let (engine, before, rows) = scalar::fixture(root.path(), false).await;
    let input = scalar::input(&root.path().join("typed.parquet"), &rows);
    let after = engine
        .run(&RunSpec {
            dataset: scalar::id("different-types"),
            operation: scalar::id("typed"),
            base: None,
            relationship: None,
            input: input.path,
            expected_digest: input.digest,
            sql: "SELECT CAST(id AS VARCHAR) AS id, text FROM input".into(),
            definition: "v1".into(),
            partition_by: Vec::new(),
        })
        .await
        .unwrap();
    let counts = engine.compare(&before, &after, "source").await.unwrap();
    assert!(!counts.same_schema);
    assert_eq!((counts.added_rows, counts.removed_rows), (None, None));
    assert_eq!(
        counts.descriptor.fallback,
        Some(ComparisonFallback::SchemaChanged)
    );
    let error = match engine
        .changes(&before, &after, "source", &ComparisonOptions::default())
        .await
    {
        Ok(_) => panic!("incompatible types must refuse"),
        Err(error) => error,
    };
    assert_eq!(error.code(), "comparison_schema_changed");
}

#[tokio::test]
async fn computed_groups_use_retained_addresses_and_report_added_definitions() {
    let root = tempfile::tempdir().unwrap();
    let (engine, source, original) = scalar::fixture(root.path(), false).await;
    let before = engine
        .backfill(&scalar::spec(
            &source,
            "derive",
            "lengths",
            "length",
            "length(text)",
        ))
        .await
        .unwrap();
    let source_change = engine.compare(&source, &before, "source").await.unwrap();
    assert_eq!(source_change.descriptor.path, ComparisonPath::Unchanged);
    assert!(source_change.descriptor.effects.evidence_refs_changed);
    assert_eq!(
        source_change.descriptor.effects.changed_group_definitions,
        vec!["lengths"]
    );
    assert_eq!(
        (source_change.added_rows, source_change.removed_rows),
        (Some(0), Some(0))
    );
    let replacement = original
        .iter()
        .find(|row| row.0 == Some(0))
        .unwrap()
        .clone();
    let after = engine
        .update(&UpdateSpec {
            dataset: before.dataset.dataset.clone(),
            operation: scalar::id("equal-values"),
            definition: "v1".into(),
            base: before.id.clone(),
            keys: vec!["id".into()],
            replacements: scalar::input(&root.path().join("same.parquet"), &[replacement]),
            deletions: None,
            merge: None,
            relationship: None,
        })
        .await
        .unwrap();
    for (identity, expected) in [
        (ComparisonIdentity::Values, 0),
        (ComparisonIdentity::Occurrences, 2),
    ] {
        let options = ComparisonOptions {
            identity,
            force_full: true,
        };
        let stream = engine
            .changes(&before, &after, "lengths", &options)
            .await
            .unwrap();
        let description: ChangeDescriptor =
            serde_json::from_str(&stream.schema().metadata()["docspec.change"]).unwrap();
        assert_eq!(description.fallback, Some(ComparisonFallback::Forced));
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected
        );
        for batch in batches {
            let values = batch
                .column_by_name("values")
                .unwrap()
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            assert_eq!(
                values
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                vec!["length"]
            );
        }
        let counts = engine
            .compare_with_options(&before, &after, "lengths", &options)
            .await
            .unwrap();
        assert_eq!(
            (counts.added_rows, counts.removed_rows),
            (Some(expected as u64 / 2), Some(expected as u64 / 2))
        );
    }
}

#[tokio::test]
async fn default_only_changes_report_schema_rules_without_inventing_value_changes() {
    use docspec::model::{ColumnAddition, ColumnType, SchemaField, SchemaSpec};
    let root = tempfile::tempdir().unwrap();
    let (engine, original, _) = scalar::fixture(root.path(), false).await;
    let mut edit = SchemaSpec {
        dataset: original.dataset.dataset.clone(),
        operation: scalar::id("add-default"),
        base: original.id.clone(),
        definition: "v1".into(),
        next_definition: "v2".into(),
        fields: vec![
            SchemaField {
                id: 1,
                name: "id".into(),
            },
            SchemaField {
                id: 2,
                name: "text".into(),
            },
        ],
        additions: vec![ColumnAddition {
            name: "score".into(),
            data_type: ColumnType::Long,
            default: 7.into(),
        }],
        write_defaults: BTreeMap::new(),
    };
    let before = engine.evolve_schema(&edit).await.unwrap();
    edit.operation = scalar::id("change-default");
    edit.base = before.id.clone();
    edit.definition = "v2".into();
    edit.next_definition = "v3".into();
    edit.additions.clear();
    edit.fields.push(SchemaField {
        id: 3,
        name: "score".into(),
    });
    edit.write_defaults.insert(3, 9.into());
    let after = engine.evolve_schema(&edit).await.unwrap();
    let result = engine.compare(&before, &after, "source").await.unwrap();
    assert!(!result.same_schema);
    assert!(result.descriptor.effects.schema_changed);
    assert!(result.descriptor.comparable_values);
    assert_eq!((result.added_rows, result.removed_rows), (Some(0), Some(0)));
    let stream = engine
        .changes(&before, &after, "source", &ComparisonOptions::default())
        .await
        .unwrap();
    assert!(
        stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .all(|batch| batch.num_rows() == 0)
    );
}

#[tokio::test]
async fn returned_change_stream_holds_maintenance_admission_until_drop() {
    let root = tempfile::tempdir().unwrap();
    let (engine, before, _) = scalar::fixture(root.path(), false).await;
    let stream = engine
        .changes(&before, &before, "source", &ComparisonOptions::default())
        .await
        .unwrap();
    let shutdown = engine.shutdown();
    tokio::pin!(shutdown);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), &mut shutdown)
            .await
            .is_err()
    );
    drop(stream);
    tokio::time::timeout(std::time::Duration::from_secs(10), shutdown)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn comparison_suite_enforces_source_expiry_ratchet_transition_and_trusted_receipt() {
    use docspec::evidence::dispositions::{
        AcceptanceReceipt, ArithmeticClaim, CertificationState, CommitPin, DisagreementTaxonomy,
        DiscrepancyRow, DiscrepancySelector, DispositionEntry, DispositionEvidence,
        DispositionLedger, ExpiryReason, SelectorBinding, UnresolvedEntry, UnresolvedRatchet,
        VerifiedExecutionCheck, apply_dispositions, enforce_ratchet_files, selected_rows_sha256,
    };
    use std::collections::BTreeSet;

    let root = tempfile::tempdir().unwrap();
    let (engine, before, _) = scalar::fixture(root.path(), true).await;

    // Produce two real follow-on releases: `after` (known 1-row replacement) and `regressed`
    // (introduces a real extra un-dispositioned discrepancy on live `engine.compare`).
    let after_input = scalar::input(
        &root.path().join("after.parquet"),
        &[
            (Some(1), Some("one-changed".into())),
            (Some(2), Some("two".into())),
        ],
    );
    let after = engine
        .run(&RunSpec {
            dataset: before.dataset.dataset.clone(),
            operation: scalar::id("compare-after"),
            base: Some(before.id.clone()),
            relationship: Default::default(),
            input: after_input.path,
            expected_digest: after_input.digest,
            sql: "SELECT id, text FROM input".into(),
            definition: "v1".into(),
            partition_by: Vec::new(),
        })
        .await
        .unwrap();

    let regressed_input = scalar::input(
        &root.path().join("regressed.parquet"),
        &[
            (Some(1), Some("one-changed".into())),
            (Some(2), Some("two".into())),
            (Some(99), Some("unexpected-extra".into())),
        ],
    );
    let regressed = engine
        .run(&RunSpec {
            dataset: before.dataset.dataset.clone(),
            operation: scalar::id("compare-regressed"),
            base: Some(after.id.clone()),
            relationship: Default::default(),
            input: regressed_input.path,
            expected_digest: regressed_input.digest,
            sql: "SELECT id, text FROM input".into(),
            definition: "v1".into(),
            partition_by: Vec::new(),
        })
        .await
        .unwrap();

    let comparison_clean = engine.compare(&before, &after, "source").await.unwrap();
    let comparison_regressed = engine.compare(&before, &regressed, "source").await.unwrap();
    assert!(comparison_regressed.added_rows.unwrap() > comparison_clean.added_rows.unwrap());

    // Derive discrepancy rows directly from live `Engine::compare` results.
    let comparison_bytes = serde_json::to_vec(&comparison_clean).unwrap();
    let source_ref_v1 = after.manifest.digest.clone();
    let taxonomy = DisagreementTaxonomy::default_neutral();
    let known_row = DiscrepancyRow {
        row_id: "source:row-delta".to_string(),
        field: "added_rows".to_string(),
        left: Some(comparison_clean.removed_rows.unwrap_or(0) as f64),
        right: Some(comparison_clean.added_rows.unwrap_or(0) as f64),
        numeric_facts: BTreeMap::from([(
            "added".to_string(),
            comparison_clean.added_rows.unwrap_or(0) as f64,
        )]),
        string_facts: BTreeMap::from([("group".to_string(), "source".to_string())]),
        signature: None,
    };
    let extra_row = DiscrepancyRow {
        row_id: "source:unexpected-extra".to_string(),
        field: "added_rows".to_string(),
        left: Some(comparison_regressed.removed_rows.unwrap_or(0) as f64),
        right: Some(comparison_regressed.added_rows.unwrap_or(0) as f64),
        numeric_facts: BTreeMap::from([(
            "added".to_string(),
            comparison_regressed.added_rows.unwrap_or(0) as f64,
        )]),
        string_facts: BTreeMap::from([("group".to_string(), "source".to_string())]),
        signature: None,
    };

    let rows_digest = selected_rows_sha256(&[&known_row]).unwrap();
    let ledger = DispositionLedger {
        schema_version: docspec::evidence::dispositions::DISPOSITION_LEDGER_SCHEMA.to_string(),
        dataset: before.dataset.dataset.as_str().to_string(),
        source_ref: source_ref_v1.clone(),
        entries: vec![DispositionEntry {
            id: "known-delta".to_string(),
            cause: "convention".to_string(),
            selector: DiscrepancySelector {
                row_ids: BTreeSet::from([known_row.row_id.clone()]),
                ..Default::default()
            },
            evidence: DispositionEvidence {
                mechanism: "Expected one-row replacement between releases.".to_string(),
                arithmetic: vec![ArithmeticClaim {
                    expression: "1 - 1".to_string(),
                    equals: 0.0,
                    tolerance: Some(0.0),
                }],
                row_arithmetic: Vec::new(),
                commit_pins: vec![CommitPin {
                    repository: "spicy-stack/docspec-rs".to_string(),
                    commit_sha: "a".repeat(40),
                    path: Some("tests/comparison.rs".to_string()),
                }],
                artifact_pins: Vec::new(),
                upstream_url: None,
                linked_issue: None,
            },
            expires_on_source_change: true,
            pinned: None,
            selector_binding: Some(SelectorBinding::RowsSha256 {
                units: 1,
                rows_sha256: rows_digest,
            }),
        }],
    };

    // Persist an independently selected trusted prior registry file separate from the candidate file.
    let registry_dir = root.path().join("ratchet-registry");
    std::fs::create_dir_all(&registry_dir).unwrap();
    let prior_path = registry_dir.join("trusted-prior-unresolved.json");
    let candidate_path = registry_dir.join("candidate-unresolved.json");
    let prior_ratchet = UnresolvedRatchet {
        schema_version: docspec::evidence::dispositions::UNRESOLVED_RATCHET_SCHEMA.to_string(),
        scope: "comparison/source".to_string(),
        entries: vec![UnresolvedEntry {
            id: "legacy-unresolved-1".to_string(),
            reason: "Previously open comparison discrepancy".to_string(),
            pinned_ref: before.manifest.digest.clone(),
        }],
    };
    std::fs::write(
        &prior_path,
        serde_json::to_vec_pretty(&prior_ratchet).unwrap(),
    )
    .unwrap();

    // 1. Live regressed comparison: an unauthorized candidate edit adding the real newly observed
    //    blocking discrepancy MUST be refused against the independently persisted prior registry!
    let applied_regressed = apply_dispositions(
        &ledger,
        &source_ref_v1,
        &[known_row.clone(), extra_row],
        &taxonomy,
    )
    .unwrap();
    let observed_regressed = applied_regressed.blocking_row_ids();
    assert!(observed_regressed.contains("source:unexpected-extra"));
    let mut expanded_candidate = prior_ratchet.clone();
    expanded_candidate.entries.push(UnresolvedEntry {
        id: "source:unexpected-extra".to_string(),
        reason: "Unauthorized candidate expansion matching live regression".to_string(),
        pinned_ref: regressed.manifest.digest.clone(),
    });
    std::fs::write(
        &candidate_path,
        serde_json::to_vec_pretty(&expanded_candidate).unwrap(),
    )
    .unwrap();
    assert_eq!(
        enforce_ratchet_files(&prior_path, &candidate_path, &observed_regressed, 64 * 1024)
            .unwrap_err()
            .code(),
        "unresolved_ratchet_regression"
    );

    // 2. Live clean comparison resolves `legacy-unresolved-1`: leaving it in `candidate.json` fails stale!
    std::fs::write(
        &candidate_path,
        serde_json::to_vec_pretty(&prior_ratchet).unwrap(),
    )
    .unwrap();
    let applied_clean = apply_dispositions(
        &ledger,
        &source_ref_v1,
        std::slice::from_ref(&known_row),
        &taxonomy,
    )
    .unwrap();
    assert_eq!(applied_clean.blocking_rows, 0);
    let observed_clean = applied_clean.blocking_row_ids();
    assert_eq!(
        enforce_ratchet_files(&prior_path, &candidate_path, &observed_clean, 64 * 1024)
            .unwrap_err()
            .code(),
        "unresolved_ratchet_stale"
    );

    // 3. Shrinking `candidate.json` to match `observed_clean` passes the persisted file gate and
    //    derives a verified execution check strictly from real comparison counts!
    let shrunk = prior_ratchet.shrink_to(&observed_clean).unwrap();
    std::fs::write(&candidate_path, serde_json::to_vec_pretty(&shrunk).unwrap()).unwrap();
    let ratchet_outcome =
        enforce_ratchet_files(&prior_path, &candidate_path, &observed_clean, 64 * 1024).unwrap();
    assert!(ratchet_outcome.is_clean());

    let compared_cases = applied_clean.total_rows;
    assert!(compared_cases > 0);
    let check = VerifiedExecutionCheck::record(
        "comparison-summary",
        "Compared before/after releases and reconciled discrepancy ledger",
        after.manifest.digest.clone(),
        &comparison_bytes,
        compared_cases,
        applied_clean.blocking_rows,
        0,
    )
    .unwrap();
    let receipt = AcceptanceReceipt::evaluate_trusted(
        format!("{}/{}", before.dataset.dataset, after.id),
        after.manifest.digest.clone(),
        std::slice::from_ref(&check),
        Vec::new(),
        &applied_clean,
        Some(&ratchet_outcome),
    )
    .unwrap();
    assert_eq!(receipt.certified.state, CertificationState::Certified);
    assert!(receipt.certified.value);
    receipt
        .verify_against_trusted(
            &after.manifest.digest,
            std::slice::from_ref(&check),
            &applied_clean,
            Some(&ratchet_outcome),
        )
        .unwrap();

    // 4. Source-only change (new source_ref, identical row) expires disposition and blocks certification!
    let next_source_ref = before.manifest.digest.clone();
    assert_ne!(next_source_ref, source_ref_v1);
    let expired = apply_dispositions(
        &ledger,
        &next_source_ref,
        std::slice::from_ref(&known_row),
        &taxonomy,
    )
    .unwrap();
    assert_eq!(
        expired.expired_entries.get("known-delta"),
        Some(&ExpiryReason::SourceRefChanged)
    );
    assert_eq!(expired.blocking_rows, 1);
    let expired_check = VerifiedExecutionCheck::record(
        "comparison-summary",
        "Compared before/after releases against new source pin",
        next_source_ref.clone(),
        &comparison_bytes,
        expired.total_rows,
        expired.blocking_rows,
        0,
    )
    .unwrap();
    let blocked_receipt = AcceptanceReceipt::evaluate_trusted(
        format!("{}/{}", before.dataset.dataset, after.id),
        next_source_ref,
        std::slice::from_ref(&expired_check),
        Vec::new(),
        &expired,
        Some(&ratchet_outcome),
    )
    .unwrap();
    assert_eq!(
        blocked_receipt.certified.state,
        CertificationState::Uncertified
    );
    assert!(!blocked_receipt.certified.value);
}

#[path = "comparison/forward.rs"]
mod forward;
