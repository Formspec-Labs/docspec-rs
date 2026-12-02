//! Native catalog intent recovery; provider and full Engine qualification are separate.
// Rust guideline compliant 2026-02-21
use super::*;

#[tokio::test]
async fn saved_target_intent_survives_restart_and_refuses_retargeting_before_registration() {
    let source_root = tempfile::tempdir().unwrap();
    let target_root = tempfile::tempdir().unwrap();
    let source = storage::local_catalog(source_root.path()).await.unwrap();
    let target = storage::local_catalog(target_root.path()).await.unwrap();
    let budget = Budget::new(Limits {
        compute_threads: 1,
        memory_bytes: 128 << 20,
        max_batch_bytes: 4 << 20,
        max_metadata_bytes: 1 << 20,
        ..Limits::default()
    })
    .unwrap();
    let dataset = Id::new("restore-intent").unwrap();
    let point_id = Id::new("catalog-loss").unwrap();
    let reference = RestorePointRef {
        dataset: dataset.clone(),
        id: point_id.clone(),
        manifest: ObjectRef {
            owner: dataset.clone(),
            path: format!(
                "s3://bucket/owned/{dataset}/restore_00000000000040008000000000000001/point.json"
            ),
            bytes: 19,
            digest: "a".repeat(64),
        },
    };
    let lifecycle = Lifecycle::new(source.clone(), budget.clone());
    let view = lifecycle.open(&dataset).await.unwrap();
    let view = lifecycle
        .commit(
            &view,
            vec![
                ("value".into(), serde_json::json!(17)),
                record(
                    "protection/restore_00000000000040008000000000000001",
                    restore_reservation(&reference).unwrap(),
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let ident = crate::catalog::lifecycle_ident(&dataset);
    let metadata = storage::object(
        &dataset,
        Path::new(view.table.metadata_location_result().unwrap()),
    )
    .unwrap();
    let image_generation = uuid::Uuid::new_v4();
    // The point is still usable from a later serving generation. Its original
    // image generation remains unchanged; the new intent binds the current one.
    let current_generation = uuid::Uuid::new_v4();
    let target_generation = uuid::Uuid::new_v4();
    let image = CatalogImage {
        format: remote::FORMAT,
        generation: image_generation,
        namespaces: BTreeMap::from([(
            ident.namespace().to_string(),
            source
                .get_namespace(ident.namespace())
                .await
                .unwrap()
                .properties()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        )]),
        tables: vec![Registration {
            table: ident.to_string(),
            table_uuid: view.table.metadata().uuid().to_string(),
            metadata: metadata.clone(),
            revision: view.revision,
            authority: Some(capture_authority(&lifecycle, &view).await.unwrap()),
        }],
    };
    assert!(
        !restore_intent(
            &target,
            &image,
            &reference,
            current_generation,
            target_generation,
            false,
            false
        )
        .await
        .unwrap()
    );
    assert!(!target.namespace_exists(ident.namespace()).await.unwrap());
    assert!(
        restore_intent(
            &target,
            &image,
            &reference,
            current_generation,
            target_generation,
            false,
            true
        )
        .await
        .unwrap()
    );
    assert!(
        target
            .list_tables(ident.namespace())
            .await
            .unwrap()
            .is_empty()
    );
    drop(target);
    let target = storage::local_catalog(target_root.path()).await.unwrap();
    assert!(
        restore_intent(
            &target,
            &image,
            &reference,
            current_generation,
            target_generation,
            false,
            false
        )
        .await
        .unwrap()
    );
    let mut other = reference.clone();
    other.id = Id::new("other-point").unwrap();
    assert!(
        restore_intent(
            &target,
            &image,
            &other,
            current_generation,
            target_generation,
            false,
            true
        )
        .await
        .is_err()
    );
    assert!(
        restore_intent(
            &target,
            &image,
            &reference,
            image_generation,
            target_generation,
            false,
            true
        )
        .await
        .is_err()
    );
    assert!(
        restore_intent(
            &target,
            &image,
            &reference,
            current_generation,
            target_generation,
            true,
            true
        )
        .await
        .is_err()
    );
    assert!(
        target
            .list_tables(ident.namespace())
            .await
            .unwrap()
            .is_empty()
    );
    source.drop_table(&ident).await.unwrap();
    target
        .register_table(&ident, metadata.path.clone())
        .await
        .unwrap();
    check_target(
        &Lifecycle::new(target.clone(), budget.clone()),
        &image,
        &reference,
    )
    .await
    .unwrap();
    let point = RemoteRestorePoint {
        format: remote::FORMAT,
        id: point_id,
        dataset: dataset.clone(),
        generation: image_generation,
        retained_prefix: "s3://bucket/owned".into(),
        catalog: ObjectRef {
            owner: dataset.clone(),
            path: reference
                .manifest
                .path
                .replace("point.json", "catalog.json"),
            bytes: 23,
            digest: "b".repeat(64),
        },
        objects: vec![metadata],
    };
    remote::validate(&reference, &point).unwrap();
    check_image(&image, &point).unwrap();
    let mut missing_lifecycle = image.clone();
    missing_lifecycle.tables[0].table = format!("{}.data", ident.namespace());
    assert!(check_image(&missing_lifecycle, &point).is_err());
    let mut extra_namespace = image.clone();
    extra_namespace
        .namespaces
        .insert("unrestorable".into(), BTreeMap::new());
    assert!(check_image(&extra_namespace, &point).is_err());
    let mut wrong_owner = point.clone();
    wrong_owner.dataset = Id::new("missing-owner").unwrap();
    assert!(check_image(&image, &wrong_owner).is_err());

    let restored = Lifecycle::new(target, budget);
    let fenced = fence_registration(&restored, &image.tables[0])
        .await
        .unwrap();
    assert_eq!(fenced.revision, image.tables[0].revision + 1);
    assert_eq!(
        restored
            .get::<Authority>(&fenced, "authority")
            .await
            .unwrap()
            .unwrap()
            .epoch,
        1
    );
    let reopened = Lifecycle::new(restored.catalog.clone(), restored.budget.clone());
    let restored_view = fence_registration(&reopened, &image.tables[0])
        .await
        .unwrap();
    assert_eq!(
        restored_view.table.metadata_location_result().unwrap(),
        fenced.table.metadata_location_result().unwrap()
    );
    check_target(&reopened, &image, &reference).await.unwrap();
    check_restore_reservation(&restored, &restored_view, &reference, &point)
        .await
        .unwrap();
    let mut mismatched_point = point.clone();
    let mut mismatched_reference = reference.clone();
    mismatched_point.id = Id::new("other-promise").unwrap();
    mismatched_reference.id = mismatched_point.id.clone();
    assert!(
        check_restore_reservation(
            &restored,
            &restored_view,
            &mismatched_reference,
            &mismatched_point
        )
        .await
        .is_err()
    );
    let mut malformed = reference.clone();
    malformed.manifest.path = malformed.manifest.path.replace(
        "restore_00000000000040008000000000000001",
        "nested/restore_00000000000040008000000000000001",
    );
    assert!(remote::validate(&malformed, &point).is_err());
    let done = restored
        .commit(
            &restored_view,
            remote_completion(&reference, &point).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        restore_reference(&restored, &done, &point_key(&reference.id))
            .await
            .unwrap(),
        Some(reference)
    );
    assert_eq!(restored.get::<i64>(&done, "value").await.unwrap(), Some(17));
    let protection = restored
        .get::<Protection>(&done, "protection/restore_00000000000040008000000000000001")
        .await
        .unwrap()
        .unwrap();
    assert!(protection.retired);
    assert!(source.load_table(&ident).await.is_err());
}

// The native catalog is local and the immutable object backend is the existing
// localhost S3 fixture. This proves the actual Engine pre-effect refusal, not
// hosted catalog detachment or provider deletion authority.
#[cfg(feature = "test-util")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restored_pending_source_cannot_recreate_a_later_deleted_destination() {
    use crate::engine::locations::remote_tests::{fixture, saved};
    use crate::storage::remote::objects::tests::writes::{Behavior, WriteFixture};
    use std::sync::atomic::Ordering;

    let mut server = WriteFixture::for_path(Behavior::HoldPutThenDelete, "/bucket/owned/".into());
    server.release.take().unwrap().send(()).unwrap();
    let objects = server.objects();
    let (_root, engine, spec, _) = fixture(objects.clone()).await;
    assert_eq!(
        engine
            .run_until(&spec, "source-reservation")
            .await
            .unwrap_err()
            .code(),
        "injected_failure"
    );
    let (attempt, phase) = saved(&engine, &spec).await;
    assert!(phase.is_none());
    let lifecycle = &engine.inner.lifecycle;
    let captured = lifecycle.open(&spec.dataset).await.unwrap();
    let registration = Registration {
        table: captured.identifier().to_string(),
        table_uuid: captured.table.metadata().uuid().to_string(),
        metadata: storage::object(
            &spec.dataset,
            Path::new(captured.table.metadata_location_result().unwrap()),
        )
        .unwrap(),
        revision: captured.revision,
        authority: Some(capture_authority(lifecycle, &captured).await.unwrap()),
    };
    // Advance beyond the point, then remove exactly the synthetic uploaded key.
    assert_eq!(
        engine
            .run_until(&spec, "admission")
            .await
            .unwrap_err()
            .code(),
        "injected_failure"
    );
    let destination = attempt.inputs.get("input").unwrap();
    objects.file_io().delete(&destination.path).await.unwrap();
    lifecycle
        .catalog
        .drop_table(captured.identifier())
        .await
        .unwrap();
    lifecycle
        .catalog
        .register_table(captured.identifier(), registration.metadata.path.clone())
        .await
        .unwrap();

    // A lost fence response reconciles one exact authority-only native commit.
    lifecycle.lose_commit_response.store(true, Ordering::SeqCst);
    let fenced = fence_registration(lifecycle, &registration).await.unwrap();
    assert_eq!(fenced.revision, captured.revision + 1);
    let cold = Lifecycle::new(lifecycle.catalog.clone(), lifecycle.budget.clone());
    let replay = fence_registration(&cold, &registration).await.unwrap();
    assert_eq!(
        replay.table.metadata_location_result().unwrap(),
        fenced.table.metadata_location_result().unwrap()
    );
    assert_eq!(saved(&engine, &spec).await.0.inputs, attempt.inputs);
    assert!(
        std::path::Path::new(&spec.input).is_file(),
        "source stays available to expose any accidental recreation"
    );
    assert_eq!(
        engine.run(&spec).await.unwrap_err().code(),
        "stale_eligibility"
    );
    // A new operation is admitted at the new epoch with a distinct destination.
    let mut new = spec.clone();
    new.operation = Id::new("after-restore").unwrap();
    assert_eq!(
        engine
            .run_until(&new, "source-reservation")
            .await
            .unwrap_err()
            .code(),
        "injected_failure"
    );
    let (new_attempt, _) = saved(&engine, &new).await;
    assert_ne!(
        new_attempt.inputs.get("input").unwrap().path,
        destination.path
    );
    engine.shutdown().await.unwrap();
    let report = server.finish();
    assert_eq!(report.methods("PUT"), 1);
    assert_eq!(report.methods("GET"), 1);
    assert_eq!(report.methods("DELETE"), 1);
    assert_eq!(
        report.requests.last().unwrap().0,
        "DELETE",
        "old retry performs no object I/O after the observed deletion"
    );
    assert!(report.published.is_none());
}

#[tokio::test]
async fn portable_namespace_properties_preserve_location_custom_values_and_intent() {
    // Maintained catalog namespace behavior only; this is not hosted restore.
    let source_root = tempfile::tempdir().unwrap();
    let target_root = tempfile::tempdir().unwrap();
    let source = storage::local_catalog(source_root.path()).await.unwrap();
    let target = storage::local_catalog(target_root.path()).await.unwrap();
    let dataset = Id::new("portable-namespace").unwrap();
    let namespace = crate::catalog::lifecycle_ident(&dataset)
        .namespace()
        .clone();
    source
        .create_namespace(
            &namespace,
            std::collections::HashMap::from([
                ("namespace_id".into(), "source-registration".into()),
                ("location".into(), "s3://bucket/namespace-directory".into()),
                ("retained-custom".into(), "exact-value".into()),
            ]),
        )
        .await
        .unwrap();
    let captured = source.get_namespace(&namespace).await.unwrap();
    let image = CatalogImage {
        format: remote::FORMAT,
        generation: uuid::Uuid::new_v4(),
        namespaces: BTreeMap::from([(
            namespace.to_string(),
            captured
                .properties()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        )]),
        tables: Vec::new(),
    };
    let reference = RestorePointRef {
        dataset: dataset.clone(),
        id: Id::new("portable").unwrap(),
        manifest: ObjectRef {
            owner: dataset.clone(),
            path: format!(
                "s3://bucket/owned/{dataset}/restore_00000000000040008000000000000001/point.json"
            ),
            bytes: 1,
            digest: "a".repeat(64),
        },
    };
    let generation = uuid::Uuid::new_v4();
    assert!(
        restore_intent(
            &target,
            &image,
            &reference,
            image.generation,
            generation,
            false,
            true
        )
        .await
        .unwrap()
    );
    let created = target.get_namespace(&namespace).await.unwrap();
    assert!(!created.properties().contains_key("namespace_id"));
    let exact_intent = created.properties()["docspec.restore.intent"].clone();
    target
        .update_namespace(
            &namespace,
            std::collections::HashMap::from([
                ("namespace_id".into(), "target-registration".into()),
                ("location".into(), "s3://bucket/namespace-directory/".into()),
            ]),
        )
        .await
        .unwrap();
    let lifecycle = Lifecycle::new(target.clone(), Budget::new(Limits::default()).unwrap());
    assert!(
        restore_intent(
            &target,
            &image,
            &reference,
            image.generation,
            generation,
            false,
            false
        )
        .await
        .unwrap()
    );
    check_target(&lifecycle, &image, &reference).await.unwrap();
    for (key, changed, original) in [
        (
            "location",
            "s3://bucket/another-directory/",
            "s3://bucket/namespace-directory/",
        ),
        ("retained-custom", "different-value", "exact-value"),
        (
            "docspec.restore.intent",
            "different-intent",
            exact_intent.as_str(),
        ),
    ] {
        target
            .update_namespace(
                &namespace,
                std::collections::HashMap::from([(key.into(), changed.into())]),
            )
            .await
            .unwrap();
        assert_eq!(
            restore_intent(
                &target,
                &image,
                &reference,
                image.generation,
                generation,
                false,
                false
            )
            .await
            .unwrap_err()
            .code(),
            "invalid_restore_point"
        );
        if key != "docspec.restore.intent" {
            assert_eq!(
                check_target(&lifecycle, &image, &reference)
                    .await
                    .unwrap_err()
                    .code(),
                "invalid_restore_point"
            );
        }
        target
            .update_namespace(
                &namespace,
                std::collections::HashMap::from([(key.into(), original.into())]),
            )
            .await
            .unwrap();
    }
    assert!(
        restore_intent(
            &target,
            &image,
            &reference,
            image.generation,
            generation,
            false,
            false
        )
        .await
        .unwrap()
    );
    check_target(&lifecycle, &image, &reference).await.unwrap();
    assert!(target.list_tables(&namespace).await.unwrap().is_empty());
    assert_eq!(
        source.get_namespace(&namespace).await.unwrap().properties(),
        captured.properties()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_restore_checks_parquet_via_head_without_get_and_honors_deep_audit() {
    use axum::{
        Router,
        body::{Body, to_bytes},
        extract::State,
        http::{HeaderMap, Method, StatusCode, Uri},
        response::Response,
    };
    use iceberg::CatalogBuilder as _;
    use iceberg_catalog_sql::{SqlBindStyle, SqlCatalogBuilder};
    use std::sync::Mutex;

    #[derive(Default)]
    struct MockS3State {
        objects: BTreeMap<String, (Vec<u8>, String)>,
        requests: Vec<(String, String)>,
    }

    let s3_state = Arc::new(Mutex::new(MockS3State::default()));
    let router_state = Arc::clone(&s3_state);
    let router = Router::new()
        .fallback(
            move |State(st): State<Arc<Mutex<MockS3State>>>,
                  method: Method,
                  uri: Uri,
                  headers: HeaderMap,
                  body: Body| async move {
                let path = uri.path().to_owned();
                let raw = to_bytes(body, 16 << 20).await.unwrap().to_vec();
                let range = headers
                    .get("range")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let if_none_match = headers
                    .get("if-none-match")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let mut guard = st.lock().unwrap();
                guard
                    .requests
                    .push((method.as_str().to_owned(), path.clone()));
                match method {
                    Method::HEAD => match guard.objects.get(&path) {
                        Some((bytes, etag)) => Response::builder()
                            .status(StatusCode::OK)
                            .header("content-length", bytes.len().to_string())
                            .header("etag", etag)
                            .body(Body::empty())
                            .unwrap(),
                        None => Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Body::from("<Error><Code>NoSuchKey</Code></Error>"))
                            .unwrap(),
                    },
                    Method::GET => match guard.objects.get(&path).cloned() {
                        Some((bytes, etag)) => {
                            if let Some(spec) =
                                range.as_deref().and_then(|r| r.strip_prefix("bytes="))
                                && let Some((start_s, end_s)) = spec.split_once('-')
                                && !bytes.is_empty()
                            {
                                let start: usize = start_s.parse().unwrap_or(0);
                                let end = if end_s.is_empty() {
                                    bytes.len() - 1
                                } else {
                                    end_s
                                        .parse::<usize>()
                                        .unwrap_or(bytes.len() - 1)
                                        .min(bytes.len() - 1)
                                };
                                let slice = bytes[start..=end].to_vec();
                                return Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header("content-length", slice.len().to_string())
                                    .header(
                                        "content-range",
                                        format!("bytes {start}-{end}/{}", bytes.len()),
                                    )
                                    .header("etag", etag)
                                    .body(Body::from(slice))
                                    .unwrap();
                            }
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-length", bytes.len().to_string())
                                .header("etag", etag)
                                .body(Body::from(bytes))
                                .unwrap()
                        }
                        None => Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Body::from("<Error><Code>NoSuchKey</Code></Error>"))
                            .unwrap(),
                    },
                    Method::PUT => {
                        if if_none_match.as_deref() == Some("*")
                            && guard.objects.contains_key(&path)
                        {
                            return Response::builder()
                                .status(StatusCode::PRECONDITION_FAILED)
                                .body(Body::from("<Error><Code>PreconditionFailed</Code></Error>"))
                                .unwrap();
                        }
                        let etag = "\"mock-etag\"".to_owned();
                        guard.objects.insert(path, (raw, etag.clone()));
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("etag", etag)
                            .body(Body::empty())
                            .unwrap()
                    }
                    Method::DELETE => {
                        guard.objects.remove(&path);
                        Response::builder()
                            .status(StatusCode::NO_CONTENT)
                            .body(Body::empty())
                            .unwrap()
                    }
                    _ => Response::builder()
                        .status(StatusCode::METHOD_NOT_ALLOWED)
                        .body(Body::empty())
                        .unwrap(),
                }
            },
        )
        .with_state(router_state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    let config = std::collections::HashMap::from([
        ("s3.endpoint".into(), format!("http://{addr}")),
        ("s3.region".into(), "us-east-1".into()),
        ("s3.access-key-id".into(), "synthetic-key".into()),
        ("s3.secret-access-key".into(), "synthetic-secret".into()),
        ("s3.path-style-access".into(), "true".into()),
    ]);
    let objects =
        storage::remote::remote_objects("s3://bucket/owned/", config.clone(), Default::default())
            .unwrap();

    let open_sql_s3_catalog = |db_path: &Path| {
        let cfg = config.clone();
        let db = db_path.to_owned();
        async move {
            let catalog = SqlCatalogBuilder::default()
                .uri(format!("sqlite://{}?mode=rwc", db.display()))
                .warehouse_location("s3://bucket/owned")
                .sql_bind_style(SqlBindStyle::QMark)
                .with_storage_factory(Arc::new(crate::storage::remote::FixedPartS3))
                .load("docspec", cfg)
                .await
                .unwrap();
            Arc::new(catalog) as Arc<dyn Catalog>
        }
    };

    let root = tempfile::tempdir().unwrap();
    let host1 = root.path().join("host1");
    let ownership1 = worker::Host::acquire(&host1).unwrap();
    let source_catalog = open_sql_s3_catalog(&host1.join("source.sqlite")).await;
    let gen1 = uuid::Uuid::new_v4();
    let limits = Limits {
        compute_threads: 2,
        memory_bytes: 256 << 20,
        max_batch_bytes: 4 << 20,
        max_metadata_bytes: 1 << 20,
        ..Limits::default()
    };
    let source_engine = Engine::compose(
        std::fs::canonicalize(&host1).unwrap(),
        source_catalog.clone(),
        storage::Objects::Remote(objects.clone()),
        limits.clone(),
        ownership1,
        false,
        Some(gen1),
    )
    .unwrap();

    let dataset = Id::new("restore-audit").unwrap();
    let point_id = Id::new("point-1").unwrap();
    let point_dir = format!("s3://bucket/owned/{dataset}/restore_00000000000040008000000000000001");
    let placeholder_ref = RestorePointRef {
        dataset: dataset.clone(),
        id: point_id.clone(),
        manifest: ObjectRef {
            owner: dataset.clone(),
            path: format!("{point_dir}/point.json"),
            bytes: 1,
            digest: "a".repeat(64),
        },
    };
    let lifecycle = &source_engine.inner.lifecycle;
    let view = lifecycle.open(&dataset).await.unwrap();
    let view = lifecycle
        .commit(
            &view,
            vec![
                ("value".into(), serde_json::json!(99)),
                record(
                    "protection/restore_00000000000040008000000000000001",
                    restore_reservation(&placeholder_ref).unwrap(),
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();

    // Seed a synthetic Parquet payload object inside the owned prefix.
    let parquet_uri = format!("s3://bucket/owned/{dataset}/data/part-0.parquet");
    let parquet_key = format!("/bucket/owned/{dataset}/data/part-0.parquet");
    let parquet_bytes =
        b"PAR1-synthetic-immutable-parquet-payload-for-restore-head-check-PAR1".to_vec();
    s3_state.lock().unwrap().objects.insert(
        parquet_key.clone(),
        (
            parquet_bytes.clone(),
            "\"0123456789abcdef0123456789abcdef-2\"".into(),
        ),
    );
    let parquet_ref = ObjectRef {
        owner: dataset.clone(),
        path: parquet_uri,
        bytes: parquet_bytes.len() as u64,
        digest: blake3::hash(&parquet_bytes).to_hex().to_string(),
    };

    // Build exact ObjectRef for the lifecycle metadata file stored in S3.
    let ident = crate::catalog::lifecycle_ident(&dataset);
    let metadata_uri = view.table.metadata_location_result().unwrap().to_owned();
    let metadata_key = metadata_uri.replacen("s3://", "/", 1);
    let metadata_bytes = s3_state
        .lock()
        .unwrap()
        .objects
        .get(&metadata_key)
        .unwrap()
        .0
        .clone();
    let metadata_ref = ObjectRef {
        owner: dataset.clone(),
        path: metadata_uri,
        bytes: metadata_bytes.len() as u64,
        digest: blake3::hash(&metadata_bytes).to_hex().to_string(),
    };
    let mut closure_objects = vec![metadata_ref.clone(), parquet_ref];
    closure_objects.sort_by(|a, b| a.path.cmp(&b.path));

    let image = CatalogImage {
        format: remote::FORMAT,
        generation: gen1,
        namespaces: BTreeMap::from([(
            ident.namespace().to_string(),
            source_catalog
                .get_namespace(ident.namespace())
                .await
                .unwrap()
                .properties()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        )]),
        tables: vec![Registration {
            table: ident.to_string(),
            table_uuid: view.table.metadata().uuid().to_string(),
            metadata: metadata_ref,
            revision: view.revision,
            authority: Some(capture_authority(lifecycle, &view).await.unwrap()),
        }],
    };

    // 1. write_remote_restore_json must NOT re-GET catalog.json or point.json after a clean PUT.
    s3_state.lock().unwrap().requests.clear();
    let memory = Arc::new(
        lifecycle
            .budget
            .reserve(limits.max_metadata_bytes.saturating_mul(4))
            .unwrap(),
    );
    let catalog_ref = source_engine
        .write_remote_restore_json(
            &dataset,
            &format!("{point_dir}/catalog.json"),
            &image,
            &memory,
        )
        .await
        .unwrap();
    let point = RemoteRestorePoint {
        format: remote::FORMAT,
        id: point_id.clone(),
        dataset: dataset.clone(),
        generation: gen1,
        retained_prefix: "s3://bucket/owned".into(),
        catalog: catalog_ref,
        objects: closure_objects,
    };
    let manifest_ref = source_engine
        .write_remote_restore_json(
            &dataset,
            &format!("{point_dir}/point.json"),
            &point,
            &memory,
        )
        .await
        .unwrap();
    drop(memory);
    {
        let reqs = &s3_state.lock().unwrap().requests;
        assert_eq!(
            reqs.iter()
                .filter(|(m, p)| m == "GET"
                    && (p.ends_with("catalog.json") || p.ends_with("point.json")))
                .count(),
            0,
            "write_remote_restore_json must skip redundant post-PUT GET"
        );
    }

    let reference = RestorePointRef {
        dataset: dataset.clone(),
        id: point_id,
        manifest: manifest_ref,
    };

    // 2. Default restore_remote (deep_audit = false) with allow_unregistered_import = true:
    //    must verify Parquet payload via HEAD with 0 GET calls on .parquet.
    let target1_catalog = open_sql_s3_catalog(&root.path().join("target1.sqlite")).await;
    let gen2 = uuid::Uuid::new_v4();
    let target1 = storage::remote::RemoteStorage {
        maintenance_generation: Some(gen2),
        catalog: target1_catalog,
        objects: objects.clone(),
    };
    s3_state.lock().unwrap().requests.clear();
    let restored = source_engine
        .restore_remote(&reference, target1, true)
        .await
        .unwrap();
    assert_eq!(restored.generation, gen2);
    {
        let reqs = &s3_state.lock().unwrap().requests;
        assert_eq!(
            reqs.iter()
                .filter(|(m, p)| m == "GET" && p == &parquet_key)
                .count(),
            0,
            "default restore_remote must not GET dataset Parquet payloads"
        );
        assert!(
            reqs.iter()
                .filter(|(m, p)| m == "HEAD" && p == &parquet_key)
                .count()
                >= 1,
            "default restore_remote must HEAD dataset Parquet payloads"
        );
    }

    // 3. Corrupt the Parquet object in place (same byte length) and verify deep_audit = true
    //    streams GET on .parquet and refuses with object_changed.
    s3_state
        .lock()
        .unwrap()
        .objects
        .get_mut(&parquet_key)
        .unwrap()
        .0[0] ^= 0xff;
    let host2 = root.path().join("host2");
    let ownership2 = worker::Host::acquire(&host2).unwrap();
    let empty_source_catalog = open_sql_s3_catalog(&host2.join("empty-source.sqlite")).await;
    let source_engine_2 = Engine::compose(
        std::fs::canonicalize(&host2).unwrap(),
        empty_source_catalog,
        storage::Objects::Remote(objects.clone()),
        limits,
        ownership2,
        false,
        Some(gen2),
    )
    .unwrap();
    let target2_catalog = open_sql_s3_catalog(&root.path().join("target2.sqlite")).await;
    let gen3 = uuid::Uuid::new_v4();
    let target2 = storage::remote::RemoteStorage {
        maintenance_generation: Some(gen3),
        catalog: target2_catalog,
        objects,
    };
    s3_state.lock().unwrap().requests.clear();
    let deep_err = source_engine_2
        .restore_remote_with_audit(&reference, target2, true, true)
        .await
        .unwrap_err();
    assert_eq!(deep_err.code(), "object_changed");
    {
        let reqs = &s3_state.lock().unwrap().requests;
        assert_eq!(
            reqs.iter()
                .filter(|(m, p)| m == "GET" && p == &parquet_key)
                .count(),
            1,
            "deep_audit = true must stream GET on dataset Parquet payloads"
        );
    }

    let _ = shutdown_tx.send(());
}
