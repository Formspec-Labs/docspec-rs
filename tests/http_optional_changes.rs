//! HTTP lifecycle compaction and strict payload validation tests.

use super::scalar;

use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use scalar::fixture;
use tower::ServiceExt;

fn post(path: &str, value: &impl serde::Serialize) -> Request<Body> {
    Request::post(path)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(value).unwrap()))
        .unwrap()
}

#[tokio::test]
async fn http_lifecycle_compaction_reports_baseline_revisions() {
    let root = tempfile::tempdir().unwrap();
    let (engine, _base, _) = fixture(root.path(), true).await;
    let router = docspec::http::router(engine);

    let request = Request::builder()
        .method("POST")
        .uri("/datasets/comments/lifecycle/compact")
        .header("content-type", "application/json")
        .body(Body::from("{}"))
        .unwrap();
    let response = router.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let result: docspec::LifecycleCompactionResult =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert!(result.revisions_after <= result.revisions_before);
    assert!(result.rows_after <= result.rows_before);
    assert!(result.current_revision > 0);
}

#[tokio::test]
async fn http_routes_refuse_unknown_fields_with_422() {
    let root = tempfile::tempdir().unwrap();
    let (engine, _base, _) = fixture(root.path(), true).await;
    let router = docspec::http::router(engine);

    for (path, mut payload) in [
        (
            "/run",
            serde_json::json!({
                "dataset": "comments",
                "operation": "op-1",
                "input": "in.parquet",
                "expected_digest": "a".repeat(64),
                "sql": "SELECT * FROM input",
                "definition": "v1",
            }),
        ),
        (
            "/updates/run",
            serde_json::json!({
                "dataset": "comments",
                "operation": "op-2",
                "definition": "v1",
                "base": "initial",
                "keys": ["id"],
                "replacements": {"path": "r.parquet", "digest": "a".repeat(64)},
            }),
        ),
        (
            "/schemas/run",
            serde_json::json!({
                "dataset": "comments",
                "operation": "op-3",
                "base": "initial",
                "definition": "v1",
                "next_definition": "v2",
                "fields": [{"id": 1, "name": "id"}],
            }),
        ),
        (
            "/backfills/run",
            serde_json::json!({
                "dataset": "comments",
                "operation": "op-4",
                "base": "initial",
                "definition": "v1",
                "group": "g1",
                "group_definition": "gd1",
                "fields": [{"id": 1, "name": "f", "expression": "1"}],
            }),
        ),
        (
            "/exports/run",
            serde_json::json!({
                "dataset": "comments",
                "operation": "op-5",
                "source": {
                    "dataset": "comments",
                    "version": "initial",
                    "manifest": {"owner": "comments", "path": "m.json", "digest": "a".repeat(64), "bytes": 10}
                },
                "channel": "public",
                "expected": null,
                "policy": {"group": "source", "rows": "all", "columns": ["id"]},
            }),
        ),
        (
            "/compactions/run",
            serde_json::json!({
                "dataset": "comments",
                "operation": "op-6",
                "version": "initial",
                "group": "source",
                "target_file_bytes": 1048576,
            }),
        ),
    ] {
        payload["unacknowledged_extra_field"] = serde_json::json!("refuse");
        let response = router.clone().oneshot(post(path, &payload)).await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "route {path} must reject unknown fields"
        );
    }

    // Duplicate keys and excessive JSON nesting must fail closed at the HTTP boundary.
    let dup_request = Request::post("/datasets/comments/operations/op-1/abandon")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"reason":"a","reason":"b"}"#))
        .unwrap();
    let dup_response = router.clone().oneshot(dup_request).await.unwrap();
    assert_eq!(dup_response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let dup_body: serde_json::Value =
        serde_json::from_slice(&to_bytes(dup_response.into_body(), 1 << 20).await.unwrap())
            .unwrap();
    assert_eq!(dup_body["code"], "invalid_json");

    let unknown_abandon = Request::post("/datasets/comments/operations/op-1/abandon")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"reason":"a","extra":1}"#))
        .unwrap();
    assert_eq!(
        router
            .clone()
            .oneshot(unknown_abandon)
            .await
            .unwrap()
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );

    let deep_payload = format!(
        r#"{{"reason":{}0{}}}"#,
        "[".repeat(docspec::json_admission::MAX_JSON_DEPTH + 1),
        "]".repeat(docspec::json_admission::MAX_JSON_DEPTH + 1)
    );
    let deep_request = Request::post("/datasets/comments/operations/op-1/abandon")
        .header("content-type", "application/json")
        .body(Body::from(deep_payload))
        .unwrap();
    let deep_response = router.clone().oneshot(deep_request).await.unwrap();
    assert_eq!(deep_response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let deep_body: serde_json::Value =
        serde_json::from_slice(&to_bytes(deep_response.into_body(), 1 << 20).await.unwrap())
            .unwrap();
    assert_eq!(deep_body["code"], "invalid_json");
    let deep_msg = deep_body["message"].as_str().unwrap();
    assert!(
        deep_msg.contains("recursion limit 128"),
        "expected depth-limit refusal, got: {deep_msg}"
    );
    assert!(
        !deep_msg.contains("expected a string"),
        "depth check must fire before typed field deserialization, got: {deep_msg}"
    );

    // Malformed JSON syntax preserves Axum's 400 Bad Request semantics (distinct from 422 data errors).
    let syntax_request = Request::post("/datasets/comments/operations/op-1/abandon")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"reason": "#))
        .unwrap();
    let syntax_response = router.clone().oneshot(syntax_request).await.unwrap();
    assert_eq!(syntax_response.status(), StatusCode::BAD_REQUEST);
    let syntax_body: serde_json::Value = serde_json::from_slice(
        &to_bytes(syntax_response.into_body(), 1 << 20)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(syntax_body["code"], "invalid_json");

    // Malformed media types AND malformed parameters refuse with 415 Unsupported Media Type.
    for bad_ct in [
        "text/plain",
        "application/+json",
        "application/a/b+json",
        "application/json; charset",
    ] {
        let bad_media = Request::post("/datasets/comments/operations/op-1/abandon")
            .header("content-type", bad_ct)
            .body(Body::from(r#"{"reason":"ok"}"#))
            .unwrap();
        assert_eq!(
            router.clone().oneshot(bad_media).await.unwrap().status(),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "media type `{bad_ct}` must be refused with 415"
        );
    }

    // Legal RFC 9110 token characters (such as `~`) in structured `+json` suffixes are accepted.
    let valid_structured_media = Request::post("/datasets/comments/lifecycle/compact")
        .header(
            "content-type",
            "application/vnd.docspec~v1+json; charset=utf-8",
        )
        .body(Body::from("{}"))
        .unwrap();
    assert_eq!(
        router
            .clone()
            .oneshot(valid_structured_media)
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Duplicate JSON keys inside X-Docspec-Spec on IPC /run must refuse before staging any file.
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let scratch_dir = root.path().join("workspace").join("scratch");
    let list_files = |dir: &std::path::Path| -> Vec<std::ffi::OsString> {
        std::fs::read_dir(dir)
            .map(|entries| entries.flatten().map(|entry| entry.file_name()).collect())
            .unwrap_or_default()
    };
    let scratch_before = list_files(&scratch_dir);
    let dup_ipc_spec = r#"{"dataset":"comments","dataset":"other","operation":"op-ipc-dup","sql":"SELECT 1","definition":"v1"}"#;
    let ipc_request = Request::post("/run")
        .header("content-type", "application/vnd.apache.arrow.stream")
        .header("x-docspec-spec", STANDARD.encode(dup_ipc_spec.as_bytes()))
        .body(Body::from(vec![0u8; 64]))
        .unwrap();
    let ipc_response = router.oneshot(ipc_request).await.unwrap();
    assert_eq!(ipc_response.status(), StatusCode::BAD_REQUEST);
    let ipc_body: serde_json::Value =
        serde_json::from_slice(&to_bytes(ipc_response.into_body(), 1 << 20).await.unwrap())
            .unwrap();
    assert_eq!(ipc_body["code"], "invalid_spec");
    assert!(
        ipc_body["message"]
            .as_str()
            .unwrap()
            .contains("duplicate JSON key"),
        "expected duplicate JSON key in IPC header diagnostic, got: {}",
        ipc_body["message"]
    );
    assert_eq!(
        scratch_before,
        list_files(&scratch_dir),
        "duplicate-key IPC spec must refuse before staging any scratch file"
    );
}
