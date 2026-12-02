//! End-to-end fault-injection tests for shared remote publication and guarded CAS pointers.
// Rust guideline compliant 2026-02-21

use arrow::{
    datatypes::{DataType, Field, Schema},
    ipc::writer::StreamWriter,
};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::Response,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use docspec::{Engine, budget::Limits, model::Id};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
};
use tokio::net::TcpListener;

#[derive(Clone)]
struct StoredObject {
    body: Vec<u8>,
    etag: String,
    content_type: String,
    cache_control: Option<String>,
}

#[derive(Default)]
struct FaultState {
    next_etag: u64,
    objects: BTreeMap<String, StoredObject>,
    put_counts: BTreeMap<String, usize>,
    delete_counts: BTreeMap<String, usize>,
    requests: Vec<(String, String)>,
    fail_before_put_key: Option<String>,
    lose_ack_after_put_key: Option<String>,
    race_overwrite_on_next_put_key: Option<(String, Vec<u8>)>,
}

impl FaultState {
    fn next_quoted_etag(&mut self) -> String {
        self.next_etag += 1;
        format!("\"etag-{}\"", self.next_etag)
    }
}

struct S3FaultHarness {
    endpoint: String,
    state: Arc<Mutex<FaultState>>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for S3FaultHarness {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

impl S3FaultHarness {
    async fn start() -> Self {
        let state = Arc::new(Mutex::new(FaultState::default()));
        let app_state = Arc::clone(&state);
        let router = Router::new()
            .fallback(
                move |State(st): State<Arc<Mutex<FaultState>>>,
                      method: Method,
                      uri: Uri,
                      headers: HeaderMap,
                      body: Body| async move {
                    handle_s3(st, method, uri, headers, body).await
                },
            )
            .with_state(app_state);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await
                .unwrap();
        });
        Self {
            endpoint: format!("http://{addr}"),
            state,
            shutdown: Some(tx),
        }
    }

    fn destination(&self, bucket: &str, with_secrets_in_properties: bool) -> Value {
        let mut properties = json!({
            "s3.endpoint": self.endpoint,
            "s3.region": "us-east-1",
            "s3.path-style-access": "true",
        });
        let mut secret_env = json!({});
        if with_secrets_in_properties {
            properties["s3.access-key-id"] = json!("test-access-key");
            properties["s3.secret-access-key"] = json!("test-secret-key-value");
            properties["s3.session-token"] = json!("test-session-token");
        } else {
            secret_env = json!({
                "s3.access-key-id": "DOCSPEC_TEST_CAS_ACCESS",
                "s3.secret-access-key": "DOCSPEC_TEST_CAS_SECRET",
            });
        }
        json!({
            "owned_prefix": format!("s3://{bucket}/owned"),
            "properties": properties,
            "secret_env": secret_env,
            "release_prefix": "releases",
            "pointer_key": "current.json",
        })
    }

    fn pointer_body(&self, key: &str) -> Option<(Vec<u8>, String)> {
        let st = self.state.lock().unwrap();
        st.objects
            .get(key)
            .map(|obj| (obj.body.clone(), obj.etag.clone()))
    }

    fn object_headers(&self, key: &str) -> Option<(String, Option<String>)> {
        let st = self.state.lock().unwrap();
        st.objects
            .get(key)
            .map(|obj| (obj.content_type.clone(), obj.cache_control.clone()))
    }

    fn put_counts(&self) -> BTreeMap<String, usize> {
        self.state.lock().unwrap().put_counts.clone()
    }

    fn delete_counts(&self) -> BTreeMap<String, usize> {
        self.state.lock().unwrap().delete_counts.clone()
    }

    fn seed_object(&self, full_key: &str, bytes: Vec<u8>) {
        let mut st = self.state.lock().unwrap();
        let etag = st.next_quoted_etag();
        st.objects.insert(
            full_key.to_owned(),
            StoredObject {
                body: bytes,
                etag,
                content_type: "application/octet-stream".to_owned(),
                cache_control: None,
            },
        );
    }

    fn seed_object_with_etag(&self, full_key: &str, bytes: Vec<u8>, etag: &str) {
        let mut st = self.state.lock().unwrap();
        st.objects.insert(
            full_key.to_owned(),
            StoredObject {
                body: bytes,
                etag: etag.to_owned(),
                content_type: "application/vnd.apache.parquet".to_owned(),
                cache_control: None,
            },
        );
    }

    fn clear_requests(&self) {
        self.state.lock().unwrap().requests.clear();
    }

    fn count_requests(&self, method: &str, suffix: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|(m, key)| m == method && key.ends_with(suffix))
            .count()
    }

    fn corrupt_object_in_place(&self, full_key: &str) {
        let mut st = self.state.lock().unwrap();
        let obj = st.objects.get_mut(full_key).unwrap();
        obj.body[0] ^= 0xff;
    }

    fn object_exists(&self, full_key: &str) -> bool {
        self.state.lock().unwrap().objects.contains_key(full_key)
    }
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn etag_matches(expected: &str, actual: &str) -> bool {
    expected.trim().trim_matches('"') == actual.trim().trim_matches('"')
}

fn xml_error(status: StatusCode, code: &str, message: &str) -> Response<Body> {
    let body = format!("<Error><Code>{code}</Code><Message>{message}</Message></Error>");
    Response::builder()
        .status(status)
        .header("content-type", "application/xml")
        .body(Body::from(body))
        .unwrap()
}

fn parse_byte_range(range: &str, len: usize) -> Option<(usize, usize)> {
    let spec = range.strip_prefix("bytes=")?;
    let (start_s, end_s) = spec.split_once('-')?;
    if len == 0 {
        return None;
    }
    let start: usize = start_s.parse().ok()?;
    if start >= len {
        return None;
    }
    let end = if end_s.is_empty() {
        len - 1
    } else {
        end_s.parse::<usize>().ok()?.min(len - 1)
    };
    (start <= end).then_some((start, end))
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] == b'%'
            && idx + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (
                (bytes[idx + 1] as char).to_digit(16),
                (bytes[idx + 2] as char).to_digit(16),
            )
        {
            out.push(((hi << 4) | lo) as u8);
            idx += 3;
            continue;
        }
        out.push(bytes[idx]);
        idx += 1;
    }
    String::from_utf8(out).unwrap()
}

async fn handle_s3(
    state: Arc<Mutex<FaultState>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response<Body> {
    let full_key = percent_decode(uri.path().trim_start_matches('/'));
    let raw_bytes = to_bytes(body, 32 << 20).await.unwrap();

    let mut st = state.lock().unwrap();
    st.requests
        .push((method.as_str().to_owned(), full_key.clone()));

    match method {
        Method::HEAD => match st.objects.get(&full_key) {
            Some(obj) => Response::builder()
                .status(StatusCode::OK)
                .header("content-length", obj.body.len().to_string())
                .header("content-type", &obj.content_type)
                .header("etag", &obj.etag)
                .header("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT")
                .body(Body::empty())
                .unwrap(),
            None => xml_error(StatusCode::NOT_FOUND, "NoSuchKey", "not found"),
        },
        Method::GET => {
            let Some(obj) = st.objects.get(&full_key).cloned() else {
                return xml_error(StatusCode::NOT_FOUND, "NoSuchKey", "not found");
            };
            if let Some(range) = header_str(&headers, "range")
                && let Some((start, end)) = parse_byte_range(range, obj.body.len())
            {
                let slice = obj.body[start..=end].to_vec();
                return Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header("content-length", slice.len().to_string())
                    .header(
                        "content-range",
                        format!("bytes {start}-{end}/{}", obj.body.len()),
                    )
                    .header("content-type", &obj.content_type)
                    .header("etag", &obj.etag)
                    .body(Body::from(slice))
                    .unwrap();
            }
            Response::builder()
                .status(StatusCode::OK)
                .header("content-length", obj.body.len().to_string())
                .header("content-type", &obj.content_type)
                .header("etag", &obj.etag)
                .body(Body::from(obj.body))
                .unwrap()
        }
        Method::PUT => {
            if st.fail_before_put_key.as_deref() == Some(full_key.as_str()) {
                st.fail_before_put_key = None;
                return xml_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    "injected mid-upload failure before write",
                );
            }
            if let Some((target, competing_bytes)) = st.race_overwrite_on_next_put_key.take() {
                if target == full_key {
                    let racing_etag = st.next_quoted_etag();
                    st.objects.insert(
                        target,
                        StoredObject {
                            body: competing_bytes,
                            etag: racing_etag,
                            content_type: "application/json".to_owned(),
                            cache_control: None,
                        },
                    );
                } else {
                    st.race_overwrite_on_next_put_key = Some((target, competing_bytes));
                }
            }
            if header_str(&headers, "if-none-match") == Some("*")
                && st.objects.contains_key(&full_key)
            {
                return xml_error(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                    "object already exists",
                );
            }
            if let Some(expected_if_match) = header_str(&headers, "if-match") {
                match st.objects.get(&full_key) {
                    Some(existing) if etag_matches(expected_if_match, &existing.etag) => {}
                    _ => {
                        return xml_error(
                            StatusCode::PRECONDITION_FAILED,
                            "PreconditionFailed",
                            "etag mismatch",
                        );
                    }
                }
            }
            let etag = st.next_quoted_etag();
            let content_type = header_str(&headers, "content-type")
                .unwrap_or("application/octet-stream")
                .to_owned();
            let cache_control = header_str(&headers, "cache-control").map(str::to_owned);
            st.objects.insert(
                full_key.clone(),
                StoredObject {
                    body: raw_bytes.to_vec(),
                    etag: etag.clone(),
                    content_type,
                    cache_control,
                },
            );
            *st.put_counts.entry(full_key.clone()).or_insert(0) += 1;
            if st.lose_ack_after_put_key.as_deref() == Some(full_key.as_str()) {
                st.lose_ack_after_put_key = None;
                return xml_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    "injected lost acknowledgement after commit",
                );
            }
            Response::builder()
                .status(StatusCode::OK)
                .header("etag", etag)
                .body(Body::empty())
                .unwrap()
        }
        Method::DELETE => {
            st.objects.remove(&full_key);
            *st.delete_counts.entry(full_key).or_insert(0) += 1;
            Response::builder()
                .status(StatusCode::NO_CONTENT)
                .body(Body::empty())
                .unwrap()
        }
        _ => xml_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "unsupported",
        ),
    }
}

fn limits() -> Limits {
    Limits {
        compute_threads: 2,
        memory_bytes: 256 << 20,
        scratch_bytes: 16 << 20,
        max_batch_bytes: 4 << 20,
        max_metadata_bytes: 16 << 20,
        ..Limits::default()
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn write_json_artifact(path: PathBuf, value: &Value) -> Value {
    let bytes = serde_json::to_vec_pretty(value).unwrap();
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    json!({"path": path, "sha256": sha256_hex(&bytes)})
}

struct PreparedJob {
    dataset: String,
    operation: String,
    selected: Value,
    epoch: u64,
    selection_revision: i64,
}

async fn run_selected_multi_table_job(
    engine: &Engine,
    work_dir: &Path,
    dataset: &str,
    operation: &str,
    marker_id: i64,
) -> PreparedJob {
    let doc_bytes = format!(
        "{{\"id\":{marker_id},\"year\":\"2025\"}}\n{{\"id\":{},\"year\":\"2026\"}}\n",
        marker_id + 1
    );
    let mem_bytes = format!("{{\"id\":{marker_id},\"role\":\"chair\"}}\n");
    let doc_input = work_dir.join(format!("{operation}-docs.jsonl"));
    let mem_input = work_dir.join(format!("{operation}-members.jsonl"));
    std::fs::write(&doc_input, doc_bytes.as_bytes()).unwrap();
    std::fs::write(&mem_input, mem_bytes.as_bytes()).unwrap();

    let doc_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("year", DataType::Utf8, true),
    ]);
    let mem_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("role", DataType::Utf8, true),
    ]);
    let out_settings = |order_field: &str| {
        json!({
            "profile": "whole",
            "row_group_rows": 128,
            "order_by": [{"field": order_field}],
            "columns": [],
            "dictionary_columns": [],
            "delta_columns": [],
            "key_column": null,
            "created_by": "ddk-5svu-cas-test",
            "footer_limit": 65536
        })
    };
    let report_sql = "SELECT COUNT(*) - 1 AS invalid_rows FROM outputs.members";
    let job_spec = json!({
        "id": format!("urn:docspec:test:{dataset}:{operation}"),
        "scratch": work_dir.join(format!("{operation}-scratch")),
        "inputs": [
            {"kind": "json_lines", "name": "raw_docs", "files": [{"key": "docs", "path": doc_input}], "schema": doc_schema},
            {"kind": "json_lines", "name": "raw_members", "files": [{"key": "members", "path": mem_input}], "schema": mem_schema},
        ],
        "steps": [
            {"name": "docs_2025_step", "sql": "SELECT id, year FROM raw_docs WHERE year = '2025'", "materialize": true},
            {"name": "docs_2026_step", "sql": "SELECT id, year FROM raw_docs WHERE year = '2026'", "materialize": true},
        ],
        "outputs": [
            {"name": "docs_2025", "path": work_dir.join(format!("{operation}-docs-2025.parquet")), "sql": "SELECT * FROM docs_2025_step", "settings": out_settings("id")},
            {"name": "docs_2026", "path": work_dir.join(format!("{operation}-docs-2026.parquet")), "sql": "SELECT * FROM docs_2026_step", "settings": out_settings("id")},
            {"name": "members", "path": work_dir.join(format!("{operation}-members.parquet")), "sql": "SELECT id, role FROM raw_members", "settings": out_settings("id")},
        ],
        "queries": [{"name": "invariants", "sql": report_sql}],
    });
    let job_artifact =
        write_json_artifact(work_dir.join(format!("{operation}-job.json")), &job_spec);

    let report_schema = Schema::new(vec![Field::new("invalid_rows", DataType::Int64, false)]);
    let mut encoded_report = Vec::new();
    drop(StreamWriter::try_new(&mut encoded_report, &report_schema).unwrap());
    let policy_spec = json!({
        "id": "policy-one",
        "profile": "urn:docspec:quality:native-sql-zero-counters:1",
        "evaluator": {"id": "urn:docspec:evaluator:native-job-reports", "version": "1"},
        "semantics": {"id": "urn:docspec:semantics:complete-integer-zero-row", "revision": "1"},
        "job_sha256": job_artifact["sha256"],
        "view_names": {
            "inputs": ["raw_docs", "raw_members"],
            "steps": ["docs_2025_step", "docs_2026_step"],
            "outputs": ["docs_2025", "docs_2026", "members"],
            "reports": ["invariants"]
        },
        "required_reports": [{
            "name": "invariants",
            "sql_sha256": sha256_hex(report_sql.as_bytes()),
            "schema_ipc_base64": STANDARD.encode(&encoded_report)
        }]
    });
    let policy_artifact = write_json_artifact(
        work_dir.join(format!("{operation}-policy.json")),
        &policy_spec,
    );

    let (expected_epoch, expected_selection) =
        match engine.inspect(&Id::new(dataset).unwrap()).await {
            Ok(insp) if insp.contains_key("authority") => (
                insp["authority"]["epoch"].as_u64().unwrap(),
                insp["authority"]["job_selected"].clone(),
            ),
            _ => (0, Value::Null),
        };
    let prepare = json!({
        "action": "prepare",
        "dataset": dataset,
        "operation": operation,
        "definition": "cas-test-job-v1",
        "job": job_artifact,
        "file_inputs": [
            {"name": "raw_docs", "members": [{"key": "docs", "sha256": sha256_hex(doc_bytes.as_bytes()), "size": doc_bytes.len()}]},
            {"name": "raw_members", "members": [{"key": "members", "sha256": sha256_hex(mem_bytes.as_bytes()), "size": mem_bytes.len()}]},
        ],
        "policy_id": "policy-one",
        "policy": policy_artifact,
        "expected_epoch": expected_epoch,
        "expected_selection": expected_selection,
    });
    let completed = serde_json::to_value(
        engine
            .managed_job(serde_json::from_value(prepare).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    let accept = json!({
        "action": "accept",
        "dataset": dataset,
        "operation": operation,
        "request_digest": completed["request_digest"],
        "candidate": completed["candidate"],
        "policy_id": "policy-one",
    });
    let accepted = serde_json::to_value(
        engine
            .managed_job(serde_json::from_value(accept).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    let select = json!({
        "action": "select",
        "dataset": dataset,
        "operation": operation,
        "request_digest": accepted["request_digest"],
        "candidate": accepted["candidate"],
        "policy_id": "policy-one",
        "accepted_qualification": accepted["accepted_qualification"]["identity"],
    });
    let selected = serde_json::to_value(
        engine
            .managed_job(serde_json::from_value(select).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    let records = engine.inspect(&Id::new(dataset).unwrap()).await.unwrap();
    let authority = &records["authority"];
    PreparedJob {
        dataset: dataset.to_owned(),
        operation: operation.to_owned(),
        selected,
        epoch: authority["epoch"].as_u64().unwrap(),
        selection_revision: authority["selection_revision"].as_i64().unwrap(),
    }
}

struct ReleaseSpecBundle {
    release_id: String,
    publish_cmd: Value,
    pointer_json: Value,
    all_remote_keys: Vec<String>,
}

fn build_release_bundle(
    job: &PreparedJob,
    artifact_dir: &Path,
    destination: &Value,
    expected_pointer: Value,
    marker: &str,
    omit_lock_artifact: bool,
    omit_members_output: bool,
) -> ReleaseSpecBundle {
    std::fs::create_dir_all(artifact_dir).unwrap();
    let mut member_by_name = BTreeMap::new();
    for out in job.selected["completed_outputs"].as_array().unwrap() {
        member_by_name.insert(out["name"].as_str().unwrap().to_owned(), out.clone());
    }
    let seed = format!(
        "{}:{}:{marker}",
        job.selected["candidate"]["manifest"]["digest"]
            .as_str()
            .unwrap(),
        job.operation
    );
    let release_id = sha256_hex(seed.as_bytes());
    let release_prefix = destination["release_prefix"].as_str().unwrap();

    let to_member = |output_name: &str, partition_values: Value, remote_rel: &str| {
        let out = &member_by_name[output_name];
        json!({
            "output_name": output_name,
            "partition_values": partition_values,
            "object": out["completion"],
            "remote_key": format!("{release_prefix}/{release_id}/{remote_rel}"),
            "sha256": out["sha256"],
            "blake3": out["completion"]["digest"],
            "md5": out["md5"],
            "rows": out["rows"],
            "size": out["size"],
            "content_type": "application/vnd.apache.parquet",
        })
    };

    let mut logical_tables = vec![json!({
        "table_name": "documents",
        "partition_keys": ["year"],
        "members": [
            to_member("docs_2025", json!({"year": "2025"}), "tables/documents/year=2025/part.parquet"),
            to_member("docs_2026", json!({"year": "2026"}), "tables/documents/year=2026/part.parquet"),
        ],
    })];
    if !omit_members_output {
        logical_tables.push(json!({
            "table_name": "members",
            "partition_keys": [],
            "members": [
                to_member("members", json!({}), "tables/members/part.parquet"),
            ],
        }));
    }

    let make_file_artifact = |name: &str, remote_rel: &str, ctype: &str, bytes: &[u8]| {
        let path = artifact_dir.join(name.replace('/', "_"));
        std::fs::write(&path, bytes).unwrap();
        json!({
            "name": name,
            "remote_key": format!("{release_prefix}/{release_id}/{remote_rel}"),
            "content_type": ctype,
            "size": bytes.len(),
            "sha256": sha256_hex(bytes),
            "blake3": blake3::hash(bytes).to_hex().to_string(),
            "path": path,
        })
    };

    let ddk_bytes = serde_json::to_vec(&json!({"version": "0.1", "marker": marker})).unwrap();
    let lock_bytes =
        serde_json::to_vec(&json!({"release_id": release_id, "marker": marker})).unwrap();
    let report_bytes = serde_json::to_vec(&json!({"status": "passed", "marker": marker})).unwrap();
    let sql_bytes = b"SELECT * FROM documents;\n".to_vec();

    let mut catalog_artifacts = vec![
        make_file_artifact(
            "catalog.ddk.json",
            "catalog/catalog.ddk.json",
            "application/json",
            &ddk_bytes,
        ),
        make_file_artifact(
            "catalog.report.json",
            "catalog/catalog.report.json",
            "application/json",
            &report_bytes,
        ),
        make_file_artifact(
            "sql/release.sql",
            "catalog/sql/release.sql",
            "text/sql",
            &sql_bytes,
        ),
    ];
    if !omit_lock_artifact {
        catalog_artifacts.push(make_file_artifact(
            "catalog.lock.json",
            "catalog/catalog.lock.json",
            "application/json",
            &lock_bytes,
        ));
    }

    let manifest_doc = json!({
        "release_id": release_id,
        "catalog_artifacts": catalog_artifacts.iter().map(|c| json!({
            "name": c["name"],
            "remote_key": c["remote_key"],
            "sha256": c["sha256"],
            "blake3": c["blake3"],
            "size": c["size"],
        })).collect::<Vec<_>>(),
        "logical_tables": logical_tables.iter().map(|t| json!({
            "table_name": t["table_name"],
            "partition_keys": t["partition_keys"],
            "members": t["members"].as_array().unwrap().iter().map(|m| json!({
                "output_name": m["output_name"],
                "partition_values": m["partition_values"],
                "remote_key": m["remote_key"],
                "sha256": m["sha256"],
                "blake3": m["blake3"],
                "md5": m["md5"],
                "rows": m["rows"],
                "size": m["size"],
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    });
    let manifest_bytes = serde_json::to_vec(&manifest_doc).unwrap();
    let manifest_artifact = make_file_artifact(
        "release.manifest.json",
        "catalog/release.manifest.json",
        "application/json",
        &manifest_bytes,
    );
    catalog_artifacts.push(manifest_artifact.clone());

    let pointer_json = json!({
        "schema_version": "ddk-remote-pointer-v1",
        "release_id": release_id,
        "release_manifest": {
            "remote_key": manifest_artifact["remote_key"],
            "sha256": manifest_artifact["sha256"],
            "blake3": manifest_artifact["blake3"],
            "size": manifest_artifact["size"],
        },
        "catalog_artifacts": manifest_doc["catalog_artifacts"],
        "logical_tables": manifest_doc["logical_tables"],
    });
    let pointer_bytes = serde_json::to_vec(&pointer_json).unwrap();

    let mut all_remote_keys = BTreeSet::new();
    for c in &catalog_artifacts {
        all_remote_keys.insert(c["remote_key"].as_str().unwrap().to_owned());
    }
    for t in &logical_tables {
        for m in t["members"].as_array().unwrap() {
            all_remote_keys.insert(m["remote_key"].as_str().unwrap().to_owned());
        }
    }

    let publish_cmd = json!({
        "action": "publish",
        "dataset": job.dataset,
        "operation": job.operation,
        "candidate": job.selected["candidate"],
        "job_request_digest": job.selected["request_digest"],
        "policy_id": job.selected["policy_id"],
        "accepted_qualification": job.selected["accepted_qualification"]["identity"],
        "expected_epoch": job.epoch,
        "expected_selection_revision": job.selection_revision,
        "destination": destination,
        "release_id": release_id,
        "catalog_artifacts": catalog_artifacts,
        "logical_tables": logical_tables,
        "expected_pointer": expected_pointer,
        "pointer": {
            "content_type": "application/json",
            "cache_control": "no-store",
            "bytes_base64": STANDARD.encode(&pointer_bytes),
        },
    });
    ReleaseSpecBundle {
        release_id,
        publish_cmd,
        pointer_json,
        all_remote_keys: all_remote_keys.into_iter().collect(),
    }
}

async fn run_pub(engine: &Engine, cmd: &Value) -> docspec::Result<Value> {
    let bytes = serde_json::to_vec(cmd).unwrap();
    let receipt = engine.remote_publication_bytes(bytes).await?;
    Ok(serde_json::to_value(receipt).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_cas_publish_cli_secret_redaction_and_readback() {
    let tmp = tempfile::tempdir().unwrap();
    let harness = S3FaultHarness::start().await;
    let workspace = tmp.path().join("workspace");
    let engine = Engine::open(&workspace, limits()).await.unwrap();

    let job = run_selected_multi_table_job(&engine, tmp.path(), "cas-pub", "op-1", 10).await;
    let dest_props = harness.destination("cas-bucket", true);
    let bundle = build_release_bundle(
        &job,
        &tmp.path().join("r1"),
        &dest_props,
        json!({"kind": "absent"}),
        "r1",
        false,
        false,
    );

    let receipt = run_pub(&engine, &bundle.publish_cmd).await.unwrap();
    assert_eq!(receipt["status"], "committed");
    assert_eq!(receipt["release_id"], bundle.release_id);
    assert!(receipt["committed_etag"].as_str().is_some());
    assert_eq!(
        harness.object_headers("cas-bucket/owned/current.json"),
        Some(("application/json".to_owned(), Some("no-store".to_owned())))
    );
    let immutable_cat = format!(
        "cas-bucket/owned/releases/{}/catalog/catalog.ddk.json",
        bundle.release_id
    );
    assert_eq!(
        harness.object_headers(&immutable_cat),
        Some((
            "application/json".to_owned(),
            Some("public, max-age=31536000, immutable".to_owned())
        ))
    );

    // Secrets supplied via destination properties must never land in persisted Iceberg records.
    let inspected = engine.inspect(&Id::new("cas-pub").unwrap()).await.unwrap();
    let intent_json = serde_json::to_string(&inspected["job-remote-pub-intent/op-1"]).unwrap();
    assert!(!intent_json.contains("test-secret-key-value"));
    assert!(!intent_json.contains("test-access-key"));
    assert!(!intent_json.contains("test-session-token"));

    drop(engine);

    // Run VerifyReadback via the real docspec CLI using secret_env indirection.
    let limits_path = tmp.path().join("limits.json");
    std::fs::write(&limits_path, serde_json::to_vec(&limits()).unwrap()).unwrap();
    let verify_spec = tmp.path().join("verify-readback.json");
    std::fs::write(
        &verify_spec,
        serde_json::to_vec(&json!({
            "action": "verify_readback",
            "destination": harness.destination("cas-bucket", false),
            "expected_etag": receipt["committed_etag"],
            "expected_release_id": bundle.release_id,
        }))
        .unwrap(),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_docspec").to_owned();
    let ws_arg = workspace.clone();
    let lim_arg = limits_path.clone();
    let spec_arg = verify_spec.clone();
    let cli_out = tokio::task::spawn_blocking(move || {
        Command::new(bin)
            .arg("--workspace")
            .arg(&ws_arg)
            .arg("--limits")
            .arg(&lim_arg)
            .arg("remote-publication")
            .arg("--spec")
            .arg(&spec_arg)
            .env("DOCSPEC_TEST_CAS_ACCESS", "cli-access")
            .env("DOCSPEC_TEST_CAS_SECRET", "cli-secret")
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        cli_out.status.success(),
        "CLI remote-publication verify_readback failed: {}",
        String::from_utf8_lossy(&cli_out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&cli_out.stdout).unwrap();
    assert_eq!(parsed["status"], "verified");
    assert_eq!(parsed["readback"]["release_id"], bundle.release_id);
    // 5 catalog artifacts + 3 Parquet members = 8 verified objects.
    assert_eq!(parsed["readback"]["verified_object_count"], 8);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_cas_lost_ack_reconciles_cold_without_reuploads() {
    let tmp = tempfile::tempdir().unwrap();
    let harness = S3FaultHarness::start().await;
    let workspace = tmp.path().join("workspace");
    let engine = Engine::open(&workspace, limits()).await.unwrap();

    let job = run_selected_multi_table_job(&engine, tmp.path(), "cas-ack", "op-ack", 20).await;
    let dest = harness.destination("ack-bucket", true);
    let bundle = build_release_bundle(
        &job,
        &tmp.path().join("r1"),
        &dest,
        json!({"kind": "absent"}),
        "lost-ack",
        false,
        false,
    );

    harness.state.lock().unwrap().lose_ack_after_put_key =
        Some("ack-bucket/owned/current.json".to_owned());

    let err = run_pub(&engine, &bundle.publish_cmd).await.unwrap_err();
    assert_eq!(err.code(), "remote_unconfirmed");
    let (live_ptr, live_etag) = harness
        .pointer_body("ack-bucket/owned/current.json")
        .unwrap();
    let live_doc: Value = serde_json::from_slice(&live_ptr).unwrap();
    assert_eq!(live_doc["release_id"], bundle.release_id);

    drop(engine);
    let counts_before = harness.put_counts();

    let reopened = Engine::open(&workspace, limits()).await.unwrap();
    let inspected = run_pub(
        &reopened,
        &json!({"action": "inspect", "dataset": "cas-ack", "operation": "op-ack"}),
    )
    .await
    .unwrap();
    assert_eq!(inspected["status"], "unconfirmed");

    let reconciled = run_pub(
        &reopened,
        &json!({
            "action": "reconcile",
            "dataset": "cas-ack",
            "operation": "op-ack",
            "destination": dest,
        }),
    )
    .await
    .unwrap();
    assert_eq!(reconciled["status"], "committed");
    assert_eq!(reconciled["reconciled"], true);
    assert_eq!(reconciled["committed_etag"], live_etag);
    assert_eq!(harness.put_counts(), counts_before);

    // Repeating publish with same identity is also idempotent with zero new PUTs.
    let replayed = run_pub(&reopened, &bundle.publish_cmd).await.unwrap();
    assert_eq!(replayed["status"], "committed");
    assert_eq!(harness.put_counts(), counts_before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_cas_cold_recovery_mid_upload_reuses_uploaded_immutable_objects() {
    let tmp = tempfile::tempdir().unwrap();
    let harness = S3FaultHarness::start().await;
    let workspace = tmp.path().join("workspace");
    let engine = Engine::open(&workspace, limits()).await.unwrap();

    let job = run_selected_multi_table_job(&engine, tmp.path(), "cas-mid", "op-mid", 30).await;
    let dest = harness.destination("mid-bucket", true);
    let bundle = build_release_bundle(
        &job,
        &tmp.path().join("r1"),
        &dest,
        json!({"kind": "absent"}),
        "mid-upload",
        false,
        false,
    );

    let fail_key = format!(
        "mid-bucket/owned/releases/{}/tables/members/part.parquet",
        bundle.release_id
    );
    harness.state.lock().unwrap().fail_before_put_key = Some(fail_key.clone());

    let err = run_pub(&engine, &bundle.publish_cmd).await.unwrap_err();
    assert_eq!(err.code(), "remote_unconfirmed");
    assert!(
        harness
            .pointer_body("mid-bucket/owned/current.json")
            .is_none()
    );

    let counts_after_crash = harness.put_counts();
    assert_eq!(counts_after_crash.get(&fail_key).copied().unwrap_or(0), 0);
    assert!(!counts_after_crash.is_empty());

    drop(engine);
    let reopened = Engine::open(&workspace, limits()).await.unwrap();
    let resumed = run_pub(&reopened, &bundle.publish_cmd).await.unwrap();
    assert_eq!(resumed["status"], "committed");
    assert!(!resumed["reused_keys"].as_array().unwrap().is_empty());

    // Every immutable key must have been PUT at most once across crash + recovery.
    let final_counts = harness.put_counts();
    for rel_key in &bundle.all_remote_keys {
        let full = format!("mid-bucket/owned/{rel_key}");
        assert_eq!(
            final_counts.get(&full).copied().unwrap_or(0),
            1,
            "immutable object {full} was re-uploaded on recovery"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_cas_refuses_intervening_successor_conflict_without_overwrite() {
    let tmp = tempfile::tempdir().unwrap();
    let harness = S3FaultHarness::start().await;
    let engine = Engine::open(tmp.path().join("workspace"), limits())
        .await
        .unwrap();

    let job1 = run_selected_multi_table_job(&engine, tmp.path(), "cas-race", "op-1", 40).await;
    let dest = harness.destination("race-bucket", true);
    let b1 = build_release_bundle(
        &job1,
        &tmp.path().join("r1"),
        &dest,
        json!({"kind": "absent"}),
        "r1",
        false,
        false,
    );
    let c1 = run_pub(&engine, &b1.publish_cmd).await.unwrap();
    let etag1 = c1["committed_etag"].as_str().unwrap().to_owned();
    let ptr_sha1 = sha256_hex(&serde_json::to_vec(&b1.pointer_json).unwrap());
    let ptr_size1 = serde_json::to_vec(&b1.pointer_json).unwrap().len();

    let job2 = run_selected_multi_table_job(&engine, tmp.path(), "cas-race", "op-2", 50).await;
    let b2 = build_release_bundle(
        &job2,
        &tmp.path().join("r2"),
        &dest,
        json!({"kind": "present", "etag": etag1, "sha256": ptr_sha1, "size": ptr_size1}),
        "r2",
        false,
        false,
    );

    let competing_bytes = br#"{"release_id":"intervening-winner"}"#.to_vec();
    harness.state.lock().unwrap().race_overwrite_on_next_put_key = Some((
        "race-bucket/owned/current.json".to_owned(),
        competing_bytes.clone(),
    ));

    let err = run_pub(&engine, &b2.publish_cmd).await.unwrap_err();
    assert_eq!(err.code(), "remote_conflict");

    let (live_bytes, _) = harness
        .pointer_body("race-bucket/owned/current.json")
        .unwrap();
    assert_eq!(live_bytes, competing_bytes);

    // Stale retry of op-2 must keep refusing and never overwrite the competing pointer.
    let retry_err = run_pub(&engine, &b2.publish_cmd).await.unwrap_err();
    assert_eq!(retry_err.code(), "remote_conflict");
    let (still_bytes, _) = harness
        .pointer_body("race-bucket/owned/current.json")
        .unwrap();
    assert_eq!(still_bytes, competing_bytes);

    // Verify superseded attempt's uploaded objects are recognized as orphans and pruned.
    let superseded_orphan = &b2.all_remote_keys[0];
    assert!(harness.object_exists(&format!("race-bucket/owned/{superseded_orphan}")));
    let pruned = run_pub(
        &engine,
        &json!({
            "action": "prune_orphans",
            "dataset": "cas-race",
            "destination": dest,
            "candidate_keys": [superseded_orphan],
            "apply": true,
            "refuse_protected": true,
        }),
    )
    .await
    .unwrap();
    assert_eq!(pruned["deleted_keys"], json!([superseded_orphan]));
    assert!(!harness.object_exists(&format!("race-bucket/owned/{superseded_orphan}")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_cas_rejects_missing_catalog_lock_and_incomplete_outputs_before_put() {
    let tmp = tempfile::tempdir().unwrap();
    let harness = S3FaultHarness::start().await;
    let engine = Engine::open(tmp.path().join("workspace"), limits())
        .await
        .unwrap();

    let job = run_selected_multi_table_job(&engine, tmp.path(), "cas-val", "op-val", 60).await;
    let dest = harness.destination("val-bucket", true);

    let missing_lock = build_release_bundle(
        &job,
        &tmp.path().join("no-lock"),
        &dest,
        json!({"kind": "absent"}),
        "no-lock",
        true,
        false,
    );
    let err = run_pub(&engine, &missing_lock.publish_cmd)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "publication_intent_mismatch");
    assert!(harness.put_counts().is_empty());

    let missing_table = build_release_bundle(
        &job,
        &tmp.path().join("no-members"),
        &dest,
        json!({"kind": "absent"}),
        "no-members",
        false,
        true,
    );
    let err = run_pub(&engine, &missing_table.publish_cmd)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "publication_intent_mismatch");
    assert!(harness.put_counts().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_cas_restore_orphan_cleanup_protection_and_readback() {
    let tmp = tempfile::tempdir().unwrap();
    let harness = S3FaultHarness::start().await;
    let engine = Engine::open(tmp.path().join("workspace"), limits())
        .await
        .unwrap();

    let dest = harness.destination("restore-bucket", true);
    let job1 = run_selected_multi_table_job(&engine, tmp.path(), "cas-res", "op-1", 70).await;
    let b1 = build_release_bundle(
        &job1,
        &tmp.path().join("r1"),
        &dest,
        json!({"kind": "absent"}),
        "r1",
        false,
        false,
    );
    let c1 = run_pub(&engine, &b1.publish_cmd).await.unwrap();
    let etag1 = c1["committed_etag"].as_str().unwrap().to_owned();
    let ptr1_bytes = serde_json::to_vec(&b1.pointer_json).unwrap();

    let job2 = run_selected_multi_table_job(&engine, tmp.path(), "cas-res", "op-2", 80).await;
    let b2 = build_release_bundle(
        &job2,
        &tmp.path().join("r2"),
        &dest,
        json!({"kind": "present", "etag": etag1, "sha256": sha256_hex(&ptr1_bytes), "size": ptr1_bytes.len()}),
        "r2",
        false,
        false,
    );
    let c2 = run_pub(&engine, &b2.publish_cmd).await.unwrap();
    let etag2 = c2["committed_etag"].as_str().unwrap().to_owned();
    let ptr2_bytes = serde_json::to_vec(&b2.pointer_json).unwrap();

    // Seed one genuinely unreferenced orphan alongside r1 and r2 objects.
    let orphan_rel = "releases/orphan-unused/stale.parquet";
    harness.seed_object(
        &format!("restore-bucket/owned/{orphan_rel}"),
        b"stale".to_vec(),
    );

    let counts_before_restore = harness.put_counts();
    let ptr_full_key = "restore-bucket/owned/current.json".to_owned();
    let restore_cmd = json!({
        "action": "restore",
        "dataset": "cas-res",
        "operation": "op-restore-1",
        "source_operation": "op-1",
        "expected_epoch": job2.epoch,
        "destination": dest,
        "release_id": b1.release_id,
        "expected_pointer": {
            "kind": "present",
            "etag": etag2,
            "sha256": sha256_hex(&ptr2_bytes),
            "size": ptr2_bytes.len(),
        },
        "pointer": {
            "content_type": "application/json",
            "cache_control": "no-store",
            "bytes_base64": STANDARD.encode(&ptr1_bytes),
        },
    });
    let restored = run_pub(&engine, &restore_cmd).await.unwrap();
    assert_eq!(restored["status"], "committed");
    assert_eq!(restored["kind"], "restore");
    let etag3 = restored["committed_etag"].as_str().unwrap().to_owned();
    assert_ne!(etag3, etag1);
    assert_ne!(etag3, etag2);

    // Only the CAS pointer should receive a PUT during restore; immutable objects are reused.
    let mut expected_counts = counts_before_restore;
    *expected_counts.entry(ptr_full_key).or_insert(0) += 1;
    assert_eq!(harness.put_counts(), expected_counts);

    let readback = run_pub(
        &engine,
        &json!({
            "action": "verify_readback",
            "destination": dest,
            "expected_etag": etag3,
            "expected_release_id": b1.release_id,
        }),
    )
    .await
    .unwrap();
    assert_eq!(readback["status"], "verified");
    assert_eq!(readback["readback"]["release_id"], b1.release_id);
    assert_eq!(readback["readback"]["verified_object_count"], 8);

    // Orphan cleanup must refuse deleting active/restorable release objects when refuse_protected=true.
    let r2_protected_rel = &b2.all_remote_keys[0];
    let prune_refused = run_pub(
        &engine,
        &json!({
            "action": "prune_orphans",
            "dataset": "cas-res",
            "destination": dest,
            "candidate_keys": [r2_protected_rel, orphan_rel],
            "apply": true,
            "refuse_protected": true,
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(prune_refused.code(), "protected_object");
    assert!(harness.object_exists(&format!("restore-bucket/owned/{orphan_rel}")));

    // When refuse_protected=false, protected objects stay untouched while only unreferenced orphans delete.
    let pruned = run_pub(
        &engine,
        &json!({
            "action": "prune_orphans",
            "dataset": "cas-res",
            "destination": dest,
            "candidate_keys": [b1.all_remote_keys[0], r2_protected_rel, orphan_rel],
            "apply": true,
            "refuse_protected": false,
        }),
    )
    .await
    .unwrap();
    assert_eq!(pruned["deleted_keys"], json!([orphan_rel]));
    assert!(!harness.object_exists(&format!("restore-bucket/owned/{orphan_rel}")));
    assert!(harness.object_exists(&format!("restore-bucket/owned/{r2_protected_rel}")));
    assert!(harness.object_exists(&format!("restore-bucket/owned/{}", b1.all_remote_keys[0])));
    assert_eq!(
        harness
            .delete_counts()
            .get(&format!("restore-bucket/owned/{orphan_rel}"))
            .copied(),
        Some(1)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_cas_publish_restore_and_readback_avoid_parquet_gets_and_honor_deep_audit() {
    let tmp = tempfile::tempdir().unwrap();
    let harness = S3FaultHarness::start().await;
    let engine = Engine::open(tmp.path().join("workspace"), limits())
        .await
        .unwrap();

    let dest = harness.destination("zero-get-bucket", true);
    let job1 = run_selected_multi_table_job(&engine, tmp.path(), "cas-zget", "op-1", 100).await;
    let b1 = build_release_bundle(
        &job1,
        &tmp.path().join("r1"),
        &dest,
        json!({"kind": "absent"}),
        "r1",
        false,
        false,
    );

    // Pre-seed one Parquet member with an existing R2-style multipart ETag to prove
    // existing remote objects are accepted in place with zero PUT and zero GET.
    let preseeded_member = &b1.publish_cmd["logical_tables"][0]["members"][0];
    let preseeded_rel = preseeded_member["remote_key"].as_str().unwrap().to_owned();
    let preseeded_local = preseeded_member["object"]["path"].as_str().unwrap();
    let preseeded_bytes = std::fs::read(preseeded_local).unwrap();
    let preseeded_full = format!("zero-get-bucket/owned/{preseeded_rel}");
    harness.seed_object_with_etag(
        &preseeded_full,
        preseeded_bytes,
        "\"0123456789abcdef0123456789abcdef-4\"",
    );

    harness.clear_requests();
    let c1 = run_pub(&engine, &b1.publish_cmd).await.unwrap();
    assert_eq!(c1["status"], "committed");
    assert_eq!(
        harness.count_requests("GET", ".parquet"),
        0,
        "remote publish must not GET Parquet members on upload or dedup hit"
    );
    assert_eq!(
        harness.count_requests("PUT", ".parquet"),
        2,
        "pre-seeded multipart Parquet member must be reused without re-upload"
    );
    assert!(
        c1["reused_keys"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some(preseeded_rel.as_str()))
    );
    let etag1 = c1["committed_etag"].as_str().unwrap().to_owned();
    let ptr1_bytes = serde_json::to_vec(&b1.pointer_json).unwrap();

    // Publish a second release so we can restore back to b1.
    let job2 = run_selected_multi_table_job(&engine, tmp.path(), "cas-zget", "op-2", 200).await;
    let b2 = build_release_bundle(
        &job2,
        &tmp.path().join("r2"),
        &dest,
        json!({
            "kind": "present",
            "etag": etag1,
            "sha256": sha256_hex(&ptr1_bytes),
            "size": ptr1_bytes.len(),
        }),
        "r2",
        false,
        false,
    );
    harness.clear_requests();
    let c2 = run_pub(&engine, &b2.publish_cmd).await.unwrap();
    assert_eq!(harness.count_requests("GET", ".parquet"), 0);
    let etag2 = c2["committed_etag"].as_str().unwrap().to_owned();
    let ptr2_bytes = serde_json::to_vec(&b2.pointer_json).unwrap();

    // Restore back to b1 (default deep_audit = false):
    // 0 Parquet GETs, 3 Parquet HEADs, and release.manifest.json fetched only once.
    harness.clear_requests();
    let restore_cmd = json!({
        "action": "restore",
        "dataset": "cas-zget",
        "operation": "op-restore-fast",
        "source_operation": "op-1",
        "expected_epoch": job2.epoch,
        "destination": dest,
        "release_id": b1.release_id,
        "expected_pointer": {
            "kind": "present",
            "etag": etag2,
            "sha256": sha256_hex(&ptr2_bytes),
            "size": ptr2_bytes.len(),
        },
        "pointer": {
            "content_type": "application/json",
            "cache_control": "no-store",
            "bytes_base64": STANDARD.encode(&ptr1_bytes),
        },
    });
    let restored = run_pub(&engine, &restore_cmd).await.unwrap();
    assert_eq!(restored["status"], "committed");
    let etag3 = restored["committed_etag"].as_str().unwrap().to_owned();
    assert_eq!(
        harness.count_requests("GET", ".parquet"),
        0,
        "remote restore must verify Parquet members via HEAD without GET"
    );
    assert_eq!(
        harness.count_requests("HEAD", ".parquet"),
        3,
        "every Parquet member must still be verified via HEAD during restore"
    );
    assert_eq!(
        harness.count_requests("GET", "release.manifest.json"),
        1,
        "release.manifest.json must be downloaded once, not twice"
    );

    // Default verify_readback (deep_audit = false): 0 Parquet GETs, 1 manifest GET.
    harness.clear_requests();
    let fast_readback = run_pub(
        &engine,
        &json!({
            "action": "verify_readback",
            "destination": dest,
            "expected_etag": etag3,
            "expected_release_id": b1.release_id,
        }),
    )
    .await
    .unwrap();
    assert_eq!(fast_readback["status"], "verified");
    assert_eq!(fast_readback["readback"]["verified_object_count"], 8);
    assert_eq!(harness.count_requests("GET", ".parquet"), 0);
    assert_eq!(harness.count_requests("HEAD", ".parquet"), 3);
    assert_eq!(harness.count_requests("GET", "release.manifest.json"), 1);

    // Explicit deep_audit = true streams every Parquet member via GET.
    harness.clear_requests();
    let deep_readback = run_pub(
        &engine,
        &json!({
            "action": "verify_readback",
            "destination": dest,
            "expected_etag": etag3,
            "expected_release_id": b1.release_id,
            "deep_audit": true,
        }),
    )
    .await
    .unwrap();
    assert_eq!(deep_readback["status"], "verified");
    assert_eq!(deep_readback["readback"]["verified_object_count"], 8);
    assert_eq!(harness.count_requests("GET", ".parquet"), 3);
    assert_eq!(harness.count_requests("GET", "release.manifest.json"), 1);

    // Corrupting a Parquet member in place (same byte length, multipart ETag) is caught
    // when deep_audit = true is requested.
    harness.corrupt_object_in_place(&preseeded_full);
    let corrupt_err = run_pub(
        &engine,
        &json!({
            "action": "verify_readback",
            "destination": dest,
            "expected_etag": etag3,
            "expected_release_id": b1.release_id,
            "deep_audit": true,
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(corrupt_err.code(), "object_changed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_cas_sha256_only_manifest_publishes_and_verifies_without_blake3() {
    let tmp = tempfile::tempdir().unwrap();
    let harness = S3FaultHarness::start().await;
    let engine = Engine::open(tmp.path().join("workspace"), limits())
        .await
        .unwrap();

    let job = run_selected_multi_table_job(&engine, tmp.path(), "sha-pub", "op-sha", 90).await;
    let inspected_job = engine
        .managed_job(docspec::engine::ManagedJobCommand::Inspect {
            dataset: Id::new(&job.dataset).unwrap(),
            operation: Id::new(&job.operation).unwrap(),
        })
        .await
        .unwrap();
    let unified = inspected_job.to_sha256_manifest().unwrap();
    unified.verify().unwrap();
    assert_eq!(unified.kind, "managed_job");
    assert_eq!(
        unified.entries.len(),
        1 + inspected_job.completed_outputs.len() + inspected_job.completed_reports.len()
    );
    assert!(!serde_json::to_string(&unified).unwrap().contains("blake3"));

    let dest = harness.destination("sha-bucket", true);
    let release_prefix = dest["release_prefix"].as_str().unwrap();
    let release_id = sha256_hex(b"sha256-only-release-v1");

    let outputs = job.selected["completed_outputs"].as_array().unwrap();
    let mut member_by_name = BTreeMap::new();
    for out in outputs {
        member_by_name.insert(out["name"].as_str().unwrap().to_owned(), out.clone());
    }
    let to_member = |output_name: &str, partition_values: Value, remote_rel: &str| {
        let out = &member_by_name[output_name];
        json!({
            "output_name": output_name,
            "partition_values": partition_values,
            "object": out["completion"],
            "remote_key": format!("{release_prefix}/{release_id}/{remote_rel}"),
            "sha256": out["sha256"],
            "md5": out["md5"],
            "rows": out["rows"],
            "size": out["size"],
            "content_type": "application/vnd.apache.parquet",
        })
    };
    let logical_tables = vec![
        json!({
            "table_name": "documents",
            "partition_keys": ["year"],
            "members": [
                to_member("docs_2025", json!({"year": "2025"}), "tables/documents/year=2025/part.parquet"),
                to_member("docs_2026", json!({"year": "2026"}), "tables/documents/year=2026/part.parquet"),
            ],
        }),
        json!({
            "table_name": "members",
            "partition_keys": [],
            "members": [
                to_member("members", json!({}), "tables/members/part.parquet"),
            ],
        }),
    ];

    let manifest_doc = json!({
        "format": docspec::engine::MANAGED_MANIFEST_FORMAT,
        "release_id": release_id,
        "catalog_artifacts": [],
        "logical_tables": logical_tables.iter().map(|t| json!({
            "table_name": t["table_name"],
            "partition_keys": t["partition_keys"],
            "members": t["members"].as_array().unwrap().iter().map(|m| json!({
                "output_name": m["output_name"],
                "partition_values": m["partition_values"],
                "remote_key": m["remote_key"],
                "sha256": m["sha256"],
                "md5": m["md5"],
                "rows": m["rows"],
                "size": m["size"],
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    });
    let manifest_bytes = serde_json::to_vec(&manifest_doc).unwrap();
    let manifest_sha256 = sha256_hex(&manifest_bytes);
    let manifest_key = format!("{release_prefix}/{release_id}/manifest.json");
    let manifest_path = tmp.path().join("manifest.json");
    std::fs::write(&manifest_path, &manifest_bytes).unwrap();

    let pointer_json = json!({
        "format": docspec::engine::MANAGED_MANIFEST_FORMAT,
        "release_id": release_id,
        "release_manifest": {
            "remote_key": manifest_key,
            "sha256": manifest_sha256,
            "size": manifest_bytes.len(),
        },
    });
    let pointer_bytes = serde_json::to_vec(&pointer_json).unwrap();

    let publish_cmd = json!({
        "action": "publish",
        "dataset": job.dataset,
        "operation": job.operation,
        "candidate": job.selected["candidate"],
        "job_request_digest": job.selected["request_digest"],
        "policy_id": job.selected["policy_id"],
        "accepted_qualification": job.selected["accepted_qualification"]["identity"],
        "expected_epoch": job.epoch,
        "expected_selection_revision": job.selection_revision,
        "destination": dest,
        "release_id": release_id,
        "catalog_artifacts": [{
            "name": "manifest.json",
            "remote_key": manifest_key,
            "content_type": "application/json",
            "size": manifest_bytes.len(),
            "sha256": manifest_sha256,
            "path": manifest_path,
        }],
        "logical_tables": logical_tables,
        "expected_pointer": {"kind": "absent"},
        "pointer": {
            "content_type": "application/json",
            "cache_control": "no-store",
            "bytes_base64": STANDARD.encode(&pointer_bytes),
        },
    });

    let receipt = run_pub(&engine, &publish_cmd).await.unwrap();
    assert_eq!(receipt["status"], "committed");
    let etag = receipt["committed_etag"].as_str().unwrap().to_owned();

    // Fast readback (HEAD) and deep_audit readback (streaming SHA-256, zero BLAKE3) both pass.
    for deep_audit in [false, true] {
        let verified = run_pub(
            &engine,
            &json!({
                "action": "verify_readback",
                "destination": dest,
                "expected_etag": etag,
                "expected_release_id": release_id,
                "deep_audit": deep_audit,
            }),
        )
        .await
        .unwrap();
        assert_eq!(verified["status"], "verified");
        // 1 manifest.json + 3 Parquet members = 4 verified objects (no 3-file DDK catalog set).
        assert_eq!(verified["readback"]["verified_object_count"], 4);
        let serialized = serde_json::to_string(&verified["readback"]).unwrap();
        assert!(!serialized.contains("blake3"));
    }

    // Corrupting a Parquet member in place is caught by SHA-256 deep audit even without BLAKE3.
    let member_full = format!(
        "sha-bucket/owned/{release_prefix}/{release_id}/tables/documents/year=2025/part.parquet"
    );
    harness.corrupt_object_in_place(&member_full);
    let err = run_pub(
        &engine,
        &json!({
            "action": "verify_readback",
            "destination": dest,
            "expected_etag": etag,
            "expected_release_id": release_id,
            "deep_audit": true,
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), "object_changed");
}
