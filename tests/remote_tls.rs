//! End-to-end TLS trust-root verification against ephemeral custom-CA HTTPS servers.
//!
//! Spawns isolated child processes so `SSL_CERT_FILE` scenarios run cleanly under
//! `#![forbid(unsafe_code)]` without mutating process-wide environment variables.
// Rust guideline compliant 2026-02-21

use arrow::{
    array::{ArrayRef, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use aws_lc_rs::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair},
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path as AxumPath, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use base64::Engine as _;
use docspec::{
    Engine,
    budget::{Budget, Limits},
    engine::{JobSnapshotInput, ManagedJobCommand, ManagedJobPrepare},
    job::JobArtifact,
    model::{Id, ObjectRef, TablePin},
    storage::{
        external_overlay::{fetch_remote_parquet_bytes, inspect_external},
        open_pin,
        remote::{SnapshotSourceConfig, remote_catalog, remote_objects, with_tls_transport},
    },
};
use hyper::server::conn::http1;
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use iceberg::{
    NamespaceIdent,
    spec::{NestedField, PrimitiveType, Schema as IcebergSchema, TableMetadataBuilder, Type},
};
use opendal::{Operator, services::S3};
use parquet::arrow::ArrowWriter;
use rustls::ServerConfig;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    path::Path,
    process::Command,
    sync::{Arc, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

// ---------------------------------------------------------------------------
// Minimal pure-Rust DER / X.509 v3 certificate generator (ECDSA P-256)
// ---------------------------------------------------------------------------

fn der_len(len: usize) -> Vec<u8> {
    if len < 0x80 {
        vec![len as u8]
    } else if len <= 0xff {
        vec![0x81, len as u8]
    } else if len <= 0xffff {
        vec![0x82, (len >> 8) as u8, len as u8]
    } else {
        vec![0x83, (len >> 16) as u8, (len >> 8) as u8, len as u8]
    }
}

fn der_tlv(tag: u8, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 4 + value.len());
    out.push(tag);
    out.extend_from_slice(&der_len(value.len()));
    out.extend_from_slice(value);
    out
}

fn der_sequence(items: &[Vec<u8>]) -> Vec<u8> {
    let total: usize = items.iter().map(Vec::len).sum();
    let mut body = Vec::with_capacity(total);
    for item in items {
        body.extend_from_slice(item);
    }
    der_tlv(0x30, &body)
}

fn der_set(items: &[Vec<u8>]) -> Vec<u8> {
    let total: usize = items.iter().map(Vec::len).sum();
    let mut body = Vec::with_capacity(total);
    for item in items {
        body.extend_from_slice(item);
    }
    der_tlv(0x31, &body)
}

fn der_integer_u64(value: u64) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let first = bytes
        .iter()
        .position(|&b| b != 0)
        .unwrap_or(bytes.len() - 1);
    let mut body = Vec::new();
    if bytes[first] & 0x80 != 0 {
        body.push(0x00);
    }
    body.extend_from_slice(&bytes[first..]);
    der_tlv(0x02, &body)
}

fn der_bit_string(unused_bits: u8, bytes: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(1 + bytes.len());
    body.push(unused_bits);
    body.extend_from_slice(bytes);
    der_tlv(0x03, &body)
}

fn der_octet_string(bytes: &[u8]) -> Vec<u8> {
    der_tlv(0x04, bytes)
}

fn der_boolean(value: bool) -> Vec<u8> {
    der_tlv(0x01, &[if value { 0xff } else { 0x00 }])
}

fn der_oid(arcs: &[u32]) -> Vec<u8> {
    assert!(arcs.len() >= 2);
    let mut body = vec![(arcs[0] * 40 + arcs[1]) as u8];
    for &arc in &arcs[2..] {
        let mut chunks = Vec::new();
        let mut n = arc;
        chunks.push((n & 0x7f) as u8);
        n >>= 7;
        while n > 0 {
            chunks.push(((n & 0x7f) as u8) | 0x80);
            n >>= 7;
        }
        chunks.reverse();
        body.extend_from_slice(&chunks);
    }
    der_tlv(0x06, &body)
}

fn der_explicit(tag_num: u8, inner: &[u8]) -> Vec<u8> {
    der_tlv(0xa0 | tag_num, inner)
}

fn der_name_cn(cn: &str) -> Vec<u8> {
    // RDN: SET { SEQUENCE { OID(2.5.4.3), UTF8String(cn) } }
    let atv = der_sequence(&[der_oid(&[2, 5, 4, 3]), der_tlv(0x0c, cn.as_bytes())]);
    der_sequence(&[der_set(&[atv])])
}

fn der_ecdsa_sha256_alg() -> Vec<u8> {
    // ecdsa-with-SHA256: 1.2.840.10045.4.3.2 (parameters omitted per RFC 5758)
    der_sequence(&[der_oid(&[1, 2, 840, 10045, 4, 3, 2])])
}

fn der_p256_spki(public_key: &[u8]) -> Vec<u8> {
    // id-ecPublicKey (1.2.840.10045.2.1) + prime256v1 (1.2.840.10045.3.1.7)
    let alg = der_sequence(&[
        der_oid(&[1, 2, 840, 10045, 2, 1]),
        der_oid(&[1, 2, 840, 10045, 3, 1, 7]),
    ]);
    der_sequence(&[alg, der_bit_string(0, public_key)])
}

fn format_utc_time(unix_secs: u64) -> Vec<u8> {
    // Howard Hinnant civil-from-days algorithm in UTC.
    let days = (unix_secs / 86_400) as i64;
    let secs_of_day = unix_secs % 86_400;
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);

    assert!(
        (2000..=2049).contains(&year),
        "test UTCTime year {year} out of 2000..=2049 range"
    );
    let formatted = format!(
        "{:02}{:02}{:02}{:02}{:02}{:02}Z",
        year % 100,
        month,
        day,
        hour,
        minute,
        second
    );
    der_tlv(0x17, formatted.as_bytes())
}

fn der_extension(oid: &[u32], critical: bool, value: &[u8]) -> Vec<u8> {
    let mut fields = vec![der_oid(oid)];
    if critical {
        fields.push(der_boolean(true));
    }
    fields.push(der_octet_string(value));
    der_sequence(&fields)
}

fn sign_certificate(
    serial: u64,
    issuer_cn: &str,
    subject_cn: &str,
    subject_pub: &[u8],
    extensions: Vec<Vec<u8>>,
    signer: &EcdsaKeyPair,
    rng: &SystemRandom,
) -> Vec<u8> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // 1 day back to avoid clock-skew rejections; 30 days forward (well within Apple's 397-day cap).
    let not_before = format_utc_time(now.saturating_sub(86_400));
    let not_after = format_utc_time(now.saturating_add(30 * 86_400));

    let tbs = der_sequence(&[
        der_explicit(0, &der_integer_u64(2)), // v3
        der_integer_u64(serial),
        der_ecdsa_sha256_alg(),
        der_name_cn(issuer_cn),
        der_sequence(&[not_before, not_after]),
        der_name_cn(subject_cn),
        der_p256_spki(subject_pub),
        der_explicit(3, &der_sequence(&extensions)),
    ]);
    let sig = signer.sign(rng, &tbs).unwrap();
    der_sequence(&[tbs, der_ecdsa_sha256_alg(), der_bit_string(0, sig.as_ref())])
}

fn pem_encode_cert(der: &[u8]) -> String {
    let b64 = base64::engine::general_purpose::STANDARD.encode(der);
    let mut out = String::from("-----BEGIN CERTIFICATE-----\n");
    for chunk in b64.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).unwrap());
        out.push('\n');
    }
    out.push_str("-----END CERTIFICATE-----\n");
    out
}

struct GeneratedPki {
    ca_pem: String,
    server_cert_der: Vec<u8>,
    server_key_pkcs8: Vec<u8>,
}

fn generate_test_pki(ca_cn: &str, serial_base: u64) -> GeneratedPki {
    let rng = SystemRandom::new();
    let ca_pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng).unwrap();
    let ca_key =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, ca_pkcs8.as_ref()).unwrap();
    let ca_ski: [u8; 20] = Sha256::digest(ca_key.public_key().as_ref())[..20]
        .try_into()
        .unwrap();

    // CA extensions: basicConstraints(CA:TRUE), keyUsage(keyCertSign|cRLSign), SKI
    let ca_bc = der_sequence(&[der_boolean(true)]);
    // bit 5 (keyCertSign) = 0x04, bit 6 (cRLSign) = 0x02, unused_bits = 1
    let ca_ku = der_bit_string(1, &[0x06]);
    let ca_ski_ext = der_octet_string(&ca_ski);
    let ca_der = sign_certificate(
        serial_base,
        ca_cn,
        ca_cn,
        ca_key.public_key().as_ref(),
        vec![
            der_extension(&[2, 5, 29, 19], true, &ca_bc),
            der_extension(&[2, 5, 29, 15], true, &ca_ku),
            der_extension(&[2, 5, 29, 14], false, &ca_ski_ext),
        ],
        &ca_key,
        &rng,
    );

    let leaf_pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng).unwrap();
    let leaf_key =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, leaf_pkcs8.as_ref()).unwrap();

    // Leaf extensions: basicConstraints(CA:FALSE), keyUsage(digitalSignature),
    // extendedKeyUsage(serverAuth), SAN(DNS:localhost, IP:127.0.0.1), AKI
    let leaf_bc = der_sequence(&[]);
    let leaf_ku = der_bit_string(7, &[0x80]);
    let leaf_eku = der_sequence(&[der_oid(&[1, 3, 6, 1, 5, 5, 7, 3, 1])]);
    let leaf_san = der_sequence(&[der_tlv(0x82, b"localhost"), der_tlv(0x87, &[127, 0, 0, 1])]);
    let leaf_aki = der_sequence(&[der_tlv(0x80, &ca_ski)]);
    let leaf_der = sign_certificate(
        serial_base + 1,
        ca_cn,
        "localhost",
        leaf_key.public_key().as_ref(),
        vec![
            der_extension(&[2, 5, 29, 19], true, &leaf_bc),
            der_extension(&[2, 5, 29, 15], true, &leaf_ku),
            der_extension(&[2, 5, 29, 37], false, &leaf_eku),
            der_extension(&[2, 5, 29, 17], false, &leaf_san),
            der_extension(&[2, 5, 29, 35], false, &leaf_aki),
        ],
        &ca_key,
        &rng,
    );

    GeneratedPki {
        ca_pem: pem_encode_cert(&ca_der),
        server_cert_der: leaf_der,
        server_key_pkcs8: leaf_pkcs8.as_ref().to_vec(),
    }
}

// ---------------------------------------------------------------------------
// Local ephemeral HTTPS fixture serving Iceberg REST + S3 + Overlay Parquet
// ---------------------------------------------------------------------------

struct MockServerState {
    objects: RwLock<BTreeMap<String, Vec<u8>>>,
    overlay_parquet: Vec<u8>,
}

fn etag_for(bytes: &[u8]) -> String {
    format!("\"{:x}\"", md5::Md5::digest(bytes))
}

async fn handle_rest_config() -> impl IntoResponse {
    Json(json!({ "defaults": {}, "overrides": {} }))
}

async fn handle_rest_namespaces() -> impl IntoResponse {
    Json(json!({ "namespaces": [["tls_verified"]] }))
}

async fn handle_s3_put(
    State(state): State<Arc<MockServerState>>,
    AxumPath(key): AxumPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut store = state.objects.write().unwrap();
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        == Some("*")
        && store.contains_key(&key)
    {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    let etag = etag_for(&body);
    store.insert(key, body.to_vec());
    let mut res_headers = HeaderMap::new();
    res_headers.insert(header::ETAG, etag.parse().unwrap());
    (StatusCode::OK, res_headers).into_response()
}

async fn handle_s3_head(
    State(state): State<Arc<MockServerState>>,
    AxumPath(key): AxumPath<String>,
) -> Response {
    let store = state.objects.read().unwrap();
    let Some(bytes) = store.get(&key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut res_headers = HeaderMap::new();
    res_headers.insert(header::ETAG, etag_for(bytes).parse().unwrap());
    res_headers.insert(
        header::CONTENT_LENGTH,
        bytes.len().to_string().parse().unwrap(),
    );
    res_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
    (StatusCode::OK, res_headers).into_response()
}

fn serve_bytes_with_range(bytes: &[u8], headers: &HeaderMap) -> Response {
    let mut res_headers = HeaderMap::new();
    res_headers.insert(header::ETAG, etag_for(bytes).parse().unwrap());
    res_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());

    if let Some(range_str) = headers.get(header::RANGE).and_then(|v| v.to_str().ok())
        && let Some(spec) = range_str.strip_prefix("bytes=")
        && let Some((start_s, end_s)) = spec.split_once('-')
    {
        let start: usize = start_s.parse().unwrap_or(0);
        let end: usize = if end_s.is_empty() {
            bytes.len().saturating_sub(1)
        } else {
            end_s.parse().unwrap_or(bytes.len().saturating_sub(1))
        };
        let end = end.min(bytes.len().saturating_sub(1));
        if start <= end && start < bytes.len() {
            let slice = &bytes[start..=end];
            res_headers.insert(
                header::CONTENT_RANGE,
                format!("bytes {start}-{end}/{}", bytes.len())
                    .parse()
                    .unwrap(),
            );
            res_headers.insert(
                header::CONTENT_LENGTH,
                slice.len().to_string().parse().unwrap(),
            );
            return (StatusCode::PARTIAL_CONTENT, res_headers, slice.to_vec()).into_response();
        }
    }

    res_headers.insert(
        header::CONTENT_LENGTH,
        bytes.len().to_string().parse().unwrap(),
    );
    (StatusCode::OK, res_headers, bytes.to_vec()).into_response()
}

async fn handle_s3_get(
    State(state): State<Arc<MockServerState>>,
    AxumPath(key): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let store = state.objects.read().unwrap();
    let Some(bytes) = store.get(&key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    serve_bytes_with_range(bytes, &headers)
}

async fn handle_overlay_head(State(state): State<Arc<MockServerState>>) -> Response {
    let bytes = &state.overlay_parquet;
    let mut res_headers = HeaderMap::new();
    res_headers.insert(header::ETAG, etag_for(bytes).parse().unwrap());
    res_headers.insert(
        header::CONTENT_LENGTH,
        bytes.len().to_string().parse().unwrap(),
    );
    res_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
    (StatusCode::OK, res_headers).into_response()
}

async fn handle_overlay_get(
    State(state): State<Arc<MockServerState>>,
    headers: HeaderMap,
) -> Response {
    serve_bytes_with_range(&state.overlay_parquet, &headers)
}

fn sample_parquet_bytes() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("agency_code", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["doc-1", "doc-2"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["EPA", "EPA"])) as ArrayRef,
        ],
    )
    .unwrap();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    buf
}

fn sample_table_metadata_json(location: &str) -> (Vec<u8>, String) {
    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    let metadata = TableMetadataBuilder::new(
        schema,
        iceberg::spec::UnboundPartitionSpec::builder().build(),
        iceberg::spec::SortOrder::unsorted_order(),
        location.to_owned(),
        iceberg::spec::FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let table_uuid = metadata.uuid().to_string();
    (serde_json::to_vec(&metadata).unwrap(), table_uuid)
}

struct RunningHttpsServer {
    addr: SocketAddr,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for RunningHttpsServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn start_https_server(
    pki: &GeneratedPki,
    seed_objects: BTreeMap<String, Vec<u8>>,
    overlay_parquet: Vec<u8>,
) -> RunningHttpsServer {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server_config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(pki.server_cert_der.clone())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pki.server_key_pkcs8.clone())),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server_config));

    let state = Arc::new(MockServerState {
        objects: RwLock::new(seed_objects),
        overlay_parquet,
    });
    let app = Router::new()
        .route("/v1/config", get(handle_rest_config))
        .route("/v1/namespaces", get(handle_rest_namespaces))
        .route(
            "/overlay/sample.parquet",
            get(handle_overlay_get).head(handle_overlay_head),
        )
        .route(
            "/bucket/{*key}",
            get(handle_s3_get).head(handle_s3_head).put(handle_s3_put),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let acceptor = acceptor.clone();
            let app = app.clone();
            tokio::spawn(async move {
                let Ok(tls_stream) = acceptor.accept(stream).await else {
                    return;
                };
                let service = TowerToHyperService::new(app);
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(tls_stream), service)
                    .await;
            });
        }
    });

    RunningHttpsServer { addr, handle }
}

// ---------------------------------------------------------------------------
// Child-process runner helpers (no unsafe env mutation)
// ---------------------------------------------------------------------------

const ENV_MODE: &str = "DOCSPEC_TLS_TEST_MODE";
const ENV_TRUSTED_ADDR: &str = "DOCSPEC_TLS_TEST_TRUSTED_ADDR";
const ENV_UNTRUSTED_ADDR: &str = "DOCSPEC_TLS_TEST_UNTRUSTED_ADDR";
const ENV_PIN_DIGEST: &str = "DOCSPEC_TLS_TEST_PIN_DIGEST";
const ENV_PIN_SHA256: &str = "DOCSPEC_TLS_TEST_PIN_SHA256";
const ENV_PIN_UUID: &str = "DOCSPEC_TLS_TEST_PIN_UUID";
const ENV_PIN_BYTES: &str = "DOCSPEC_TLS_TEST_PIN_BYTES";
const ENV_PARQUET_BYTES: &str = "DOCSPEC_TLS_TEST_PARQUET_BYTES";

struct ChildTarget {
    trusted_addr: SocketAddr,
    untrusted_addr: SocketAddr,
    pin_digest: String,
    pin_sha256: String,
    pin_uuid: String,
    pin_bytes: usize,
    parquet_bytes: usize,
}

enum SslCertEnv<'a> {
    Unset,
    Empty,
    File(&'a Path),
}

async fn run_child(mode: &str, target: &ChildTarget, ssl_cert_file: SslCertEnv<'_>) {
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.args(["--exact", "tls_probe_child", "--nocapture"])
        .env(ENV_MODE, mode)
        .env(ENV_TRUSTED_ADDR, target.trusted_addr.to_string())
        .env(ENV_UNTRUSTED_ADDR, target.untrusted_addr.to_string())
        .env(ENV_PIN_DIGEST, &target.pin_digest)
        .env(ENV_PIN_SHA256, &target.pin_sha256)
        .env(ENV_PIN_UUID, &target.pin_uuid)
        .env(ENV_PIN_BYTES, target.pin_bytes.to_string())
        .env(ENV_PARQUET_BYTES, target.parquet_bytes.to_string())
        .env("DOCSPEC_TLS_TEST_ACCESS", "test-access")
        .env("DOCSPEC_TLS_TEST_SECRET", "test-secret")
        // Ensure loopback connections never traverse an ambient sandbox proxy.
        .env_remove("HTTP_PROXY")
        .env_remove("HTTPS_PROXY")
        .env_remove("http_proxy")
        .env_remove("https_proxy")
        .env_remove("ALL_PROXY")
        .env_remove("all_proxy")
        .env("NO_PROXY", "127.0.0.1,localhost,::1")
        .env("no_proxy", "127.0.0.1,localhost,::1")
        .env_remove("SSL_CERT_DIR");

    match ssl_cert_file {
        SslCertEnv::Unset => {
            cmd.env_remove("SSL_CERT_FILE");
        }
        SslCertEnv::Empty => {
            cmd.env("SSL_CERT_FILE", "");
        }
        SslCertEnv::File(path) => {
            cmd.env("SSL_CERT_FILE", path);
        }
    }

    let output = tokio::task::spawn_blocking(move || cmd.output().unwrap())
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "child mode '{mode}' failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn catalog_props(endpoint: &str) -> HashMap<String, String> {
    HashMap::from([
        ("uri".to_owned(), endpoint.to_owned()),
        ("warehouse".to_owned(), "tls-test".to_owned()),
        ("s3.endpoint".to_owned(), endpoint.to_owned()),
        ("s3.region".to_owned(), "auto".to_owned()),
        ("s3.access-key-id".to_owned(), "test-access".to_owned()),
        ("s3.secret-access-key".to_owned(), "test-secret".to_owned()),
        ("s3.path-style-access".to_owned(), "true".to_owned()),
    ])
}

fn s3_props(endpoint: &str) -> HashMap<String, String> {
    HashMap::from([
        ("s3.endpoint".to_owned(), endpoint.to_owned()),
        ("s3.region".to_owned(), "auto".to_owned()),
        ("s3.access-key-id".to_owned(), "test-access".to_owned()),
        ("s3.secret-access-key".to_owned(), "test-secret".to_owned()),
        ("s3.path-style-access".to_owned(), "true".to_owned()),
        // Avoid multi-second exponential backoff retries on intentional TLS rejections.
        ("opendal.retry.num-retries".to_owned(), "0".to_owned()),
    ])
}

fn direct_operator(endpoint: &str) -> docspec::Result<Operator> {
    let op = Operator::new(
        S3::default()
            .bucket("bucket")
            .endpoint(endpoint)
            .region("auto")
            .access_key_id("test-access")
            .secret_access_key("test-secret")
            .disable_ec2_metadata()
            .disable_config_load(),
    )
    .unwrap();
    with_tls_transport(op)
}

struct ProbeContext {
    table_uuid: String,
    metadata_sha256: String,
    metadata_size: u64,
    parquet_bytes: usize,
    limits: Limits,
    budget: Budget,
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn write_json_artifact(path: std::path::PathBuf, value: &serde_json::Value) -> JobArtifact {
    let bytes = serde_json::to_vec(value).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    JobArtifact {
        path,
        sha256: sha256_hex(&bytes),
    }
}

fn encoded_counter_schema_b64() -> String {
    let schema = Schema::new(vec![Field::new("invalid_rows", DataType::Int64, false)]);
    let mut bytes = Vec::new();
    let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut bytes, &schema).unwrap();
    writer.finish().unwrap();
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

async fn probe_snapshot_source_https(
    endpoint: &str,
    prefix: &str,
    metadata_uri: &str,
    ctx: &ProbeContext,
) -> docspec::Result<()> {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("host");
    let engine = Engine::open_with_snapshot_source(
        &workspace,
        SnapshotSourceConfig {
            prefix: prefix.to_owned(),
            endpoint: endpoint.to_owned(),
            region: "auto".to_owned(),
            path_style: true,
            secret_env: HashMap::from([
                (
                    "s3.access-key-id".to_owned(),
                    "DOCSPEC_TLS_TEST_ACCESS".to_owned(),
                ),
                (
                    "s3.secret-access-key".to_owned(),
                    "DOCSPEC_TLS_TEST_SECRET".to_owned(),
                ),
            ]),
        },
        ctx.limits.clone(),
    )
    .await?;

    let report_sql = "SELECT COUNT(*) AS invalid_rows FROM raw";
    let job = write_json_artifact(
        root.path().join("job.json"),
        &json!({
            "scratch": root.path().join("scratch"),
            "inputs": [{
                "kind": "native_table",
                "name": "raw",
                "metadata_location": metadata_uri,
                "table_uuid": ctx.table_uuid,
                "snapshot": null,
                "schema_id": 0
            }],
            "steps": [],
            "outputs": [],
            "queries": [
                {"name": "invariants", "sql": report_sql}
            ]
        }),
    );
    let policy = write_json_artifact(
        root.path().join("policy.json"),
        &json!({
            "id": "tls-policy",
            "profile": "urn:docspec:quality:native-sql-zero-counters:1",
            "evaluator": {"id": "urn:docspec:evaluator:native-job-reports", "version": "1"},
            "semantics": {"id": "urn:docspec:semantics:complete-integer-zero-row", "revision": "1"},
            "job_sha256": job.sha256,
            "view_names": {"inputs": ["raw"], "steps": [], "outputs": [], "reports": ["invariants"]},
            "required_reports": [{
                "name": "invariants",
                "sql_sha256": sha256_hex(report_sql.as_bytes()),
                "schema_ipc_base64": encoded_counter_schema_b64()
            }]
        }),
    );

    let request = ManagedJobPrepare {
        dataset: Id::new("tls-snapshot").unwrap(),
        operation: Id::new("probe").unwrap(),
        definition: "tls-snapshot-probe".to_owned(),
        job,
        file_inputs: Vec::new(),
        snapshot_inputs: vec![JobSnapshotInput {
            name: "raw".to_owned(),
            metadata_sha256: ctx.metadata_sha256.clone(),
            metadata_size: ctx.metadata_size,
            reuse_from: None,
        }],
        policy_id: Id::new("tls-policy").unwrap(),
        policy,
        expected_epoch: 0,
        expected_selection: None,
        producer_adoption: None,
        producer_records: Vec::new(),
        prerequisites: Vec::new(),
    };
    engine
        .managed_job(ManagedJobCommand::Prepare(request))
        .await
        .map(|_| ())
}

async fn assert_all_clients_reject(
    endpoint: &str,
    prefix: &str,
    pin: &TablePin,
    ctx: &ProbeContext,
) {
    let budget = &ctx.budget;
    // 1. reqwest + iceberg-catalog-rest
    let catalog = remote_catalog(catalog_props(endpoint), HashMap::new())
        .await
        .expect("lazy catalog initialization should succeed");
    assert!(
        catalog.list_namespaces(None).await.is_err(),
        "remote_catalog must reject untrusted custom CA at {endpoint}"
    );

    // 2. RemoteObjects: OpenDAL single_put, OpenDAL operator, FixedPartS3 FileIO, object_store
    let objects = remote_objects(prefix, s3_props(endpoint), HashMap::new())
        .expect("remote_objects creation should succeed");

    let payload = b"rejected-over-untrusted-tls".to_vec();
    let put_ref = ObjectRef {
        owner: Id::new("tls-test").unwrap(),
        path: format!("{prefix}put-denied.bin"),
        digest: blake3::hash(&payload).to_hex().to_string(),
        bytes: payload.len() as u64,
    };
    assert!(
        objects
            .create_bytes(&put_ref, payload, budget)
            .await
            .is_err(),
        "OpenDAL single_put must reject untrusted custom CA"
    );
    assert!(
        objects
            .head_etag(&format!("{prefix}seed.txt"), budget)
            .await
            .is_err(),
        "OpenDAL operator must reject untrusted custom CA"
    );
    assert!(
        objects
            .file_io()
            .new_input(format!("{prefix}seed.txt"))
            .unwrap()
            .read()
            .await
            .is_err(),
        "FixedPartS3 Iceberg FileIO must reject untrusted custom CA"
    );
    assert!(
        open_pin(pin, budget).await.is_err(),
        "object_store AmazonS3 query_store must reject untrusted custom CA"
    );

    // 3. Direct OpenDAL helper (used by probes)
    let op = direct_operator(endpoint).unwrap();
    assert!(
        op.read("owned/seed.txt").await.is_err(),
        "with_tls_transport OpenDAL operator must reject untrusted custom CA"
    );

    // 4. External overlay HTTP clients
    let overlay_url = format!("{endpoint}/overlay/sample.parquet");
    assert!(
        inspect_external(&overlay_url, None, &[]).await.is_err(),
        "external_overlay inspect_external must reject untrusted custom CA"
    );
    assert!(
        fetch_remote_parquet_bytes(&overlay_url, None)
            .await
            .is_err(),
        "external_overlay fetch_remote_parquet_bytes must reject untrusted custom CA"
    );

    // 5. SnapshotSource (SnapshotHttp) via Engine::open_with_snapshot_source
    assert!(
        probe_snapshot_source_https(endpoint, prefix, &pin.metadata.path, ctx)
            .await
            .is_err(),
        "SnapshotSource SnapshotHttp must reject untrusted custom CA"
    );
}

async fn assert_all_clients_succeed(
    endpoint: &str,
    prefix: &str,
    pin: &TablePin,
    tag: &str,
    ctx: &ProbeContext,
) {
    let budget = &ctx.budget;
    let expected_parquet_bytes = ctx.parquet_bytes;
    // 1. reqwest + iceberg-catalog-rest
    let catalog = remote_catalog(catalog_props(endpoint), HashMap::new())
        .await
        .expect("remote_catalog initialization must succeed with SSL_CERT_FILE");
    let namespaces = catalog
        .list_namespaces(None)
        .await
        .expect("remote_catalog list_namespaces must succeed over custom-CA TLS");
    assert_eq!(namespaces, vec![NamespaceIdent::new("tls_verified".into())]);

    // 2. RemoteObjects: OpenDAL single_put, OpenDAL operator, FixedPartS3 FileIO, object_store
    let objects = remote_objects(prefix, s3_props(endpoint), HashMap::new())
        .expect("remote_objects creation must succeed with SSL_CERT_FILE");

    let payload = format!("verified-over-custom-ca-{tag}").into_bytes();
    let put_ref = ObjectRef {
        owner: Id::new("tls-test").unwrap(),
        path: format!("{prefix}put-{tag}.bin"),
        digest: blake3::hash(&payload).to_hex().to_string(),
        bytes: payload.len() as u64,
    };
    let created = objects
        .create_bytes(&put_ref, payload, budget)
        .await
        .expect("OpenDAL single_put must succeed over custom-CA TLS");
    assert_eq!(created, put_ref);

    let verified = objects
        .verify(&put_ref, budget)
        .await
        .expect("OpenDAL operator verify must succeed over custom-CA TLS");
    assert_eq!(verified, put_ref);

    // FixedPartS3 FileIO round-trip (write + read over TLS)
    let fio_path = format!("{prefix}fileio-{tag}.bin");
    let fio_payload = Bytes::from(format!("iceberg-fileio-{tag}"));
    objects
        .file_io()
        .new_output(&fio_path)
        .unwrap()
        .write(fio_payload.clone())
        .await
        .expect("FixedPartS3 FileIO write must succeed over custom-CA TLS");
    let fio_read = objects
        .file_io()
        .new_input(&fio_path)
        .unwrap()
        .read()
        .await
        .expect("FixedPartS3 FileIO read must succeed over custom-CA TLS");
    assert_eq!(fio_read, fio_payload);

    // object_store AmazonS3 query_store via open_pin
    let table = open_pin(pin, budget)
        .await
        .expect("object_store query_store via open_pin must succeed over custom-CA TLS");
    assert_eq!(table.metadata().location(), "s3://bucket/owned/table");

    // 3. Direct OpenDAL helper
    let op = direct_operator(endpoint).unwrap();
    let seed = op
        .read("owned/seed.txt")
        .await
        .expect("with_tls_transport OpenDAL operator must succeed over custom-CA TLS");
    assert_eq!(seed.to_bytes().as_ref(), b"seeded-over-https");

    // 4. External overlay HTTP clients
    let overlay_url = format!("{endpoint}/overlay/sample.parquet");
    let inspected = inspect_external(&overlay_url, None, &[])
        .await
        .expect("external_overlay inspect_external must succeed over custom-CA TLS");
    assert_eq!(inspected.row_count, 2);
    assert_eq!(inspected.byte_size as usize, expected_parquet_bytes);

    let fetched = fetch_remote_parquet_bytes(&overlay_url, None)
        .await
        .expect("external_overlay fetch_remote_parquet_bytes must succeed over custom-CA TLS");
    assert_eq!(fetched.len(), expected_parquet_bytes);

    // 5. SnapshotSource (SnapshotHttp) via Engine::open_with_snapshot_source
    probe_snapshot_source_https(endpoint, prefix, &pin.metadata.path, ctx)
        .await
        .expect("SnapshotSource SnapshotHttp must succeed over custom-CA TLS");
}

#[tokio::test]
async fn tls_probe_child() {
    let Ok(mode) = std::env::var(ENV_MODE) else {
        // Only runs when explicitly spawned by the parent integration test.
        return;
    };
    let trusted_addr = std::env::var(ENV_TRUSTED_ADDR).unwrap();
    let untrusted_addr = std::env::var(ENV_UNTRUSTED_ADDR).unwrap();
    let pin_digest = std::env::var(ENV_PIN_DIGEST).unwrap();
    let pin_sha256 = std::env::var(ENV_PIN_SHA256).unwrap();
    let pin_uuid = std::env::var(ENV_PIN_UUID).unwrap();
    let pin_bytes: u64 = std::env::var(ENV_PIN_BYTES).unwrap().parse().unwrap();
    let parquet_bytes: usize = std::env::var(ENV_PARQUET_BYTES).unwrap().parse().unwrap();

    let trusted_endpoint = format!("https://{trusted_addr}");
    let untrusted_endpoint = format!("https://{untrusted_addr}");
    let trusted_prefix = "s3://bucket/owned/";
    let untrusted_prefix = "s3://bucket/untrusted/";
    let limits = Limits {
        scratch_bytes: 64 << 20,
        ..Limits::default()
    };
    let budget = Budget::new(limits.clone()).unwrap();
    let ctx = ProbeContext {
        table_uuid: pin_uuid,
        metadata_sha256: pin_sha256,
        metadata_size: pin_bytes,
        parquet_bytes,
        limits: limits.clone(),
        budget,
    };

    let trusted_pin = TablePin {
        table: "tls_pin".to_owned(),
        snapshot: None,
        metadata: ObjectRef {
            owner: Id::new("tls-test").unwrap(),
            path: format!("{trusted_prefix}table/metadata/v1.metadata.json"),
            digest: pin_digest.clone(),
            bytes: pin_bytes,
        },
        schema_id: 0,
        objects: Vec::new(),
        rows: 0,
        logical_metadata: None,
    };
    let untrusted_pin = TablePin {
        table: "tls_pin".to_owned(),
        snapshot: None,
        metadata: ObjectRef {
            owner: Id::new("tls-test").unwrap(),
            path: format!("{untrusted_prefix}table/metadata/v1.metadata.json"),
            digest: pin_digest,
            bytes: pin_bytes,
        },
        schema_id: 0,
        objects: Vec::new(),
        rows: 0,
        logical_metadata: None,
    };

    match mode.as_str() {
        "without_ssl_cert_file" | "empty_ssl_cert_file" => {
            assert_all_clients_reject(&trusted_endpoint, trusted_prefix, &trusted_pin, &ctx).await;
        }
        "with_single_ca" => {
            assert_all_clients_succeed(
                &trusted_endpoint,
                trusted_prefix,
                &trusted_pin,
                "single",
                &ctx,
            )
            .await;
            // Strict verification check: a second server signed by a different CA
            // must STILL be rejected even when SSL_CERT_FILE is active.
            assert_all_clients_reject(&untrusted_endpoint, untrusted_prefix, &untrusted_pin, &ctx)
                .await;
        }
        "with_bundle_ca" => {
            assert_all_clients_succeed(
                &trusted_endpoint,
                trusted_prefix,
                &trusted_pin,
                "bundle",
                &ctx,
            )
            .await;
        }
        "invalid_ssl_cert_file" => {
            let cat_err = remote_catalog(catalog_props(&trusted_endpoint), HashMap::new())
                .await
                .unwrap_err();
            assert_eq!(cat_err.code(), "remote_config");
            assert!(
                cat_err.to_string().contains("SSL_CERT_FILE"),
                "expected actionable SSL_CERT_FILE error, got: {cat_err}"
            );

            let obj_err =
                remote_objects(trusted_prefix, s3_props(&trusted_endpoint), HashMap::new())
                    .unwrap_err();
            assert_eq!(obj_err.code(), "remote_config");
            assert!(
                obj_err.to_string().contains("SSL_CERT_FILE"),
                "expected actionable SSL_CERT_FILE error, got: {obj_err}"
            );

            let op_err = direct_operator(&trusted_endpoint).unwrap_err();
            assert_eq!(op_err.code(), "remote_config");
            assert!(
                op_err.to_string().contains("SSL_CERT_FILE"),
                "expected actionable SSL_CERT_FILE error, got: {op_err}"
            );

            let snap_dir = tempfile::tempdir().unwrap();
            let snap_err = Engine::open_with_snapshot_source(
                snap_dir.path().join("host"),
                SnapshotSourceConfig {
                    prefix: trusted_prefix.to_owned(),
                    endpoint: trusted_endpoint.clone(),
                    region: "auto".to_owned(),
                    path_style: true,
                    secret_env: HashMap::from([
                        (
                            "s3.access-key-id".to_owned(),
                            "DOCSPEC_TLS_TEST_ACCESS".to_owned(),
                        ),
                        (
                            "s3.secret-access-key".to_owned(),
                            "DOCSPEC_TLS_TEST_SECRET".to_owned(),
                        ),
                    ]),
                },
                limits.clone(),
            )
            .await
            .unwrap_err();
            assert_eq!(snap_err.code(), "remote_config");
            assert!(
                snap_err.to_string().contains("SSL_CERT_FILE"),
                "expected actionable SSL_CERT_FILE error, got: {snap_err}"
            );

            let overlay_url = format!("{trusted_endpoint}/overlay/sample.parquet");
            let inspect_err = inspect_external(&overlay_url, None, &[]).await.unwrap_err();
            assert_eq!(inspect_err.code(), "http_client");
            assert!(
                inspect_err.to_string().contains("SSL_CERT_FILE"),
                "expected actionable SSL_CERT_FILE error, got: {inspect_err}"
            );

            let fetch_err = fetch_remote_parquet_bytes(&overlay_url, None)
                .await
                .unwrap_err();
            assert_eq!(fetch_err.code(), "http_client");
            assert!(
                fetch_err.to_string().contains("SSL_CERT_FILE"),
                "expected actionable SSL_CERT_FILE error, got: {fetch_err}"
            );
        }
        other => panic!("unknown test mode: {other}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn custom_ca_https_honors_ssl_cert_file_and_fails_closed_without_it() {
    let trusted_pki = generate_test_pki("DocSpec Test Root CA A", 100);
    let untrusted_pki = generate_test_pki("DocSpec Test Root CA B", 200);
    let decoy_pki = generate_test_pki("DocSpec Test Decoy Root CA C", 300);

    let parquet_bytes = sample_parquet_bytes();
    let (metadata_bytes, pin_uuid) = sample_table_metadata_json("s3://bucket/owned/table");
    let pin_digest = blake3::hash(&metadata_bytes).to_hex().to_string();
    let pin_sha256 = sha256_hex(&metadata_bytes);
    let pin_bytes = metadata_bytes.len();

    let mut trusted_seed = BTreeMap::new();
    trusted_seed.insert("owned/seed.txt".to_owned(), b"seeded-over-https".to_vec());
    trusted_seed.insert(
        "owned/table/metadata/v1.metadata.json".to_owned(),
        metadata_bytes.clone(),
    );

    let mut untrusted_seed = BTreeMap::new();
    untrusted_seed.insert(
        "untrusted/seed.txt".to_owned(),
        b"seeded-over-https".to_vec(),
    );
    untrusted_seed.insert(
        "untrusted/table/metadata/v1.metadata.json".to_owned(),
        metadata_bytes,
    );

    let trusted_server =
        start_https_server(&trusted_pki, trusted_seed, parquet_bytes.clone()).await;
    let untrusted_server =
        start_https_server(&untrusted_pki, untrusted_seed, parquet_bytes.clone()).await;

    // Brief yield so accept loops are scheduled before spawning child processes.
    tokio::time::sleep(Duration::from_millis(20)).await;

    let tmp = tempfile::tempdir().unwrap();
    let ca_a_path = tmp.path().join("ca_a.pem");
    std::fs::write(&ca_a_path, &trusted_pki.ca_pem).unwrap();

    let bundle_path = tmp.path().join("ca_bundle.pem");
    let bundle_pem = format!(
        "# Decoy root followed by trusted test root\n{}\n# Trusted root\n{}",
        decoy_pki.ca_pem, trusted_pki.ca_pem
    );
    std::fs::write(&bundle_path, bundle_pem).unwrap();

    let empty_path = tmp.path().join("empty.pem");
    std::fs::write(&empty_path, b"").unwrap();

    let corrupt_pem_path = tmp.path().join("corrupt.pem");
    std::fs::write(
        &corrupt_pem_path,
        b"-----BEGIN CERTIFICATE-----\n!!!not-valid-base64!!!\n-----END CERTIFICATE-----\n",
    )
    .unwrap();

    let corrupt_der_path = tmp.path().join("corrupt_der.pem");
    std::fs::write(
        &corrupt_der_path,
        b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
    )
    .unwrap();

    let missing_path = tmp.path().join("does_not_exist.pem");
    let target = ChildTarget {
        trusted_addr: trusted_server.addr,
        untrusted_addr: untrusted_server.addr,
        pin_digest,
        pin_sha256,
        pin_uuid,
        pin_bytes,
        parquet_bytes: parquet_bytes.len(),
    };

    // 1. Without SSL_CERT_FILE, every client rejects the custom-CA HTTPS server.
    run_child("without_ssl_cert_file", &target, SslCertEnv::Unset).await;

    // 2. With empty SSL_CERT_FILE="", treated as unset -> rejects custom-CA server.
    run_child("empty_ssl_cert_file", &target, SslCertEnv::Empty).await;

    // 3. With SSL_CERT_FILE pointing to CA A, every client succeeds against server A
    //    AND still rejects server B signed by a different CA.
    run_child("with_single_ca", &target, SslCertEnv::File(&ca_a_path)).await;

    // 4. With SSL_CERT_FILE pointing to a multi-cert PEM bundle, every client succeeds.
    run_child("with_bundle_ca", &target, SslCertEnv::File(&bundle_path)).await;

    // 5. Missing, empty, corrupt PEM, and corrupt DER SSL_CERT_FILE paths fail closed.
    for invalid_path in [
        &missing_path,
        &empty_path,
        &corrupt_pem_path,
        &corrupt_der_path,
    ] {
        run_child(
            "invalid_ssl_cert_file",
            &target,
            SslCertEnv::File(invalid_path),
        )
        .await;
    }
}
