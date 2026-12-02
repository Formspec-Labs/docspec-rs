//! Actual native S3 writes against a bounded localhost failure boundary.

use super::*;
use iceberg::{Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent, table::Table};
use std::{
    collections::BTreeMap,
    net::{SocketAddr, TcpStream},
    sync::mpsc,
};

const DEADLINE: Duration = Duration::from_secs(15);
const UPLOAD_ID: &str = "owned-upload";

#[tokio::test]
async fn bad_digest_after_part_upload_aborts_only_its_unpublished_upload() {
    // Upload more parts than the bounded parallel concurrency window so at least
    // one part PUT must complete before EOF triggers the BLAKE3 check and abort.
    let bytes = vec![17; (DEFAULT_UPLOAD_CONCURRENCY + 2) * CHUNK + 31];
    let mut expected = object(&bytes);
    expected.digest = blake3::hash(b"wrong retained digest").to_hex().to_string();
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), bytes).unwrap();
    let fixture = WriteFixture::new(Behavior::AbortMultipart);
    let budget = Budget::new(Limits::default()).unwrap();
    let error = tokio::time::timeout(
        DEADLINE,
        fixture
            .objects()
            .upload_file(&expected, source.path().to_owned(), &budget),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code(), "object_changed");
    let report = fixture.finish();
    assert_eq!(report.methods("POST"), 1, "no multipart completion request");
    assert!(report.methods("PUT") >= 1, "multipart uploaded real bytes");
    assert_eq!(report.methods("DELETE"), 1, "aborted its own upload");
    assert!(report.published.is_none());
    assert!(report.parts.is_empty());
}

#[tokio::test]
async fn accepted_put_with_lost_response_reconciles_without_another_write() {
    let bytes = b"retained metadata bytes".to_vec();
    let expected = object(&bytes);
    let fixture = WriteFixture::new(Behavior::LosePutResponse);
    let objects = fixture.objects();
    let budget = Budget::new(Limits::default()).unwrap();
    let error = tokio::time::timeout(
        DEADLINE,
        objects.create_bytes(&expected, bytes.clone(), &budget),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code(), "remote_unconfirmed");
    assert_eq!(
        tokio::time::timeout(DEADLINE, objects.verify(&expected, &budget))
            .await
            .unwrap()
            .unwrap(),
        expected
    );
    let report = fixture.finish();
    assert_eq!(
        report.requests,
        vec![
            ("PUT".into(), None),
            ("HEAD".into(), None),
            (
                "GET".into(),
                Some(format!("bytes=0-{}", expected.bytes - 1))
            ),
            ("HEAD".into(), None),
        ]
    );
    assert_eq!(report.published.as_deref(), Some(bytes.as_slice()));
}

#[tokio::test]
async fn accepted_complete_with_lost_response_reconciles_without_reupload() {
    let bytes = vec![29; 2 * CHUNK + 31];
    let expected = object(&bytes);
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), &bytes).unwrap();
    let fixture = WriteFixture::new(Behavior::LoseCompleteResponse);
    let objects = fixture.objects();
    let budget = Budget::new(Limits::default()).unwrap();
    let error = tokio::time::timeout(
        DEADLINE,
        objects.upload_file(&expected, source.path().to_owned(), &budget),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code(), "remote_unconfirmed");
    assert_eq!(
        tokio::time::timeout(DEADLINE, objects.verify(&expected, &budget))
            .await
            .unwrap()
            .unwrap(),
        expected
    );
    let report = fixture.finish();
    assert_eq!(
        report.methods("POST"),
        2,
        "one initiation and one completion"
    );
    assert_eq!(report.methods("PUT"), 3, "each original part sent once");
    assert_eq!(report.methods("DELETE"), 0, "unknown close did not abort");
    assert_eq!(report.methods("GET"), 1);
    assert_eq!(report.methods("HEAD"), 2);
    assert_eq!(report.published.as_deref(), Some(bytes.as_slice()));
    assert!(report.parts.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn canceled_http_caller_keeps_owned_capacity_until_worker_finishes() {
    let bytes = vec![17; 512];
    let expected = object(&bytes);
    let mut fixture = WriteFixture::new(Behavior::HoldPutResponse);
    let objects = fixture.objects();
    // The vector and payload allowance occupy the whole 1,024-byte pool.
    let budget = Budget::new(Limits {
        compute_threads: 1,
        memory_bytes: 2048,
        ..Limits::default()
    })
    .unwrap();
    let worker_budget = budget.clone();
    let worker_expected = expected.clone();
    let worker_bytes = bytes.clone();
    let caller = tokio::spawn(async move {
        objects
            .create_bytes(&worker_expected, worker_bytes, &worker_budget)
            .await
    });
    // The fixture signals only after receiving the actual complete PUT body.
    tokio::time::timeout(DEADLINE, fixture.started.take().unwrap())
        .await
        .unwrap()
        .unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert_eq!(budget.reserve(1).unwrap_err().code(), "capacity");
    fixture.release.take().unwrap().send(()).unwrap();
    // The detached worker has no caller JoinHandle. Bounded admission acquisition
    // observes its completion while yield points keep this runtime driving HTTP.
    let reclaimed = tokio::time::timeout(DEADLINE, async {
        loop {
            if let Ok(permit) = budget.reserve(1024) {
                break permit;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(reclaimed);
    let report = fixture.finish();
    assert_eq!(report.requests, vec![("PUT".into(), None)]);
    assert_eq!(report.published.as_deref(), Some(bytes.as_slice()));
}

#[tokio::test]
async fn source_admission_transfers_once_and_qualifies_exact_remote_bytes() {
    let bytes = b"retained admitted source bytes".to_vec();
    let expected = object(&bytes);
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), &bytes).unwrap();
    let mut fixture = WriteFixture::new(Behavior::HoldPutResponse);
    // Permit the fixture acknowledgment immediately; retain its ordinary narrow
    // native write/read boundary instead of adding another service harness.
    fixture.release.take().unwrap().send(()).unwrap();
    let objects = crate::storage::Objects::Remote(fixture.objects());
    let budget = Budget::new(Limits::default()).unwrap();
    let admitted = tokio::time::timeout(
        DEADLINE,
        objects.admit_source(&expected, source.path().to_owned(), &budget, false),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(admitted, expected);
    let report = fixture.finish();
    assert_eq!(report.methods("PUT"), 1);
    assert_eq!(
        report.methods("GET"),
        1,
        "new transferred bytes are qualified once"
    );
    assert_eq!(report.methods("HEAD"), 2);
    assert_eq!(report.methods("POST"), 0);
    assert_eq!(report.methods("DELETE"), 0);
    assert_eq!(report.published.as_deref(), Some(bytes.as_slice()));
}

#[tokio::test]
async fn file_io_multipart_writes_use_equal_non_trailing_parts() {
    // Iceberg data and manifest writers flush uneven buffers (row groups,
    // footers); R2 refuses a multipart upload whose leading parts differ.
    let path = "/bucket/owned/data/part-0.parquet";
    let fixture = WriteFixture::for_path(Behavior::R2Multipart, path.into());
    let mut writer = fixture
        .objects()
        .file_io()
        .new_output(format!("s3:/{path}"))
        .unwrap()
        .writer()
        .await
        .unwrap();
    let mut expected = Vec::new();
    for (fill, length) in [
        (1u8, 3 << 20),
        (2, CHUNK + 5),
        (3, 7 << 20),
        (4, 1 << 20),
        (5, 6 << 20),
    ] {
        let bytes = vec![fill; length];
        expected.extend_from_slice(&bytes);
        let written = tokio::time::timeout(DEADLINE, writer.write(bytes.into())).await;
        written.unwrap().unwrap();
    }
    let closed = tokio::time::timeout(DEADLINE, writer.close())
        .await
        .unwrap();
    let report = fixture.finish();
    assert!(
        report.rejected_parts.is_empty(),
        "rejected part lengths: {:?}",
        report.rejected_parts
    );
    closed.unwrap();
    assert_eq!(report.published.as_deref(), Some(expected.as_slice()));
}

#[tokio::test]
async fn upload_file_multipart_meets_the_equal_part_rule() {
    let bytes = vec![23; 2 * CHUNK + 31];
    let expected = object(&bytes);
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), &bytes).unwrap();
    let fixture = WriteFixture::new(Behavior::R2Multipart);
    let budget = Budget::new(Limits::default()).unwrap();
    let uploaded = tokio::time::timeout(
        DEADLINE,
        fixture
            .objects()
            .upload_file(&expected, source.path().to_owned(), &budget),
    )
    .await
    .unwrap();
    let report = fixture.finish();
    assert!(
        report.rejected_parts.is_empty(),
        "{:?}",
        report.rejected_parts
    );
    uploaded.unwrap();
    assert_eq!(report.published.as_deref(), Some(bytes.as_slice()));
}

#[derive(Clone, Copy)]
pub(crate) enum Behavior {
    AcceptPut,
    AbortMultipart,
    LosePutResponse,
    LoseCompleteResponse,
    HoldPutResponse,
    HoldPutThenDelete,
    RejectPut,
    ConflictPut,
    NotModifiedPut,
    HeadDenied,
    /// Cloudflare R2's multipart rule: non-trailing parts share one length.
    R2Multipart,
}

#[derive(Default)]
pub(crate) struct WriteReport {
    // Retain only method/range from requests, never signing or other headers.
    pub(crate) requests: Vec<(String, Option<String>)>,
    pub(crate) paths: Vec<String>,
    pub(crate) published: Option<Vec<u8>>,
    content_md5: Vec<Option<String>>,
    parts: BTreeMap<u64, Vec<u8>>,
    rejected_parts: Vec<Vec<usize>>,
}

impl WriteReport {
    pub(crate) fn methods(&self, method: &str) -> usize {
        self.requests
            .iter()
            .filter(|(observed, _)| observed == method)
            .count()
    }
}

// This fixture implements only the native writer's S3 interactions under test.
// Blocking accept wakes through a loopback connection on finish; signal waits and
// socket I/O have deadlines, and Drop releases a held response on test failure.
type PutCheck = Arc<dyn Fn(&str) + Send + Sync>;

pub(crate) struct WriteFixture {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    server: Option<thread::JoinHandle<WriteReport>>,
    pub(crate) started: Option<tokio::sync::oneshot::Receiver<()>>,
    pub(crate) release: Option<mpsc::Sender<()>>,
    put_check: Arc<std::sync::Mutex<Option<PutCheck>>>,
}

impl WriteFixture {
    fn new(behavior: Behavior) -> Self {
        Self::for_path(behavior, "/bucket/owned/file.bin".into())
    }

    pub(crate) fn for_path(behavior: Behavior, expected_path: String) -> Self {
        Self::for_path_with_limit(behavior, expected_path, 3 * CHUNK)
    }

    fn for_path_with_limit(behavior: Behavior, expected_path: String, max_body: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let server_stop = stop.clone();
        let (started, observed) = tokio::sync::oneshot::channel();
        let (release, wait_release) = mpsc::channel();
        let put_check = Arc::new(std::sync::Mutex::new(None::<PutCheck>));
        let server_check = put_check.clone();
        let server = thread::spawn(move || {
            let mut report = WriteReport::default();
            let mut started = Some(started);
            let mut multipart_aborted = false;
            loop {
                let (mut socket, _) = listener.accept().unwrap();
                if server_stop.load(Ordering::Acquire) {
                    break;
                }
                socket.set_nonblocking(false).unwrap();
                socket.set_read_timeout(Some(DEADLINE)).unwrap();
                socket.set_write_timeout(Some(DEADLINE)).unwrap();
                let Some(request) = Request::read(&mut socket, max_body) else {
                    continue;
                };
                report
                    .requests
                    .push((request.method.clone(), request.range.clone()));
                report.content_md5.push(request.content_md5.clone());
                let (path, query) = request
                    .target
                    .split_once('?')
                    .unwrap_or((&request.target, ""));
                report.paths.push(path.to_owned());
                if expected_path.ends_with('/') {
                    assert!(path.starts_with(&expected_path));
                } else {
                    assert_eq!(path, expected_path);
                }
                let upload = query_value(query, "uploadId");
                match request.method.as_str() {
                    "POST"
                        if query
                            .split('&')
                            .any(|item| item == "uploads" || item == "uploads=") =>
                    {
                        assert!(matches!(
                            behavior,
                            Behavior::AbortMultipart
                                | Behavior::LoseCompleteResponse
                                | Behavior::R2Multipart
                        ));
                        let xml = format!(
                            "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>owned/file.bin</Key><UploadId>{UPLOAD_ID}</UploadId></InitiateMultipartUploadResult>"
                        );
                        respond(&mut socket, "200 OK", "", xml.as_bytes());
                    }
                    "PUT" if upload.is_some() => {
                        assert_eq!(upload, Some(UPLOAD_ID));
                        if multipart_aborted {
                            respond(
                                &mut socket,
                                "404 Not Found",
                                "",
                                b"<Error><Code>NoSuchUpload</Code></Error>",
                            );
                            continue;
                        }
                        let number = query_value(query, "partNumber")
                            .unwrap()
                            .parse::<u64>()
                            .unwrap();
                        assert!(
                            report.parts.insert(number, request.body).is_none(),
                            "no duplicate part upload"
                        );
                        respond(&mut socket, "200 OK", "ETag: \"fixture-part\"\r\n", b"");
                    }
                    "DELETE" if matches!(behavior, Behavior::HoldPutThenDelete) => {
                        assert!(
                            upload.is_none(),
                            "only the exact published object is deleted"
                        );
                        assert!(report.published.take().is_some(), "one observed deletion");
                        respond(&mut socket, "204 No Content", "", b"");
                    }
                    "DELETE" => {
                        assert!(matches!(behavior, Behavior::AbortMultipart));
                        assert_eq!(
                            upload,
                            Some(UPLOAD_ID),
                            "only this unfinished upload can abort"
                        );
                        multipart_aborted = true;
                        report.parts.clear();
                        respond(&mut socket, "204 No Content", "", b"");
                    }
                    "POST" if matches!(behavior, Behavior::R2Multipart) => {
                        assert_eq!(upload, Some(UPLOAD_ID));
                        let parts = std::mem::take(&mut report.parts);
                        let lengths = parts.values().map(Vec::len).collect::<Vec<_>>();
                        let leading = &lengths[..lengths.len().saturating_sub(1)];
                        if leading
                            .iter()
                            .any(|length| *length != leading[0] || *length < 5 << 20)
                        {
                            report.rejected_parts.push(lengths);
                            respond(
                                &mut socket,
                                "400 Bad Request",
                                "",
                                b"<Error><Code>InvalidPart</Code><Message>All non-trailing parts must have the same length.</Message></Error>",
                            );
                            continue;
                        }
                        report.published = Some(parts.into_values().flatten().collect());
                        respond(
                            &mut socket,
                            "200 OK",
                            "",
                            b"<CompleteMultipartUploadResult><ETag>\"fixture-object\"</ETag></CompleteMultipartUploadResult>",
                        );
                    }
                    "POST" => {
                        assert!(matches!(behavior, Behavior::LoseCompleteResponse));
                        assert_eq!(upload, Some(UPLOAD_ID));
                        assert!(request.create_only, "multipart completion is conditional");
                        assert!(report.published.is_none(), "no second completion");
                        report.published = Some(
                            std::mem::take(&mut report.parts)
                                .into_values()
                                .flatten()
                                .collect(),
                        );
                        // Commit in the fixture, then close without any HTTP response.
                    }
                    "PUT" => {
                        if let Some(check) = server_check.lock().unwrap().clone() {
                            check(path);
                        }
                        assert!(matches!(
                            behavior,
                            Behavior::AcceptPut
                                | Behavior::LosePutResponse
                                | Behavior::HoldPutResponse
                                | Behavior::HoldPutThenDelete
                                | Behavior::RejectPut
                                | Behavior::ConflictPut
                                | Behavior::NotModifiedPut
                        ));
                        assert!(request.create_only, "single PUT is conditional");
                        if matches!(behavior, Behavior::RejectPut) {
                            respond(
                                &mut socket,
                                "412 Precondition Failed",
                                "",
                                b"<Error><Code>PreconditionFailed</Code></Error>",
                            );
                            continue;
                        }
                        if matches!(behavior, Behavior::ConflictPut) {
                            respond(
                                &mut socket,
                                "409 Conflict",
                                "",
                                b"<Error><Code>ConditionalRequestConflict</Code></Error>",
                            );
                            continue;
                        }
                        if matches!(behavior, Behavior::NotModifiedPut) {
                            respond(&mut socket, "304 Not Modified", "", b"");
                            continue;
                        }
                        assert!(report.published.is_none(), "no automatic retransmission");
                        report.published = Some(request.body);
                        if matches!(
                            behavior,
                            Behavior::AcceptPut
                                | Behavior::HoldPutResponse
                                | Behavior::HoldPutThenDelete
                        ) {
                            if !matches!(behavior, Behavior::AcceptPut) {
                                let _ = started.take().unwrap().send(());
                                wait_release.recv_timeout(DEADLINE).unwrap();
                            }
                            respond(&mut socket, "200 OK", "ETag: \"fixture-object\"\r\n", b"");
                        }
                        // LosePutResponse closes after storing bytes without a response.
                    }
                    "HEAD" => {
                        if matches!(behavior, Behavior::HeadDenied) {
                            respond(
                                &mut socket,
                                "403 Forbidden",
                                "",
                                b"<Error><Code>AccessDenied</Code></Error>",
                            );
                            continue;
                        }
                        if report.published.is_none() {
                            respond(
                                &mut socket,
                                "404 Not Found",
                                "",
                                b"<Error><Code>NoSuchKey</Code></Error>",
                            );
                            continue;
                        }
                        let size = report.published.as_ref().unwrap().len();
                        write!(
                            socket,
                            "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n"
                        )
                        .unwrap();
                    }
                    "GET" => {
                        if matches!(behavior, Behavior::HeadDenied) {
                            respond(
                                &mut socket,
                                "403 Forbidden",
                                "",
                                b"<Error><Code>AccessDenied</Code></Error>",
                            );
                            continue;
                        }
                        if report.published.is_none() {
                            respond(
                                &mut socket,
                                "404 Not Found",
                                "",
                                b"<Error><Code>NoSuchKey</Code></Error>",
                            );
                            continue;
                        }
                        let bytes = report.published.as_ref().unwrap();
                        let headers = format!(
                            "Content-Range: bytes 0-{}/{}\r\n",
                            bytes.len() - 1,
                            bytes.len()
                        );
                        respond(&mut socket, "206 Partial Content", &headers, bytes);
                    }
                    _ => panic!("unexpected fixture method"),
                }
            }
            report
        });
        Self {
            address,
            stop,
            server: Some(server),
            started: Some(observed),
            release: Some(release),
            put_check,
        }
    }

    pub(crate) fn check_put(&self, check: PutCheck) {
        *self.put_check.lock().unwrap() = Some(check);
    }

    pub(crate) fn objects(&self) -> RemoteObjects {
        let mut config = properties();
        config.insert("s3.endpoint".into(), format!("http://{}", self.address));
        RemoteObjects::from_resolved(&config, "s3://bucket/owned/").unwrap()
    }

    fn shutdown(&mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.address, DEADLINE);
    }

    pub(crate) fn finish(mut self) -> WriteReport {
        self.shutdown();
        self.server.take().unwrap().join().unwrap()
    }
}

impl Drop for WriteFixture {
    fn drop(&mut self) {
        self.shutdown();
        if let Some(server) = self.server.take() {
            let _ = server.join();
        }
    }
}

// Request parsing is bounded and transient. Signed headers are discarded; only
// create-only, range and nonsecret Content-MD5 survive header parsing.
struct Request {
    method: String,
    target: String,
    range: Option<String>,
    create_only: bool,
    content_md5: Option<String>,
    body: Vec<u8>,
}

impl Request {
    fn read(socket: &mut TcpStream, max_body: usize) -> Option<Self> {
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            match socket.read(&mut byte) {
                Ok(0) => return None,
                Ok(1) => {
                    header.push(byte[0]);
                    assert!(header.len() < 16 << 10);
                }
                Ok(_) => unreachable!(),
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::BrokenPipe
                            | std::io::ErrorKind::UnexpectedEof
                    ) =>
                {
                    return None;
                }
                Err(error) => panic!("fixture header read failed: {error}"),
            }
        }
        let header = String::from_utf8(header).unwrap();
        let mut line = header.lines().next().unwrap().split_whitespace();
        let method = line.next().unwrap().to_owned();
        let target = line.next().unwrap().to_owned();
        let value = |name: &str| {
            header.lines().find_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case(name).then(|| value.trim())
            })
        };
        let range = value("range").map(str::to_owned);
        let create_only = value("if-none-match") == Some("*");
        let content_md5 = value("content-md5").map(str::to_owned);
        let length = value("content-length")
            .map(|value| value.parse::<usize>().unwrap())
            .unwrap_or(0);
        assert!(length <= max_body);
        let mut body = vec![0; length];
        if let Err(error) = socket.read_exact(&mut body) {
            if matches!(
                error.kind(),
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
            ) {
                return None;
            }
            panic!("fixture body read failed: {error}");
        }
        Some(Self {
            method,
            target,
            range,
            create_only,
            content_md5,
            body,
        })
    }
}

fn query_value<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').find_map(|item| {
        let (name, value) = item.split_once('=')?;
        (name == key).then_some(value)
    })
}

fn respond(socket: &mut TcpStream, status: &str, headers: &str, body: &[u8]) {
    if write!(
        socket,
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{headers}Connection: close\r\n\r\n",
        body.len()
    )
    .is_ok()
    {
        let _ = socket.write_all(body);
    }
}

// Rust guideline compliant 2026-02-21

#[tokio::test]
async fn remote_candidate_creation_sends_one_conditional_put_before_registration() {
    for behavior in [
        Behavior::HoldPutResponse,
        Behavior::LosePutResponse,
        Behavior::RejectPut,
    ] {
        let root = tempfile::tempdir().unwrap();
        let inner = crate::storage::local_catalog(root.path()).await.unwrap();
        let metadata = crate::storage::fresh_metadata(
            iceberg::spec::Schema::builder()
                .with_fields([
                    Arc::new(iceberg::spec::NestedField::optional(
                        7,
                        "text",
                        iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::String),
                    )),
                    Arc::new(iceberg::spec::NestedField::required(
                        42,
                        "counter",
                        iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Long),
                    )),
                ])
                .build()
                .unwrap(),
            std::path::Path::new("s3://bucket/owned/candidate"),
        )
        .unwrap();
        let expected = serde_json::to_vec(&metadata).unwrap();
        let location = iceberg::MetadataLocation::try_new_with_metadata(&metadata).unwrap();
        let path = location.to_string();
        let mut fixture = WriteFixture::for_path(behavior, path.replacen("s3://", "/", 1));
        // A successful fixture response requires no timing coordination here.
        if matches!(behavior, Behavior::HoldPutResponse) {
            fixture.release.take().unwrap().send(()).unwrap();
        }
        let catalog = Arc::new(CandidateCatalog {
            inner,
            metadata: metadata.clone(),
            registrations: std::sync::Mutex::new(Vec::new()),
            fail_registration: false,
        });
        let storage = crate::storage::remote::RemoteStorage {
            maintenance_generation: None,
            catalog: catalog.clone(),
            objects: fixture.objects(),
        };
        let budget = Budget::new(Limits {
            compute_threads: 1,
            ..Limits::default()
        })
        .unwrap();
        let ident = iceberg::TableIdent::new(
            iceberg::NamespaceIdent::new("candidate".into()),
            "result".into(),
        );
        let result = tokio::time::timeout(
            DEADLINE,
            storage.register_candidate(&ident, location, metadata.clone(), &budget),
        )
        .await
        .unwrap();
        let registrations = catalog.registrations.lock().unwrap().clone();
        if !matches!(behavior, Behavior::HoldPutResponse) {
            let expected_code = if matches!(behavior, Behavior::RejectPut) {
                "remote_conflict"
            } else {
                "remote_unconfirmed"
            };
            assert_eq!(result.unwrap_err().code(), expected_code);
            assert!(
                registrations.is_empty(),
                "unknown creation must not register"
            );
        } else {
            assert_eq!(result.unwrap().metadata(), &metadata);
            assert_eq!(registrations, vec![(ident, path)]);
        }
        let report = fixture.finish();
        assert_eq!(
            report.requests,
            vec![("PUT".into(), None)],
            "no GET, stat or retry"
        );
        if matches!(behavior, Behavior::RejectPut) {
            assert!(report.published.is_none());
        } else {
            assert_eq!(report.published.as_deref(), Some(expected.as_slice()));
        }
    }
}

#[tokio::test]
async fn remote_candidate_keeps_created_metadata_when_catalog_registration_fails() {
    let root = tempfile::tempdir().unwrap();
    let metadata = crate::storage::fresh_metadata(
        iceberg::spec::Schema::builder()
            .with_fields([Arc::new(iceberg::spec::NestedField::optional(
                7,
                "id",
                iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Long),
            ))])
            .build()
            .unwrap(),
        std::path::Path::new("s3://bucket/owned/candidate"),
    )
    .unwrap();
    let expected = serde_json::to_vec(&metadata).unwrap();
    let location = iceberg::MetadataLocation::try_new_with_metadata(&metadata).unwrap();
    let path = location.to_string();
    let mut fixture =
        WriteFixture::for_path(Behavior::HoldPutResponse, path.replacen("s3://", "/", 1));
    fixture.release.take().unwrap().send(()).unwrap();
    let catalog = Arc::new(CandidateCatalog {
        inner: crate::storage::local_catalog(root.path()).await.unwrap(),
        metadata: metadata.clone(),
        registrations: std::sync::Mutex::new(Vec::new()),
        fail_registration: true,
    });
    let storage = crate::storage::remote::RemoteStorage {
        maintenance_generation: None,
        catalog: catalog.clone(),
        objects: fixture.objects(),
    };
    let budget = Budget::new(Limits {
        compute_threads: 1,
        ..Limits::default()
    })
    .unwrap();
    let ident = TableIdent::new(
        NamespaceIdent::new("registration_failure".into()),
        "candidate".into(),
    );
    let error = tokio::time::timeout(
        DEADLINE,
        storage.register_candidate(&ident, location, metadata, &budget),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code(), "iceberg");
    assert_eq!(
        *catalog.registrations.lock().unwrap(),
        vec![(ident, path)],
        "exact retained metadata URI was registered once after successful creation"
    );
    let report = fixture.finish();
    assert_eq!(
        report.requests,
        vec![("PUT".into(), None)],
        "catalog failure must not retry, read or delete the created object"
    );
    assert_eq!(
        report.published.as_deref(),
        Some(expected.as_slice()),
        "original immutable bytes remain available for reconciliation"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn canceled_remote_candidate_keeps_original_admission_until_put_finishes() {
    let root = tempfile::tempdir().unwrap();
    let metadata = crate::storage::fresh_metadata(
        iceberg::spec::Schema::builder()
            .with_fields([Arc::new(iceberg::spec::NestedField::optional(
                7,
                "id",
                iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Long),
            ))])
            .build()
            .unwrap(),
        std::path::Path::new("s3://bucket/owned/candidate"),
    )
    .unwrap();
    let expected = serde_json::to_vec(&metadata).unwrap();
    let location = iceberg::MetadataLocation::try_new_with_metadata(&metadata).unwrap();
    let path = location.to_string();
    let mut fixture =
        WriteFixture::for_path(Behavior::HoldPutResponse, path.replacen("s3://", "/", 1));
    let catalog = Arc::new(CandidateCatalog {
        inner: crate::storage::local_catalog(root.path()).await.unwrap(),
        metadata: metadata.clone(),
        registrations: std::sync::Mutex::new(Vec::new()),
        fail_registration: false,
    });
    let storage = crate::storage::remote::RemoteStorage {
        maintenance_generation: None,
        catalog: catalog.clone(),
        objects: fixture.objects(),
    };
    let budget = Budget::new(Limits {
        max_metadata_bytes: 4096,
        memory_bytes: 2 * (8192 + (1 << 20)),
        compute_threads: 1,
        ..Limits::default()
    })
    .unwrap();
    let ident = iceberg::TableIdent::new(
        iceberg::NamespaceIdent::new("cancel".into()),
        "candidate".into(),
    );
    let worker_budget = budget.clone();
    let caller = tokio::spawn(async move {
        storage
            .register_candidate(&ident, location, metadata, &worker_budget)
            .await
    });
    tokio::time::timeout(DEADLINE, fixture.started.take().unwrap())
        .await
        .unwrap()
        .unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert_eq!(budget.reserve(1).unwrap_err().code(), "capacity");
    fixture.release.take().unwrap().send(()).unwrap();
    let all = tokio::time::timeout(DEADLINE, async {
        loop {
            if let Ok(permit) = budget.reserve(budget.limits.memory_bytes / 2) {
                break permit;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(all);
    assert!(
        catalog.registrations.lock().unwrap().is_empty(),
        "canceled caller cannot register after creation"
    );
    let report = fixture.finish();
    assert_eq!(report.requests, vec![("PUT".into(), None)]);
    assert_eq!(report.published.as_deref(), Some(expected.as_slice()));
}

#[tokio::test]
async fn remote_candidate_refuses_mismatched_location_and_compression_without_effects() {
    let root = tempfile::tempdir().unwrap();
    let metadata = crate::storage::fresh_metadata(
        iceberg::spec::Schema::builder()
            .with_fields([Arc::new(iceberg::spec::NestedField::optional(
                7,
                "id",
                iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Long),
            ))])
            .build()
            .unwrap(),
        std::path::Path::new("s3://bucket/owned/candidate"),
    )
    .unwrap();
    let compressed = metadata
        .clone()
        .into_builder(None)
        .set_properties(std::collections::HashMap::from([(
            "write.metadata.compression-codec".into(),
            "gzip".into(),
        )]))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let outside = metadata
        .clone()
        .into_builder(None)
        .set_location("s3://bucket/unowned/candidate".into())
        .build()
        .unwrap()
        .metadata;
    let cases = [
        (
            metadata.clone(),
            location_at("s3://bucket/owned/different", &metadata),
            "metadata_location",
        ),
        (
            compressed.clone(),
            location_at(compressed.location(), &compressed),
            "metadata_compression",
        ),
        (
            metadata.clone(),
            location_at(metadata.location(), &compressed),
            "metadata_location",
        ),
        (
            outside.clone(),
            location_at(outside.location(), &outside),
            "remote_scope",
        ),
    ];
    let fixture = WriteFixture::new(Behavior::HoldPutResponse);
    let catalog = Arc::new(CandidateCatalog {
        inner: crate::storage::local_catalog(root.path()).await.unwrap(),
        metadata: metadata.clone(),
        registrations: std::sync::Mutex::new(Vec::new()),
        fail_registration: false,
    });
    let storage = crate::storage::remote::RemoteStorage {
        maintenance_generation: None,
        catalog: catalog.clone(),
        objects: fixture.objects(),
    };
    let budget = Budget::new(Limits {
        compute_threads: 1,
        ..Limits::default()
    })
    .unwrap();
    let ident = iceberg::TableIdent::new(
        iceberg::NamespaceIdent::new("refuse".into()),
        "candidate".into(),
    );
    for (metadata, location, code) in cases {
        assert_eq!(
            storage
                .register_candidate(&ident, location, metadata, &budget)
                .await
                .unwrap_err()
                .code(),
            code
        );
    }
    assert!(catalog.registrations.lock().unwrap().is_empty());
    let report = fixture.finish();
    assert!(
        report.requests.is_empty(),
        "refused destinations and compression perform no I/O"
    );
    assert!(report.published.is_none());
}

#[derive(Debug)]
struct CandidateCatalog {
    inner: Arc<dyn iceberg::Catalog>,
    metadata: iceberg::spec::TableMetadata,
    registrations: std::sync::Mutex<Vec<(iceberg::TableIdent, String)>>,
    fail_registration: bool,
}

#[async_trait::async_trait]
impl iceberg::Catalog for CandidateCatalog {
    async fn list_namespaces(
        &self,
        p: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(p).await
    }
    async fn create_namespace(
        &self,
        n: &NamespaceIdent,
        p: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(n, p).await
    }
    async fn get_namespace(&self, n: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(n).await
    }
    async fn namespace_exists(&self, n: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(n).await
    }
    async fn update_namespace(
        &self,
        n: &NamespaceIdent,
        p: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(n, p).await
    }
    async fn drop_namespace(&self, n: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(n).await
    }
    async fn list_tables(&self, n: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(n).await
    }
    async fn create_table(&self, n: &NamespaceIdent, c: TableCreation) -> iceberg::Result<Table> {
        self.inner.create_table(n, c).await
    }
    async fn load_table(&self, t: &TableIdent) -> iceberg::Result<Table> {
        self.inner.load_table(t).await
    }
    async fn drop_table(&self, t: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(t).await
    }
    async fn purge_table(&self, t: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(t).await
    }
    async fn table_exists(&self, t: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(t).await
    }
    async fn rename_table(&self, s: &TableIdent, d: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(s, d).await
    }
    async fn register_table(&self, t: &TableIdent, m: String) -> iceberg::Result<Table> {
        self.registrations
            .lock()
            .unwrap()
            .push((t.clone(), m.clone()));
        if self.fail_registration {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "fixture catalog registration failed",
            ));
        }
        // Only registration is mocked: the real conditional S3 writer produced
        // the bytes above. The catalog fixture deliberately issues no object GET.
        Table::builder()
            .metadata(self.metadata.clone())
            .metadata_location(m)
            .identifier(t.clone())
            .file_io(iceberg::io::FileIO::new_with_fs())
            .runtime(iceberg::Runtime::try_current()?)
            .readonly(true)
            .build()
    }
    async fn update_table(&self, c: TableCommit) -> iceberg::Result<Table> {
        self.inner.update_table(c).await
    }
}

fn upload_spec(path: &std::path::Path, bytes: &[u8]) -> super::super::FileUpload {
    use sha2::Digest;
    super::super::FileUpload {
        source: path.to_owned(),
        destination: object(bytes).path,
        sha256: format!("{:x}", sha2::Sha256::digest(bytes)),
        md5: format!("{:x}", md5::Md5::digest(bytes)),
        size: bytes.len() as u64,
        content_type: "application/octet-stream".into(),
        cache_control: "public,max-age=31536000,immutable".into(),
    }
}
#[tokio::test]
async fn known_release_file_uses_one_conditional_md5_put_without_readback() {
    use base64::Engine as _;
    use sha2::Digest;
    for (size, memory_bytes) in [(CHUNK + 17, 128 << 20), (6 * CHUNK + 17, 256 << 20)] {
        let bytes = vec![37; size];
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), &bytes).unwrap();
        let spec = upload_spec(source.path(), &bytes);
        let fixture = WriteFixture::for_path_with_limit(
            Behavior::AcceptPut,
            "/bucket/owned/file.bin".into(),
            size,
        );
        let budget = Budget::new(Limits {
            memory_bytes,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            fixture.objects().create_file(&spec, &budget).await.unwrap(),
            super::super::CreateFileResult::Created
        );
        let report = fixture.finish();
        assert_eq!(report.requests, vec![("PUT".into(), None)]);
        assert_eq!(
            report.content_md5,
            vec![Some(
                base64::engine::general_purpose::STANDARD.encode(md5::Md5::digest(&bytes))
            )]
        );
        assert_eq!(report.published.as_deref(), Some(bytes.as_slice()));
        assert!(report.parts.is_empty());
    }
}
#[tokio::test]
async fn existing_release_file_is_not_read_back_and_changed_source_never_writes() {
    let bytes = b"release fixture";
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), bytes).unwrap();
    let spec = upload_spec(source.path(), bytes);
    let fixture = WriteFixture::new(Behavior::RejectPut);
    let budget = Budget::new(Limits::default()).unwrap();
    assert_eq!(
        fixture.objects().create_file(&spec, &budget).await.unwrap(),
        super::super::CreateFileResult::AlreadyExists
    );
    assert_eq!(fixture.finish().requests, vec![("PUT".into(), None)]);
    let fixture = WriteFixture::new(Behavior::ConflictPut);
    assert!(fixture.objects().create_file(&spec, &budget).await.is_err());
    assert_eq!(fixture.finish().requests, vec![("PUT".into(), None)]);
    let fixture = WriteFixture::new(Behavior::NotModifiedPut);
    assert!(fixture.objects().create_file(&spec, &budget).await.is_err());
    assert_eq!(fixture.finish().requests, vec![("PUT".into(), None)]);
    let fixture = WriteFixture::new(Behavior::AcceptPut);
    std::fs::write(source.path(), b"release fixturE").unwrap();
    assert_eq!(
        fixture
            .objects()
            .create_file(&spec, &budget)
            .await
            .unwrap_err()
            .code(),
        "object_changed"
    );
    assert!(fixture.finish().requests.is_empty());
    let mut huge = spec;
    huge.source = source.path().with_extension("missing");
    huge.size = 1 << 30;
    assert_eq!(
        RemoteObjects::from_resolved(&properties(), "s3://bucket/owned/")
            .unwrap()
            .create_file(
                &huge,
                &Budget::new(Limits {
                    memory_bytes: 1 << 20,
                    ..Default::default()
                })
                .unwrap()
            )
            .await
            .unwrap_err()
            .code(),
        "capacity"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn canceled_single_file_put_keeps_admission_until_transport_finishes() {
    let bytes = vec![19; 512];
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), &bytes).unwrap();
    let spec = upload_spec(source.path(), &bytes);
    let mut fixture = WriteFixture::new(Behavior::HoldPutResponse);
    let objects = fixture.objects();
    let allowance = 2 * bytes.len() + 8192;
    let budget = Budget::new(Limits {
        compute_threads: 1,
        // Budget assigns half of the configured bytes to transfer admission.
        memory_bytes: 2 * allowance,
        ..Default::default()
    })
    .unwrap();
    let worker_budget = budget.clone();
    let caller = tokio::spawn(async move { objects.create_file(&spec, &worker_budget).await });
    tokio::time::timeout(DEADLINE, fixture.started.take().unwrap())
        .await
        .unwrap()
        .unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert_eq!(budget.reserve(1).unwrap_err().code(), "capacity");
    fixture.release.take().unwrap().send(()).unwrap();
    let reclaimed = tokio::time::timeout(DEADLINE, async {
        loop {
            if let Ok(permit) = budget.reserve(allowance) {
                break permit;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(reclaimed);
    let report = fixture.finish();
    assert_eq!(report.requests, vec![("PUT".into(), None)]);
    assert_eq!(report.published.as_deref(), Some(bytes.as_slice()));
}

/// A metadata location under `location`, using `metadata`'s compression.
/// Iceberg derives the directory from the metadata, so set its location first.
fn location_at(
    location: &str,
    metadata: &iceberg::spec::TableMetadata,
) -> iceberg::MetadataLocation {
    let metadata = metadata
        .clone()
        .into_builder(None)
        .set_location(location.into())
        .build()
        .unwrap()
        .metadata;
    iceberg::MetadataLocation::try_new_with_metadata(&metadata).unwrap()
}

#[derive(Default)]
struct ConcurrentS3State {
    objects: BTreeMap<String, (Vec<u8>, String)>,
    parts: BTreeMap<u64, Vec<u8>>,
    part_lengths: Vec<usize>,
    requests: Vec<(String, String)>,
    content_md5s: Vec<Option<String>>,
    override_complete_etag: Option<String>,
    in_flight_parts: usize,
    peak_in_flight_parts: usize,
    hold_first_part: bool,
}

struct ConcurrentS3Server {
    endpoint: String,
    state: Arc<std::sync::Mutex<ConcurrentS3State>>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for ConcurrentS3Server {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

impl ConcurrentS3Server {
    async fn start(hold_first_part: bool) -> Self {
        use axum::{
            Router,
            body::{Body, to_bytes},
            extract::State,
            http::{HeaderMap, Method, StatusCode, Uri},
            response::Response,
        };
        use md5::Digest as _;

        let state = Arc::new(std::sync::Mutex::new(ConcurrentS3State {
            hold_first_part,
            ..ConcurrentS3State::default()
        }));
        let barrier = Arc::new(tokio::sync::Notify::new());
        let router_state = (Arc::clone(&state), Arc::clone(&barrier));
        let router = Router::new()
            .fallback(
                move |State((st, notify)): State<(
                    Arc<std::sync::Mutex<ConcurrentS3State>>,
                    Arc<tokio::sync::Notify>,
                )>,
                      method: Method,
                      uri: Uri,
                      headers: HeaderMap,
                      body: Body| async move {
                    let path = uri.path().to_owned();
                    let query = uri.query().unwrap_or("").to_owned();
                    let upload = query_value(&query, "uploadId").map(str::to_owned);
                    let part_number = query_value(&query, "partNumber")
                        .and_then(|value| value.parse::<u64>().ok());
                    let is_part_put = method == Method::PUT && upload.is_some();

                    if is_part_put {
                        let should_wait = {
                            let mut guard = st.lock().unwrap();
                            guard.in_flight_parts += 1;
                            if guard.in_flight_parts > guard.peak_in_flight_parts {
                                guard.peak_in_flight_parts = guard.in_flight_parts;
                            }
                            if guard.hold_first_part && guard.in_flight_parts == 1 {
                                true
                            } else {
                                if guard.in_flight_parts >= 2 {
                                    guard.hold_first_part = false;
                                    notify.notify_waiters();
                                }
                                false
                            }
                        };
                        if should_wait {
                            let _ = tokio::time::timeout(
                                Duration::from_secs(2),
                                notify.notified(),
                            )
                            .await;
                        }
                    }

                    let raw = to_bytes(body, 64 << 20).await.unwrap().to_vec();
                    let content_md5 = headers
                        .get("content-md5")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let range = headers
                        .get("range")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let if_none_match = headers
                        .get("if-none-match")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);

                    let mut guard = st.lock().unwrap();
                    if is_part_put {
                        guard.in_flight_parts -= 1;
                    }
                    guard
                        .requests
                        .push((method.as_str().to_owned(), path.clone()));
                    guard.content_md5s.push(content_md5);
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
                                if range.is_some() && !bytes.is_empty() {
                                    Response::builder()
                                        .status(StatusCode::PARTIAL_CONTENT)
                                        .header("content-length", bytes.len().to_string())
                                        .header(
                                            "content-range",
                                            format!(
                                                "bytes 0-{}/{}",
                                                bytes.len() - 1,
                                                bytes.len()
                                            ),
                                        )
                                        .header("etag", etag)
                                        .body(Body::from(bytes))
                                        .unwrap()
                                } else {
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-length", bytes.len().to_string())
                                        .header("etag", etag)
                                        .body(Body::from(bytes))
                                        .unwrap()
                                }
                            }
                            None => Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Body::from("<Error><Code>NoSuchKey</Code></Error>"))
                                .unwrap(),
                        },
                        Method::POST
                            if query
                                .split('&')
                                .any(|item| item == "uploads" || item == "uploads=") =>
                        {
                            let xml = format!(
                                "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>owned/file.bin</Key><UploadId>{UPLOAD_ID}</UploadId></InitiateMultipartUploadResult>"
                            );
                            Response::builder()
                                .status(StatusCode::OK)
                                .body(Body::from(xml))
                                .unwrap()
                        }
                        Method::PUT if is_part_put => {
                            let part_no = part_number.unwrap();
                            let part_etag = format!("\"{:x}\"", md5::Md5::digest(&raw));
                            guard.part_lengths.push(raw.len());
                            guard.parts.insert(part_no, raw);
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("etag", part_etag)
                                .body(Body::empty())
                                .unwrap()
                        }
                        Method::POST if upload.is_some() => {
                            if if_none_match.as_deref() == Some("*")
                                && guard.objects.contains_key(&path)
                            {
                                Response::builder()
                                    .status(StatusCode::PRECONDITION_FAILED)
                                    .body(Body::from(
                                        "<Error><Code>PreconditionFailed</Code></Error>",
                                    ))
                                    .unwrap()
                            } else {
                                let parts = std::mem::take(&mut guard.parts);
                                let part_count = parts.len();
                                let mut composite = md5::Md5::new();
                                let mut assembled = Vec::new();
                                for bytes in parts.into_values() {
                                    composite.update(md5::Md5::digest(&bytes));
                                    assembled.extend_from_slice(&bytes);
                                }
                                let etag = guard.override_complete_etag.take().unwrap_or_else(|| {
                                    format!("\"{:x}-{part_count}\"", composite.finalize())
                                });
                                guard.objects.insert(path, (assembled, etag.clone()));
                                let xml = format!(
                                    "<CompleteMultipartUploadResult><ETag>{etag}</ETag></CompleteMultipartUploadResult>"
                                );
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Body::from(xml))
                                    .unwrap()
                            }
                        }
                        Method::DELETE if upload.is_some() => {
                            guard.parts.clear();
                            Response::builder()
                                .status(StatusCode::NO_CONTENT)
                                .body(Body::empty())
                                .unwrap()
                        }
                        Method::PUT => {
                            if if_none_match.as_deref() == Some("*")
                                && guard.objects.contains_key(&path)
                            {
                                Response::builder()
                                    .status(StatusCode::PRECONDITION_FAILED)
                                    .body(Body::from(
                                        "<Error><Code>PreconditionFailed</Code></Error>",
                                    ))
                                    .unwrap()
                            } else {
                                let etag = format!("\"{:x}\"", md5::Md5::digest(&raw));
                                guard.objects.insert(path, (raw, etag.clone()));
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("etag", etag)
                                    .body(Body::empty())
                                    .unwrap()
                            }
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

    fn objects(&self) -> RemoteObjects {
        let mut config = properties();
        config.insert("s3.endpoint".into(), self.endpoint.clone());
        RemoteObjects::from_resolved(&config, "s3://bucket/owned/").unwrap()
    }

    fn count_method(&self, method: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|(m, _)| m == method)
            .count()
    }

    fn clear_requests(&self) {
        self.state.lock().unwrap().requests.clear();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_immutable_file_if_absent_uses_head_without_get_and_honors_deep_audit() {
    use md5::Digest as _;

    let server = ConcurrentS3Server::start(false).await;
    let objects = server.objects();
    let budget = Budget::new(Limits::default()).unwrap();

    let payload = b"immutable parquet release bytes for zero-get upload verification".to_vec();
    let expected = object(&payload);
    let expected_sha256 = crate::evidence::sha256_hex(&payload);
    let expected_md5 = format!("{:x}", md5::Md5::digest(&payload));
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), &payload).unwrap();

    // 1. Fresh upload (default deep_audit = false): HEAD(404) + PUT(with Content-MD5) + HEAD(200), 0 GETs.
    let uploaded = objects
        .upload_immutable_file_if_absent_with_audit(
            &expected,
            &expected_sha256,
            Some(&expected_md5),
            source.path().to_owned(),
            &budget,
            false,
        )
        .await
        .unwrap();
    assert!(uploaded);
    assert_eq!(
        server.count_method("GET"),
        0,
        "fresh upload must issue 0 GETs"
    );
    assert_eq!(server.count_method("PUT"), 1);
    assert_eq!(server.count_method("HEAD"), 2);

    // 2. Dedup hit (default deep_audit = false): HEAD(200) matching size & MD5 ETag, 0 PUTs, 0 GETs.
    server.clear_requests();
    let uploaded_again = objects
        .upload_immutable_file_if_absent_with_audit(
            &expected,
            &expected_sha256,
            Some(&expected_md5),
            source.path().to_owned(),
            &budget,
            false,
        )
        .await
        .unwrap();
    assert!(!uploaded_again);
    assert_eq!(server.count_method("GET"), 0, "dedup hit must issue 0 GETs");
    assert_eq!(server.count_method("PUT"), 0, "dedup hit must issue 0 PUTs");
    assert_eq!(server.count_method("HEAD"), 1);

    // 3. Mismatched plain single-part MD5 ETag is rejected via HEAD with 0 GETs and 0 PUTs.
    server.clear_requests();
    let key = "/bucket/owned/file.bin".to_owned();
    server.state.lock().unwrap().objects.insert(
        key.clone(),
        (payload.clone(), format!("\"{}\"", "a".repeat(32))),
    );
    let etag_err = objects
        .upload_immutable_file_if_absent_with_audit(
            &expected,
            &expected_sha256,
            Some(&expected_md5),
            source.path().to_owned(),
            &budget,
            false,
        )
        .await
        .unwrap_err();
    assert_eq!(etag_err.code(), "object_changed");
    assert_eq!(server.count_method("GET"), 0);
    assert_eq!(server.count_method("PUT"), 0);

    // 4. Existing R2-style multipart ETag ("<32-hex>-4") with exact byte length is accepted
    //    in-place with 0 PUTs and 0 GETs (zero-retransfer invariant).
    server.clear_requests();
    let mut corrupted_same_len = payload.clone();
    corrupted_same_len[0] ^= 0xff;
    server.state.lock().unwrap().objects.insert(
        key,
        (corrupted_same_len, format!("\"{}-4\"", "b".repeat(32))),
    );
    let reused_multipart = objects
        .upload_immutable_file_if_absent_with_audit(
            &expected,
            &expected_sha256,
            Some(&expected_md5),
            source.path().to_owned(),
            &budget,
            false,
        )
        .await
        .unwrap();
    assert!(!reused_multipart);
    assert_eq!(server.count_method("GET"), 0);
    assert_eq!(server.count_method("PUT"), 0);
    assert_eq!(server.count_method("HEAD"), 1);

    // 5. Explicit deep_audit = true streams GET and catches same-size body corruption.
    server.clear_requests();
    let deep_err = objects
        .upload_immutable_file_if_absent_with_audit(
            &expected,
            &expected_sha256,
            Some(&expected_md5),
            source.path().to_owned(),
            &budget,
            true,
        )
        .await
        .unwrap_err();
    assert_eq!(deep_err.code(), "object_changed");
    assert_eq!(server.count_method("GET"), 1);
    assert_eq!(server.count_method("PUT"), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_multipart_upload_runs_concurrent_parts_and_verifies_composite_etag() {
    let payload = vec![41_u8; 4 * CHUNK + 17];
    let expected = object(&payload);
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), &payload).unwrap();

    let server = ConcurrentS3Server::start(true).await;
    let budget = Budget::new(Limits::default()).unwrap();
    tokio::time::timeout(
        DEADLINE,
        server
            .objects()
            .upload_file(&expected, source.path().to_owned(), &budget),
    )
    .await
    .unwrap()
    .unwrap();

    {
        let st = server.state.lock().unwrap();
        assert!(
            st.peak_in_flight_parts >= 2,
            "expected bounded parallel part uploads, observed peak_in_flight_parts={}",
            st.peak_in_flight_parts
        );
        assert_eq!(st.part_lengths.len(), 5);
        assert_eq!(
            st.part_lengths.iter().filter(|&&len| len == CHUNK).count(),
            4,
            "all four non-trailing parts must share equal CHUNK length"
        );
        assert_eq!(
            st.part_lengths.iter().filter(|&&len| len == 17).count(),
            1,
            "trailing part carries the remaining 17 bytes"
        );
        let (stored, _) = st.objects.get("/bucket/owned/file.bin").unwrap();
        assert_eq!(stored.as_slice(), payload.as_slice());
    }

    // A mismatched composite multipart ETag returned on CompleteMultipartUpload must fail.
    let bad_server = ConcurrentS3Server::start(false).await;
    bad_server.state.lock().unwrap().override_complete_etag =
        Some(format!("\"{}-5\"", "f".repeat(32)));
    let err = tokio::time::timeout(
        DEADLINE,
        bad_server
            .objects()
            .upload_file(&expected, source.path().to_owned(), &budget),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(err.code(), "object_changed");

    // An explicit 412 PreconditionFailed on CompleteMultipartUpload must return
    // remote_conflict and abort the orphaned multipart upload via DELETE.
    let conflict_server = ConcurrentS3Server::start(false).await;
    conflict_server.state.lock().unwrap().objects.insert(
        "/bucket/owned/file.bin".into(),
        (b"existing-racer".to_vec(), "\"existing-etag\"".into()),
    );
    let conflict_err = tokio::time::timeout(
        DEADLINE,
        conflict_server
            .objects()
            .upload_file(&expected, source.path().to_owned(), &budget),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(conflict_err.code(), "remote_conflict");
    assert_eq!(
        conflict_server.count_method("DELETE"),
        1,
        "explicit 412 on CompleteMultipartUpload must abort orphaned multipart upload"
    );
    assert!(conflict_server.state.lock().unwrap().parts.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_out_of_line_witness_uploads_from_memory_without_get_on_fresh_or_resume() {
    let server = ConcurrentS3Server::start(false).await;
    let objects = crate::storage::Objects::Remote(server.objects());
    let budget = Budget::new(Limits::default()).unwrap();

    let payload = br#"{"witness":"out-of-line","rows":42}"#.to_vec();
    let expected = object(&payload);
    let expected_sha256 = crate::evidence::sha256_hex(&payload);

    // Fresh upload from in-memory bytes: single PUT with Content-MD5, 0 GETs.
    objects
        .create_out_of_line_witness(&expected, &expected_sha256, payload.clone(), &budget, false)
        .await
        .unwrap();
    assert_eq!(server.count_method("PUT"), 1);
    assert_eq!(server.count_method("GET"), 0);
    assert_eq!(
        server
            .state
            .lock()
            .unwrap()
            .objects
            .get("/bucket/owned/file.bin")
            .map(|(b, _)| b.as_slice()),
        Some(payload.as_slice())
    );

    // Resumed dedup hit: HEAD only, 0 PUTs, 0 GETs.
    server.clear_requests();
    objects
        .create_out_of_line_witness(&expected, &expected_sha256, payload, &budget, true)
        .await
        .unwrap();
    assert_eq!(server.count_method("PUT"), 0);
    assert_eq!(server.count_method("GET"), 0);
    assert_eq!(server.count_method("HEAD"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_file_checked_refuses_missing_or_invalid_digests() {
    let server = ConcurrentS3Server::start(false).await;
    let objects = server.objects();
    let budget = Budget::new(Limits::default()).unwrap();

    let payload = b"fail-closed remote file upload bytes".to_vec();
    let valid_sha256 = crate::evidence::sha256_hex(&payload);
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), &payload).unwrap();

    let mut no_blake3 = object(&payload);
    no_blake3.digest.clear();

    // Public upload_file with empty BLAKE3 digest must fail closed with zero PUTs.
    let err = objects
        .upload_file(&no_blake3, source.path().to_owned(), &budget)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "object_changed");
    assert_eq!(server.count_method("PUT"), 0);

    // upload_file_checked with neither BLAKE3 nor SHA-256 must fail closed.
    let err = objects
        .upload_file_checked(&no_blake3, None, source.path().to_owned(), &budget)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "object_changed");
    assert_eq!(server.count_method("PUT"), 0);

    // upload_file_checked with malformed SHA-256 must fail closed before reading/uploading.
    let err = objects
        .upload_file_checked(
            &no_blake3,
            Some("not-a-64-hex-sha256"),
            source.path().to_owned(),
            &budget,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), "object_changed");
    assert_eq!(server.count_method("PUT"), 0);

    // upload_file_checked with mismatched valid SHA-256 must fail closed with zero PUTs.
    let wrong_sha256 = "0".repeat(64);
    assert_ne!(wrong_sha256, valid_sha256);
    let err = objects
        .upload_file_checked(
            &no_blake3,
            Some(&wrong_sha256),
            source.path().to_owned(),
            &budget,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), "object_changed");
    assert_eq!(server.count_method("PUT"), 0);

    // upload_file_checked with empty BLAKE3 and matching valid SHA-256 succeeds cleanly.
    objects
        .upload_file_checked(
            &no_blake3,
            Some(&valid_sha256),
            source.path().to_owned(),
            &budget,
        )
        .await
        .unwrap();
    assert_eq!(server.count_method("PUT"), 1);
}
