//! Create-only S3 objects and independent streaming reads through maintained OpenDAL.
//!
//! There is no durable partial multipart resume. A failed write remains
//! unconfirmed until explicitly checked; this adapter never automatically
//! retransmits it. These primitives do not qualify the complete remote engine.
// Rust guideline compliant 2026-02-21

use crate::{Error, Result, budget::Budget, model::ObjectRef};
use futures::TryStreamExt;
use iceberg::io::{FileIO, FileIOBuilder};
use object_store::{
    ClientOptions, ObjectStore, ObjectStoreExt, RetryConfig,
    aws::AmazonS3Builder,
    client::{HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService},
};
use opendal::{
    HttpBody, HttpTransport, HttpTransporter, Operator, layers::TimeoutLayer, services::S3,
};
use std::ops::Range;
use std::{collections::HashMap, fmt, fs::File, io::Read, path::PathBuf, sync::Arc};

use super::PART_BYTES as CHUNK;
// Shared admission allowance for a streaming read. The HTTP transport manages
// response buffers; this is not a configured chunk limit or exact RSS bound.
pub(in crate::storage) const READ_ADMISSION: usize = 2 << 20;
// Larger fixed part size used for multi-hundred-MiB multipart uploads so multi-GB
// objects stay well below S3's 10,000-part limit while reducing per-part RTTs.
// All non-trailing parts within one upload still share one exact size for R2.
const LARGE_PART_BYTES: usize = 32 << 20;
// File size threshold above which multipart uploads switch from 8 MiB `CHUNK`
// parts to 32 MiB `LARGE_PART_BYTES` parts when memory budget headroom permits.
const LARGE_UPLOAD_THRESHOLD: u64 = 256 << 20;
// Bounded in-flight multipart part concurrency for 8 MiB `CHUNK` uploads. Four
// parts saturate typical object-store links while keeping admission within
// constrained host and test budgets.
const DEFAULT_UPLOAD_CONCURRENCY: usize = 4;
// Bounded in-flight multipart part concurrency for multi-part uploads when
// memory budget headroom permits up to eight concurrent parts in flight.
const MAX_UPLOAD_CONCURRENCY: usize = 8;
// S3 supports at most 10,000 multipart parts. Fixed part size also bounds
// retained native part metadata; reject larger transfers before writing.
const MAX_MULTIPART_PARTS: u64 = 10_000;
const MAX_UPLOAD_BYTES: u64 = LARGE_PART_BYTES as u64 * MAX_MULTIPART_PARTS;
// Overhead allowance covering HTTP transport headers, signer buffers, and
// bounded native multipart part metadata alongside in-flight part buffers.
const UPLOAD_OVERHEAD_BYTES: usize = 4 << 20;
// Minimum admission covering source/buffered/in-flight chunks and bounded part
// metadata for serial fallback. Conservative allowance, not a process RSS cap.
const UPLOAD_ADMISSION: usize = 4 * CHUNK + UPLOAD_OVERHEAD_BYTES;

struct ConditionalPutClient(HttpTransporter);
impl HttpTransport for ConditionalPutClient {
    async fn fetch(
        &self,
        request: axum::http::Request<opendal::Buffer>,
    ) -> opendal::Result<axum::http::Response<HttpBody>> {
        let conditional_put = request.method() == axum::http::Method::PUT
            && (request
                .headers()
                .contains_key(axum::http::header::IF_NONE_MATCH)
                || request.headers().contains_key(axum::http::header::IF_MATCH));
        let response = self.0.fetch(request).await?;
        // OpenDAL 0.58 S3 still maps both 304 and 412 to ConditionNotMatch.
        // A 304 PUT response cannot prove that our create precondition failed.
        if conditional_put && response.status() == axum::http::StatusCode::NOT_MODIFIED {
            return Err(opendal::Error::new(
                opendal::ErrorKind::Unexpected,
                "unexpected HTTP304 on conditional PUT",
            ));
        }
        Ok(response)
    }
}

#[derive(Debug, Clone)]
struct SnapshotHttp(object_store::client::HttpClient);

impl SnapshotHttp {
    fn new(allow_http: bool) -> Result<Self> {
        let client = super::tls::build_client(
            super::tls::client_builder()?
                .redirect(reqwest_rest::redirect::Policy::none())
                // Intentionally preserved for direct-origin snapshot isolation:
                // read-only snapshot credentials must not be routed through
                // ambient proxies while TLS still honors SSL_CERT_FILE and OS roots.
                .no_proxy()
                .https_only(!allow_http)
                .connect_timeout(super::CONNECT_TIMEOUT)
                .timeout(super::REQUEST_TIMEOUT)
                .no_gzip()
                .no_brotli()
                .no_zstd()
                .no_deflate(),
        )?;
        Ok(Self(object_store::client::HttpClient::new(client)))
    }
}

impl HttpConnector for SnapshotHttp {
    fn connect(
        &self,
        _options: &ClientOptions,
    ) -> object_store::Result<object_store::client::HttpClient> {
        Ok(object_store::client::HttpClient::new(self.clone()))
    }
}

#[async_trait::async_trait]
impl HttpService for SnapshotHttp {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        use axum::http::Method;

        let get = request.method() == Method::GET;
        if !(get || request.method() == Method::HEAD) || request.body().content_length() != 0 {
            return Err(HttpError::new(
                HttpErrorKind::Request,
                std::io::Error::other("snapshot source supports only read requests"),
            ));
        }
        let response = self.0.execute(request).await?;
        if get && response.status().is_success() {
            return Ok(response);
        }
        // Keep status and headers for native checks; retry handling collects error bodies.
        Ok(response.map(|_| bytes::Bytes::new().into()))
    }
}

/// Conditional writer and independent reader for one owned S3 prefix.
#[derive(Clone)]
pub struct RemoteObjects {
    // OpenDAL 0.58 operators are large; share them to keep handles small.
    operator: Arc<Operator>,
    single_put: Arc<Operator>,
    file_io: FileIO,
    query_store: Arc<dyn ObjectStore>,
    scope: Scope,
    temporary: bool,
    placement: String,
}

#[derive(Clone)]
pub(crate) struct SnapshotSource {
    query_store: Arc<dyn ObjectStore>,
    scope: Scope,
    pub(crate) placement: String,
}

impl fmt::Debug for SnapshotSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotSource").finish_non_exhaustive()
    }
}

impl SnapshotSource {
    pub(super) fn from_resolved(
        properties: &HashMap<String, String>,
        prefix: &str,
    ) -> Result<Self> {
        let scope = Scope::new(prefix)?;
        // SnapshotHttp supplies the connector and loads SSL_CERT_FILE once.
        let (query, placement) = query_builder(properties, &scope, false)?;
        let allow_http = properties
            .get("s3.endpoint")
            .is_some_and(|value| value.starts_with("http://"));
        let query_store = Arc::new(
            query
                .with_http_connector(SnapshotHttp::new(allow_http)?)
                .build()
                .map_err(|_| config())?,
        );
        Ok(Self {
            query_store,
            scope,
            placement,
        })
    }

    pub(crate) fn prefix(&self) -> String {
        self.scope.location()
    }

    pub(crate) fn check_scope(prefix: &str, uri: &str) -> Result<()> {
        Scope::new(prefix)?.key(uri).map(|_| ())
    }

    fn object_path(&self, uri: &str) -> Result<object_store::path::Path> {
        let key = self.scope.key(uri)?;
        object_store::path::Path::parse(key).map_err(|_| scope_error())
    }

    pub(crate) const TRANSPORT_ADMISSION: usize = READ_ADMISSION;

    pub(crate) async fn size(&self, uri: &str, budget: &Budget) -> Result<u64> {
        let object_path = self.object_path(uri)?;
        let transport = budget.reserve(READ_ADMISSION)?;
        self.size_admitted_path(&object_path, &transport).await
    }

    pub(crate) async fn size_admitted(
        &self,
        uri: &str,
        transport: &tokio::sync::OwnedSemaphorePermit,
    ) -> Result<u64> {
        let object_path = self.object_path(uri)?;
        self.size_admitted_path(&object_path, transport).await
    }

    async fn size_admitted_path(
        &self,
        object_path: &object_store::path::Path,
        _transport: &tokio::sync::OwnedSemaphorePermit,
    ) -> Result<u64> {
        Ok(self
            .query_store
            .head(object_path)
            .await
            .map_err(|_| read_error())?
            .size)
    }

    // The caller holds the exact destination allowance until it consumes the bytes.
    #[cfg(test)]
    pub(crate) async fn read_range(
        &self,
        uri: &str,
        size: u64,
        range: Range<u64>,
        destination: &mut [u8],
        budget: &Budget,
    ) -> Result<()> {
        let max_chunk = budget
            .limits
            .max_batch_bytes
            .min(crate::storage::SNAPSHOT_MEMBER_CHUNK_BYTES);
        if range.start >= range.end
            || range.end > size
            || range.end - range.start != destination.len() as u64
            || destination.len() > max_chunk
        {
            return Err(mismatch());
        }
        let object_path = self.object_path(uri)?;
        let transport = budget.reserve(READ_ADMISSION)?;
        self.read_range_admitted_path(&object_path, size, range, destination, &transport)
            .await
    }

    pub(crate) async fn read_range_admitted(
        &self,
        uri: &str,
        size: u64,
        range: Range<u64>,
        destination: &mut [u8],
        max_chunk: usize,
        transport: &tokio::sync::OwnedSemaphorePermit,
    ) -> Result<()> {
        if range.start >= range.end
            || range.end > size
            || range.end - range.start != destination.len() as u64
            || destination.len() > max_chunk
        {
            return Err(mismatch());
        }
        let object_path = self.object_path(uri)?;
        self.read_range_admitted_path(&object_path, size, range, destination, transport)
            .await
    }

    async fn read_range_admitted_path(
        &self,
        object_path: &object_store::path::Path,
        size: u64,
        range: Range<u64>,
        destination: &mut [u8],
        _transport: &tokio::sync::OwnedSemaphorePermit,
    ) -> Result<()> {
        let response = self
            .query_store
            .get_opts(
                object_path,
                object_store::GetOptions {
                    range: Some(object_store::GetRange::Bounded(range.clone())),
                    ..Default::default()
                },
            )
            .await
            .map_err(|_| read_error())?;
        // Refuse the provider's range and complete size before polling its body.
        if response.range != range || response.meta.size != size {
            return Err(mismatch());
        }
        RemoteObjects::fill_metadata(response, destination).await
    }
}

/// A local file and its known identities, ready for one create-only transfer.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileUpload {
    pub source: PathBuf,
    pub destination: String,
    pub sha256: String,
    pub md5: String,
    pub size: u64,
    pub content_type: String,
    pub cache_control: String,
}

/// Transport outcome only; an existing destination is not a readback assertion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CreateFileResult {
    Created,
    AlreadyExists,
}

/// Exact-key temporary deletion authority for a quiescent namespace generation.
///
/// Construct this only from provider-enforced temporary credentials permitting
/// HeadObject and DeleteObject on exactly `objects`, with the supplied expiry.
/// The controller must stop all hosts and readers, fence old catalog registrations,
/// and permanently forbid key reuse before execution. Expiry prevents new requests;
/// it does not cancel an already accepted deletion. Normal storage credentials are
/// deliberately not accepted without an explicit session token. Supported DELETE
/// calls use this temporary operator; the same process can also hold normal read
/// and catalog credentials. This is not hostile-process credential isolation.
#[derive(Clone)]
pub struct RemoteRemoval {
    objects: RemoteObjects,
    generation: uuid::Uuid,
    exact: Arc<std::collections::BTreeMap<String, ObjectRef>>,
    expires: u64,
    deep_audit: bool,
}

/// Nonsecret exact authority description and named temporary credential bindings.
#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteRemovalConfig {
    pub owned_prefix: String,
    pub generation: uuid::Uuid,
    pub objects: Vec<ObjectRef>,
    pub expires: u64,
    pub properties: HashMap<String, String>,
    pub secret_env: HashMap<String, String>,
    /// When `true`, streams full remote bytes via `GET` before deleting.
    #[serde(default)]
    pub deep_audit: bool,
}
impl RemoteRemovalConfig {
    /// Resolves named temporary credentials without connecting a catalog.
    ///
    /// # Errors
    /// Refuses literal credentials, catalog configuration, missing secrets or authority.
    pub fn resolve(self) -> Result<RemoteRemoval> {
        const SECRETS: [&str; 3] = [
            "s3.access-key-id",
            "s3.secret-access-key",
            "s3.session-token",
        ];
        if self
            .properties
            .keys()
            .any(|key| !key.starts_with("s3.") || SECRETS.contains(&key.as_str()))
            || self
                .secret_env
                .keys()
                .any(|key| !SECRETS.contains(&key.as_str()))
            || SECRETS
                .iter()
                .any(|key| !self.secret_env.contains_key(*key))
        {
            return Err(removal_authority());
        }
        let objects = super::remote_objects(&self.owned_prefix, self.properties, self.secret_env)?;
        Ok(
            RemoteRemoval::new(objects, self.generation, self.objects, self.expires)?
                .with_deep_audit(self.deep_audit),
        )
    }
}

impl fmt::Debug for RemoteRemoval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteRemoval")
            .field("generation", &self.generation)
            .field("expires", &self.expires)
            .field("deep_audit", &self.deep_audit)
            .finish_non_exhaustive()
    }
}

impl RemoteRemoval {
    /// Binds explicit temporary credentials to an exact removal plan.
    ///
    /// This validates supplied scope; provider policy enforcement is an issuer
    /// responsibility, not inferred from the opaque session token. No requests run.
    ///
    /// # Errors
    /// Refuses absent temporary credentials, invalid identities, duplicate keys,
    /// invalid scope, or expiry outside the next fifteen minutes.
    pub fn new(
        objects: RemoteObjects,
        generation: uuid::Uuid,
        expected: Vec<ObjectRef>,
        expires: u64,
    ) -> Result<Self> {
        let now = removal_now()?;
        if !objects.temporary
            || generation.is_nil()
            || expected.is_empty()
            || expires <= now
            || expires > now.saturating_add(900)
        {
            return Err(removal_authority());
        }
        let mut exact = std::collections::BTreeMap::new();
        for object in expected {
            objects.scope.key(&object.path)?;
            if object.digest.len() != 64
                || !object
                    .digest
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
                || exact.insert(object.path.clone(), object).is_some()
            {
                return Err(removal_authority());
            }
        }
        Ok(Self {
            objects,
            generation,
            exact: Arc::new(exact),
            expires,
            deep_audit: false,
        })
    }

    /// Configures whether remote deletion streams a full `GET` digest audit first.
    ///
    /// Defaults to `false`, verifying existence, file kind, and exact byte length via
    /// `HEAD` (`stat`) before issuing `DELETE`.
    pub fn with_deep_audit(mut self, deep_audit: bool) -> Self {
        self.deep_audit = deep_audit;
        self
    }

    /// Checks that this temporary authority covers the exact generation and objects.
    ///
    /// # Errors
    /// Refuses expired credentials, mismatched generations, or unexpected objects.
    pub fn check(&self, generation: uuid::Uuid, expected: &[ObjectRef]) -> Result<()> {
        if generation != self.generation
            || removal_now()? >= self.expires
            || expected
                .iter()
                .any(|object| self.exact.get(&object.path) != Some(object))
        {
            return Err(removal_authority());
        }
        Ok(())
    }

    /// Checks that this temporary authority matches the exact candidate set cardinality.
    ///
    /// # Errors
    /// Refuses mismatched counts, generations, expired credentials, or unexpected objects.
    pub fn check_plan(&self, generation: uuid::Uuid, expected: &[ObjectRef]) -> Result<()> {
        if expected.len() != self.exact.len() {
            return Err(removal_authority());
        }
        self.check(generation, expected)
    }

    /// Verifies and deletes one authorized object using the configured audit mode.
    ///
    /// # Errors
    /// Refuses expired credentials, mismatched identity, or remote transport errors.
    pub async fn remove(
        &self,
        reader: &RemoteObjects,
        expected: &ObjectRef,
        budget: &Budget,
    ) -> Result<crate::storage::removal::LocalRemovalOutcome> {
        self.remove_with_audit(reader, expected, budget, self.deep_audit)
            .await
    }

    /// Verifies and deletes one authorized object with explicit `deep_audit` control.
    ///
    /// # Errors
    /// Refuses expired credentials, mismatched identity, or remote transport errors.
    pub async fn remove_with_audit(
        &self,
        reader: &RemoteObjects,
        expected: &ObjectRef,
        budget: &Budget,
        deep_audit: bool,
    ) -> Result<crate::storage::removal::LocalRemovalOutcome> {
        self.check(self.generation, std::slice::from_ref(expected))?;
        let key = self.objects.scope.key(&expected.path)?;
        // The identity reader must use the same owned object scope. It keeps
        // ordinary credentials separate from the HEAD/DELETE-only actor.
        if self.objects.placement != reader.placement {
            return Err(removal_authority());
        }
        let reader_key = reader.scope.key(&expected.path)?;
        let memory = budget.reserve(READ_ADMISSION)?;
        let actor = self.clone();
        let reader = reader.clone();
        let expected = expected.clone();
        let handle = tokio::runtime::Handle::current();
        budget
            .blocking_admitted(move || {
                let _memory = memory;
                handle.block_on(async {
                    actor.check(actor.generation, std::slice::from_ref(&expected))?;
                    let metadata = match actor.objects.operator.stat(&key).await {
                        Ok(metadata) => metadata,
                        Err(error) if error.kind() == opendal::ErrorKind::NotFound => {
                            return Ok(crate::storage::removal::LocalRemovalOutcome::Absent);
                        }
                        Err(_) => return Err(removal_effect()),
                    };
                    if !metadata.is_file() || metadata.content_length() != expected.bytes {
                        return Err(mismatch());
                    }
                    if deep_audit {
                        let (digest, _) = reader
                            .identity_by_key(&reader_key, Some(expected.bytes))
                            .await?;
                        if digest != expected.digest {
                            return Err(mismatch());
                        }
                    }
                    actor.check(actor.generation, std::slice::from_ref(&expected))?;
                    actor
                        .objects
                        .operator
                        .delete(&key)
                        .await
                        .map_err(|_| removal_effect())?;
                    Ok(crate::storage::removal::LocalRemovalOutcome::Deleted)
                })
            })
            .await
    }

    /// Returns `true` when the authorized object is confirmed absent via `HEAD`.
    ///
    /// # Errors
    /// Refuses expired credentials, scope mismatches, or remote transport errors.
    pub async fn absent(&self, expected: &ObjectRef, budget: &Budget) -> Result<bool> {
        self.check(self.generation, std::slice::from_ref(expected))?;
        let key = self.objects.scope.key(&expected.path)?;
        let actor = self.clone();
        let handle = tokio::runtime::Handle::current();
        budget
            .blocking_admitted(move || {
                handle.block_on(async {
                    if removal_now()? >= actor.expires {
                        return Err(removal_authority());
                    }
                    match actor.objects.operator.stat(&key).await {
                        Ok(_) => Ok(false),
                        Err(error) if error.kind() == opendal::ErrorKind::NotFound => Ok(true),
                        Err(_) => Err(removal_effect()),
                    }
                })
            })
            .await
    }
}

fn removal_now() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|_| removal_authority())
}
fn removal_authority() -> Error {
    Error::refusal(
        "remote_removal_authority",
        "exact temporary deletion authority is unavailable",
    )
}
fn removal_effect() -> Error {
    Error::refusal(
        "remote_removal_effect",
        "exact remote deletion or absence is unconfirmed",
    )
}

impl fmt::Debug for RemoteObjects {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteObjects").finish_non_exhaustive()
    }
}

static REGISTERED_PREFIXES: std::sync::OnceLock<
    std::sync::Mutex<std::collections::BTreeMap<String, RemoteObjects>>,
> = std::sync::OnceLock::new();

fn registered_prefixes()
-> &'static std::sync::Mutex<std::collections::BTreeMap<String, RemoteObjects>> {
    REGISTERED_PREFIXES.get_or_init(|| std::sync::Mutex::new(std::collections::BTreeMap::new()))
}

fn query_builder(
    properties: &HashMap<String, String>,
    scope: &Scope,
    configure_tls: bool,
) -> Result<(AmazonS3Builder, String)> {
    let required = |key: &str| {
        properties
            .get(key)
            .filter(|value| !value.is_empty())
            .ok_or_else(config)
    };
    // Build the maintained query client from the same explicit resolution.
    // Never use from_env: both required credential fields select its static
    // provider, preventing metadata/config discovery and ambient credentials.
    let endpoint = required("s3.endpoint")?;
    let virtual_hosted = properties
        .get("s3.path-style-access")
        .is_none_or(|value| value == "false");
    // OpenDAL accepts the service endpoint and adds the virtual bucket host.
    // AmazonS3Builder expects that host already present in virtual mode.
    // Preserve OpenDAL's scheme-less host and global AWS endpoint semantics.
    let query_endpoint = if endpoint.starts_with("http") {
        endpoint.to_owned()
    } else {
        format!("https://{endpoint}")
    };
    let query_endpoint = query_endpoint.replace(&format!("//{}.", scope.bucket), "//");
    // Match native canonicalization before selecting the regional endpoint.
    let query_endpoint = reqwest_rest::Url::parse(&query_endpoint)
        .map_err(|_| config())?
        .to_string();
    let query_endpoint = query_endpoint.trim_end_matches('/');
    let query_endpoint = if query_endpoint == "https://s3.amazonaws.com" {
        format!("https://s3.{}.amazonaws.com", required("s3.region")?)
    } else {
        query_endpoint.to_owned()
    };
    let query_endpoint = if virtual_hosted {
        query_endpoint.replacen("://", &format!("://{}.", scope.bucket), 1)
    } else {
        query_endpoint
    };
    let placement = format!(
        "{}\n{}\n{}",
        query_endpoint,
        required("s3.region")?,
        virtual_hosted
    );
    let base_client_options = ClientOptions::new()
        .with_allow_http(endpoint.starts_with("http://"))
        .with_timeout(super::REQUEST_TIMEOUT)
        .with_connect_timeout(super::CONNECT_TIMEOUT);
    let client_options = if configure_tls {
        super::tls::configure_object_store_client_options(base_client_options)?
    } else {
        base_client_options
    };
    let mut query = AmazonS3Builder::new()
        .with_bucket_name(&scope.bucket)
        .with_endpoint(query_endpoint)
        .with_region(required("s3.region")?)
        .with_access_key_id(required("s3.access-key-id")?)
        .with_secret_access_key(required("s3.secret-access-key")?)
        .with_virtual_hosted_style_request(virtual_hosted)
        // Explicit HTTP endpoints support existing localhost transport fixtures.
        .with_client_options(client_options)
        .with_retry(RetryConfig {
            max_retries: 0,
            retry_timeout: super::REQUEST_TIMEOUT,
            ..RetryConfig::default()
        });
    if let Some(token) = properties.get("s3.session-token") {
        query = query.with_token(token);
    }
    Ok((query, placement))
}

impl RemoteObjects {
    pub(crate) fn for_uri(uri: &str) -> Option<Self> {
        if !uri.starts_with("s3://") {
            return None;
        }
        let guard = registered_prefixes().lock().ok()?;
        guard
            .iter()
            .filter(|(prefix, _)| {
                uri == prefix.as_str()
                    || uri
                        .strip_prefix(prefix.as_str())
                        .is_some_and(|rest| rest.starts_with('/'))
            })
            .max_by_key(|(prefix, _)| prefix.len())
            .map(|(_, objects)| objects.clone())
    }

    pub(crate) fn same_placement(&self, other: &Self) -> bool {
        self.placement == other.placement && self.owned_location() == other.owned_location()
    }

    pub(super) fn from_resolved(
        properties: &HashMap<String, String>,
        owned_prefix: &str,
    ) -> Result<Self> {
        let scope = Scope::new(owned_prefix)?;
        // Support the explicit credential subset used by this adapter. Refuse
        // unmapped S3 options rather than silently diverging from native FileIO.
        let supported = [
            "s3.endpoint",
            "s3.region",
            "s3.access-key-id",
            "s3.secret-access-key",
            "s3.session-token",
            "s3.path-style-access",
            "s3.disable-ec2-metadata",
            "s3.disable-config-load",
        ];
        if properties
            .keys()
            .any(|key| key.starts_with("s3.") && !supported.contains(&key.as_str()))
        {
            return Err(config());
        }
        let required = |key: &str| {
            properties
                .get(key)
                .filter(|value| !value.is_empty())
                .ok_or_else(config)
        };
        let make_builder = || -> Result<S3> {
            let mut builder = S3::default()
                .bucket(&scope.bucket)
                .endpoint(required("s3.endpoint")?)
                .region(required("s3.region")?)
                .access_key_id(required("s3.access-key-id")?)
                .secret_access_key(required("s3.secret-access-key")?)
                .disable_ec2_metadata()
                .disable_config_load();
            if properties.contains_key("client.region") {
                // Native FileIO lets this override s3.region. Avoid two regions.
                return Err(config());
            }
            if let Some(token) = properties.get("s3.session-token") {
                builder = builder.session_token(token);
            }
            match properties.get("s3.path-style-access").map(String::as_str) {
                None | Some("false") => builder = builder.enable_virtual_host_style(),
                Some("true") => {}
                _ => return Err(config()),
            }
            Ok(builder)
        };
        // Keep multipart users on their existing operator: native S3 refuses
        // MD5 multipart. Whole-buffer creates use a separate native checksum.
        let tls_transport = super::tls::opendal_http_transport()?;
        let finish = |builder: S3, transport: HttpTransporter| -> Result<Operator> {
            let op = Operator::new(builder).map_err(|_| config())?;
            let context = op.base_context().with_http_transport(transport);
            Ok(op.with_context(context).layer(
                TimeoutLayer::new()
                    .with_timeout(super::REQUEST_TIMEOUT)
                    .with_io_timeout(super::REQUEST_TIMEOUT),
            ))
        };
        let operator = finish(make_builder()?, tls_transport.clone())?;
        let single_put = finish(
            make_builder()?.checksum_algorithm("md5"),
            HttpTransporter::new(ConditionalPutClient(tls_transport)),
        )?;
        let file_io = FileIOBuilder::new(Arc::new(super::FixedPartS3))
            .with_props(
                properties
                    .iter()
                    .filter(|(key, _)| key.starts_with("s3.") || key.starts_with("opendal.")),
            )
            .build();
        let (query, placement) = query_builder(properties, &scope, true)?;
        let query_store = Arc::new(
            query
                .build()
                .map_err(|_| super::tls::object_store_build_error())?,
        );
        let temporary = properties
            .get("s3.session-token")
            .is_some_and(|token| !token.is_empty());
        let instance = Self {
            operator: Arc::new(operator),
            single_put: Arc::new(single_put),
            file_io,
            query_store,
            scope,
            temporary,
            placement,
        };
        if !temporary && let Ok(mut guard) = registered_prefixes().lock() {
            guard.insert(instance.owned_location(), instance.clone());
        }
        Ok(instance)
    }

    pub(crate) fn register_query_store(
        &self,
        runtime: &datafusion::execution::runtime_env::RuntimeEnv,
    ) -> Result<()> {
        let url = datafusion::execution::object_store::ObjectStoreUrl::parse(format!(
            "s3://{}/",
            self.scope.bucket
        ))?;
        runtime.register_object_store(url.as_ref(), self.query_store.clone());
        Ok(())
    }

    pub(in crate::storage) fn flat_reader(
        &self,
        object: &ObjectRef,
    ) -> Result<Box<dyn parquet::arrow::async_reader::AsyncFileReader>> {
        // The complete URI is checked before constructing a native range reader.
        use datafusion::datasource::{
            listing::PartitionedFile,
            physical_plan::parquet::{DefaultParquetFileReaderFactory, ParquetFileReaderFactory},
        };
        let key = self.scope.key(&object.path)?;
        let path = object_store::path::Path::parse(key).map_err(|_| scope_error())?;
        // DataFusion's maintained object-store reader. The known size avoids a
        // HEAD request; there is no footer size hint or metadata cache.
        let file = PartitionedFile::new_from_meta(object_store::ObjectMeta {
            location: path,
            last_modified: Default::default(),
            size: object.bytes,
            e_tag: None,
            version: None,
        });
        Ok(
            DefaultParquetFileReaderFactory::new(self.query_store.clone()).create_reader(
                0,
                file,
                None,
                &datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::new(),
            )?,
        )
    }

    /// Returns native I/O for independently opening immutable table pins.
    ///
    /// This native handle is unrestricted and includes credential configuration;
    /// do not log its Debug output. Callers retain read and retention authority.
    pub fn file_io(&self) -> FileIO {
        self.file_io.clone()
    }

    pub(in crate::storage) async fn size(&self, uri: &str, budget: &Budget) -> Result<u64> {
        let key = self.scope.key(uri)?;
        let path = object_store::path::Path::parse(key).map_err(|_| scope_error())?;
        let _transport = budget.reserve(READ_ADMISSION)?;
        Ok(self
            .query_store
            .head(&path)
            .await
            .map_err(|_| read_error())?
            .size)
    }

    pub(in crate::storage) async fn read_range(
        &self,
        uri: &str,
        size: u64,
        range: Range<u64>,
        destination: &mut [u8],
        budget: &Budget,
    ) -> Result<()> {
        let max_chunk = budget
            .limits
            .max_batch_bytes
            .min(crate::storage::SNAPSHOT_MEMBER_CHUNK_BYTES);
        if range.start >= range.end
            || range.end > size
            || range.end - range.start != destination.len() as u64
            || destination.len() > max_chunk
        {
            return Err(mismatch());
        }
        let key = self.scope.key(uri)?;
        let path = object_store::path::Path::parse(key).map_err(|_| scope_error())?;
        let _transport = budget.reserve(READ_ADMISSION)?;
        let response = self
            .query_store
            .get_opts(
                &path,
                object_store::GetOptions {
                    range: Some(object_store::GetRange::Bounded(range.clone())),
                    ..Default::default()
                },
            )
            .await
            .map_err(|_| read_error())?;
        if response.range != range || response.meta.size != size {
            return Err(mismatch());
        }
        Self::fill_metadata(response, destination).await
    }

    /// Creates bounded metadata bytes without replacing an existing object.
    ///
    /// Admission charges the vector's capacity plus a payload-size allowance.
    /// The caller owns the supplied allocation before admission. The worker owns
    /// its bytes and reservation through actual completion, even on cancellation.
    /// Keep the caller's Tokio runtime alive and driving I/O until workers finish.
    /// Success acknowledges the write; [`Self::verify`] independently checks it.
    ///
    /// # Errors
    /// Refuses oversized metadata, wrong source identity, capacity exhaustion,
    /// conditional conflict, or an unconfirmed remote write.
    pub async fn create_bytes(
        &self,
        expected: &ObjectRef,
        bytes: Vec<u8>,
        budget: &Budget,
    ) -> Result<ObjectRef> {
        let key = self.scope.key(&expected.path)?;
        if bytes.len() > budget.limits.max_metadata_bytes {
            return Err(Error::refusal(
                "capacity",
                "remote metadata exceeds configured limit",
            ));
        }
        let admission = bytes.capacity().checked_add(bytes.len()).ok_or_else(|| {
            Error::refusal(
                "capacity",
                "remote metadata allocation exceeds admission granularity",
            )
        })?;
        let memory = budget.reserve(admission)?;
        let objects = self.clone();
        let expected = expected.clone();
        let handle = tokio::runtime::Handle::current();
        budget
            .blocking_admitted(move || {
                let _memory = memory;
                if bytes.len() as u64 != expected.bytes
                    || blake3::hash(&bytes).to_hex().as_str() != expected.digest
                {
                    return Err(source_changed());
                }
                handle.block_on(objects.create_bytes_by_key(&key, bytes))?;
                Ok(expected)
            })
            .await
    }

    // Caller has already admitted the owned vector and its worker lifetime.
    // Candidate serialization and external expected-identity checks stay at their
    // respective boundaries; this entry point scopes the candidate once.
    pub(in crate::storage) async fn create_bytes_admitted(
        &self,
        path: &str,
        bytes: Vec<u8>,
    ) -> Result<()> {
        let key = self.scope.key(path)?;
        self.create_bytes_by_key(&key, bytes).await
    }

    // Both callers validate their scope once before entering this shared core.
    async fn create_bytes_by_key(&self, key: &str, bytes: Vec<u8>) -> Result<()> {
        self.single_put
            .write_with(key, bytes)
            .if_not_exists(true)
            .await
            .map_err(write_error)?;
        Ok(())
    }

    /// Creates one known file with native Content-MD5 and no readback.
    ///
    /// The entire file and transfer allowance are reserved before opening or
    /// allocating. The worker retains admission through completion after caller
    /// cancellation. File identities are checked during one local read; OpenDAL
    /// computes the transport checksum. No multipart or automatic retry occurs.
    /// A 412 reports `AlreadyExists`, without claiming the stored bytes match.
    /// Keep the runtime driving I/O until canceled workers finish.
    ///
    /// # Errors
    /// Refuses scope/capacity, changed local bytes and unconfirmed writes.
    pub async fn create_file(
        &self,
        expected: &FileUpload,
        budget: &Budget,
    ) -> Result<CreateFileResult> {
        use sha2::Digest;
        let key = self.scope.key(&expected.destination)?;
        let size = usize::try_from(expected.size)
            .map_err(|_| Error::refusal("capacity", "file transfer size is not addressable"))?;
        let allowance = size
            .checked_mul(2)
            .and_then(|n| n.checked_add(8192))
            .ok_or_else(|| Error::refusal("capacity", "file transfer allowance overflow"))?;
        let memory = budget.reserve(allowance)?;
        let expected = expected.clone();
        let objects = self.clone();
        let handle = tokio::runtime::Handle::current();
        budget
            .blocking_admitted(move || {
                let _memory = memory;
                let mut file = File::open(&expected.source)?;
                if file.metadata()?.len() != expected.size {
                    return Err(source_changed());
                }
                let mut bytes = vec![0; size];
                let mut total = 0usize;
                let mut sha = sha2::Sha256::new();
                let mut md5 = md5::Md5::new();
                while total < size {
                    let end = total.saturating_add(65536).min(size);
                    let count = file.read(&mut bytes[total..end])?;
                    if count == 0 {
                        return Err(source_changed());
                    }
                    sha.update(&bytes[total..total + count]);
                    md5.update(&bytes[total..total + count]);
                    total += count;
                }
                if file.read(&mut [0; 1])? != 0
                    || format!("{:x}", sha.finalize()) != expected.sha256
                    || format!("{:x}", md5.finalize()) != expected.md5
                {
                    return Err(source_changed());
                }
                let result = handle.block_on(async {
                    objects
                        .single_put
                        .write_with(&key, bytes)
                        .if_not_exists(true)
                        .content_type(&expected.content_type)
                        .cache_control(&expected.cache_control)
                        .await
                });
                match result {
                    Ok(_) => Ok(CreateFileResult::Created),
                    Err(error)
                        if !error.is_temporary()
                            && matches!(
                                error.kind(),
                                opendal::ErrorKind::AlreadyExists
                                    | opendal::ErrorKind::ConditionNotMatch
                            ) =>
                    {
                        Ok(CreateFileResult::AlreadyExists)
                    }
                    Err(error) => Err(write_error(error)),
                }
            })
            .await
    }

    /// Streams a retained local file into a create-only remote object.
    ///
    /// Uses a single conditional `PUT` with native `Content-MD5` for files up to
    /// `PART_BYTES`, and bounded parallel multipart uploads (up to 4–8 concurrent
    /// uniform parts) for larger files. Verifies local length and BLAKE3 before
    /// closing, and checks any returned single-part or composite multipart MD5
    /// `ETag`. Admission and the file/writer live in the worker through actual
    /// completion, even if its caller is canceled. Keep the caller's runtime
    /// driving I/O. No durable partial multipart resume or automatic
    /// retransmission is provided.
    ///
    /// # Errors
    /// Refuses out-of-scope destinations, oversized transfers, changed source,
    /// exhausted capacity, conditional conflict, and unconfirmed write outcomes.
    pub async fn upload_file(
        &self,
        expected: &ObjectRef,
        source: PathBuf,
        budget: &Budget,
    ) -> Result<ObjectRef> {
        self.upload_file_checked(expected, None, source, budget)
            .await
    }

    async fn upload_file_checked(
        &self,
        expected: &ObjectRef,
        expected_sha256: Option<&str>,
        source: PathBuf,
        budget: &Budget,
    ) -> Result<ObjectRef> {
        use md5::Digest as _;
        use sha2::Sha256;

        let key = self.scope.key(&expected.path)?;
        if expected.digest.is_empty() && expected_sha256.is_none() {
            return Err(source_changed());
        }
        if let Some(sha) = expected_sha256
            && !crate::evidence::valid_sha256_hex(sha)
        {
            return Err(source_changed());
        }
        if expected.bytes > MAX_UPLOAD_BYTES {
            return Err(Error::refusal(
                "capacity",
                "remote transfer exceeds bounded part inventory",
            ));
        }
        let expected_sha256 = expected_sha256.map(str::to_owned);
        if expected.bytes <= CHUNK as u64 {
            let size = usize::try_from(expected.bytes)
                .map_err(|_| Error::refusal("capacity", "file transfer size is not addressable"))?;
            let allowance = size
                .saturating_mul(2)
                .saturating_add(UPLOAD_OVERHEAD_BYTES)
                .min(UPLOAD_ADMISSION);
            let memory = budget.reserve(allowance)?;
            let single_put = self.single_put.clone();
            let expected = expected.clone();
            let handle = tokio::runtime::Handle::current();
            return budget
                .blocking_admitted(move || {
                    let _memory = memory;
                    let mut source = File::open(source)?;
                    if source.metadata()?.len() != expected.bytes {
                        return Err(source_changed());
                    }
                    let mut bytes = vec![0; size];
                    let mut total = 0usize;
                    let mut hasher = (!expected.digest.is_empty()).then(blake3::Hasher::new);
                    let mut sha = expected_sha256.as_ref().map(|_| Sha256::new());
                    let mut md5_hasher = md5::Md5::new();
                    while total < size {
                        let end = total.saturating_add(65536).min(size);
                        let read = source.read(&mut bytes[total..end])?;
                        if read == 0 {
                            return Err(source_changed());
                        }
                        let slice = &bytes[total..total + read];
                        if let Some(blake) = hasher.as_mut() {
                            blake.update(slice);
                        }
                        if let Some(sha_hasher) = sha.as_mut() {
                            sha_hasher.update(slice);
                        }
                        md5_hasher.update(slice);
                        total += read;
                    }
                    let blake3_mismatch = hasher
                        .is_some_and(|blake| blake.finalize().to_hex().as_str() != expected.digest);
                    let sha256_mismatch = match (sha, expected_sha256.as_deref()) {
                        (Some(sha_hasher), Some(exp)) => {
                            format!("{:x}", sha_hasher.finalize()) != exp
                        }
                        _ => false,
                    };
                    if source.read(&mut [0; 1])? != 0
                        || source.metadata()?.len() != expected.bytes
                        || blake3_mismatch
                        || sha256_mismatch
                    {
                        return Err(source_changed());
                    }
                    let expected_md5 = format!("{:x}", md5_hasher.finalize());
                    let meta = handle
                        .block_on(async {
                            single_put.write_with(&key, bytes).if_not_exists(true).await
                        })
                        .map_err(write_error)?;
                    verify_single_part_etag(meta.etag(), &expected_md5)?;
                    Ok(expected)
                })
                .await;
        }
        let (part_bytes, concurrency, memory) = plan_multipart_upload(expected.bytes, budget)?;
        let operator = self.operator.clone();
        let expected = expected.clone();
        let handle = tokio::runtime::Handle::current();
        budget
            .blocking_admitted(move || {
                let _memory = memory;
                let mut source = File::open(source)?;
                if source.metadata()?.len() != expected.bytes {
                    return Err(source_changed());
                }
                handle.block_on(async {
                    let mut writer = operator
                        .writer_with(&key)
                        .if_not_exists(true)
                        .chunk(part_bytes)
                        .concurrent(concurrency)
                        .await
                        .map_err(write_error)?;
                    let mut composite_md5 = md5::Md5::new();
                    let mut part_count = 0_u64;
                    let copied = async {
                        let mut hasher = (!expected.digest.is_empty()).then(blake3::Hasher::new);
                        let mut sha = expected_sha256.as_ref().map(|_| Sha256::new());
                        let mut total = 0_u64;
                        loop {
                            let mut bytes = vec![0; part_bytes];
                            let mut filled = 0;
                            while filled < part_bytes {
                                let read = source.read(&mut bytes[filled..])?;
                                if read == 0 {
                                    break;
                                }
                                filled += read;
                            }
                            if filled == 0 {
                                break;
                            }
                            total = total
                                .checked_add(filled as u64)
                                .ok_or_else(source_changed)?;
                            if total > expected.bytes {
                                return Err(source_changed());
                            }
                            bytes.truncate(filled);
                            if let Some(blake) = hasher.as_mut() {
                                blake.update(&bytes);
                            }
                            if let Some(sha_hasher) = sha.as_mut() {
                                sha_hasher.update(&bytes);
                            }
                            composite_md5.update(md5::Md5::digest(&bytes));
                            part_count += 1;
                            writer.write(bytes).await.map_err(write_error)?;
                            tokio::task::yield_now().await;
                        }
                        let blake3_mismatch = hasher.is_some_and(|blake| {
                            blake.finalize().to_hex().as_str() != expected.digest
                        });
                        let sha256_mismatch = match (sha, expected_sha256.as_deref()) {
                            (Some(sha_hasher), Some(exp)) => {
                                format!("{:x}", sha_hasher.finalize()) != exp
                            }
                            _ => false,
                        };
                        if total != expected.bytes
                            || source.metadata()?.len() != expected.bytes
                            || blake3_mismatch
                            || sha256_mismatch
                        {
                            return Err(source_changed());
                        }
                        Ok(())
                    }
                    .await;
                    if let Err(error) = copied {
                        // Abort only this unpublished multipart attempt; never delete
                        // the destination. Failure leaves provider parts unconfirmed.
                        let _ = writer.abort().await;
                        return Err(error);
                    }
                    let meta = close_multipart_writer(writer).await?;
                    let expected_etag = format!("{:x}-{part_count}", composite_md5.finalize());
                    verify_multipart_etag(meta.etag(), &expected_etag)?;
                    Ok(expected)
                })
            })
            .await
    }

    /// Streams already-verified in-memory bytes into a create-only remote object
    /// without staging a temporary file on disk.
    pub(in crate::storage) async fn upload_bytes(
        &self,
        expected: &ObjectRef,
        bytes: Vec<u8>,
        budget: &Budget,
    ) -> Result<ObjectRef> {
        use md5::Digest as _;

        let key = self.scope.key(&expected.path)?;
        if bytes.len() as u64 != expected.bytes {
            return Err(source_changed());
        }
        if expected.bytes > MAX_UPLOAD_BYTES {
            return Err(Error::refusal(
                "capacity",
                "remote transfer exceeds bounded part inventory",
            ));
        }
        if expected.bytes <= CHUNK as u64 {
            let allowance = bytes
                .len()
                .saturating_add(UPLOAD_OVERHEAD_BYTES)
                .min(UPLOAD_ADMISSION);
            let _memory = budget.reserve(allowance)?;
            let expected_md5 = format!("{:x}", md5::Md5::digest(&bytes));
            let meta = self
                .single_put
                .write_with(&key, bytes)
                .if_not_exists(true)
                .await
                .map_err(write_error)?;
            verify_single_part_etag(meta.etag(), &expected_md5)?;
            return Ok(expected.clone());
        }
        let (part_bytes, concurrency, _memory) = plan_multipart_upload(expected.bytes, budget)?;
        let shared = bytes::Bytes::from(bytes);
        let mut writer = self
            .operator
            .writer_with(&key)
            .if_not_exists(true)
            .chunk(part_bytes)
            .concurrent(concurrency)
            .await
            .map_err(write_error)?;
        let mut composite_md5 = md5::Md5::new();
        let mut part_count = 0_u64;
        let mut offset = 0usize;
        while offset < shared.len() {
            let end = offset.saturating_add(part_bytes).min(shared.len());
            let slice = shared.slice(offset..end);
            composite_md5.update(md5::Md5::digest(&slice));
            part_count += 1;
            if let Err(error) = writer.write(slice).await.map_err(write_error) {
                let _ = writer.abort().await;
                return Err(error);
            }
            offset = end;
        }
        let meta = close_multipart_writer(writer).await?;
        let expected_etag = format!("{:x}-{part_count}", composite_md5.finalize());
        verify_multipart_etag(meta.etag(), &expected_etag)?;
        Ok(expected.clone())
    }

    /// Independently checks exact remote length and digest through one streamed range.
    ///
    /// Returns the existing reference for explicit verification or reconciliation.
    /// This full integrity pass is never implicit in ordinary table opens. Uses
    /// one range GET with no range chunking, prefetch concurrency, or collection.
    /// Hashes transport-managed Buffer slices before polling the next buffer.
    /// Admission provides a buffer allowance, not an exact transport or RSS bound.
    /// Short streams, excess bytes, and changed observed sizes refuse. Empty
    /// objects need only before/after stat and the retained empty digest.
    /// The caller keeps its runtime driving I/O through worker completion.
    ///
    /// # Errors
    /// Refuses invalid scope, capacity exhaustion, remote read failure, or mismatch.
    pub async fn verify(&self, expected: &ObjectRef, budget: &Budget) -> Result<ObjectRef> {
        let key = self.scope.key(&expected.path)?;
        let memory = budget.reserve(READ_ADMISSION)?;
        let objects = self.clone();
        let expected = expected.clone();
        let handle = tokio::runtime::Handle::current();
        budget
            .blocking_admitted(move || {
                let _memory = memory;
                let (digest, _) =
                    handle.block_on(objects.identity_by_key(&key, Some(expected.bytes)))?;
                if digest != expected.digest {
                    return Err(mismatch());
                }
                Ok(expected)
            })
            .await
    }

    // Absence is authoritative only at the first native stat. Transport/auth
    // failures and disappearance during readback never permit another write.
    pub(in crate::storage) async fn verify_if_present(
        &self,
        expected: &ObjectRef,
        budget: &Budget,
    ) -> Result<Option<ObjectRef>> {
        let key = self.scope.key(&expected.path)?;
        let memory = budget.reserve(READ_ADMISSION)?;
        let objects = self.clone();
        let expected = expected.clone();
        let handle = tokio::runtime::Handle::current();
        budget
            .blocking_admitted(move || {
                let _memory = memory;
                handle.block_on(async {
                    let metadata = match objects.operator.stat(&key).await {
                        Ok(metadata) => metadata,
                        Err(error) if error.kind() == opendal::ErrorKind::NotFound => {
                            return Ok(None);
                        }
                        Err(_) => return Err(read_error()),
                    };
                    if !metadata.is_file() {
                        return Err(mismatch());
                    }
                    let (digest, _) = objects
                        .identity_after_stat(&key, Some(expected.bytes), metadata.content_length())
                        .await?;
                    if digest != expected.digest {
                        return Err(mismatch());
                    }
                    Ok(Some(expected))
                })
            })
            .await
    }

    /// Reads an object's current size and `ETag` if present, returning `None` when absent.
    pub async fn head_etag(
        &self,
        uri: &str,
        budget: &Budget,
    ) -> Result<Option<(u64, Option<String>)>> {
        let key = self.scope.key(uri)?;
        let _memory = budget.reserve(READ_ADMISSION)?;
        match self.operator.stat(&key).await {
            Ok(meta) => {
                if !meta.is_file() {
                    return Err(mismatch());
                }
                Ok(Some((
                    meta.content_length(),
                    meta.etag().map(str::to_owned),
                )))
            }
            Err(error) if error.kind() == opendal::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(read_error()),
        }
    }

    /// Reads a bounded metadata/pointer object together with its authoritative `ETag`.
    pub async fn read_bytes_with_etag(
        &self,
        uri: &str,
        budget: &Budget,
    ) -> Result<Option<(Vec<u8>, Option<String>)>> {
        let key = self.scope.key(uri)?;
        let meta = match self.operator.stat(&key).await {
            Ok(meta) => meta,
            Err(error) if error.kind() == opendal::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(read_error()),
        };
        if !meta.is_file() {
            return Err(mismatch());
        }
        let len = meta.content_length();
        let size = usize::try_from(len).map_err(|_| {
            Error::refusal(
                "metadata_capacity",
                "remote metadata exceeds addressable memory",
            )
        })?;
        if size > budget.limits.max_metadata_bytes {
            return Err(Error::refusal(
                "metadata_capacity",
                "remote metadata exceeds configured metadata allowance",
            ));
        }
        let _memory = budget.reserve(size.saturating_mul(2).saturating_add(READ_ADMISSION))?;
        let reader = self.operator.reader(&key).await.map_err(|_| read_error())?;
        let buf = reader.read(0..len).await.map_err(|_| read_error())?;
        let bytes = buf.to_vec();
        if bytes.len() as u64 != len {
            return Err(mismatch());
        }
        Ok(Some((bytes, meta.etag().map(str::to_owned))))
    }

    /// Conditionally writes bounded pointer or metadata bytes (`If-None-Match: "*"` when
    /// `expected_etag` is `None`, or `If-Match: <etag>` when `Some`) and returns the new `ETag`.
    pub async fn put_conditional_bytes(
        &self,
        uri: &str,
        bytes: Vec<u8>,
        content_type: &str,
        cache_control: Option<&str>,
        expected_etag: Option<&str>,
        budget: &Budget,
    ) -> Result<String> {
        let key = self.scope.key(uri)?;
        if bytes.len() > budget.limits.max_metadata_bytes {
            return Err(Error::refusal(
                "capacity",
                "remote metadata exceeds configured limit",
            ));
        }
        let _memory = budget.reserve(bytes.len().saturating_mul(2).saturating_add(4096))?;
        let mut op = self
            .single_put
            .write_with(&key, bytes)
            .content_type(content_type);
        if let Some(cc) = cache_control {
            op = op.cache_control(cc);
        }
        if let Some(etag) = expected_etag {
            op = op.if_match(etag);
        } else {
            op = op.if_not_exists(true);
        }
        let meta = op.await.map_err(write_error)?;
        if let Some(etag) = meta.etag().filter(|value| !value.is_empty()) {
            return Ok(etag.to_owned());
        }
        let stat_meta = self.operator.stat(&key).await.map_err(|_| read_error())?;
        stat_meta
            .etag()
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                Error::refusal(
                    "remote_unconfirmed",
                    "conditional remote write did not return an authoritative ETag",
                )
            })
    }

    /// Checks remote object presence, file kind, byte length, and single-part MD5 `ETag` via `HEAD`.
    ///
    /// Returns `Ok(None)` when absent. When `expected_md5` is supplied and the provider
    /// returns a plain 32-hex single-part MD5 `ETag`, verifies an exact case-insensitive
    /// match; multipart (`<md5>-<parts>`) and non-MD5 `ETag`s are accepted on exact byte
    /// length so existing R2/Iceberg objects remain valid in place without retransfer.
    ///
    /// # Errors
    /// Refuses invalid scope, capacity exhaustion, remote `HEAD` failures, or size/`ETag` mismatches.
    pub async fn stat_if_present(
        &self,
        expected: &ObjectRef,
        expected_md5: Option<&str>,
        budget: &Budget,
    ) -> Result<Option<ObjectRef>> {
        let key = self.scope.key(&expected.path)?;
        let _memory = budget.reserve(READ_ADMISSION)?;
        let metadata = match self.operator.stat(&key).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == opendal::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(read_error()),
        };
        if !metadata.is_file() || metadata.content_length() != expected.bytes {
            return Err(mismatch());
        }
        if let Some(exp_md5) = expected_md5.filter(|value| is_plain_md5_hex(value)) {
            verify_single_part_etag(metadata.etag(), exp_md5)?;
        }
        Ok(Some(expected.clone()))
    }

    /// Streams an existing remote object and checks byte length, BLAKE3, and SHA-256 digests.
    pub async fn verify_if_present_with_sha256(
        &self,
        expected: &ObjectRef,
        expected_sha256: &str,
        budget: &Budget,
    ) -> Result<Option<ObjectRef>> {
        use sha2::{Digest as _, Sha256};

        let key = self.scope.key(&expected.path)?;
        let _memory = budget.reserve(READ_ADMISSION)?;
        let metadata = match self.operator.stat(&key).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == opendal::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(read_error()),
        };
        if !metadata.is_file() || metadata.content_length() != expected.bytes {
            return Err(mismatch());
        }
        let mut sha = Sha256::new();
        let mut blake = (!expected.digest.is_empty()).then(blake3::Hasher::new);
        let mut total = 0_u64;
        if expected.bytes != 0 {
            let reader = self.operator.reader(&key).await.map_err(|_| read_error())?;
            let mut stream = reader
                .into_stream(0..expected.bytes)
                .await
                .map_err(|_| read_error())?;
            while let Some(buffer) = stream.try_next().await.map_err(|_| read_error())? {
                total = total
                    .checked_add(buffer.len() as u64)
                    .ok_or_else(mismatch)?;
                if total > expected.bytes {
                    return Err(mismatch());
                }
                for slice in buffer {
                    sha.update(&slice);
                    if let Some(hasher) = blake.as_mut() {
                        hasher.update(&slice);
                    }
                }
            }
        }
        let blake3_mismatch =
            blake.is_some_and(|hasher| hasher.finalize().to_hex().as_str() != expected.digest);
        if total != expected.bytes
            || format!("{:x}", sha.finalize()) != expected_sha256
            || blake3_mismatch
        {
            return Err(mismatch());
        }
        Ok(Some(expected.clone()))
    }

    /// Idempotently creates immutable bytes on remote storage if absent.
    ///
    /// Returns `true` if uploaded fresh and `false` if already present with matching
    /// size and `ETag` metadata (verified via `HEAD` without a full-body `GET`).
    ///
    /// # Errors
    /// Refuses changed local bytes, out-of-scope URIs, size/`ETag` mismatches, or
    /// unconfirmed remote writes.
    pub async fn create_immutable_bytes_if_absent(
        &self,
        expected: &ObjectRef,
        expected_sha256: &str,
        bytes: Vec<u8>,
        content_type: &str,
        cache_control: Option<&str>,
        budget: &Budget,
    ) -> Result<bool> {
        self.create_immutable_bytes_if_absent_with_audit(
            expected,
            expected_sha256,
            bytes,
            content_type,
            cache_control,
            budget,
            false,
        )
        .await
    }

    /// Idempotently creates immutable bytes on remote storage with configurable audit mode.
    ///
    /// Checks existing keys via `HEAD` (`stat`) when `deep_audit` is `false`, or performs
    /// full-body `GET` SHA-256 and BLAKE3 verification when `deep_audit` is `true`.
    ///
    /// # Errors
    /// Refuses changed local bytes, out-of-scope URIs, metadata or digest mismatches, or
    /// unconfirmed remote writes.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors create_immutable_bytes_if_absent with an explicit deep_audit toggle"
    )]
    pub async fn create_immutable_bytes_if_absent_with_audit(
        &self,
        expected: &ObjectRef,
        expected_sha256: &str,
        bytes: Vec<u8>,
        content_type: &str,
        cache_control: Option<&str>,
        budget: &Budget,
        deep_audit: bool,
    ) -> Result<bool> {
        use md5::Digest as _;

        if bytes.len() as u64 != expected.bytes
            || crate::evidence::sha256_hex(&bytes) != expected_sha256
            || (!expected.digest.is_empty()
                && blake3::hash(&bytes).to_hex().as_str() != expected.digest)
        {
            return Err(source_changed());
        }
        let expected_md5 = format!("{:x}", md5::Md5::digest(&bytes));
        let already_present = if deep_audit {
            self.verify_if_present_with_sha256(expected, expected_sha256, budget)
                .await?
                .is_some()
        } else {
            self.stat_if_present(expected, Some(&expected_md5), budget)
                .await?
                .is_some()
        };
        if already_present {
            return Ok(false);
        }
        match self
            .put_conditional_bytes(
                &expected.path,
                bytes,
                content_type,
                cache_control,
                None,
                budget,
            )
            .await
        {
            Ok(etag) => {
                verify_single_part_etag(Some(&etag), &expected_md5)?;
                if deep_audit
                    && self
                        .verify_if_present_with_sha256(expected, expected_sha256, budget)
                        .await?
                        .is_none()
                {
                    return Err(read_error());
                }
                Ok(true)
            }
            Err(error) if matches!(error.code(), "remote_conflict" | "remote_unconfirmed") => {
                let present = if deep_audit {
                    self.verify_if_present_with_sha256(expected, expected_sha256, budget)
                        .await?
                        .is_some()
                } else {
                    self.stat_if_present(expected, Some(&expected_md5), budget)
                        .await?
                        .is_some()
                };
                if present {
                    return Ok(false);
                }
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    /// Idempotently uploads an immutable local file if absent on remote storage.
    ///
    /// Returns `true` if uploaded fresh and `false` if already present. Uses `HEAD`
    /// (`stat`) plus transport checksum/`ETag` verification without issuing full-body
    /// `GET` readbacks.
    ///
    /// # Errors
    /// Refuses out-of-scope destinations, changed local bytes, metadata mismatches, or
    /// unconfirmed remote writes.
    pub async fn upload_immutable_file_if_absent(
        &self,
        expected: &ObjectRef,
        expected_sha256: &str,
        source: PathBuf,
        budget: &Budget,
    ) -> Result<bool> {
        self.upload_immutable_file_if_absent_with_audit(
            expected,
            expected_sha256,
            None,
            source,
            budget,
            false,
        )
        .await
    }

    /// Idempotently uploads an immutable local file with configurable audit mode.
    ///
    /// When `deep_audit` is `false`, checks dedup hits, post-upload visibility, and
    /// conflict reconciliation via `HEAD` (`stat` size + single-part MD5 `ETag` when
    /// available) with zero `GET` calls. When `deep_audit` is `true`, performs full-body
    /// `GET` SHA-256 and BLAKE3 verification.
    ///
    /// # Errors
    /// Refuses out-of-scope destinations, changed local bytes, metadata or digest
    /// mismatches, or unconfirmed remote writes.
    pub async fn upload_immutable_file_if_absent_with_audit(
        &self,
        expected: &ObjectRef,
        expected_sha256: &str,
        expected_md5: Option<&str>,
        source: PathBuf,
        budget: &Budget,
        deep_audit: bool,
    ) -> Result<bool> {
        let already_present = if deep_audit {
            self.verify_if_present_with_sha256(expected, expected_sha256, budget)
                .await?
                .is_some()
        } else {
            self.stat_if_present(expected, expected_md5, budget)
                .await?
                .is_some()
        };
        if already_present {
            return Ok(false);
        }
        match self
            .upload_file_checked(expected, Some(expected_sha256), source, budget)
            .await
        {
            Ok(_) => {
                let confirmed = if deep_audit {
                    self.verify_if_present_with_sha256(expected, expected_sha256, budget)
                        .await?
                        .is_some()
                } else {
                    self.stat_if_present(expected, expected_md5, budget)
                        .await?
                        .is_some()
                };
                if !confirmed {
                    return Err(read_error());
                }
                Ok(true)
            }
            Err(error) if matches!(error.code(), "remote_conflict" | "remote_unconfirmed") => {
                let present = if deep_audit {
                    self.verify_if_present_with_sha256(expected, expected_sha256, budget)
                        .await?
                        .is_some()
                } else {
                    self.stat_if_present(expected, expected_md5, budget)
                        .await?
                        .is_some()
                };
                if present {
                    return Ok(false);
                }
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    /// Removes one verified unreferenced orphan key inside this owned remote scope.
    pub async fn delete_orphan_uri(&self, uri: &str, budget: &Budget) -> Result<bool> {
        let key = self.scope.key(uri)?;
        let _memory = budget.reserve(READ_ADMISSION)?;
        match self.operator.stat(&key).await {
            Ok(meta) => {
                if !meta.is_file() {
                    return Err(mismatch());
                }
            }
            Err(error) if error.kind() == opendal::ErrorKind::NotFound => return Ok(false),
            Err(_) => return Err(read_error()),
        }
        self.operator.delete(&key).await.map_err(|_| read_error())?;
        Ok(true)
    }

    pub(in crate::storage) fn validate_uri(path: &str) -> Result<()> {
        split_s3(path).map(|_| ())
    }

    pub(in crate::storage) fn owned_location(&self) -> String {
        self.scope.location()
    }

    pub(in crate::storage) fn validate_path(&self, path: &str) -> Result<()> {
        self.scope.key(path).map(|_| ())
    }

    pub(in crate::storage) fn validate_table_location(&self, location: &str) -> Result<()> {
        let (bucket, key) = split_s3(location)?;
        let root = self.scope.prefix.trim_end_matches('/');
        if bucket != self.scope.bucket || (key != root && !key.starts_with(&self.scope.prefix)) {
            return Err(scope_error());
        }
        Ok(())
    }

    // The caller owns one read allowance and worker for the complete pin inventory.
    // No nested admission, worker, second GET or implicit verification pass.
    pub(in crate::storage) async fn identity_admitted(
        &self,
        owner: &crate::model::Id,
        path: &str,
    ) -> Result<ObjectRef> {
        let key = self.scope.key(path)?;
        let (digest, bytes) = self.identity_by_key(&key, None).await?;
        Ok(ObjectRef {
            owner: owner.clone(),
            path: path.into(),
            digest,
            bytes,
        })
    }

    #[cfg(all(not(test), not(feature = "test-util")))]
    pub(in crate::storage) async fn stat_identity_admitted(
        &self,
        owner: &crate::model::Id,
        path: &str,
    ) -> Result<ObjectRef> {
        let key = self.scope.key(path)?;
        let bytes = self
            .operator
            .stat(&key)
            .await
            .map_err(|_| read_error())?
            .content_length();
        Ok(ObjectRef {
            owner: owner.clone(),
            path: path.into(),
            digest: blake3::hash(format!("{path}:{bytes}").as_bytes())
                .to_hex()
                .to_string(),
            bytes,
        })
    }

    // Reuse an already captured identity without rehashing unchanged bytes.
    // Configured scope is read authority; it never changes the retained owner.
    pub(in crate::storage) async fn check_available_admitted(
        &self,
        expected: &ObjectRef,
    ) -> Result<()> {
        let key = self.scope.key(&expected.path)?;
        let unavailable = || {
            Error::refusal(
                "unavailable_phase",
                "retained completion references an unavailable object",
            )
        };
        let metadata = self.operator.stat(&key).await.map_err(|_| unavailable())?;
        if !metadata.is_file() || metadata.content_length() != expected.bytes {
            return Err(unavailable());
        }
        Ok(())
    }

    // Fill the caller's admitted metadata buffer once. Hashing and parsing use
    // that same buffer, so there is no second GET or unverified substitution.
    pub(in crate::storage) async fn read_metadata_admitted(
        &self,
        expected: &ObjectRef,
        bytes: &mut [u8],
    ) -> Result<()> {
        if !self
            .read_metadata_if_present_admitted(expected, bytes)
            .await?
        {
            return Err(read_error());
        }
        Ok(())
    }

    pub(in crate::storage) async fn read_metadata_if_present_admitted(
        &self,
        expected: &ObjectRef,
        bytes: &mut [u8],
    ) -> Result<bool> {
        let key = self.scope.key(&expected.path)?;
        if bytes.len() as u64 != expected.bytes {
            return Err(mismatch());
        }
        let path = object_store::path::Path::parse(key).map_err(|_| scope_error())?;
        let options = object_store::GetOptions {
            range: (expected.bytes != 0)
                .then_some(object_store::GetRange::Bounded(0..expected.bytes)),
            ..Default::default()
        };
        let response = match self.query_store.get_opts(&path, options).await {
            Ok(response) => response,
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            Err(_) => return Err(read_error()),
        };
        // Content-Range carries the entire object's size on this same GET.
        // Check it before consuming any body or allocating a replacement buffer.
        if response.meta.size != expected.bytes || response.range != (0..expected.bytes) {
            return Err(mismatch());
        }
        Self::fill_metadata(response, bytes).await?;
        Ok(true)
    }

    // One capped GET supplies both observed object size and bytes. The caller
    // holds transport admission; observed bytes are admitted before payload allocation.
    pub(in crate::storage) async fn read_metadata_capped_admitted(
        &self,
        path: &str,
        limit: usize,
        budget: &Budget,
        memory: &mut tokio::sync::OwnedSemaphorePermit,
    ) -> Result<bytes::Bytes> {
        let key = self.scope.key(path)?;
        let path = object_store::path::Path::parse(key).map_err(|_| scope_error())?;
        let end = u64::try_from(limit)
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(mismatch)?;
        let response = self
            .query_store
            .get_opts(
                &path,
                object_store::GetOptions {
                    range: Some(object_store::GetRange::Bounded(0..end)),
                    ..Default::default()
                },
            )
            .await
            .map_err(|_| read_error())?;
        if response.meta.size > limit as u64 {
            return Err(Error::refusal(
                "metadata_capacity",
                "native metadata exceeds the configured byte limit",
            ));
        }
        if response.range != (0..response.meta.size) {
            return Err(mismatch());
        }
        memory.merge(budget.reserve(usize::try_from(response.meta.size).map_err(|_| mismatch())?)?);
        let mut bytes = vec![0; usize::try_from(response.meta.size).map_err(|_| mismatch())?];
        Self::fill_metadata(response, &mut bytes).await?;
        Ok(bytes.into())
    }
    async fn fill_metadata(response: object_store::GetResult, bytes: &mut [u8]) -> Result<()> {
        let mut total = 0usize;
        let mut stream = response.into_stream();
        while let Some(chunk) = stream.try_next().await.map_err(|_| read_error())? {
            let end = total.checked_add(chunk.len()).ok_or_else(mismatch)?;
            bytes
                .get_mut(total..end)
                .ok_or_else(mismatch)?
                .copy_from_slice(&chunk);
            total = end;
        }
        if total != bytes.len() {
            return Err(mismatch());
        }
        Ok(())
    }

    async fn identity_by_key(
        &self,
        key: &str,
        expected_bytes: Option<u64>,
    ) -> Result<(String, u64)> {
        let bytes = self
            .operator
            .stat(key)
            .await
            .map_err(|_| read_error())?
            .content_length();
        self.identity_after_stat(key, expected_bytes, bytes).await
    }

    async fn identity_after_stat(
        &self,
        key: &str,
        expected_bytes: Option<u64>,
        bytes: u64,
    ) -> Result<(String, u64)> {
        if expected_bytes.is_some_and(|expected| expected != bytes) {
            return Err(mismatch());
        }
        let mut hasher = blake3::Hasher::new();
        let mut total = 0_u64;
        if bytes != 0 {
            let reader = self.operator.reader(key).await.map_err(|_| read_error())?;
            let mut stream = reader
                .into_stream(0..bytes)
                .await
                .map_err(|_| read_error())?;
            while let Some(buffer) = stream.try_next().await.map_err(|_| read_error())? {
                total = total
                    .checked_add(buffer.len() as u64)
                    .ok_or_else(mismatch)?;
                if total > bytes {
                    return Err(mismatch());
                }
                for slice in buffer {
                    hasher.update(&slice);
                }
            }
        }
        #[cfg(any(test, feature = "test-util"))]
        if total != bytes
            || self
                .operator
                .stat(key)
                .await
                .map_err(|_| read_error())?
                .content_length()
                != bytes
        {
            return Err(mismatch());
        }
        #[cfg(all(not(test), not(feature = "test-util")))]
        if total != bytes {
            return Err(mismatch());
        }
        Ok((hasher.finalize().to_hex().to_string(), total))
    }
}

#[derive(Clone)]
struct Scope {
    bucket: String,
    prefix: String,
}

impl Scope {
    fn new(uri: &str) -> Result<Self> {
        let (bucket, key) = split_s3(uri.strip_suffix('/').unwrap_or(uri))?;
        Ok(Self {
            bucket: bucket.into(),
            prefix: format!("{key}/"),
        })
    }

    fn key(&self, uri: &str) -> Result<String> {
        let (bucket, key) = split_s3(uri)?;
        if bucket != self.bucket || !key.starts_with(&self.prefix) || key == self.prefix {
            return Err(scope_error());
        }
        Ok(key.into())
    }

    fn location(&self) -> String {
        format!("s3://{}/{}", self.bucket, self.prefix.trim_end_matches('/'))
    }
}

fn split_s3(uri: &str) -> Result<(&str, &str)> {
    let (bucket, key) = uri
        .strip_prefix("s3://")
        .and_then(|rest| rest.split_once('/'))
        .ok_or_else(scope_error)?;
    if bucket.len() < 3
        || bucket.len() > 63
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
        || !bucket
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        || !bucket
            .as_bytes()
            .last()
            .is_some_and(u8::is_ascii_alphanumeric)
        || bucket.contains("..")
        || key
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
        || key
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '%' | '?' | '#' | '\\'))
    {
        return Err(scope_error());
    }
    Ok((bucket, key))
}

fn plan_multipart_upload(
    expected_bytes: u64,
    budget: &Budget,
) -> Result<(usize, usize, tokio::sync::OwnedSemaphorePermit)> {
    if expected_bytes > MAX_UPLOAD_BYTES {
        return Err(Error::refusal(
            "capacity",
            "remote transfer exceeds bounded part inventory",
        ));
    }
    let try_plan = |part_bytes: usize,
                    concurrency: usize|
     -> Option<(usize, usize, tokio::sync::OwnedSemaphorePermit)> {
        let parts = expected_bytes.div_ceil(part_bytes as u64);
        if parts > MAX_MULTIPART_PARTS {
            return None;
        }
        let bounded = concurrency
            .min(usize::try_from(parts).unwrap_or(concurrency))
            .max(1);
        // Reserve active read buffer + WriteGenerator buffer + MultipartWriter cache +
        // `bounded` in-flight ConcurrentTasks parts when concurrent (>= 2); serial
        // uploads hold at most 3 parts (matching UPLOAD_ADMISSION).
        let extra_buffers = if bounded >= 2 { 3 } else { 2 };
        let admission = bounded
            .saturating_add(extra_buffers)
            .saturating_mul(part_bytes)
            .saturating_add(UPLOAD_OVERHEAD_BYTES);
        budget
            .reserve(admission)
            .ok()
            .map(|permit| (part_bytes, bounded, permit))
    };
    if expected_bytes >= LARGE_UPLOAD_THRESHOLD {
        if let Some(plan) = try_plan(LARGE_PART_BYTES, MAX_UPLOAD_CONCURRENCY) {
            return Ok(plan);
        }
        if let Some(plan) = try_plan(LARGE_PART_BYTES, DEFAULT_UPLOAD_CONCURRENCY) {
            return Ok(plan);
        }
        if expected_bytes > CHUNK as u64 * MAX_MULTIPART_PARTS
            && let Some(plan) = try_plan(LARGE_PART_BYTES, 1)
        {
            return Ok(plan);
        }
    }
    if expected_bytes > CHUNK as u64 * MAX_MULTIPART_PARTS {
        return Err(Error::refusal(
            "capacity",
            "remote transfer exceeds available memory for large multipart parts",
        ));
    }
    let parts = expected_bytes.div_ceil(CHUNK as u64);
    if parts >= MAX_UPLOAD_CONCURRENCY as u64
        && let Some(plan) = try_plan(CHUNK, MAX_UPLOAD_CONCURRENCY)
    {
        return Ok(plan);
    }
    if let Some(plan) = try_plan(CHUNK, DEFAULT_UPLOAD_CONCURRENCY) {
        return Ok(plan);
    }
    let memory = budget.reserve(UPLOAD_ADMISSION)?;
    Ok((CHUNK, 1, memory))
}

fn is_plain_md5_hex(value: &str) -> bool {
    value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn verify_single_part_etag(etag: Option<&str>, expected_md5: &str) -> Result<()> {
    let Some(raw) = etag.map(|value| value.trim().trim_matches('"')) else {
        return Ok(());
    };
    if is_plain_md5_hex(raw) && !raw.eq_ignore_ascii_case(expected_md5) {
        return Err(mismatch());
    }
    Ok(())
}

fn verify_multipart_etag(etag: Option<&str>, expected_multipart_etag: &str) -> Result<()> {
    let Some(raw) = etag.map(|value| value.trim().trim_matches('"')) else {
        return Ok(());
    };
    let Some((hex, count)) = raw.split_once('-') else {
        return Ok(());
    };
    if is_plain_md5_hex(hex)
        && !count.is_empty()
        && count.bytes().all(|byte| byte.is_ascii_digit())
        && !raw.eq_ignore_ascii_case(expected_multipart_etag)
    {
        return Err(mismatch());
    }
    Ok(())
}

fn config() -> Error {
    Error::refusal(
        "remote_config",
        "conditional object configuration is unsupported or incomplete",
    )
}
fn scope_error() -> Error {
    Error::refusal(
        "remote_scope",
        "destination must be a strict S3 URI within the owned prefix",
    )
}
fn source_changed() -> Error {
    Error::refusal(
        "object_changed",
        "source differs from retained object identity",
    )
}
fn mismatch() -> Error {
    Error::refusal(
        "object_changed",
        "remote object differs from retained object identity",
    )
}
fn read_error() -> Error {
    Error::refusal("remote_read", "independent remote object read failed")
}
async fn close_multipart_writer(mut writer: opendal::Writer) -> Result<opendal::Metadata> {
    match writer.close().await {
        Ok(meta) => Ok(meta),
        Err(error) => {
            if matches!(
                error.kind(),
                opendal::ErrorKind::ConditionNotMatch | opendal::ErrorKind::AlreadyExists
            ) {
                // Explicit precondition refusal proves CompleteMultipartUpload did not
                // publish our upload; abort the orphaned multipart parts cleanly. Never
                // abort on unconfirmed/timeout outcomes because completion may have committed.
                let _ = writer.abort().await;
            }
            Err(write_error(error))
        }
    }
}

fn write_error(error: opendal::Error) -> Error {
    match error.kind() {
        opendal::ErrorKind::AlreadyExists | opendal::ErrorKind::ConditionNotMatch => {
            Error::refusal(
                "remote_conflict",
                "conditional creation refused an existing or competing object",
            )
        }
        _ => Error::refusal(
            "remote_unconfirmed",
            "remote write is unconfirmed; explicitly verify retained identity before deciding whether to retry",
        ),
    }
}

#[cfg(test)]
pub(crate) mod tests;

// Rust guideline compliant 2026-02-21

#[cfg(test)]
mod removal_tests;
