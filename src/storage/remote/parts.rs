//! Fixed-size S3 Iceberg storage using DocSpec's TLS-configured OpenDAL transport.
//!
//! Cloudflare R2 refuses a multipart upload whose non-trailing parts differ
//! in length ("InvalidPart: All non-trailing parts must have the same
//! length"). Upstream `iceberg-storage-opendal` opens each S3 operator via
//! OpenDAL's process-global default transport, which ignores `SSL_CERT_FILE`
//! on Apple/Windows platform verifiers. This storage factory owns S3 `FileIO`
//! operator construction so every Iceberg read and write uses both fixed
//! [`PART_BYTES`] multipart chunks and [`super::tls::opendal_http_transport`].
// Rust guideline compliant 2026-02-21

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, stream::BoxStream};
use iceberg::{
    Error, ErrorKind, Result,
    io::{
        CLIENT_REGION, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, S3_ACCESS_KEY_ID,
        S3_ALLOW_ANONYMOUS, S3_ASSUME_ROLE_ARN, S3_ASSUME_ROLE_EXTERNAL_ID,
        S3_ASSUME_ROLE_SESSION_NAME, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT,
        S3_PATH_STYLE_ACCESS, S3_REGION, S3_RETRY_MAX_WAIT_MS, S3_RETRY_MIN_WAIT_MS,
        S3_RETRY_NUM_RETRIES, S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN, S3_SSE_KEY, S3_SSE_MD5,
        S3_SSE_TYPE, Storage, StorageConfig, StorageFactory,
    },
};
use opendal::{
    Configurator, HttpTransporter, Operator,
    layers::{RetryLayer, TimeoutLayer},
    options::WriteOptions,
    services::S3Config,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, hash_map::Entry},
    fmt,
    num::NonZeroU64,
    sync::Arc,
    time::Duration,
};
use url::Url;

/// Part size for every S3 multipart write: FileIO writers and `upload_file`.
///
/// S3 allows at most 10,000 parts, so this also bounds one object's size.
pub(crate) const PART_BYTES: usize = 8 << 20;

const OPENDAL_IO_TIMEOUT_MS: &str = "opendal.io-timeout-ms";
const OPENDAL_RETRY_NUM_RETRIES: &str = "opendal.retry.num-retries";
const OPENDAL_RETRY_MIN_WAIT_MS: &str = "opendal.retry.min-wait-ms";
const OPENDAL_RETRY_MAX_WAIT_MS: &str = "opendal.retry.max-wait-ms";

/// Matches upstream OpenDAL `TimeoutLayer` and `iceberg-storage-opendal` default (10 seconds).
const DEFAULT_IO_TIMEOUT_MS: NonZeroU64 = NonZeroU64::new(10_000).unwrap();

/// Builds OpenDAL S3 storage with fixed-size parts and DocSpec TLS roots.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct FixedPartS3;

#[typetag::serde(name = "DocspecFixedPartS3")]
impl StorageFactory for FixedPartS3 {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        let props = config.props();
        let client_config = ClientResilienceConfig::from_properties(props)?;
        let s3_config = Arc::new(parse_s3_config(props)?);
        let transport = super::tls::opendal_http_transport()
            .map_err(|err| Error::new(ErrorKind::DataInvalid, err.to_string()))?;
        Ok(Arc::new(FixedPartS3Storage {
            config: s3_config,
            client_config,
            transport: Some(transport),
        }))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
struct ClientResilienceConfig {
    io_timeout_ms: NonZeroU64,
    retry_num_retries: Option<usize>,
    retry_min_wait_ms: Option<NonZeroU64>,
    retry_max_wait_ms: Option<NonZeroU64>,
}

impl Default for ClientResilienceConfig {
    fn default() -> Self {
        Self {
            io_timeout_ms: DEFAULT_IO_TIMEOUT_MS,
            retry_num_retries: None,
            retry_min_wait_ms: None,
            retry_max_wait_ms: None,
        }
    }
}

impl ClientResilienceConfig {
    fn from_properties(props: &HashMap<String, String>) -> Result<Self> {
        let io_timeout_ms = match props.get(OPENDAL_IO_TIMEOUT_MS) {
            Some(value) => parse_positive_ms(OPENDAL_IO_TIMEOUT_MS, value)?,
            None => DEFAULT_IO_TIMEOUT_MS,
        };
        let retry_num_retries = parse_optional_usize(props, S3_RETRY_NUM_RETRIES)?
            .or(parse_optional_usize(props, OPENDAL_RETRY_NUM_RETRIES)?);
        let retry_min_wait_ms = parse_optional_positive_ms(props, S3_RETRY_MIN_WAIT_MS)?.or(
            parse_optional_positive_ms(props, OPENDAL_RETRY_MIN_WAIT_MS)?,
        );
        let retry_max_wait_ms = parse_optional_positive_ms(props, S3_RETRY_MAX_WAIT_MS)?.or(
            parse_optional_positive_ms(props, OPENDAL_RETRY_MAX_WAIT_MS)?,
        );
        Ok(Self {
            io_timeout_ms,
            retry_num_retries,
            retry_min_wait_ms,
            retry_max_wait_ms,
        })
    }

    fn io_timeout(&self) -> Duration {
        Duration::from_millis(self.io_timeout_ms.get())
    }

    fn retry_layer(&self) -> RetryLayer {
        let mut layer = RetryLayer::new();
        if self.retry_num_retries.is_none()
            && self.retry_min_wait_ms.is_none()
            && self.retry_max_wait_ms.is_none()
        {
            return layer;
        }
        if let Some(times) = self.retry_num_retries {
            layer = layer.with_max_times(times);
        }
        if let Some(ms) = self.retry_min_wait_ms {
            layer = layer.with_min_delay(Duration::from_millis(ms.get()));
        }
        if let Some(ms) = self.retry_max_wait_ms {
            layer = layer.with_max_delay(Duration::from_millis(ms.get()));
        }
        layer.with_jitter()
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct FixedPartS3Storage {
    config: Arc<S3Config>,
    #[serde(default)]
    client_config: ClientResilienceConfig,
    #[serde(skip)]
    transport: Option<HttpTransporter>,
}

impl fmt::Debug for FixedPartS3Storage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // S3Config contains credentials; never expose them in Debug output.
        f.debug_struct("FixedPartS3Storage").finish_non_exhaustive()
    }
}

impl FixedPartS3Storage {
    fn create_operator<'a>(&self, path: &'a str) -> Result<(Operator, &'a str)> {
        let (bucket, relative_path) = split_s3_path(path)?;
        let builder = self.config.as_ref().clone().into_builder().bucket(bucket);
        let transport = match &self.transport {
            Some(transport) => transport.clone(),
            None => super::tls::opendal_http_transport()
                .map_err(|err| Error::new(ErrorKind::DataInvalid, err.to_string()))?,
        };
        let operator = Operator::new(builder).map_err(from_opendal_error)?;
        let context = operator.base_context().with_http_transport(transport);
        // TimeoutLayer stays inside RetryLayer so each attempt is independently bounded.
        let operator = operator
            .with_context(context)
            .layer(TimeoutLayer::new().with_io_timeout(self.client_config.io_timeout()))
            .layer(self.client_config.retry_layer());
        Ok((operator, relative_path))
    }

    fn write_options() -> WriteOptions {
        WriteOptions {
            chunk: Some(PART_BYTES),
            ..WriteOptions::default()
        }
    }
}

#[typetag::serde(name = "DocspecFixedPartS3Storage")]
#[async_trait]
impl Storage for FixedPartS3Storage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let (op, relative_path) = self.create_operator(path)?;
        op.exists(relative_path).await.map_err(from_opendal_error)
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let (op, relative_path) = self.create_operator(path)?;
        let meta = op.stat(relative_path).await.map_err(from_opendal_error)?;
        Ok(FileMetadata {
            size: meta.content_length(),
        })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let (op, relative_path) = self.create_operator(path)?;
        Ok(op
            .read(relative_path)
            .await
            .map_err(from_opendal_error)?
            .to_bytes())
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let (op, relative_path) = self.create_operator(path)?;
        Ok(Box::new(S3FileReader(
            op.reader(relative_path).await.map_err(from_opendal_error)?,
        )))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let (op, relative_path) = self.create_operator(path)?;
        op.write_options(relative_path, bs, Self::write_options())
            .await
            .map_err(from_opendal_error)?;
        Ok(())
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let (op, relative_path) = self.create_operator(path)?;
        Ok(Box::new(S3FileWriter {
            inner: op
                .writer_options(relative_path, Self::write_options())
                .await
                .map_err(from_opendal_error)?,
            bytes_written: 0,
        }))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let (op, relative_path) = self.create_operator(path)?;
        op.delete(relative_path).await.map_err(from_opendal_error)
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let (op, relative_path) = self.create_operator(path)?;
        let target = if relative_path.ends_with('/') {
            relative_path.to_owned()
        } else {
            format!("{relative_path}/")
        };
        op.delete_with(&target)
            .recursive(true)
            .await
            .map_err(from_opendal_error)
    }

    async fn delete_stream(&self, mut paths: BoxStream<'static, String>) -> Result<()> {
        let mut deleters: HashMap<String, opendal::Deleter> = HashMap::new();
        while let Some(path) = paths.next().await {
            let (bucket, relative_path) = split_s3_path(&path)?;
            let relative_path = relative_path.to_owned();
            let deleter = match deleters.entry(bucket.to_owned()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let (op, _) = self.create_operator(&path)?;
                    let deleter = op.deleter().await.map_err(from_opendal_error)?;
                    entry.insert(deleter)
                }
            };
            deleter
                .delete(relative_path)
                .await
                .map_err(from_opendal_error)?;
        }
        for (_, mut deleter) in deleters {
            deleter.close().await.map_err(from_opendal_error)?;
        }
        Ok(())
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
}

struct S3FileReader(opendal::Reader);

#[async_trait]
impl FileRead for S3FileReader {
    async fn read(&self, range: std::ops::Range<u64>) -> Result<Bytes> {
        Ok(self
            .0
            .read(range)
            .await
            .map_err(from_opendal_error)?
            .to_bytes())
    }
}

struct S3FileWriter {
    inner: opendal::Writer,
    bytes_written: u64,
}

#[async_trait]
impl FileWrite for S3FileWriter {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        let len = bs.len() as u64;
        self.inner.write(bs).await.map_err(from_opendal_error)?;
        self.bytes_written += len;
        Ok(())
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        let metadata = self.inner.close().await.map_err(from_opendal_error)?;
        let reported_size = metadata.content_length();
        if reported_size != 0 && reported_size != self.bytes_written {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "Wrote {} bytes but storage reports {reported_size}",
                    self.bytes_written
                ),
            ));
        }
        Ok(FileMetadata {
            size: self.bytes_written,
        })
    }
}

fn split_s3_path(path: &str) -> Result<(&str, &str)> {
    let url = Url::parse(path).map_err(|err| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid s3 url: {path}: {err}"),
        )
    })?;
    let bucket = url.host_str().ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid s3 url: {path}, missing bucket"),
        )
    })?;
    let prefix = format!("{}://{bucket}/", url.scheme());
    let relative = path.strip_prefix(&prefix).ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid s3 url: {path}, should start with {prefix}"),
        )
    })?;
    let host_offset = url.scheme().len() + "://".len();
    let bucket_slice = &path[host_offset..host_offset + bucket.len()];
    Ok((bucket_slice, relative))
}

fn is_truthy(value: &str) -> bool {
    matches!(
        value.to_ascii_lowercase().as_str(),
        "true" | "t" | "1" | "on"
    )
}

fn parse_positive_ms(key: &str, value: &str) -> Result<NonZeroU64> {
    value.parse().map_err(|error| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid {key}: expected a positive integer number of milliseconds"),
        )
        .with_source(error)
    })
}

fn parse_optional_positive_ms(
    props: &HashMap<String, String>,
    key: &str,
) -> Result<Option<NonZeroU64>> {
    props
        .get(key)
        .map(|value| parse_positive_ms(key, value))
        .transpose()
}

fn parse_optional_usize(props: &HashMap<String, String>, key: &str) -> Result<Option<usize>> {
    props
        .get(key)
        .map(|value| {
            value.parse::<usize>().map_err(|error| {
                Error::new(
                    ErrorKind::DataInvalid,
                    format!("Invalid {key}: expected a non-negative integer"),
                )
                .with_source(error)
            })
        })
        .transpose()
}

fn parse_s3_config(props: &HashMap<String, String>) -> Result<S3Config> {
    let mut cfg = S3Config::default();
    // Match Iceberg S3FileIOProperties.PATH_STYLE_ACCESS_DEFAULT = false.
    cfg.enable_virtual_host_style = true;
    if let Some(endpoint) = props.get(S3_ENDPOINT) {
        cfg.endpoint = Some(endpoint.clone());
    }
    if let Some(access_key_id) = props.get(S3_ACCESS_KEY_ID) {
        cfg.access_key_id = Some(access_key_id.clone());
    }
    if let Some(secret_access_key) = props.get(S3_SECRET_ACCESS_KEY) {
        cfg.secret_access_key = Some(secret_access_key.clone());
    }
    if let Some(session_token) = props.get(S3_SESSION_TOKEN) {
        cfg.session_token = Some(session_token.clone());
    }
    if let Some(region) = props.get(S3_REGION) {
        cfg.region = Some(region.clone());
    }
    if let Some(region) = props.get(CLIENT_REGION) {
        cfg.region = Some(region.clone());
    }
    if let Some(path_style_access) = props.get(S3_PATH_STYLE_ACCESS) {
        cfg.enable_virtual_host_style = !is_truthy(path_style_access);
    }
    if let Some(arn) = props.get(S3_ASSUME_ROLE_ARN) {
        cfg.role_arn = Some(arn.clone());
    }
    if let Some(external_id) = props.get(S3_ASSUME_ROLE_EXTERNAL_ID) {
        cfg.external_id = Some(external_id.clone());
    }
    if let Some(session_name) = props.get(S3_ASSUME_ROLE_SESSION_NAME) {
        cfg.role_session_name = Some(session_name.clone());
    }
    if let Some(sse_type) = props.get(S3_SSE_TYPE) {
        match sse_type.to_ascii_lowercase().as_str() {
            "none" => {}
            "s3" => {
                cfg.server_side_encryption = Some("AES256".to_owned());
            }
            "kms" => {
                cfg.server_side_encryption = Some("aws:kms".to_owned());
                cfg.server_side_encryption_aws_kms_key_id = props.get(S3_SSE_KEY).cloned();
            }
            "custom" => {
                cfg.server_side_encryption_customer_algorithm = Some("AES256".to_owned());
                cfg.server_side_encryption_customer_key = props.get(S3_SSE_KEY).cloned();
                cfg.server_side_encryption_customer_key_md5 = props.get(S3_SSE_MD5).cloned();
            }
            _ => {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "Invalid {S3_SSE_TYPE}: {sse_type}. Expected one of (custom, kms, s3, none)"
                    ),
                ));
            }
        }
    }
    if props
        .get(S3_ALLOW_ANONYMOUS)
        .is_some_and(|value| is_truthy(value))
    {
        cfg.skip_signature = true;
    }
    if props
        .get(S3_DISABLE_EC2_METADATA)
        .is_some_and(|value| is_truthy(value))
    {
        cfg.disable_ec2_metadata = true;
    }
    if props
        .get(S3_DISABLE_CONFIG_LOAD)
        .is_some_and(|value| is_truthy(value))
    {
        cfg.disable_config_load = true;
    }
    Ok(cfg)
}

fn from_opendal_error(error: opendal::Error) -> Error {
    Error::new(ErrorKind::Unexpected, "Failure in doing io operation").with_source(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_s3_config_preserves_iceberg_defaults_and_redacts_debug() {
        let default_cfg = parse_s3_config(&HashMap::new()).unwrap();
        assert!(default_cfg.enable_virtual_host_style);

        let props = HashMap::from([
            (S3_ENDPOINT.to_owned(), "https://s3.invalid".to_owned()),
            (S3_REGION.to_owned(), "auto".to_owned()),
            (S3_PATH_STYLE_ACCESS.to_owned(), "true".to_owned()),
            (
                S3_ACCESS_KEY_ID.to_owned(),
                "dummy-access-must-not-leak".to_owned(),
            ),
            (
                S3_SECRET_ACCESS_KEY.to_owned(),
                "dummy-secret-must-not-leak".to_owned(),
            ),
            (
                S3_SESSION_TOKEN.to_owned(),
                "dummy-token-must-not-leak".to_owned(),
            ),
            (OPENDAL_IO_TIMEOUT_MS.to_owned(), "45000".to_owned()),
            (OPENDAL_RETRY_NUM_RETRIES.to_owned(), "2".to_owned()),
            (S3_RETRY_NUM_RETRIES.to_owned(), "5".to_owned()),
        ]);
        let cfg = parse_s3_config(&props).unwrap();
        assert!(!cfg.enable_virtual_host_style);

        let resilience = ClientResilienceConfig::from_properties(&props).unwrap();
        assert_eq!(resilience.io_timeout(), Duration::from_secs(45));
        assert_eq!(resilience.retry_num_retries, Some(5));

        let storage = FixedPartS3Storage {
            config: Arc::new(cfg),
            client_config: resilience,
            transport: None,
        };
        let rendered = format!("{storage:?}");
        assert!(rendered.contains("FixedPartS3Storage"));
        assert!(!rendered.contains("dummy-access"));
        assert!(!rendered.contains("dummy-secret"));
        assert!(!rendered.contains("dummy-token"));
    }

    #[test]
    fn split_s3_path_validates_scheme_bucket_and_relative_key() {
        assert_eq!(
            split_s3_path("s3://my-bucket/dir/file.parquet").unwrap(),
            ("my-bucket", "dir/file.parquet")
        );
        assert_eq!(
            split_s3_path("r2://my-bucket/nested/meta.json").unwrap(),
            ("my-bucket", "nested/meta.json")
        );
        assert!(split_s3_path("not-a-url").is_err());
        assert!(split_s3_path("s3:///missing-bucket").is_err());
    }

    #[test]
    fn parse_s3_config_handles_sse_variants_and_client_region_override() {
        let s3_only_region = parse_s3_config(&HashMap::from([
            (S3_REGION.to_owned(), "us-east-1".to_owned()),
            (S3_SSE_TYPE.to_owned(), "none".to_owned()),
        ]))
        .unwrap();
        assert_eq!(s3_only_region.region.as_deref(), Some("us-east-1"));
        assert!(s3_only_region.server_side_encryption.is_none());

        let client_overrides = parse_s3_config(&HashMap::from([
            (S3_REGION.to_owned(), "us-east-1".to_owned()),
            (CLIENT_REGION.to_owned(), "eu-west-1".to_owned()),
            (S3_SSE_TYPE.to_owned(), "s3".to_owned()),
        ]))
        .unwrap();
        assert_eq!(client_overrides.region.as_deref(), Some("eu-west-1"));
        assert_eq!(
            client_overrides.server_side_encryption.as_deref(),
            Some("AES256")
        );

        let kms = parse_s3_config(&HashMap::from([
            (S3_SSE_TYPE.to_owned(), "kms".to_owned()),
            (S3_SSE_KEY.to_owned(), "kms-key-id".to_owned()),
        ]))
        .unwrap();
        assert_eq!(kms.server_side_encryption.as_deref(), Some("aws:kms"));
        assert_eq!(
            kms.server_side_encryption_aws_kms_key_id.as_deref(),
            Some("kms-key-id")
        );

        let custom = parse_s3_config(&HashMap::from([
            (S3_SSE_TYPE.to_owned(), "custom".to_owned()),
            (S3_SSE_KEY.to_owned(), "customer-key".to_owned()),
            (S3_SSE_MD5.to_owned(), "customer-md5".to_owned()),
        ]))
        .unwrap();
        assert_eq!(
            custom.server_side_encryption_customer_algorithm.as_deref(),
            Some("AES256")
        );
        assert_eq!(
            custom.server_side_encryption_customer_key.as_deref(),
            Some("customer-key")
        );
        assert_eq!(
            custom.server_side_encryption_customer_key_md5.as_deref(),
            Some("customer-md5")
        );

        let invalid = parse_s3_config(&HashMap::from([(
            S3_SSE_TYPE.to_owned(),
            "unsupported".to_owned(),
        )]))
        .unwrap_err();
        assert_eq!(invalid.kind(), ErrorKind::DataInvalid);
        assert!(invalid.to_string().contains(S3_SSE_TYPE));
    }

    #[test]
    fn client_resilience_config_rejects_invalid_values() {
        for (key, value) in [
            (OPENDAL_IO_TIMEOUT_MS, "0"),
            (OPENDAL_IO_TIMEOUT_MS, "-1"),
            (OPENDAL_IO_TIMEOUT_MS, "abc"),
            (OPENDAL_IO_TIMEOUT_MS, ""),
            (OPENDAL_RETRY_NUM_RETRIES, "-1"),
            (OPENDAL_RETRY_NUM_RETRIES, "abc"),
            (S3_RETRY_NUM_RETRIES, "-1"),
            (S3_RETRY_NUM_RETRIES, "abc"),
            (OPENDAL_RETRY_MIN_WAIT_MS, "0"),
            (OPENDAL_RETRY_MIN_WAIT_MS, "abc"),
            (S3_RETRY_MIN_WAIT_MS, "0"),
            (OPENDAL_RETRY_MAX_WAIT_MS, "0"),
            (S3_RETRY_MAX_WAIT_MS, "0"),
            (S3_RETRY_MAX_WAIT_MS, "12.5"),
        ] {
            let err = ClientResilienceConfig::from_properties(&HashMap::from([(
                key.to_owned(),
                value.to_owned(),
            )]))
            .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::DataInvalid, "{key}={value}");
            assert!(err.to_string().contains(key), "{key}={value}: {err}");
        }
    }
}
