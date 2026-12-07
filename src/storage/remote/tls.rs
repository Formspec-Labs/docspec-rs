//! Shared TLS root certificate configuration for remote HTTP clients.
//!
//! Every outbound TLS client in `docspec` (`reqwest`, `opendal`, `object_store`,
//! Iceberg REST catalog, Iceberg S3 `FileIO`, and external overlay HTTP fetches)
//! builds through this module so certificate verification stays strict while
//! trusting both native OS root stores and any PEM bundle named by
//! `SSL_CERT_FILE`.
//!
//! `reqwest` 0.13 with the `rustls` feature delegates verification to
//! `rustls-platform-verifier` (Apple Security.framework on macOS, CryptoAPI on
//! Windows, `rustls-native-certs` on Linux). Because Apple and Windows platform
//! verifiers ignore `SSL_CERT_FILE`, and because silently ignoring an explicitly
//! configured but broken `SSL_CERT_FILE` obscures sandbox/proxy failures across
//! all platforms, this module explicitly reads, validates, and merges
//! `SSL_CERT_FILE` into every client builder via `tls_certs_merge` /
//! `ClientOptions::with_root_certificate`. On macOS and Windows this augments
//! native OS trust anchors; on Linux `rustls-native-certs` additionally follows
//! OpenSSL `SSL_CERT_FILE`/`SSL_CERT_DIR` semantics when set and falls back to
//! OS system roots when unset. Certificate and hostname verification are never
//! weakened.
// Rust guideline compliant 2026-02-21

use crate::{Error, Result};
use object_store::ClientOptions;
use opendal::{HttpTransporter, Operator};
use opendal_http_transport_reqwest::ReqwestTransport;
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

/// Environment variable naming an optional PEM CA certificate bundle.
pub(crate) const SSL_CERT_FILE_ENV: &str = "SSL_CERT_FILE";

/// Maximum byte size accepted for an `SSL_CERT_FILE` PEM bundle.
///
/// Typical system trust bundles (for example Debian `ca-certificates.crt` or
/// macOS `/etc/ssl/cert.pem`) are ~200-400 KiB. Sixteen mebibytes leaves ample
/// room for large corporate/proxy bundles while preventing unbounded allocation
/// if `SSL_CERT_FILE` points at a non-certificate file or device such as
/// `/dev/zero`.
const MAX_SSL_CERT_FILE_BYTES: u64 = 16 << 20;

fn tls_config_error(message: impl Into<String>) -> Error {
    Error::refusal("remote_config", message)
}

fn env_ssl_cert_file() -> Option<PathBuf> {
    std::env::var_os(SSL_CERT_FILE_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn read_cert_file(path: &Path) -> Result<Vec<u8>> {
    let file = File::open(path).map_err(|error| {
        tls_config_error(format!(
            "failed to open {SSL_CERT_FILE_ENV} '{}': {error}",
            path.display()
        ))
    })?;
    let mut bytes = Vec::new();
    file.take(MAX_SSL_CERT_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| {
            tls_config_error(format!(
                "failed to read {SSL_CERT_FILE_ENV} '{}': {error}",
                path.display()
            ))
        })?;
    if bytes.len() as u64 > MAX_SSL_CERT_FILE_BYTES {
        return Err(tls_config_error(format!(
            "{SSL_CERT_FILE_ENV} '{}' exceeds maximum supported size of {} bytes",
            path.display(),
            MAX_SSL_CERT_FILE_BYTES
        )));
    }
    Ok(bytes)
}

fn load_ssl_cert_file_bytes() -> Result<Option<(PathBuf, Vec<u8>)>> {
    let Some(path) = env_ssl_cert_file() else {
        return Ok(None);
    };
    let bytes = read_cert_file(&path)?;
    Ok(Some((path, bytes)))
}

fn parse_reqwest_pem_bundle(bytes: &[u8], source: &str) -> Result<Vec<reqwest_rest::Certificate>> {
    let certs = reqwest_rest::Certificate::from_pem_bundle(bytes).map_err(|_| {
        tls_config_error(format!(
            "{SSL_CERT_FILE_ENV} '{source}' contains invalid PEM certificate data"
        ))
    })?;
    if certs.is_empty() {
        return Err(tls_config_error(format!(
            "{SSL_CERT_FILE_ENV} '{source}' contains no PEM certificates"
        )));
    }
    Ok(certs)
}

fn parse_object_store_pem_bundle(
    bytes: &[u8],
    source: &str,
) -> Result<Vec<object_store::Certificate>> {
    let certs = object_store::Certificate::from_pem_bundle(bytes).map_err(|_| {
        tls_config_error(format!(
            "{SSL_CERT_FILE_ENV} '{source}' contains invalid PEM certificate data"
        ))
    })?;
    if certs.is_empty() {
        return Err(tls_config_error(format!(
            "{SSL_CERT_FILE_ENV} '{source}' contains no PEM certificates"
        )));
    }
    Ok(certs)
}

fn client_builder_with_pem_bytes(
    pem_bundle: Option<(&str, &[u8])>,
) -> Result<reqwest_rest::ClientBuilder> {
    let mut builder = reqwest_rest::Client::builder();
    if let Some((source, bytes)) = pem_bundle {
        let certs = parse_reqwest_pem_bundle(bytes, source)?;
        // Merge custom roots alongside platform/native trust anchors without
        // disabling system roots or weakening certificate/hostname checks.
        builder = builder.tls_certs_merge(certs);
    }
    Ok(builder)
}

fn build_client_with_source(
    builder: reqwest_rest::ClientBuilder,
    ssl_cert_source: Option<&str>,
) -> Result<reqwest_rest::Client> {
    builder.build().map_err(|_| match ssl_cert_source {
        Some(source) => tls_config_error(format!(
            "native HTTP client initialization failed using {SSL_CERT_FILE_ENV} '{source}'"
        )),
        None => tls_config_error("native HTTP client initialization failed"),
    })
}

/// Returns a `reqwest` builder trusting native OS roots and `SSL_CERT_FILE`.
///
/// When `SSL_CERT_FILE` is unset or empty, only native platform root
/// certificates are used. When set and non-empty, its PEM certificates are
/// merged into the platform verifier without disabling certificate checks.
///
/// # Errors
/// Refuses unreadable, oversized, empty, or malformed `SSL_CERT_FILE` bundles.
pub(crate) fn client_builder() -> Result<reqwest_rest::ClientBuilder> {
    let loaded = load_ssl_cert_file_bytes()?;
    let pem = loaded
        .as_ref()
        .map(|(path, bytes)| (path.to_string_lossy(), bytes.as_slice()));
    client_builder_with_pem_bytes(
        pem.as_ref()
            .map(|(source, bytes)| (source.as_ref(), *bytes)),
    )
}

/// Finalizes a `reqwest` builder created by [`client_builder`].
///
/// # Errors
/// Refuses invalid TLS configuration, including malformed DER certificates in
/// `SSL_CERT_FILE`.
pub(crate) fn build_client(builder: reqwest_rest::ClientBuilder) -> Result<reqwest_rest::Client> {
    let source = env_ssl_cert_file().map(|path| path.to_string_lossy().into_owned());
    build_client_with_source(builder, source.as_deref())
}

/// Builds an OpenDAL HTTP transport honoring native OS roots and `SSL_CERT_FILE`.
///
/// # Errors
/// Refuses unreadable, oversized, empty, or malformed `SSL_CERT_FILE` bundles,
/// or HTTP client initialization failures.
pub(crate) fn opendal_http_transport() -> Result<HttpTransporter> {
    let client = build_client(client_builder()?)?;
    Ok(HttpTransporter::new(ReqwestTransport::new(client)))
}

/// Attaches DocSpec's TLS-configured HTTP transport to an OpenDAL operator.
///
/// Configures the operator to trust native OS root certificates and any PEM
/// certificates in `SSL_CERT_FILE` without weakening TLS verification.
///
/// # Errors
/// Refuses unreadable, oversized, empty, or malformed `SSL_CERT_FILE` bundles,
/// or HTTP client initialization failures.
pub fn with_tls_transport(operator: Operator) -> Result<Operator> {
    let transport = opendal_http_transport()?;
    let context = operator.base_context().with_http_transport(transport);
    Ok(operator.with_context(context))
}

fn configure_object_store_options_with_pem_bytes(
    mut options: ClientOptions,
    pem_bundle: Option<(&str, &[u8])>,
) -> Result<ClientOptions> {
    if let Some((source, bytes)) = pem_bundle {
        for cert in parse_object_store_pem_bundle(bytes, source)? {
            options = options.with_root_certificate(cert);
        }
    }
    Ok(options)
}

/// Configures `object_store` client options with `SSL_CERT_FILE` root certs.
///
/// Preserves native system certificates (`no_system_certificates` stays false)
/// and strict TLS verification (`allow_invalid_certificates` stays false).
///
/// # Errors
/// Refuses unreadable, oversized, empty, or malformed `SSL_CERT_FILE` bundles.
pub(crate) fn configure_object_store_client_options(
    options: ClientOptions,
) -> Result<ClientOptions> {
    let loaded = load_ssl_cert_file_bytes()?;
    let pem = loaded
        .as_ref()
        .map(|(path, bytes)| (path.to_string_lossy(), bytes.as_slice()));
    configure_object_store_options_with_pem_bytes(
        options,
        pem.as_ref()
            .map(|(source, bytes)| (source.as_ref(), *bytes)),
    )
}

/// Maps an `object_store` builder failure with `SSL_CERT_FILE` context when set.
pub(crate) fn object_store_build_error() -> Error {
    match env_ssl_cert_file() {
        Some(path) => tls_config_error(format!(
            "remote object client initialization failed (check {SSL_CERT_FILE_ENV} '{}')",
            path.display()
        )),
        None => tls_config_error("remote object configuration is invalid"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn pem_bundle_rejects_empty_garbage_and_truncated_pem() {
        for (label, input) in [
            ("empty", b"".as_slice()),
            ("plain text", b"not a pem certificate\n".as_slice()),
            (
                "truncated pem",
                b"-----BEGIN CERTIFICATE-----\nMIIB\n".as_slice(),
            ),
            (
                "invalid base64",
                b"-----BEGIN CERTIFICATE-----\n!!!not-base64!!!\n-----END CERTIFICATE-----\n"
                    .as_slice(),
            ),
        ] {
            let err = parse_reqwest_pem_bundle(input, label).unwrap_err();
            assert_eq!(err.code(), "remote_config", "{label}");
            assert!(
                err.to_string().contains(SSL_CERT_FILE_ENV),
                "{label}: {err}"
            );

            let os_err = parse_object_store_pem_bundle(input, label).unwrap_err();
            assert_eq!(os_err.code(), "remote_config", "{label}");
            assert!(
                os_err.to_string().contains(SSL_CERT_FILE_ENV),
                "{label}: {os_err}"
            );
        }
    }

    #[test]
    fn corrupt_der_inside_pem_framing_is_refused_at_client_build() {
        let corrupt_der_pem = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        let builder =
            client_builder_with_pem_bytes(Some(("corrupt-der.pem", corrupt_der_pem))).unwrap();
        let err = build_client_with_source(builder, Some("corrupt-der.pem")).unwrap_err();
        assert_eq!(err.code(), "remote_config");
        assert!(err.to_string().contains(SSL_CERT_FILE_ENV), "{err}");
        assert!(err.to_string().contains("corrupt-der.pem"), "{err}");
    }

    #[test]
    fn read_cert_file_rejects_missing_directory_and_oversized_file() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("does-not-exist.pem");
        let missing_err = read_cert_file(&missing).unwrap_err();
        assert_eq!(missing_err.code(), "remote_config");
        assert!(missing_err.to_string().contains(SSL_CERT_FILE_ENV));

        let dir_err = read_cert_file(dir.path()).unwrap_err();
        assert_eq!(dir_err.code(), "remote_config");
        assert!(dir_err.to_string().contains(SSL_CERT_FILE_ENV));

        let oversized = dir.path().join("oversized.pem");
        let mut file = File::create(&oversized).unwrap();
        file.set_len(MAX_SSL_CERT_FILE_BYTES + 1).unwrap();
        file.flush().unwrap();
        let size_err = read_cert_file(&oversized).unwrap_err();
        assert_eq!(size_err.code(), "remote_config");
        assert!(size_err.to_string().contains("exceeds maximum"));
    }

    #[test]
    fn client_builder_without_extra_pem_builds_cleanly() {
        let builder = client_builder_with_pem_bytes(None).unwrap();
        let _client = build_client_with_source(builder, None).unwrap();
        let _options =
            configure_object_store_options_with_pem_bytes(ClientOptions::new(), None).unwrap();
    }
}
