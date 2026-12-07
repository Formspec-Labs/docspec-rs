//! Shared TLS root certificate configuration for remote HTTP clients.
//!
//! Every outbound TLS client in `docspec` (`reqwest`, `opendal`, `object_store`,
//! Iceberg REST catalog, Iceberg S3 `FileIO`, `SnapshotSource`, and external
//! overlay HTTP fetches) builds through this module so certificate verification
//! stays strict while trusting both native OS root stores and any PEM bundle
//! named by `SSL_CERT_FILE`.
//!
//! `reqwest` 0.13 with the `rustls` feature delegates verification to
//! `rustls-platform-verifier` (Apple Security.framework on macOS, CryptoAPI on
//! Windows, `rustls-native-certs` on non-Apple Unix/Linux). Two platform
//! behaviors require explicit handling here:
//!
//! - Apple and Windows platform verifiers ignore `SSL_CERT_FILE`, so any
//!   non-empty `SSL_CERT_FILE` is read, strictly validated, and merged via
//!   `tls_certs_merge` / `ClientOptions::with_root_certificate`.
//! - On non-Apple, non-Android Unix (including Linux), `rustls-native-certs`
//!   skips distro OS root stores whenever `SSL_CERT_FILE` is present in the
//!   environment—even when `SSL_CERT_FILE=""` (causing `ENOENT` and an empty
//!   root store) or when `SSL_CERT_FILE` holds only a sandbox proxy CA (dropping
//!   public OS roots for direct / `NO_PROXY` hosts). Whenever `SSL_CERT_FILE` is
//!   present on those platforms, this module also loads and pre-validates OS
//!   system root certificates from standard distro CA bundle paths and merges
//!   them alongside any strictly validated `SSL_CERT_FILE` certificates.
//!
//! Certificate and hostname verification are never weakened.
// Rust guideline compliant 2026-02-21

use crate::{Error, Result};
use object_store::ClientOptions;
use opendal::{HttpTransporter, Operator};
use opendal_http_transport_reqwest::ReqwestTransport;
#[cfg(any(
    test,
    all(unix, not(target_vendor = "apple"), not(target_os = "android"))
))]
use rustls::RootCertStore;
use rustls_pki_types::{CertificateDer, pem::PemObject};
use std::{
    collections::HashSet,
    ffi::OsStr,
    fs::File,
    io::{BufReader, Read},
    path::{Path, PathBuf},
};

/// Environment variable naming an optional PEM CA certificate bundle.
pub(crate) const SSL_CERT_FILE_ENV: &str = "SSL_CERT_FILE";

/// Maximum byte size accepted for an `SSL_CERT_FILE` or system CA PEM bundle.
///
/// Typical system trust bundles (for example Debian `ca-certificates.crt` or
/// macOS `/etc/ssl/cert.pem`) are ~200-400 KiB. Sixteen mebibytes leaves ample
/// room for large corporate/proxy bundles while preventing unbounded allocation
/// if `SSL_CERT_FILE` points at a non-certificate file or device such as
/// `/dev/zero`.
const MAX_SSL_CERT_FILE_BYTES: u64 = 16 << 20;

/// Standard non-Apple Unix CA bundle file paths, matching `openssl-probe`.
///
/// Probed directly rather than via `openssl_probe::probe()` because
/// `openssl-probe` short-circuits `cert_file` when `SSL_CERT_FILE` exists.
#[cfg(target_os = "linux")]
const UNIX_SYSTEM_CERT_FILES: &[&str] = &[
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/ca-bundle.pem",
    "/etc/pki/tls/cacert.pem",
    "/etc/ssl/cert.pem",
    "/opt/etc/ssl/certs/ca-certificates.crt",
    "/etc/ssl/certs/cacert.pem",
];

#[cfg(target_os = "freebsd")]
const UNIX_SYSTEM_CERT_FILES: &[&str] = &["/usr/local/etc/ssl/cert.pem"];

#[cfg(target_os = "dragonfly")]
const UNIX_SYSTEM_CERT_FILES: &[&str] = &["/usr/local/share/certs/ca-root-nss.crt"];

#[cfg(target_os = "netbsd")]
const UNIX_SYSTEM_CERT_FILES: &[&str] = &["/etc/openssl/certs/ca-certificates.crt"];

#[cfg(target_os = "openbsd")]
const UNIX_SYSTEM_CERT_FILES: &[&str] = &["/etc/ssl/cert.pem"];

#[cfg(any(target_os = "solaris", target_os = "illumos"))]
const UNIX_SYSTEM_CERT_FILES: &[&str] = &["/etc/ssl/cacert.pem", "/etc/certs/ca-certificates.crt"];

#[cfg(all(
    unix,
    not(target_vendor = "apple"),
    not(target_os = "android"),
    not(target_os = "linux"),
    not(target_os = "freebsd"),
    not(target_os = "dragonfly"),
    not(target_os = "netbsd"),
    not(target_os = "openbsd"),
    not(target_os = "solaris"),
    not(target_os = "illumos"),
))]
const UNIX_SYSTEM_CERT_FILES: &[&str] = &["/etc/ssl/certs/ca-certificates.crt"];

/// Standard non-Apple Unix CA certificate directories, matching `openssl-probe`.
#[cfg(target_os = "linux")]
const UNIX_SYSTEM_CERT_DIRS: &[&str] = &[
    "/etc/ssl/certs",
    "/etc/pki/tls/certs",
    "/etc/security/certificates",
];

#[cfg(target_os = "freebsd")]
const UNIX_SYSTEM_CERT_DIRS: &[&str] = &["/etc/ssl/certs", "/usr/local/share/certs"];

#[cfg(target_os = "netbsd")]
const UNIX_SYSTEM_CERT_DIRS: &[&str] = &["/etc/openssl/certs"];

#[cfg(any(target_os = "solaris", target_os = "illumos"))]
const UNIX_SYSTEM_CERT_DIRS: &[&str] = &["/etc/certs/CA"];

#[cfg(target_os = "aix")]
const UNIX_SYSTEM_CERT_DIRS: &[&str] = &["/var/ssl/certs"];

#[cfg(all(
    unix,
    not(target_vendor = "apple"),
    not(target_os = "android"),
    not(target_os = "linux"),
    not(target_os = "freebsd"),
    not(target_os = "netbsd"),
    not(target_os = "solaris"),
    not(target_os = "illumos"),
    not(target_os = "aix"),
))]
const UNIX_SYSTEM_CERT_DIRS: &[&str] = &["/etc/ssl/certs"];

const MERGE_UNIX_SYSTEM_ROOTS_ON_ENV: bool = cfg!(all(
    unix,
    not(target_vendor = "apple"),
    not(target_os = "android")
));

fn tls_config_error(message: impl Into<String>) -> Error {
    Error::refusal("remote_config", message)
}

fn env_ssl_cert_file() -> Option<PathBuf> {
    std::env::var_os(SSL_CERT_FILE_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn read_bounded_file(path: &Path) -> std::result::Result<Vec<u8>, ReadBoundedError> {
    let file = File::open(path).map_err(ReadBoundedError::Open)?;
    let mut bytes = Vec::new();
    file.take(MAX_SSL_CERT_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(ReadBoundedError::Read)?;
    if bytes.len() as u64 > MAX_SSL_CERT_FILE_BYTES {
        return Err(ReadBoundedError::Oversized);
    }
    Ok(bytes)
}

enum ReadBoundedError {
    Open(std::io::Error),
    Read(std::io::Error),
    Oversized,
}

fn read_cert_file(path: &Path) -> Result<Vec<u8>> {
    read_bounded_file(path).map_err(|error| match error {
        ReadBoundedError::Open(err) => tls_config_error(format!(
            "failed to open {SSL_CERT_FILE_ENV} '{}': {err}",
            path.display()
        )),
        ReadBoundedError::Read(err) => tls_config_error(format!(
            "failed to read {SSL_CERT_FILE_ENV} '{}': {err}",
            path.display()
        )),
        ReadBoundedError::Oversized => tls_config_error(format!(
            "{SSL_CERT_FILE_ENV} '{}' exceeds maximum supported size of {} bytes",
            path.display(),
            MAX_SSL_CERT_FILE_BYTES
        )),
    })
}

/// Strictly parses a user-supplied PEM bundle into DER certificate payloads.
///
/// Fails closed on malformed PEM syntax or bundles containing zero
/// `CERTIFICATE` blocks. DER structure validation is enforced strictly when
/// building the TLS verifier so malformed DER inside PEM framing also fails.
fn parse_strict_pem_ders(bytes: &[u8], source: &str) -> Result<Vec<Vec<u8>>> {
    let mut reader = BufReader::new(bytes);
    let mut ders = Vec::new();
    for item in CertificateDer::pem_reader_iter(&mut reader) {
        let cert = item.map_err(|_| {
            tls_config_error(format!(
                "{SSL_CERT_FILE_ENV} '{source}' contains invalid PEM certificate data"
            ))
        })?;
        ders.push(cert.as_ref().to_vec());
    }
    if ders.is_empty() {
        return Err(tls_config_error(format!(
            "{SSL_CERT_FILE_ENV} '{source}' contains no PEM certificates"
        )));
    }
    Ok(ders)
}

/// Tolerantly extracts and pre-validates DER certs from an OS distro PEM file.
///
/// `rustls-platform-verifier`'s non-Apple Unix verifier inserts extra roots via
/// strict `RootCertStore::add(cert)?`, which aborts on a single legacy or
/// unparsable distro certificate. Filtering through `RootCertStore::add` here
/// matches `add_parsable_certificates` while keeping every valid OS root.
#[cfg(any(
    test,
    all(unix, not(target_vendor = "apple"), not(target_os = "android"))
))]
fn append_valid_system_pem_ders(
    bytes: &[u8],
    out: &mut Vec<Vec<u8>>,
    seen: &mut HashSet<Vec<u8>>,
    validator: &mut RootCertStore,
) {
    let mut reader = BufReader::new(bytes);
    for item in CertificateDer::pem_reader_iter(&mut reader) {
        let Ok(cert) = item else {
            continue;
        };
        let raw = cert.as_ref().to_vec();
        if seen.contains(&raw) {
            continue;
        }
        if validator.add(cert).is_ok() {
            seen.insert(raw.clone());
            out.push(raw);
        }
    }
}

/// Loads deduplicated, `rustls`-valid OS system root certs from candidate paths.
///
/// Reads the first existing readable bundle file in `file_candidates` and then
/// scans regular files (following symlinks) in `dir_candidates`, skipping any
/// canonicalized path already loaded as the bundle file as well as unreadable,
/// oversized, or malformed distro entries.
#[cfg(any(
    test,
    all(unix, not(target_vendor = "apple"), not(target_os = "android"))
))]
fn load_system_certs_from_candidates(
    file_candidates: &[&Path],
    dir_candidates: &[&Path],
) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut seen_ders = HashSet::new();
    let mut seen_files = HashSet::new();
    let mut validator = RootCertStore::empty();

    for &candidate in file_candidates {
        if let Ok(bytes) = read_bounded_file(candidate) {
            if let Ok(canonical) = std::fs::canonicalize(candidate) {
                seen_files.insert(canonical);
            }
            append_valid_system_pem_ders(&bytes, &mut out, &mut seen_ders, &mut validator);
            break;
        }
    }

    for &dir in dir_candidates {
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            // Follow symlinks (for example `openssl rehash` links) and skip dangling links.
            let Ok(meta) = std::fs::metadata(&path) else {
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            if let Ok(canonical) = std::fs::canonicalize(&path)
                && !seen_files.insert(canonical)
            {
                continue;
            }
            if let Ok(bytes) = read_bounded_file(&path) {
                append_valid_system_pem_ders(&bytes, &mut out, &mut seen_ders, &mut validator);
            }
        }
    }

    out
}

fn load_platform_unix_system_certs() -> Vec<Vec<u8>> {
    #[cfg(all(unix, not(target_vendor = "apple"), not(target_os = "android")))]
    {
        let files: Vec<&Path> = UNIX_SYSTEM_CERT_FILES.iter().map(Path::new).collect();
        let dirs: Vec<&Path> = UNIX_SYSTEM_CERT_DIRS.iter().map(Path::new).collect();
        load_system_certs_from_candidates(&files, &dirs)
    }
    #[cfg(not(all(unix, not(target_vendor = "apple"), not(target_os = "android"))))]
    {
        Vec::new()
    }
}

/// Resolves extra root DER certificates to merge into TLS verifiers.
///
/// - When `ssl_cert_env` is `None`, returns an empty list so the platform
///   verifier runs unmodified with native OS roots.
/// - When `ssl_cert_env` is `Some(non_empty)`, strictly reads and parses its
///   PEM bundle (failing closed on any I/O, size, or PEM error).
/// - When `merge_unix_system_roots` is `true` and `ssl_cert_env` is `Some(_)`
///   (including empty `""`), also merges tolerantly validated OS distro roots
///   so `rustls-native-certs` never drops distro trust anchors or fails on
///   `SSL_CERT_FILE=""`.
fn resolve_extra_root_ders(
    ssl_cert_env: Option<&OsStr>,
    merge_unix_system_roots: bool,
    load_system_roots: impl FnOnce() -> Vec<Vec<u8>>,
) -> Result<Vec<Vec<u8>>> {
    let Some(raw_env) = ssl_cert_env else {
        return Ok(Vec::new());
    };
    let mut ders = Vec::new();
    let mut seen = HashSet::new();

    if !raw_env.is_empty() {
        let path = Path::new(raw_env);
        let source = path.to_string_lossy();
        let bytes = read_cert_file(path)?;
        for der in parse_strict_pem_ders(&bytes, &source)? {
            if seen.insert(der.clone()) {
                ders.push(der);
            }
        }
    }

    if merge_unix_system_roots {
        for der in load_system_roots() {
            if seen.insert(der.clone()) {
                ders.push(der);
            }
        }
    }

    Ok(ders)
}

fn load_extra_root_ders() -> Result<Vec<Vec<u8>>> {
    let env_value = std::env::var_os(SSL_CERT_FILE_ENV);
    resolve_extra_root_ders(
        env_value.as_deref(),
        MERGE_UNIX_SYSTEM_ROOTS_ON_ENV,
        load_platform_unix_system_certs,
    )
}

fn client_builder_with_ders(ders: Vec<Vec<u8>>) -> Result<reqwest_rest::ClientBuilder> {
    let mut builder = reqwest_rest::Client::builder();
    if !ders.is_empty() {
        let certs = ders
            .iter()
            .map(|der| {
                reqwest_rest::Certificate::from_der(der).map_err(|_| {
                    tls_config_error(format!(
                        "{SSL_CERT_FILE_ENV} contains invalid DER certificate data"
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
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
/// When `SSL_CERT_FILE` is unset or empty, native platform root certificates
/// are used. When set and non-empty, its PEM certificates are strictly parsed
/// and merged alongside native OS trust roots without weakening certificate or
/// hostname verification.
///
/// # Errors
/// Refuses unreadable, oversized, empty, or malformed `SSL_CERT_FILE` bundles.
pub(crate) fn client_builder() -> Result<reqwest_rest::ClientBuilder> {
    client_builder_with_ders(load_extra_root_ders()?)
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

fn configure_object_store_options_with_ders(
    mut options: ClientOptions,
    ders: Vec<Vec<u8>>,
) -> Result<ClientOptions> {
    for der in ders {
        let cert = object_store::Certificate::from_der(&der).map_err(|_| {
            tls_config_error(format!(
                "{SSL_CERT_FILE_ENV} contains invalid DER certificate data"
            ))
        })?;
        options = options.with_root_certificate(cert);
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
    configure_object_store_options_with_ders(options, load_extra_root_ders()?)
}

fn object_store_build_error_with_source(ssl_cert_source: Option<&Path>) -> Error {
    match ssl_cert_source {
        Some(path) => tls_config_error(format!(
            "remote object client initialization failed (check {SSL_CERT_FILE_ENV} '{}')",
            path.display()
        )),
        None => tls_config_error("remote object configuration is invalid"),
    }
}

/// Maps an `object_store` builder failure with `SSL_CERT_FILE` context when set.
pub(crate) fn object_store_build_error() -> Error {
    object_store_build_error_with_source(env_ssl_cert_file().as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::{
        rand::SystemRandom,
        signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair},
    };
    use base64::Engine as _;
    use object_store::aws::AmazonS3Builder;
    use std::{fs, io::Write};

    fn der_tlv(tag: u8, value: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        if value.len() < 0x80 {
            out.push(value.len() as u8);
        } else if value.len() <= 0xff {
            out.extend_from_slice(&[0x81, value.len() as u8]);
        } else {
            out.extend_from_slice(&[0x82, (value.len() >> 8) as u8, value.len() as u8]);
        }
        out.extend_from_slice(value);
        out
    }

    fn der_seq(items: &[Vec<u8>]) -> Vec<u8> {
        let body: Vec<u8> = items.iter().flatten().copied().collect();
        der_tlv(0x30, &body)
    }

    /// Generates a minimal valid self-signed X.509 v3 P-256 CA certificate (DER + PEM).
    fn generate_self_signed_ca(cn: &str, serial: u8) -> (Vec<u8>, String) {
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng).unwrap();
        let key =
            EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8.as_ref()).unwrap();
        let ecdsa_sha256 = der_seq(&[der_tlv(0x06, &[42, 134, 72, 206, 61, 4, 3, 2])]);
        let name = der_seq(&[der_tlv(
            0x31,
            &der_seq(&[der_tlv(0x06, &[85, 4, 3]), der_tlv(0x0c, cn.as_bytes())]),
        )]);
        let spki = der_seq(&[
            der_seq(&[
                der_tlv(0x06, &[42, 134, 72, 206, 61, 2, 1]),
                der_tlv(0x06, &[42, 134, 72, 206, 61, 3, 1, 7]),
            ]),
            der_tlv(0x03, &[&[0u8][..], key.public_key().as_ref()].concat()),
        ]);
        let bc_ext = der_seq(&[
            der_tlv(0x06, &[85, 29, 19]),
            der_tlv(0x01, &[0xff]),
            der_tlv(0x04, &der_seq(&[der_tlv(0x01, &[0xff])])),
        ]);
        let tbs = der_seq(&[
            der_tlv(0xa0, &der_tlv(0x02, &[2])),
            der_tlv(0x02, &[serial]),
            ecdsa_sha256.clone(),
            name.clone(),
            der_seq(&[
                der_tlv(0x17, b"260101000000Z"),
                der_tlv(0x17, b"360101000000Z"),
            ]),
            name,
            spki,
            der_tlv(0xa3, &der_seq(&[bc_ext])),
        ]);
        let sig = key.sign(&rng, &tbs).unwrap();
        let der = der_seq(&[
            tbs,
            ecdsa_sha256,
            der_tlv(0x03, &[&[0u8][..], sig.as_ref()].concat()),
        ]);
        let b64 = base64::engine::general_purpose::STANDARD.encode(&der);
        let pem = format!("-----BEGIN CERTIFICATE-----\n{b64}\n-----END CERTIFICATE-----\n");
        (der, pem)
    }

    #[test]
    fn strict_pem_parser_rejects_empty_garbage_and_truncated_pem() {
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
            let err = parse_strict_pem_ders(input, label).unwrap_err();
            assert_eq!(err.code(), "remote_config", "{label}");
            assert!(
                err.to_string().contains(SSL_CERT_FILE_ENV),
                "{label}: {err}"
            );
        }
    }

    #[test]
    fn corrupt_der_inside_pem_framing_is_refused_by_reqwest_and_object_store() {
        let corrupt_der_pem = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        let ders = parse_strict_pem_ders(corrupt_der_pem, "corrupt-der.pem").unwrap();

        let builder = client_builder_with_ders(ders.clone()).unwrap();
        let err = build_client_with_source(builder, Some("corrupt-der.pem")).unwrap_err();
        assert_eq!(err.code(), "remote_config");
        assert!(err.to_string().contains(SSL_CERT_FILE_ENV), "{err}");
        assert!(err.to_string().contains("corrupt-der.pem"), "{err}");

        let options = configure_object_store_options_with_ders(ClientOptions::new(), ders).unwrap();
        let build_result = AmazonS3Builder::new()
            .with_bucket_name("bucket")
            .with_endpoint("https://s3.invalid")
            .with_region("auto")
            .with_access_key_id("access")
            .with_secret_access_key("secret")
            .with_client_options(options)
            .build();
        assert!(
            build_result.is_err(),
            "object_store must reject corrupt DER certificate at build time"
        );

        let mapped_with_env =
            object_store_build_error_with_source(Some(Path::new("corrupt-der.pem")));
        assert_eq!(mapped_with_env.code(), "remote_config");
        assert!(mapped_with_env.to_string().contains(SSL_CERT_FILE_ENV));
        assert!(mapped_with_env.to_string().contains("corrupt-der.pem"));

        let mapped_without_env = object_store_build_error_with_source(None);
        assert_eq!(mapped_without_env.code(), "remote_config");
        assert!(!mapped_without_env.to_string().contains(SSL_CERT_FILE_ENV));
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
    fn unix_system_cert_loader_filters_corrupt_entries_and_merges_with_ssl_cert_file() {
        let dir = tempfile::tempdir().unwrap();
        let (distro_a_der, distro_a_pem) = generate_self_signed_ca("Distro Root A", 1);
        let (distro_b_der, distro_b_pem) = generate_self_signed_ca("Distro Root B", 2);
        let (proxy_der, proxy_pem) = generate_self_signed_ca("Sandbox Proxy CA", 3);

        let certs_dir = dir.path().join("certs");
        fs::create_dir_all(&certs_dir).unwrap();

        // Bundle file containing: valid distro A, corrupt DER block, invalid base64 block, duplicate A.
        let bundle_file = certs_dir.join("ca-certificates.crt");
        fs::write(
            &bundle_file,
            format!(
                "# Distro bundle\n{distro_a_pem}\
                 -----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n\
                 -----BEGIN CERTIFICATE-----\n!!!bad-b64!!!\n-----END CERTIFICATE-----\n\
                 {distro_a_pem}"
            ),
        )
        .unwrap();

        // Additional cert in the directory plus a subdirectory and garbage file.
        let dir_cert_file = certs_dir.join("distro_b.pem");
        fs::write(&dir_cert_file, &distro_b_pem).unwrap();
        fs::write(certs_dir.join("corrupt.pem"), b"not a pem").unwrap();
        fs::create_dir(certs_dir.join("nested_subdir")).unwrap();

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(
                certs_dir.join("missing-target.pem"),
                certs_dir.join("dangling.pem"),
            )
            .unwrap();
        }

        let missing_bundle = dir.path().join("missing-bundle.crt");
        let loaded_system =
            load_system_certs_from_candidates(&[&missing_bundle, &bundle_file], &[&certs_dir]);
        assert_eq!(loaded_system.len(), 2);
        assert!(loaded_system.contains(&distro_a_der));
        assert!(loaded_system.contains(&distro_b_der));

        // 1. Unset SSL_CERT_FILE -> no extra roots loaded.
        let unset = resolve_extra_root_ders(None, true, || loaded_system.clone()).unwrap();
        assert!(unset.is_empty());

        // 2. Empty SSL_CERT_FILE="" on Linux/Unix -> still loads valid distro roots
        //    so rustls-native-certs's ENOENT on "" does not break TLS.
        let empty_env =
            resolve_extra_root_ders(Some(OsStr::new("")), true, || loaded_system.clone()).unwrap();
        assert_eq!(empty_env.len(), 2);
        let client_from_empty =
            build_client_with_source(client_builder_with_ders(empty_env).unwrap(), None);
        assert!(client_from_empty.is_ok());

        // 3. Proxy-only SSL_CERT_FILE on Linux/Unix -> merges BOTH proxy CA and distro roots.
        let proxy_file = dir.path().join("proxy.pem");
        fs::write(&proxy_file, &proxy_pem).unwrap();
        let merged =
            resolve_extra_root_ders(Some(proxy_file.as_os_str()), true, || loaded_system.clone())
                .unwrap();
        assert_eq!(merged.len(), 3);
        assert_eq!(merged[0], proxy_der);
        assert!(merged.contains(&distro_a_der));
        assert!(merged.contains(&distro_b_der));
        let merged_client =
            build_client_with_source(client_builder_with_ders(merged).unwrap(), Some("proxy.pem"));
        assert!(merged_client.is_ok());

        // 4. Corrupt DER in user's SSL_CERT_FILE STILL fails closed even when valid
        //    distro system roots are merged alongside it.
        let corrupt_user_file = dir.path().join("corrupt-user.pem");
        fs::write(
            &corrupt_user_file,
            b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let with_corrupt =
            resolve_extra_root_ders(Some(corrupt_user_file.as_os_str()), true, || {
                loaded_system.clone()
            })
            .unwrap();
        let err = build_client_with_source(
            client_builder_with_ders(with_corrupt).unwrap(),
            Some("corrupt-user.pem"),
        )
        .unwrap_err();
        assert_eq!(err.code(), "remote_config");
        assert!(err.to_string().contains(SSL_CERT_FILE_ENV));
    }

    #[test]
    fn client_builder_without_extra_pem_builds_cleanly() {
        let builder = client_builder_with_ders(Vec::new()).unwrap();
        let _client = build_client_with_source(builder, None).unwrap();
        let _options =
            configure_object_store_options_with_ders(ClientOptions::new(), Vec::new()).unwrap();
    }
}
