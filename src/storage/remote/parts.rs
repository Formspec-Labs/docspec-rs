//! Send every Iceberg FileIO multipart write to S3 in parts of one fixed size.
//!
//! Cloudflare R2 refuses a multipart upload whose non-trailing parts differ
//! in length ("InvalidPart: All non-trailing parts must have the same
//! length"). iceberg-storage-opendal opens each S3 writer with an exact
//! OpenDAL chunk of `s3.multipart.part-size-bytes`, 32 MiB unless configured.
//! This factory sets it to [`PART_BYTES`], the part size
//! `RemoteObjects::upload_file` passes to OpenDAL, so upload admission, which
//! is sized for `PART_BYTES` parts, bounds every writer.
// Rust guideline compliant 2026-02-21

use iceberg::{
    Result,
    io::{S3_MULTIPART_PART_SIZE_BYTES, Storage, StorageConfig, StorageFactory},
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Part size for every S3 multipart write: FileIO writers and `upload_file`.
///
/// S3 allows at most 10,000 parts, so this also bounds one object's size.
pub(crate) const PART_BYTES: usize = 8 << 20;

/// Builds OpenDAL S3 storage whose writers emit only fixed-size parts.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct FixedPartS3;

#[typetag::serde(name = "DocspecFixedPartS3")]
impl StorageFactory for FixedPartS3 {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        let config = config
            .clone()
            .with_prop(S3_MULTIPART_PART_SIZE_BYTES, PART_BYTES.to_string());
        OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }
        .build(&config)
    }
}
