//! Concrete create-only and admitted identity I/O for retained native objects.

use crate::{
    Error, Result,
    model::{Id, ObjectRef},
};
use iceberg::table::Table;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub(crate) enum Objects {
    Local,
    #[cfg(feature = "remote")]
    Remote(super::remote::RemoteObjects),
}

struct StagedTempFile {
    path: PathBuf,
    file: Option<std::fs::File>,
}

impl StagedTempFile {
    fn new_in(parent: &Path) -> std::io::Result<Self> {
        let path = parent.join(format!(
            ".docspec-witness-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(Self {
            path,
            file: Some(file),
        })
    }

    fn file(&self) -> &std::fs::File {
        self.file.as_ref().expect("temp file open until persist")
    }

    fn file_mut(&mut self) -> &mut std::fs::File {
        self.file.as_mut().expect("temp file open until persist")
    }

    fn persist_noclobber(mut self, target: &Path) -> std::io::Result<()> {
        self.file.take();
        std::fs::hard_link(&self.path, target)?;
        let _ = std::fs::remove_file(&self.path);
        self.path.clear();
        Ok(())
    }

    fn persist_replace(mut self, target: &Path) -> std::io::Result<()> {
        self.file.take();
        std::fs::rename(&self.path, target)?;
        self.path.clear();
        Ok(())
    }
}

impl Drop for StagedTempFile {
    fn drop(&mut self) {
        self.file.take();
        if !self.path.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl Objects {
    pub(crate) fn try_for_path(path: &str) -> Result<Self> {
        #[cfg(feature = "remote")]
        if let Some(objects) = super::remote::RemoteObjects::for_uri(path) {
            return Ok(Self::Remote(objects));
        }
        if is_remote_uri(path) {
            return Err(unregistered_remote_uri());
        }
        Ok(Self::Local)
    }

    pub(crate) fn for_path(path: &str) -> Self {
        Self::try_for_path(path).unwrap_or(Self::Local)
    }

    pub(crate) fn file_io(&self) -> iceberg::io::FileIO {
        match self {
            Self::Local => iceberg::io::FileIO::new_with_fs(),
            #[cfg(feature = "remote")]
            Self::Remote(objects) => objects.file_io(),
        }
    }

    // A selected immutable pin supplies identities; this backend supplies read
    // scope and credentials, never ownership or a replacement table head.
    pub(crate) async fn open_pin(
        &self,
        pin: &crate::model::TablePin,
        budget: &crate::budget::Budget,
    ) -> Result<Table> {
        self.validate_path(&pin.metadata.path)?;
        for object in &pin.objects {
            self.validate_path(&object.path)?;
        }
        match self {
            Self::Local => super::open_pin(pin, budget).await,
            #[cfg(feature = "remote")]
            Self::Remote(objects) => super::open_pin_with_io(pin, objects.file_io(), budget).await,
        }
    }

    pub(crate) async fn check_available(
        &self,
        references: Vec<ObjectRef>,
        budget: &crate::budget::Budget,
    ) -> Result<()> {
        // Refuse the complete configured scope before any availability I/O.
        for object in &references {
            self.validate_path(&object.path)?;
        }
        let objects = self.clone();
        let handle = tokio::runtime::Handle::current();
        super::check_objects(references, budget, move |object| {
            objects.check_available_admitted(object, &handle)
        })
        .await
    }

    pub(crate) fn register_query_store(
        &self,
        _runtime: &datafusion::execution::runtime_env::RuntimeEnv,
    ) -> Result<()> {
        match self {
            Self::Local => Ok(()),
            #[cfg(feature = "remote")]
            Self::Remote(objects) => objects.register_query_store(_runtime),
        }
    }

    pub(crate) fn retained_prefix(&self) -> Option<String> {
        match self {
            Self::Local => None,
            #[cfg(feature = "remote")]
            Self::Remote(objects) => Some(objects.owned_location()),
        }
    }

    pub(crate) fn validate_retained_path(&self, path: &str) -> Result<()> {
        self.validate_path(path)
    }

    /// Writes an out-of-line witness artifact in bounded streaming chunks without capping at
    /// `max_metadata_bytes` or reserving `32x` memory.
    pub(crate) async fn create_out_of_line_witness(
        &self,
        expected: &ObjectRef,
        expected_sha256: &str,
        bytes: Vec<u8>,
        budget: &crate::budget::Budget,
        resuming: bool,
    ) -> Result<()> {
        use std::io::Write as _;

        self.validate_retained_path(&expected.path)?;
        if bytes.len() as u64 != expected.bytes
            || crate::evidence::sha256_hex(&bytes) != expected_sha256
            || blake3::hash(&bytes).to_hex().as_str() != expected.digest
        {
            return Err(Error::refusal(
                "managed_job_identity",
                "witness artifact bytes differ from expected reference",
            ));
        }
        let _memory =
            budget.reserve(crate::evidence::WITNESS_STREAM_CHUNK_BYTES.saturating_mul(4))?;
        match self {
            Self::Local => {
                let target = Path::new(&expected.path);
                let parent = target.parent().ok_or_else(|| {
                    Error::refusal("invalid_path", "witness path requires a parent directory")
                })?;
                std::fs::create_dir_all(parent)?;
                if let Some(file) =
                    super::custody_fs::open_regular_file_nofollow_if_present(target)?
                {
                    if !resuming {
                        return Err(Error::refusal(
                            "managed_job_identity",
                            "witness target already exists",
                        ));
                    }
                    crate::evidence::verify_reader_digests(
                        file,
                        expected.bytes,
                        expected_sha256,
                        (!expected.digest.is_empty()).then_some(expected.digest.as_str()),
                    )?;
                    return Ok(());
                }
                let mut temp = StagedTempFile::new_in(parent)?;
                for chunk in bytes.chunks(crate::evidence::WITNESS_STREAM_CHUNK_BYTES) {
                    temp.file_mut().write_all(chunk)?;
                }
                temp.file_mut().flush()?;
                temp.file().sync_all()?;
                match temp.persist_noclobber(target) {
                    Ok(()) => Ok(()),
                    Err(err) if resuming && err.kind() == std::io::ErrorKind::AlreadyExists => {
                        let file = super::custody_fs::open_regular_file_nofollow(target)?;
                        crate::evidence::verify_reader_digests(
                            file,
                            expected.bytes,
                            expected_sha256,
                            (!expected.digest.is_empty()).then_some(expected.digest.as_str()),
                        )
                    }
                    Err(err) => Err(err.into()),
                }
            }
            #[cfg(feature = "remote")]
            Self::Remote(objects) => {
                use md5::Digest as _;
                let expected_md5 = resuming.then(|| format!("{:x}", md5::Md5::digest(&bytes)));
                if resuming
                    && let Some(found) = objects
                        .stat_if_present(expected, expected_md5.as_deref(), budget)
                        .await?
                {
                    if &found != expected {
                        return Err(Error::refusal(
                            "managed_job_identity",
                            "retained remote witness identity differs",
                        ));
                    }
                    return Ok(());
                }
                match objects.upload_bytes(expected, bytes, budget).await {
                    Ok(uploaded) => {
                        if &uploaded != expected {
                            return Err(Error::refusal(
                                "managed_job_identity",
                                "uploaded remote witness identity differs",
                            ));
                        }
                        Ok(())
                    }
                    Err(error)
                        if resuming
                            && matches!(error.code(), "remote_conflict" | "remote_unconfirmed") =>
                    {
                        if let Some(found) = objects
                            .stat_if_present(expected, expected_md5.as_deref(), budget)
                            .await?
                        {
                            if &found != expected {
                                return Err(Error::refusal(
                                    "managed_job_identity",
                                    "retained remote witness identity differs",
                                ));
                            }
                            return Ok(());
                        }
                        Err(error)
                    }
                    Err(error) => Err(error),
                }
            }
        }
    }

    /// Atomically streams a retained witness to `output` with bounded chunks and full digest verification.
    pub(crate) async fn write_witness_to_path(
        &self,
        witness: &crate::evidence::JobArtifactWitness,
        output: &Path,
        budget: &crate::budget::Budget,
    ) -> Result<()> {
        let parent = output.parent().ok_or_else(|| {
            Error::refusal("invalid_path", "output path requires a parent directory")
        })?;
        std::fs::create_dir_all(parent)?;
        let mut temp = StagedTempFile::new_in(parent)?;
        self.stream_witness_to_writer(witness, temp.file_mut(), budget)
            .await?;
        temp.file().sync_all()?;
        temp.persist_replace(output)?;
        Ok(())
    }

    /// Streams an out-of-line witness artifact in bounded chunks, verifying size, SHA-256, and
    /// BLAKE3 before completion.
    pub(crate) async fn stream_witness_to_writer(
        &self,
        witness: &crate::evidence::JobArtifactWitness,
        writer: &mut (dyn std::io::Write + Send),
        budget: &crate::budget::Budget,
    ) -> Result<()> {
        self.validate_retained_path(&witness.reference.path)?;
        let _memory =
            budget.reserve(crate::evidence::WITNESS_STREAM_CHUNK_BYTES.saturating_mul(4))?;
        match self {
            Self::Local => {
                let target = Path::new(&witness.reference.path);
                let file = super::custody_fs::open_regular_file_nofollow(target)?;
                if file.metadata()?.len() != witness.reference.bytes {
                    return Err(Error::refusal(
                        "managed_job_identity",
                        "retained whole-job artifact size differs from witness",
                    ));
                }
                crate::evidence::stream_digests(
                    file,
                    Some(writer),
                    witness.reference.bytes,
                    &witness.sha256,
                    (!witness.reference.digest.is_empty())
                        .then_some(witness.reference.digest.as_str()),
                )
            }
            #[cfg(feature = "remote")]
            Self::Remote(objects) => {
                use sha2::{Digest as _, Sha256};

                let remote_size = objects.size(&witness.reference.path, budget).await?;
                if remote_size != witness.reference.bytes {
                    return Err(Error::refusal(
                        "managed_job_identity",
                        "remote witness size differs from expected byte count",
                    ));
                }
                let chunk_cap = crate::evidence::WITNESS_STREAM_CHUNK_BYTES
                    .min(budget.limits.max_batch_bytes)
                    .clamp(1, crate::storage::SNAPSHOT_MEMBER_CHUNK_BYTES);
                let mut chunk = vec![0u8; chunk_cap];
                let mut sha = Sha256::new();
                let mut blake = blake3::Hasher::new();
                let mut offset = 0u64;
                while offset < witness.reference.bytes {
                    let take = usize::try_from(witness.reference.bytes - offset)
                        .unwrap_or(chunk_cap)
                        .min(chunk_cap);
                    objects
                        .read_range(
                            &witness.reference.path,
                            witness.reference.bytes,
                            offset..(offset + take as u64),
                            &mut chunk[..take],
                            budget,
                        )
                        .await?;
                    let slice = &chunk[..take];
                    sha.update(slice);
                    blake.update(slice);
                    writer.write_all(slice)?;
                    offset += take as u64;
                }
                writer.flush()?;
                if format!("{:x}", sha.finalize()) != witness.sha256
                    || blake.finalize().to_hex().as_str() != witness.reference.digest
                {
                    return Err(Error::refusal(
                        "managed_job_identity",
                        "remote witness digest differs from expected reference",
                    ));
                }
                Ok(())
            }
        }
    }

    /// Verifies an external witness artifact in constant streaming memory.
    pub(crate) async fn verify_witness_streaming(
        &self,
        witness: &crate::evidence::JobArtifactWitness,
        budget: &crate::budget::Budget,
    ) -> Result<()> {
        let mut sink = std::io::sink();
        self.stream_witness_to_writer(witness, &mut sink, budget)
            .await
    }

    /// Reads an out-of-line witness artifact into memory without applying `max_metadata_bytes`
    /// or `32x` inline DOM expansion reserves.
    pub(crate) async fn read_witness_bytes(
        &self,
        witness: &crate::evidence::JobArtifactWitness,
        budget: &crate::budget::Budget,
    ) -> Result<Vec<u8>> {
        let size = usize::try_from(witness.reference.bytes).map_err(|_| {
            Error::refusal("metadata_capacity", "witness exceeds addressable memory")
        })?;
        let _memory =
            budget.reserve(size.saturating_add(crate::evidence::WITNESS_STREAM_CHUNK_BYTES))?;
        let mut out = Vec::with_capacity(size);
        self.stream_witness_to_writer(witness, &mut out, budget)
            .await?;
        Ok(out)
    }

    // Return the same configured table and admitted inventory to consumers.
    // The inventory owns its reservation until the final consumer releases it.
    pub(crate) async fn open_snapshot(
        &self,
        pin: &crate::model::TablePin,
        budget: &crate::budget::Budget,
    ) -> Result<(Table, super::SnapshotFiles)> {
        let table = self.open_pin(pin, budget).await?;
        let memory = budget.reserve(budget.limits.max_metadata_bytes.saturating_mul(2))?;
        // Local reads need no remote scope map; avoid copying retained identities
        // on the existing local update and trusted-file paths.
        let inherited = if self.is_remote() {
            pin.objects
                .iter()
                .map(|object| (object.path.clone(), object.clone()))
                .collect()
        } else {
            std::collections::BTreeMap::new()
        };
        let root = if self.is_remote() {
            Some(self.pin_root(table.metadata().location())?)
        } else {
            None
        };
        let guard = root.as_ref().map(|root| PinPaths {
            objects: self,
            root,
            inherited: &inherited,
        });
        let inventory =
            super::snapshot_files_guarded(&table, budget, guard.as_ref(), memory).await?;
        super::check_inventory_files(pin, &inventory)?;
        Ok((table, inventory))
    }

    // Maintenance follows an entire captured native head. Shared inherited files
    // need only configured read scope here; their ownership comes from lifecycle
    // records, not this walk. Native credentials are explicitly rebound once.
    pub(crate) async fn snapshot_files(
        &self,
        table: &Table,
        budget: &crate::budget::Budget,
    ) -> Result<super::SnapshotFiles> {
        if !self.is_remote() {
            self.validate_path(table.metadata().location())?;
            return super::snapshot_files(table, budget).await;
        }
        let table = self.bind_table(table)?.into_native();
        let memory = budget.reserve(budget.limits.max_metadata_bytes.saturating_mul(2))?;
        #[cfg(feature = "remote")]
        {
            let root = PinRoot::Remote(format!(
                "{}/",
                self.retained_prefix().expect("remote prefix")
            ));
            let inherited = std::collections::BTreeMap::new();
            let guard = PinPaths {
                objects: self,
                root: &root,
                inherited: &inherited,
            };
            super::snapshot_files_guarded(&table, budget, Some(&guard), memory).await
        }
        #[cfg(not(feature = "remote"))]
        {
            drop((table, memory));
            unreachable!("remote objects require remote feature")
        }
    }

    pub(crate) async fn identify(
        &self,
        owner: &Id,
        path: &str,
        budget: &crate::budget::Budget,
    ) -> Result<ObjectRef> {
        self.validate_path(path)?;
        let objects = self.clone();
        let owner = owner.clone();
        let path = path.to_owned();
        let memory = budget.reserve(self.read_allowance())?;
        let handle = tokio::runtime::Handle::current();
        budget
            .blocking_admitted(move || {
                let _memory = memory;
                objects.identity_admitted(&owner, &path, &handle)
            })
            .await
    }

    pub(crate) async fn export_scan(
        &self,
        pin: &crate::model::TablePin,
        budget: &crate::budget::Budget,
    ) -> Result<super::OccurrenceScan> {
        let (table, inventory) = self.open_snapshot(pin, budget).await?;
        super::OccurrenceScan::values(&table, budget, inventory).await
    }

    pub(crate) async fn read_flat_parquet(
        &self,
        object: &ObjectRef,
        budget: &crate::budget::Budget,
    ) -> Result<datafusion::physical_plan::SendableRecordBatchStream> {
        super::flat::read(self, object, budget).await
    }

    pub(crate) async fn open_flat_parquet_reader(
        &self,
        object: &ObjectRef,
    ) -> Result<Box<dyn parquet::arrow::async_reader::AsyncFileReader>> {
        super::flat::open_reader(self, object).await
    }

    pub(crate) async fn admit_source(
        &self,
        expected: &ObjectRef,
        source: PathBuf,
        budget: &crate::budget::Budget,
        _resuming: bool,
    ) -> Result<ObjectRef> {
        self.transfer_immutable_file(expected, source, budget, _resuming)
            .await
    }

    // Shared create-only transfer for admitted source and validated export bytes.
    // Recovery checks the exact destination before opening a host source file.
    pub(crate) async fn transfer_immutable_file(
        &self,
        expected: &ObjectRef,
        source: PathBuf,
        budget: &crate::budget::Budget,
        _resuming: bool,
    ) -> Result<ObjectRef> {
        self.validate_path(&expected.path)?;
        match self {
            Self::Local => {
                let expected = expected.clone();
                budget
                    .blocking(move || {
                        super::copy_verified(
                            &expected.owner,
                            &source,
                            Path::new(&expected.path),
                            &expected.digest,
                        )
                    })
                    .await
            }
            #[cfg(feature = "remote")]
            Self::Remote(objects) => {
                if _resuming {
                    #[cfg(any(test, feature = "test-util"))]
                    let existing = objects.verify_if_present(expected, budget).await?;
                    #[cfg(all(not(test), not(feature = "test-util")))]
                    let existing = objects.stat_if_present(expected, None, budget).await?;
                    if let Some(retained) = existing {
                        return Ok(retained);
                    }
                }
                // One create-only attempt uses the original protected URI. A
                // competing/unacknowledged writer may duplicate unfinished effort,
                // but conditional completion cannot overwrite immutable bytes.
                match objects.upload_file(expected, source, budget).await {
                    #[cfg(any(test, feature = "test-util"))]
                    Ok(retained) => objects.verify(&retained, budget).await,
                    #[cfg(all(not(test), not(feature = "test-util")))]
                    Ok(retained) => Ok(retained),
                    Err(error)
                        if matches!(error.code(), "remote_conflict" | "remote_unconfirmed") =>
                    {
                        #[cfg(any(test, feature = "test-util"))]
                        let existing = objects.verify_if_present(expected, budget).await?;
                        #[cfg(all(not(test), not(feature = "test-util")))]
                        let existing = objects.stat_if_present(expected, None, budget).await?;
                        match existing {
                            Some(retained) => Ok(retained),
                            None => Err(error),
                        }
                    }
                    Err(error) => Err(error),
                }
            }
        }
    }

    // Exact candidate metadata creation consumes the retained serialization.
    // A resumed or uncertain create reconciles only its protected immutable URI.
    pub(crate) async fn create_candidate_metadata(
        &self,
        expected: &ObjectRef,
        bytes: Vec<u8>,
        budget: &crate::budget::Budget,
        _resuming: bool,
    ) -> Result<()> {
        if bytes.len() as u64 != expected.bytes || bytes.len() > budget.limits.max_metadata_bytes {
            return Err(Error::refusal(
                "metadata_capacity",
                "candidate bytes exceed their retained identity or allowance",
            ));
        }
        self.validate_path(&expected.path)?;
        #[cfg(feature = "remote")]
        if let Self::Remote(objects) = self
            && _resuming
            && objects.verify_if_present(expected, budget).await?.is_some()
        {
            return Ok(());
        }
        let memory = budget.reserve(bytes.capacity().saturating_add(self.read_allowance()))?;
        let objects = self.clone();
        let retained = expected.clone();
        let retained_budget = budget.clone();
        let _handle = tokio::runtime::Handle::current();
        let result = budget
            .blocking_admitted(move || {
                let _memory = memory;
                match &objects {
                    Self::Local if _resuming && Path::new(&retained.path).try_exists()? => {
                        super::verify_object(&retained)?;
                        super::tables::sync_candidate_parent(&retained)
                    }
                    Self::Local if retained_budget.tracks_retained_files() => {
                        super::tables::publish_retained_metadata(
                            &retained,
                            &bytes,
                            &retained_budget,
                        )
                    }
                    Self::Local => super::tables::publish_candidate_metadata(&retained, &bytes),
                    #[cfg(feature = "remote")]
                    Self::Remote(_) => {
                        objects.create_bytes_admitted(&retained.path, bytes, &_handle)
                    }
                }
            })
            .await;
        #[cfg(feature = "remote")]
        if let Err(error) = &result
            && matches!(error.code(), "remote_conflict" | "remote_unconfirmed")
            && let Self::Remote(objects) = self
            && objects.verify_if_present(expected, budget).await?.is_some()
        {
            return Ok(());
        }
        result
    }

    // Explicitly compose owned native I/O; consume no arbitrary Table credentials.
    // Remote runtime lifetime begins here, on the currently driven runtime.
    pub(crate) fn bind_table(&self, table: &Table) -> Result<PinTable> {
        match self {
            Self::Local => {
                self.validate_path(table.metadata().location())?;
                if let Some(location) = table.metadata_location() {
                    self.validate_path(location)?;
                }
                Ok(PinTable::local(table))
            }
            #[cfg(feature = "remote")]
            Self::Remote(objects) => PinTable::remote(
                table.identifier().clone(),
                table.metadata_location_result()?,
                table.metadata_ref(),
                table.readonly(),
                objects.clone(),
            ),
        }
    }

    pub(super) fn create_bytes_admitted(
        self,
        path: &str,
        bytes: Vec<u8>,
        _handle: &tokio::runtime::Handle,
    ) -> Result<()> {
        self.validate_path(path)?;
        match self {
            Self::Local => super::write_new(Path::new(path), &bytes),
            #[cfg(feature = "remote")]
            Self::Remote(objects) => _handle.block_on(objects.create_bytes_admitted(path, bytes)),
        }
    }

    pub(crate) fn read_metadata_if_present_admitted(
        &self,
        expected: &ObjectRef,
        bytes: &mut [u8],
        handle: &tokio::runtime::Handle,
    ) -> Result<bool> {
        let present = self.read_metadata_inner(expected, bytes, handle, true)?;
        if present && matches!(self, Self::Local) {
            super::tables::sync_candidate_parent(expected)?;
        }
        Ok(present)
    }

    pub(crate) fn create_release_metadata_admitted(
        &self,
        expected: &ObjectRef,
        bytes: Vec<u8>,
        _handle: &tokio::runtime::Handle,
    ) -> Result<()> {
        self.validate_path(&expected.path)?;
        match self {
            Self::Local => {
                if super::tables::publish_metadata_new(expected, &bytes)? {
                    Ok(())
                } else {
                    Err(Error::refusal(
                        "metadata_conflict",
                        "release destination already exists",
                    ))
                }
            }
            #[cfg(feature = "remote")]
            Self::Remote(objects) => {
                _handle.block_on(objects.create_bytes_admitted(&expected.path, bytes))
            }
        }
    }

    // The caller retains the exact buffer and worker admission through parsing.
    // Remote transport adds a bounded stream allowance; local reads add none.
    pub(crate) fn metadata_read_allowance(&self) -> usize {
        match self {
            Self::Local => 0,
            #[cfg(feature = "remote")]
            Self::Remote(_) => super::remote::objects::READ_ADMISSION,
        }
    }

    pub(crate) fn read_metadata_admitted(
        &self,
        expected: &ObjectRef,
        bytes: &mut [u8],
        _handle: &tokio::runtime::Handle,
    ) -> Result<()> {
        self.read_metadata_inner(expected, bytes, _handle, false)
            .map(|_| ())
    }

    fn read_metadata_inner(
        &self,
        expected: &ObjectRef,
        bytes: &mut [u8],
        _handle: &tokio::runtime::Handle,
        allow_absence: bool,
    ) -> Result<bool> {
        self.validate_path(&expected.path)?;
        let corrupt = || {
            Error::refusal(
                "corrupt_object",
                "input manifest differs from its declared bytes",
            )
        };
        if bytes.len() as u64 != expected.bytes {
            return Err(corrupt());
        }
        match self {
            Self::Local => {
                use std::io::Read;
                let mut file = if allow_absence {
                    match super::custody_fs::open_regular_file_nofollow_if_present(Path::new(
                        &expected.path,
                    ))? {
                        Some(file) => file,
                        None => return Ok(false),
                    }
                } else {
                    super::custody_fs::open_regular_file_nofollow(Path::new(&expected.path))?
                };
                if file.metadata()?.len() != expected.bytes {
                    return Err(corrupt());
                }
                file.read_exact(bytes)?;
                if file.read(&mut [0; 1])? != 0 {
                    return Err(corrupt());
                }
            }
            #[cfg(feature = "remote")]
            Self::Remote(objects) => {
                if allow_absence {
                    if !_handle
                        .block_on(objects.read_metadata_if_present_admitted(expected, bytes))?
                    {
                        return Ok(false);
                    }
                } else {
                    _handle.block_on(objects.read_metadata_admitted(expected, bytes))?;
                }
            }
        }
        if blake3::hash(bytes).to_hex().as_str() != expected.digest {
            return Err(corrupt());
        }
        Ok(true)
    }

    pub(super) fn read_allowance(&self) -> usize {
        match self {
            // The existing local identity reader owns one MiB of hash buffers.
            Self::Local => 1 << 20,
            #[cfg(feature = "remote")]
            Self::Remote(_) => super::remote::objects::READ_ADMISSION,
        }
    }

    pub(super) fn validate_path(&self, path: &str) -> Result<()> {
        match self {
            Self::Local if is_remote_uri(path) => Err(unregistered_remote_uri()),
            Self::Local => Ok(()),
            #[cfg(feature = "remote")]
            Self::Remote(objects) => objects.validate_path(path),
        }
    }

    pub(crate) fn is_remote(&self) -> bool {
        match self {
            Self::Local => false,
            #[cfg(feature = "remote")]
            Self::Remote(_) => true,
        }
    }

    pub(super) fn pin_root(&self, location: &str) -> Result<PinRoot> {
        self.validate_path(location)?;
        match self {
            Self::Local => {
                let named = PathBuf::from(location);
                let canonical = std::fs::canonicalize(location)?;
                let dir = std::sync::Arc::new(super::custody_fs::OwnedDir::open_root(&canonical)?);
                Ok(PinRoot::Local {
                    named,
                    canonical,
                    dir,
                })
            }
            #[cfg(feature = "remote")]
            Self::Remote(_) => Ok(PinRoot::Remote(format!("{location}/"))),
        }
    }

    pub(crate) fn check_available_admitted(
        &self,
        expected: &ObjectRef,
        _handle: &tokio::runtime::Handle,
    ) -> Result<()> {
        self.validate_path(&expected.path)?;
        match self {
            Self::Local => super::check_object_available(expected),
            #[cfg(feature = "remote")]
            Self::Remote(objects) => _handle.block_on(objects.check_available_admitted(expected)),
        }
    }

    pub(super) fn identity_admitted(
        &self,
        owner: &Id,
        path: &str,
        _handle: &tokio::runtime::Handle,
    ) -> Result<ObjectRef> {
        self.validate_path(path)?;
        match self {
            Self::Local => super::object(owner, Path::new(path)),
            #[cfg(feature = "remote")]
            Self::Remote(objects) => _handle.block_on(objects.identity_admitted(owner, path)),
        }
    }
}

// Table containment is narrower than configured remote read scope. It applies
// only to new references; inherited exact identities retain their original owner.
pub(super) enum PinRoot {
    Local {
        named: PathBuf,
        canonical: PathBuf,
        dir: std::sync::Arc<super::custody_fs::OwnedDir>,
    },
    #[cfg(feature = "remote")]
    Remote(String),
}

impl PinRoot {
    fn open_local_anchored(&self, path: &str) -> Result<Option<std::fs::File>> {
        match self {
            Self::Local {
                named,
                canonical,
                dir,
            } => {
                let candidate = Path::new(path);
                let parts = if candidate.starts_with(named) {
                    super::custody_fs::relative_normal_components(named, candidate)
                } else if candidate.starts_with(canonical) {
                    super::custody_fs::relative_normal_components(canonical, candidate)
                } else {
                    return Err(Error::refusal(
                        "unprotected_reference",
                        "native snapshot references an object without an inherited protection owner",
                    ));
                };
                let parts = parts.map_err(|_| {
                    Error::refusal(
                        "unprotected_reference",
                        "native snapshot references an object without an inherited protection owner",
                    )
                })?;
                dir.open_relative_regular_file(&parts, candidate)
                    .map(Some)
                    .map_err(|error| {
                        if error.code() == "invalid_path" {
                            Error::refusal(
                                "unprotected_reference",
                                "native snapshot references an object without an inherited protection owner",
                            )
                        } else {
                            error
                        }
                    })
            }
            #[cfg(feature = "remote")]
            Self::Remote(_) => Ok(None),
        }
    }

    pub(super) fn check_new_path(&self, path: &str) -> Result<()> {
        match self {
            Self::Local { .. } => self.open_local_anchored(path).map(|_| ()),
            #[cfg(feature = "remote")]
            Self::Remote(prefix) => {
                let contained = path
                    .strip_prefix(prefix)
                    .is_some_and(|suffix| !suffix.is_empty());
                if !contained {
                    return Err(Error::refusal(
                        "unprotected_reference",
                        "native snapshot references an object without an inherited protection owner",
                    ));
                }
                Ok(())
            }
        }
    }

    /// Validates containment and computes the exact object identity using a single
    /// descriptor-anchored `O_NOFOLLOW` open on local storage (eliminating check-then-reopen).
    pub(super) fn admit_new_object(
        &self,
        owner: &Id,
        path: &str,
        object_io: &Objects,
        handle: &tokio::runtime::Handle,
    ) -> Result<ObjectRef> {
        object_io.validate_path(path)?;
        if let Some(file) = self.open_local_anchored(path)? {
            return super::object_from_file(owner, Path::new(path), file);
        }
        self.check_new_path(path)?;
        object_io.identity_admitted(owner, path, handle)
    }
}

// Native inventory and identities share this explicitly composed backend.
// No constructor infers credential equality from an arbitrary Table's FileIO.
pub(crate) struct PinTable {
    pub(super) table: Table,
    pub(super) objects: Objects,
}

impl PinTable {
    pub(crate) fn local(table: &Table) -> Self {
        Self {
            table: table.clone(),
            objects: Objects::Local,
        }
    }

    #[cfg(feature = "remote")]
    pub(crate) fn remote(
        identifier: iceberg::TableIdent,
        metadata_location: &str,
        metadata: iceberg::spec::TableMetadataRef,
        readonly: bool,
        objects: super::remote::RemoteObjects,
    ) -> Result<Self> {
        objects.validate_table_location(metadata.location())?;
        objects.validate_path(metadata_location)?;
        let prefix = format!("{}/metadata/", metadata.location());
        // A catalog may compress selected metadata independently of the table's
        // policy for future writes. Canonical URI syntax binds the location;
        // native/pinned readers decode the retained bytes by gzip magic.
        let parsed = metadata_location.parse::<iceberg::MetadataLocation>()?;
        if !metadata_location
            .strip_prefix(&prefix)
            .is_some_and(|filename| !filename.is_empty() && !filename.contains('/'))
            || parsed.to_string() != metadata_location
        {
            return Err(Error::refusal(
                "metadata_location",
                "owned candidate metadata must name canonical native metadata beneath its table location",
            ));
        }
        // Native Table does not expose its old runtime. This constructor is an
        // explicit composition/lifetime boundary using the currently driven runtime.
        let table = Table::builder()
            .metadata(metadata)
            .metadata_location(metadata_location)
            .identifier(identifier)
            .readonly(readonly)
            .file_io(objects.file_io())
            .runtime(iceberg::Runtime::try_current()?)
            .build()?;
        Ok(Self {
            table,
            objects: Objects::Remote(objects),
        })
    }

    pub(crate) fn into_native(self) -> Table {
        self.table
    }
}

pub(super) enum LocalAdmittedFile {
    New {
        bytes: Vec<u8>,
        digest: String,
        size: u64,
    },
    Inherited {
        bytes: Vec<u8>,
    },
}

// Borrowed only during the existing native inventory walk. No second inventory,
// registry, scan or alternate decoder; known paths retain captured protection owners.
pub(super) struct PinPaths<'a> {
    pub objects: &'a Objects,
    pub root: &'a PinRoot,
    pub inherited: &'a std::collections::BTreeMap<String, ObjectRef>,
}

impl PinPaths<'_> {
    pub(super) fn check(&self, path: &str) -> Result<()> {
        self.objects.validate_path(path)?;
        if !self.inherited.contains_key(path) {
            self.root.check_new_path(path)?;
        }
        Ok(())
    }

    /// On local storage, reads bounded metadata bytes directly from the retained
    /// [`PinRoot`] directory handle (or verified inherited object) so inventory decoding
    /// and object hashing consume the exact same admitted bytes.
    pub(super) fn read_local_admitted_file(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<Option<LocalAdmittedFile>> {
        self.objects.validate_path(path)?;
        match self.root {
            PinRoot::Local { .. } => {
                if let Some(shared) = self.inherited.get(path) {
                    let file = super::custody_fs::open_regular_file_nofollow(Path::new(path))
                        .map_err(|error| {
                            if error.code() == "invalid_path" {
                                error
                            } else {
                                Error::refusal(
                                    "unavailable_phase",
                                    "retained completion references an unavailable object",
                                )
                            }
                        })?;
                    let metadata = file.metadata().map_err(|_| {
                        Error::refusal(
                            "unavailable_phase",
                            "retained completion references an unavailable object",
                        )
                    })?;
                    if !metadata.is_file() || metadata.len() != shared.bytes {
                        return Err(Error::refusal(
                            "unavailable_phase",
                            "retained completion object size changed",
                        ));
                    }
                    let bytes = super::custody_fs::read_opened_file_bounded(file, max_bytes)
                        .map_err(|error| {
                            if error.code() == "metadata_capacity" {
                                Error::refusal(
                                    "metadata_capacity",
                                    "snapshot inventory exceeds metadata admission",
                                )
                            } else {
                                error
                            }
                        })?;
                    if bytes.len() as u64 != shared.bytes {
                        return Err(Error::refusal(
                            "unavailable_phase",
                            "retained completion object size changed",
                        ));
                    }
                    let digest = blake3::hash(&bytes).to_hex().to_string();
                    if digest != shared.digest {
                        return Err(Error::refusal(
                            "corrupt_object",
                            format!("object identity differs for owner {}", shared.owner),
                        ));
                    }
                    Ok(Some(LocalAdmittedFile::Inherited { bytes }))
                } else {
                    let file = self
                        .root
                        .open_local_anchored(path)?
                        .expect("local pin root opens local file");
                    let bytes = super::custody_fs::read_opened_file_bounded(file, max_bytes)
                        .map_err(|error| {
                            if error.code() == "metadata_capacity" {
                                Error::refusal(
                                    "metadata_capacity",
                                    "snapshot inventory exceeds metadata admission",
                                )
                            } else {
                                error
                            }
                        })?;
                    let size = bytes.len() as u64;
                    let digest = blake3::hash(&bytes).to_hex().to_string();
                    Ok(Some(LocalAdmittedFile::New {
                        bytes,
                        digest,
                        size,
                    }))
                }
            }
            #[cfg(feature = "remote")]
            PinRoot::Remote(_) => {
                self.check(path)?;
                Ok(None)
            }
        }
    }
}

// Rust guideline compliant 2026-02-21

// Syntax alone does not grant ownership or transport scope. Callers separately
// check the configured Objects and exact lifecycle reservation/owner bindings.
pub(crate) fn valid_object_locator(path: &str) -> bool {
    let normalized: PathBuf = Path::new(path).components().collect();
    if Path::new(path).is_absolute()
        && normalized.to_str() == Some(path)
        && !Path::new(path)
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return true;
    }
    #[cfg(feature = "remote")]
    {
        super::remote::RemoteObjects::validate_uri(path).is_ok()
    }
    #[cfg(not(feature = "remote"))]
    {
        let _ = path;
        false
    }
}

pub(crate) fn is_remote_uri(path: &str) -> bool {
    let bytes = path.as_bytes();
    ["s3://", "gs://", "az://", "http://", "https://"]
        .iter()
        .any(|scheme| {
            bytes
                .get(..scheme.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(scheme.as_bytes()))
        })
}

pub(crate) fn unregistered_remote_uri() -> Error {
    Error::refusal(
        "remote_scope",
        "remote URI is not registered with a configured owned prefix",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::budget::{Budget, Limits};

    #[tokio::test]
    async fn unregistered_remote_uris_fail_fast_with_remote_scope() {
        let budget = Budget::new(Limits::default()).unwrap();
        let owner = Id::new("owner").unwrap();
        for uri in [
            "s3://unregistered-bucket/prefix/metadata.json",
            "gs://bucket/prefix/metadata.json",
            "az://container/prefix/metadata.json",
            "http://127.0.0.1:9000/bucket/metadata.json",
            "https://s3.amazonaws.com/bucket/metadata.json",
        ] {
            assert_eq!(
                Objects::try_for_path(uri).unwrap_err().code(),
                "remote_scope",
                "{uri}"
            );
            let objects = Objects::for_path(uri);
            assert_eq!(
                objects.validate_retained_path(uri).unwrap_err().code(),
                "remote_scope",
                "{uri}"
            );
            assert_eq!(
                objects
                    .identify(&owner, uri, &budget)
                    .await
                    .unwrap_err()
                    .code(),
                "remote_scope",
                "{uri}"
            );
        }
    }
}
