//! Configured immutable primitive Parquet streams with one bounded footer decode.

use super::Objects;
use crate::{Error, Result, budget::Budget, model::ObjectRef};
use datafusion::{
    execution::SpillFile,
    physical_plan::{SendableRecordBatchStream, stream::RecordBatchStreamAdapter},
};
use futures::TryStreamExt;
use parquet::{
    arrow::{
        ParquetRecordBatchStreamBuilder, arrow_reader::ArrowReaderMetadata,
        async_reader::AsyncFileReader,
    },
    file::metadata::{FooterTail, ParquetMetaDataReader},
};
use std::sync::Arc;

fn invalid() -> Error {
    // Do not propagate configured transport errors containing request details.
    Error::refusal("export_read", "immutable Parquet object cannot be read")
}
fn capacity() -> Error {
    Error::refusal(
        "capacity",
        "immutable Parquet reader exceeds shared allowance",
    )
}

pub(super) async fn open_reader(
    objects: &Objects,
    object: &ObjectRef,
) -> Result<Box<dyn AsyncFileReader>> {
    objects.validate_path(&object.path)?;
    if object.bytes < 12 {
        return Err(invalid());
    }
    match objects {
        Objects::Local => {
            let file = tokio::fs::File::open(&object.path).await?;
            if file.metadata().await?.len() != object.bytes {
                return Err(invalid());
            }
            Ok(Box::new(file))
        }
        #[cfg(feature = "remote")]
        Objects::Remote(remote) => remote.flat_reader(object),
    }
}

pub(super) async fn read(
    objects: &Objects,
    object: &ObjectRef,
    budget: &Budget,
) -> Result<SendableRecordBatchStream> {
    // Match the existing remote streaming allowance; transport buffers remain
    // maintained-client allocations, not a measured whole-process memory bound.
    let transport = budget.reserve(2 << 20)?;
    let mut reader = open_reader(objects, object).await?;
    let allowance = Some(budget.limits.max_metadata_bytes);
    let (footer_len, footer_start) =
        footer_bounds(reader.as_mut(), object.bytes, allowance).await?;
    // Serialized metadata plus retained native and Arrow interpretations.
    let metadata_memory = budget.reserve(footer_len.checked_mul(4).ok_or_else(capacity)?)?;
    let encoded = reader
        .get_bytes(footer_start..object.bytes - 8)
        .await
        .map_err(|_| invalid())?;
    if encoded.len() != footer_len {
        return Err(invalid());
    }
    let metadata = ParquetMetaDataReader::decode_metadata(&encoded).map_err(|_| invalid())?;
    drop(encoded);
    read_prepared(
        budget,
        reader,
        metadata,
        metadata_memory,
        transport,
        footer_start,
    )
    .await
}

/// Admits one file's footer and declared index ranges before native decoding.
///
/// The file is one this process did not write, or one it wrote to keep, so its
/// footer is judged by `max_metadata_bytes` and then charged.
///
/// # Errors
/// Refuses with `metadata_capacity` over the allowance and with `capacity`
/// when the shared budget cannot hold the charge.
pub(crate) async fn admit_parquet_footer(
    path: &std::path::Path,
    budget: &Budget,
) -> Result<tokio::sync::OwnedSemaphorePermit> {
    admit_footer(path, budget, Some(budget.limits.max_metadata_bytes)).await
}

/// Admits a spill file's footer: charged, but not judged by the allowance.
///
/// `max_metadata_bytes` bounds metadata the engine did not produce. A spill's
/// footer is the engine's own: its size follows from the spill writer's row
/// groups, and the pinned line read it back with no check at all. Judging it
/// by that allowance refused a step according to how its batches happened to
/// fall. What bounds it now is the charge, which stays: a footer the shared
/// budget cannot hold is refused.
///
/// While the spill is written, `job::materialized::retain` charges each flushed
/// row group's live `RowGroupMetaData` against the shared budget and releases
/// that writer-side permit once `ArrowWriter::close` finishes; this function
/// then takes over the read-back charge for the serialized footer on disk.
///
/// Neither the handle nor the path makes a file the engine's own: the disk
/// manager also issues handles for byte copies of input files the engine did
/// not write (a managed job's retained input and native members). The caller
/// does. The sole caller, `read_spill` in `job::materialized`, passes the file
/// its step's spill writer has just closed; any other file goes through
/// [`admit_parquet_footer`]. `pub(crate)` is the narrowest visibility that
/// reaches that caller from this module.
///
/// # Errors
/// Refuses with `capacity` when the shared budget cannot hold the charge.
pub(crate) async fn admit_spill_footer(
    file: &dyn SpillFile,
    budget: &Budget,
) -> Result<tokio::sync::OwnedSemaphorePermit> {
    admit_footer(Budget::scratch_path(file)?, budget, None).await
}

/// Admits every non-empty `.parquet` file under `dir` before native listing and schema inference.
///
/// Matches DataFusion's default `ListingTableUrl` subdirectory rule: descends only into
/// Hive-partitioned subdirectories whose directory name contains `'='`, ignoring non-Hive
/// subdirectories. Each file's footer and declared page-index ranges are validated against
/// `max_metadata_bytes` before DataFusion decodes them, and the returned permit
/// reserves the largest concurrent metadata load bounded by
/// `compute_threads.min(32)`. Returns `None` when `dir` contains no non-empty
/// `.parquet` files so callers preserve their existing `missing_input` refusal.
///
/// # Errors
/// Refuses with `metadata_capacity` when the file inventory, any footer, or
/// any page-index range exceeds `max_metadata_bytes`, and with `capacity` when
/// the shared budget cannot hold the concurrent metadata charge.
pub(crate) async fn admit_parquet_directory_footers(
    dir: &std::path::Path,
    budget: &Budget,
) -> Result<Option<tokio::sync::OwnedSemaphorePermit>> {
    let mut stack = vec![dir.to_path_buf()];
    let mut files = Vec::new();
    while let Some(current) = stack.pop() {
        let mut entries = tokio::fs::read_dir(&current).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            let file_type = entry.file_type().await?;
            if file_type.is_dir() {
                if path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.contains('='))
                {
                    stack.push(path);
                }
                continue;
            }
            let is_parquet = path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".parquet"));
            if !is_parquet {
                continue;
            }
            let metadata = tokio::fs::metadata(&path).await?;
            if !metadata.is_file() || metadata.len() == 0 {
                continue;
            }
            files.push(path);
            if files.len().saturating_mul(256) > budget.limits.max_metadata_bytes {
                return Err(Error::refusal(
                    "metadata_capacity",
                    "Parquet directory file inventory exceeds metadata allowance",
                ));
            }
        }
    }
    if files.is_empty() {
        return Ok(None);
    }
    files.sort();
    let allowance = Some(budget.limits.max_metadata_bytes);
    let mut charges = Vec::with_capacity(files.len());
    for file in &files {
        let mut reader = tokio::fs::File::open(file).await?;
        let bytes = reader.metadata().await?.len();
        let (footer_len, footer_start) = footer_bounds(&mut reader, bytes, allowance).await?;
        let transport = usize::try_from(bytes.min(2 << 20)).map_err(|_| capacity())?;
        let footer_charge = footer_len
            .checked_mul(16)
            .and_then(|size| size.checked_add(transport))
            .ok_or_else(capacity)?;
        let _decode = budget.reserve_or_evict_metadata(footer_charge)?;
        let encoded = reader
            .get_bytes(footer_start..bytes - 8)
            .await
            .map_err(|_| invalid())?;
        if encoded.len() != footer_len {
            return Err(invalid());
        }
        let metadata = ParquetMetaDataReader::decode_metadata(&encoded).map_err(|_| invalid())?;
        drop(encoded);
        let bounds = page_index_bounds(&metadata, footer_len, footer_start, allowance)?;
        let total = footer_charge
            .checked_add(bounds.charge()?)
            .ok_or_else(capacity)?;
        charges.push(total);
    }
    charges.sort_unstable_by(|left, right| right.cmp(left));
    let concurrent = budget.limits.compute_threads.clamp(1, 32);
    let mut reserved_bytes = 0usize;
    for charge in charges.into_iter().take(concurrent) {
        reserved_bytes = reserved_bytes.checked_add(charge).ok_or_else(capacity)?;
    }
    let permit = budget.reserve_or_evict_metadata(reserved_bytes)?;
    Ok(Some(permit))
}

/// Validated Parquet page-index byte bounds for one file.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PageIndexBounds {
    pub(crate) span: usize,
    pub(crate) decoded_bytes: usize,
}
impl PageIndexBounds {
    /// Conservative native/Arrow page-index charge matching `admit_footer`.
    pub(crate) fn charge(self) -> Result<usize> {
        self.decoded_bytes
            .checked_mul(16)
            .and_then(|bytes| bytes.checked_add(self.span.checked_mul(2)?))
            .ok_or_else(capacity)
    }

    /// Temporary decode headroom while fetching and parsing page indexes.
    pub(crate) fn decode_headroom(self) -> Result<usize> {
        self.decoded_bytes
            .checked_mul(4)
            .and_then(|bytes| bytes.checked_add(self.span))
            .ok_or_else(capacity)
    }
}

/// Validates a Parquet file's declared page-index ranges against `allowance`.
///
/// # Errors
/// Refuses malformed ranges with `export_read` and oversized ranges with
/// `metadata_capacity`.
pub(crate) fn page_index_bounds(
    metadata: &parquet::file::metadata::ParquetMetaData,
    footer_len: usize,
    footer_start: u64,
    allowance: Option<usize>,
) -> Result<PageIndexBounds> {
    let mut indexes = IndexRanges::default();
    for column in metadata
        .row_groups()
        .iter()
        .flat_map(|group| group.columns())
    {
        for (offset, length) in [
            (column.column_index_offset(), column.column_index_length()),
            (column.offset_index_offset(), column.offset_index_length()),
        ] {
            indexes.add(offset, length, footer_start)?;
        }
    }
    indexes.bounds(footer_len, allowance)
}

/// Charges a footer and its index ranges, judging them by `allowance` if one is given.
async fn admit_footer(
    path: &std::path::Path,
    budget: &Budget,
    allowance: Option<usize>,
) -> Result<tokio::sync::OwnedSemaphorePermit> {
    let mut reader = tokio::fs::File::open(path).await?;
    let bytes = reader.metadata().await?.len();
    let (footer_len, footer_start) = footer_bounds(&mut reader, bytes, allowance).await?;
    // Admit the bounded footer before decoding its maintained native index
    // descriptors. DataFusion eagerly decodes page indexes while inferring a
    // schema, even before cache insertion or physical page-pruning decisions.
    // Local metadata ranges cannot exceed this exact immutable file. Keep the
    // existing transport ceiling without reserving it for a tiny file; decoded
    // footer and validated enclosing-index allowances remain separate.
    let transport = usize::try_from(bytes.min(2 << 20)).map_err(|_| capacity())?;
    let mut memory = budget.reserve_or_evict_metadata(
        footer_len
            .checked_mul(16)
            .and_then(|size| size.checked_add(transport))
            .ok_or_else(capacity)?,
    )?;
    let encoded = reader
        .get_bytes(footer_start..bytes - 8)
        .await
        .map_err(|_| invalid())?;
    if encoded.len() != footer_len {
        return Err(invalid());
    }
    let metadata = ParquetMetaDataReader::decode_metadata(&encoded).map_err(|_| invalid())?;
    let index_charge =
        page_index_bounds(&metadata, footer_len, footer_start, allowance)?.charge()?;
    // Provider/plan ownership retains this allowance through native readers,
    // including bare metadata Arcs that may outlive a cache entry. Sixteen is
    // the same conservative native/Arrow decode estimate as footer admission;
    // it is not a whole-process RSS claim. Cache residency is charged separately.
    memory.merge(budget.reserve_or_evict_metadata(index_charge)?);
    Ok(memory)
}

#[derive(Default)]
struct IndexRanges {
    decoded_bytes: usize,
    first: Option<u64>,
    end: u64,
}
impl IndexRanges {
    fn add(&mut self, offset: Option<i64>, length: Option<i32>, footer_start: u64) -> Result<()> {
        let bytes = index_range_bytes(offset, length, footer_start)?;
        self.decoded_bytes = self.decoded_bytes.checked_add(bytes).ok_or_else(capacity)?;
        if let Some(offset) = offset {
            let offset = u64::try_from(offset).map_err(|_| invalid())?;
            self.first = Some(self.first.map_or(offset, |first| first.min(offset)));
            self.end = self
                .end
                .max(offset.checked_add(bytes as u64).ok_or_else(invalid)?);
        }
        Ok(())
    }
    fn bounds(&self, footer_bytes: usize, allowance: Option<usize>) -> Result<PageIndexBounds> {
        // Parquet 58.4 fetches one enclosing page-index range, including gaps.
        let span = usize::try_from(self.end.saturating_sub(self.first.unwrap_or(self.end)))
            .map_err(|_| capacity())?;
        if let Some(limit) = allowance
            && footer_bytes
                .checked_add(span.max(self.decoded_bytes))
                .is_none_or(|bytes| bytes > limit)
        {
            return Err(Error::refusal(
                "metadata_capacity",
                "Parquet footer and enclosing page-index range exceed metadata allowance",
            ));
        }
        Ok(PageIndexBounds {
            span,
            decoded_bytes: self.decoded_bytes,
        })
    }
    #[cfg(test)]
    fn charge(&self, footer_bytes: usize, allowance: Option<usize>) -> Result<usize> {
        self.bounds(footer_bytes, allowance)?.charge()
    }
}

fn index_range_bytes(offset: Option<i64>, length: Option<i32>, footer_start: u64) -> Result<usize> {
    match (offset, length) {
        (None, None) => Ok(0),
        (Some(offset), Some(length)) => {
            let offset = u64::try_from(offset).map_err(|_| invalid())?;
            let length = usize::try_from(length).map_err(|_| invalid())?;
            if offset < 4
                || length == 0
                || offset
                    .checked_add(length as u64)
                    .is_none_or(|end| end > footer_start)
            {
                return Err(invalid());
            }
            Ok(length)
        }
        _ => Err(invalid()),
    }
}

async fn footer_bounds(
    reader: &mut dyn AsyncFileReader,
    bytes: u64,
    allowance: Option<usize>,
) -> Result<(usize, u64)> {
    if bytes < 12 {
        return Err(invalid());
    }
    // Bound the footer before allocating or decoding it. Supply the decoded
    // interpretation to the maintained stream builder rather than rereading it.
    let tail = reader
        .get_bytes(bytes - 8..bytes)
        .await
        .map_err(|_| invalid())?;
    let tail: [u8; 8] = tail.as_ref().try_into().map_err(|_| invalid())?;
    let footer_len = FooterTail::try_from(tail)
        .map_err(|_| invalid())?
        .metadata_length();
    if allowance.is_some_and(|limit| footer_len > limit) {
        return Err(Error::refusal(
            "metadata_capacity",
            "export footer exceeds metadata allowance",
        ));
    }
    let footer_start = bytes
        .checked_sub(8 + footer_len as u64)
        .filter(|start| *start >= 4)
        .ok_or_else(invalid)?;
    Ok((footer_len, footer_start))
}

async fn read_prepared(
    budget: &Budget,
    reader: Box<dyn AsyncFileReader>,
    metadata: parquet::file::metadata::ParquetMetaData,
    metadata_memory: tokio::sync::OwnedSemaphorePermit,
    transport: tokio::sync::OwnedSemaphorePermit,
    footer_start: u64,
) -> Result<SendableRecordBatchStream> {
    // The async reader buffers one selected row group. Admit its largest exact
    // compressed and declared decoded size before payload ranges are requested.
    let mut largest_group = 0usize;
    for group in metadata.row_groups() {
        let mut bytes = 0usize;
        for column in group.columns() {
            let (start, length) = column.byte_range();
            if start < 4
                || start
                    .checked_add(length)
                    .is_none_or(|end| end > footer_start)
            {
                return Err(invalid());
            }
            for size in [column.compressed_size(), column.uncompressed_size()] {
                let size = usize::try_from(size).map_err(|_| invalid())?;
                bytes = bytes.checked_add(size).ok_or_else(capacity)?;
            }
        }
        largest_group = largest_group.max(bytes);
    }
    let payload_memory = budget.reserve(
        largest_group
            .checked_add(
                budget
                    .limits
                    .max_batch_bytes
                    .checked_mul(2)
                    .ok_or_else(capacity)?,
            )
            .ok_or_else(capacity)?,
    )?;
    let metadata = ArrowReaderMetadata::try_new(Arc::new(metadata), Default::default())
        .map_err(|_| invalid())?;
    let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, metadata)
        .with_batch_size(budget.limits.batch_rows);
    let schema = builder.schema().clone();
    let stream = builder.build().map_err(|_| invalid())?;
    let limit = budget.limits.max_batch_bytes;
    let stream = futures::stream::try_unfold(
        (
            stream,
            std::collections::VecDeque::<arrow::record_batch::RecordBatch>::new(),
            transport,
            metadata_memory,
            payload_memory,
            budget.clone(),
        ),
        move |(mut stream, mut pending, transport, metadata_memory, payload_memory, budget)| async move {
            loop {
                if let Some(batch) = pending.pop_front() {
                    return Ok(Some((
                        batch,
                        (stream, pending, transport, metadata_memory, payload_memory, budget),
                    )));
                }
                let Some(batch) = stream.try_next().await.map_err(|_| invalid())? else {
                    return Ok(None);
                };
                for slice in super::split_oversized_batch(batch, limit, &budget).map_err(|_| {
                    Error::refusal("oversized_batch", "export batch exceeds the byte allowance")
                })? {
                    if super::effective_batch_bytes(&slice) > limit {
                        return Err(Error::refusal(
                            "oversized_batch",
                            "export batch exceeds the byte allowance",
                        ));
                    }
                    pending.push_back(slice);
                }
            }
        },
    )
    .map_err(|error: Error| datafusion::error::DataFusionError::External(Box::new(error)));
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
}

// Rust guideline compliant 2026-02-21

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{budget::Limits, model::Id};
    use arrow::{
        array::{Array, Int64Array},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use parquet::arrow::ArrowWriter;

    #[test]
    fn metadata_index_ranges_refuse_incomplete_negative_overflow_and_out_of_file_descriptors() {
        assert_eq!(index_range_bytes(Some(4), Some(12), 16).unwrap(), 12);
        assert_eq!(index_range_bytes(None, None, 16).unwrap(), 0);
        for (offset, length) in [
            (Some(-1), Some(1)),
            (Some(4), Some(-1)),
            (Some(4), None),
            (None, Some(4)),
            (Some(4), Some(13)),
            (Some(i64::MAX), Some(i32::MAX)),
        ] {
            assert!(index_range_bytes(offset, length, 16).is_err());
        }
    }

    #[test]
    fn metadata_index_ranges_charge_the_actual_transport_gap() {
        let mut indexes = IndexRanges::default();
        indexes.add(Some(4), Some(8), 20000).unwrap();
        indexes.add(Some(19990), Some(8), 20000).unwrap();
        assert_eq!(indexes.decoded_bytes, 16);
        assert_eq!(
            indexes.charge(512, Some(4096)).unwrap_err().code(),
            "metadata_capacity"
        );
        assert_eq!(
            indexes.charge(512, Some(32768)).unwrap(),
            16 * 16 + (19998 - 4) * 2
        );
    }

    #[tokio::test]
    async fn local_flat_reader_holds_shared_capacity_until_stream_drop() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("export.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![Some(7), None]))],
        )
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let (digest, bytes) = super::super::digest(&path).unwrap();
        let object = ObjectRef {
            owner: Id::new("owner").unwrap(),
            path: path.to_string_lossy().into_owned(),
            digest,
            bytes,
        };
        let budget = Budget::new(Limits {
            memory_bytes: 16 << 20,
            max_batch_bytes: 1 << 20,
            batch_rows: 1,
            ..Limits::default()
        })
        .unwrap();
        let mut stream = Objects::Local
            .read_flat_parquet(&object, &budget)
            .await
            .unwrap();
        assert!(budget.reserve(budget.limits.memory_bytes / 2).is_err());
        let first = stream.try_next().await.unwrap().unwrap();
        assert_eq!(first.num_rows(), 1);
        let id = first
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(!id.is_null(0));
        assert_eq!(id.value(0), 7);
        drop(first);
        drop(stream);
        let _all = budget.reserve(budget.limits.memory_bytes / 2).unwrap();
    }

    #[tokio::test]
    async fn directory_admission_ignores_non_hive_subdirs_and_admits_hive_partitions() {
        use crate::job::Job;
        use parquet::file::properties::{EnabledStatistics, WriterProperties};

        let write_file = |path: &std::path::Path, rows: i64, page_rows: Option<usize>| {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let props = page_rows.map(|page_rows| {
                WriterProperties::builder()
                    .set_statistics_enabled(EnabledStatistics::Page)
                    .set_data_page_row_count_limit(page_rows)
                    .set_write_batch_size(page_rows)
                    .build()
            });
            let mut writer =
                ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema.clone(), props)
                    .unwrap();
            writer
                .write(
                    &RecordBatch::try_new(
                        schema,
                        vec![Arc::new(Int64Array::from_iter_values(0..rows))],
                    )
                    .unwrap(),
                )
                .unwrap();
            writer.close().unwrap();
        };

        let root = tempfile::tempdir().unwrap();
        let data_dir = root.path().join("dataset");
        let ignored_dir = data_dir.join("notes");
        let hive_dir = data_dir.join("part=1");
        std::fs::create_dir_all(&ignored_dir).unwrap();
        std::fs::create_dir_all(&hive_dir).unwrap();

        // Valid Hive partition file + corrupt/oversized files inside a non-Hive subdir.
        write_file(&hive_dir.join("valid.parquet"), 4, None);
        std::fs::write(ignored_dir.join("corrupt.parquet"), b"not parquet bytes").unwrap();
        write_file(&ignored_dir.join("oversized.parquet"), 4096, Some(1));

        let limits = Limits {
            memory_bytes: 128 << 20,
            scratch_bytes: 8 << 20,
            max_metadata_bytes: 4096,
            batch_rows: 32,
            max_batch_bytes: 128 << 10,
            compute_threads: 2,
        };
        let budget = Budget::in_workspace(limits.clone(), &root.path().join("scratch1")).unwrap();
        let job = Job::from_budget(budget).unwrap();
        job.register_parquet("dataset", &data_dir).await.unwrap();
        let batches = job
            .sql("SELECT id FROM dataset ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            4,
            "non-Hive subdirectory files must be ignored while Hive part=1/ files are read"
        );

        // Now place an oversized file inside a Hive subdirectory (`part=2/`) and verify
        // directory admission refuses it with `metadata_capacity` before decode.
        let hive_bad_dir = data_dir.join("part=2");
        std::fs::create_dir_all(&hive_bad_dir).unwrap();
        write_file(&hive_bad_dir.join("oversized.parquet"), 4096, Some(1));
        let budget2 = Budget::in_workspace(limits, &root.path().join("scratch2")).unwrap();
        let job2 = Job::from_budget(budget2.clone()).unwrap();
        let error = job2
            .register_parquet("dataset", &data_dir)
            .await
            .unwrap_err();
        assert_eq!(error.code(), "metadata_capacity", "{error}");
        assert_eq!(
            budget2
                .runtime_env()
                .cache_manager
                .get_file_metadata_cache()
                .len(),
            0,
            "oversized Hive partition file must be refused before native schema inference"
        );
    }
}
