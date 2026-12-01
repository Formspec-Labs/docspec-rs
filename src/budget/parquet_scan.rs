//! Bound native Parquet scan metadata and row-group decode memory under the SQL budget.
//!
//! Native `ParquetSource` scans fetch and decode footers, page indexes, and row-group
//! buffers directly through `ParquetFileReaderFactory` without charging DataFusion's
//! `MemoryPool`. This module attaches [`AdmittedParquetReaders`] to every native Parquet
//! `DataSourceExec` through [`BoundParquetScans`] so concurrent branches share one
//! admitted [`ParquetMetaData`] allocation and every fetched byte range reserves both its
//! compressed buffer and active decode working set before I/O begins.
// Rust guideline compliant 2026-02-21

use super::Budget;
use crate::{Error, Result};
use bytes::Bytes;
use datafusion::{
    common::{
        DataFusionError,
        config::ConfigOptions,
        tree_node::{Transformed, TreeNode},
    },
    datasource::{
        listing::PartitionedFile,
        physical_plan::{
            FileScanConfig, FileScanConfigBuilder, ParquetFileMetrics, ParquetFileReaderFactory,
            ParquetSource, parquet::metadata::CachedParquetMetaData,
        },
        source::DataSourceExec,
    },
    execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadata, FileMetadataCache},
    object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, path::Path as ObjectPath},
    physical_optimizer::PhysicalOptimizerRule,
    physical_plan::{ExecutionPlan, metrics::ExecutionPlanMetricsSet},
};
use futures::{FutureExt, future::BoxFuture};
use parquet::{
    arrow::{
        arrow_reader::ArrowReaderOptions,
        async_reader::{AsyncFileReader, MetadataFetch},
    },
    errors::ParquetError,
    file::metadata::{FooterTail, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader},
};
use std::{
    collections::HashMap,
    fmt,
    ops::Range,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::sync::{OnceCell, OwnedSemaphorePermit};

/// Physical optimizer rule name for bounding native Parquet scans.
pub(crate) const NAME: &str = "bound_parquet_scans";

/// Minimum active decode working set reserved per overlapping column chunk.
///
/// Covers one active decompressed page without over-charging narrow-batch scans
/// over wide multi-column schemas.
const MIN_COLUMN_DECODE_WORKING_BYTES: usize = 64 << 10;

/// Maximum stale weak entries retained before pruning registry maps.
const PRUNE_THRESHOLD: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct MetadataKey {
    location: String,
    size: u64,
    last_modified_secs: i64,
    last_modified_nanos: u32,
    e_tag: Option<String>,
    include_page_index: bool,
}
impl MetadataKey {
    fn from_meta(meta: &ObjectMeta, include_page_index: bool) -> Self {
        Self {
            location: meta.location.to_string(),
            size: meta.size,
            last_modified_secs: meta.last_modified.timestamp(),
            last_modified_nanos: meta.last_modified.timestamp_subsec_nanos(),
            e_tag: meta.e_tag.clone(),
            include_page_index,
        }
    }
}

enum MetadataOwner {
    /// Held through `AdmittedMetadataCache`'s `HeldMetadata`, keeping its budget
    /// permit alive even after cache eviction.
    Cached { _entry: Arc<dyn FileMetadata> },
    /// Held directly when cache residency is declined or skipped (for example,
    /// oversize spill footers or tight cache ceilings).
    Direct(OwnedSemaphorePermit),
}
impl fmt::Debug for MetadataOwner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cached { .. } => f.write_str("Cached"),
            Self::Direct(permit) => f
                .debug_tuple("Direct")
                .field(&permit.num_permits())
                .finish(),
        }
    }
}

/// File byte span of one Parquet row group, sorted by `start` for O(log G) lookup.
#[derive(Clone, Copy, Debug)]
struct RowGroupSpan {
    start: u64,
    end: u64,
    prefix_max_end: u64,
    group_index: usize,
}

/// Live Parquet metadata paired with the budget admission covering its memory.
#[derive(Debug)]
pub(crate) struct AdmittedMetadata {
    metadata: Arc<ParquetMetaData>,
    row_group_spans: Vec<RowGroupSpan>,
    _owner: MetadataOwner,
}
impl AdmittedMetadata {
    fn new(metadata: Arc<ParquetMetaData>, owner: MetadataOwner) -> Self {
        let mut spans = Vec::with_capacity(metadata.num_row_groups());
        for (group_index, group) in metadata.row_groups().iter().enumerate() {
            let mut min_start = u64::MAX;
            let mut max_end = 0u64;
            for chunk in group.columns() {
                let (chunk_start, chunk_len) = chunk.byte_range();
                let chunk_end = chunk_start.saturating_add(chunk_len);
                if chunk_end > chunk_start {
                    min_start = min_start.min(chunk_start);
                    max_end = max_end.max(chunk_end);
                }
            }
            if max_end > min_start {
                spans.push(RowGroupSpan {
                    start: min_start,
                    end: max_end,
                    prefix_max_end: max_end,
                    group_index,
                });
            }
        }
        spans.sort_unstable_by_key(|span| span.start);
        let mut running_max = 0u64;
        for span in &mut spans {
            running_max = running_max.max(span.end);
            span.prefix_max_end = running_max;
        }
        Self {
            metadata,
            row_group_spans: spans,
            _owner: owner,
        }
    }

    fn metadata(&self) -> &Arc<ParquetMetaData> {
        &self.metadata
    }

    /// Calls `visit` for every row group whose column-chunk byte span overlaps `range`.
    fn for_each_overlapping_row_group(
        &self,
        range: &Range<u64>,
        mut visit: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        // Only spans with `span.start < range.end` can overlap `range`.
        let upper = self
            .row_group_spans
            .partition_point(|span| span.start < range.end);
        for span in self.row_group_spans[..upper].iter().rev() {
            if span.prefix_max_end <= range.start {
                break;
            }
            if span.end > range.start {
                visit(span.group_index)?;
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct RegistryState {
    live: HashMap<MetadataKey, Weak<AdmittedMetadata>>,
    inflight: HashMap<MetadataKey, Weak<OnceCell<Arc<AdmittedMetadata>>>>,
}
impl RegistryState {
    fn prune_if_needed(&mut self) {
        if self.live.len() > PRUNE_THRESHOLD {
            self.live.retain(|_, value| value.strong_count() > 0);
        }
        if self.inflight.len() > PRUNE_THRESHOLD {
            self.inflight.retain(|_, value| value.strong_count() > 0);
        }
    }
}

/// Shared metadata deduplication and in-flight coalescing registry per [`Budget`].
///
/// Multiple `UNION ALL` branches or partitions opening the same Parquet file
/// concurrently coalesce onto one bounded decode and share a single admitted
/// [`ParquetMetaData`] allocation even after cache eviction or when a spill file
/// exceeds `max_metadata_bytes`.
#[derive(Default)]
pub(crate) struct ParquetMetadataRegistry {
    state: Mutex<RegistryState>,
    decode_count: AtomicUsize,
}
impl fmt::Debug for ParquetMetadataRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetMetadataRegistry")
            .field("decode_count", &self.decode_count.load(Ordering::Relaxed))
            .finish()
    }
}
impl ParquetMetadataRegistry {
    #[cfg(test)]
    pub(crate) fn decode_count(&self) -> usize {
        self.decode_count.load(Ordering::Relaxed)
    }

    /// Returns any currently live admitted metadata for `object_meta`.
    fn get_live(&self, object_meta: &ObjectMeta) -> Option<Arc<AdmittedMetadata>> {
        let state = self.state.lock().ok()?;
        let indexed = MetadataKey::from_meta(object_meta, true);
        if let Some(found) = state.live.get(&indexed).and_then(Weak::upgrade) {
            return Some(found);
        }
        let footer = MetadataKey::from_meta(object_meta, false);
        state.live.get(&footer).and_then(Weak::upgrade)
    }

    fn lookup_live_locked(
        state: &RegistryState,
        object_meta: &ObjectMeta,
        wants_page_index: bool,
    ) -> Option<Arc<AdmittedMetadata>> {
        let indexed = MetadataKey::from_meta(object_meta, true);
        if let Some(found) = state.live.get(&indexed).and_then(Weak::upgrade) {
            return Some(found);
        }
        if !wants_page_index {
            let footer = MetadataKey::from_meta(object_meta, false);
            if let Some(found) = state.live.get(&footer).and_then(Weak::upgrade) {
                return Some(found);
            }
        }
        None
    }

    fn record_live(&self, object_meta: &ObjectMeta, admitted: &Arc<AdmittedMetadata>) {
        let has_index = metadata_has_complete_page_index(admitted.metadata());
        let key = MetadataKey::from_meta(object_meta, has_index);
        if let Ok(mut state) = self.state.lock() {
            state.live.insert(key, Arc::downgrade(admitted));
            state.prune_if_needed();
        }
    }

    /// Loads or joins an admitted [`ParquetMetaData`] for `object_meta`.
    async fn load(
        &self,
        store: &Arc<dyn ObjectStore>,
        object_meta: &ObjectMeta,
        metadata_cache: Option<&Arc<FileMetadataCache>>,
        budget: &Budget,
        allow_oversize_footer: bool,
        options: Option<&ArrowReaderOptions>,
    ) -> parquet::errors::Result<Arc<AdmittedMetadata>> {
        let wants_page_index = match options {
            Some(opts) => {
                opts.column_index_policy() != PageIndexPolicy::Skip
                    || opts.offset_index_policy() != PageIndexPolicy::Skip
            }
            None => metadata_cache.is_some(),
        };

        // Fast path 1: share any already-live admitted metadata.
        if let Ok(state) = self.state.lock()
            && let Some(found) = Self::lookup_live_locked(&state, object_meta, wants_page_index)
        {
            return Ok(found);
        }

        // Fast path 2: reuse a valid entry from `AdmittedMetadataCache` without
        // charging a duplicate permit; cloning `cached.file_metadata` keeps its
        // `HeldMetadata` permit alive even if the cache evicts the entry later.
        if let Some(cache) = metadata_cache
            && let Some(cached) = cache.get(&object_meta.location)
            && cached.is_valid_for(object_meta)
            && let Some(cached_parquet) = cached
                .file_metadata
                .as_any()
                .downcast_ref::<CachedParquetMetaData>()
        {
            let cached_meta = Arc::clone(cached_parquet.parquet_metadata());
            if metadata_has_complete_page_index(&cached_meta) || !wants_page_index {
                let admitted = Arc::new(AdmittedMetadata::new(
                    cached_meta,
                    MetadataOwner::Cached {
                        _entry: cached.file_metadata,
                    },
                ));
                self.record_live(object_meta, &admitted);
                return Ok(admitted);
            }
        }

        // Slow path: coalesce concurrent misses on the same file + index policy.
        let key = MetadataKey::from_meta(object_meta, wants_page_index);
        let cell = {
            let mut state = self.state.lock().map_err(|_| {
                ParquetError::External(Box::new(Error::refusal(
                    "worker",
                    "parquet metadata registry is poisoned",
                )))
            })?;
            if let Some(found) = Self::lookup_live_locked(&state, object_meta, wants_page_index) {
                return Ok(found);
            }
            state.prune_if_needed();
            if let Some(existing) = state.inflight.get(&key).and_then(Weak::upgrade) {
                existing
            } else {
                let cell = Arc::new(OnceCell::new());
                state.inflight.insert(key.clone(), Arc::downgrade(&cell));
                cell
            }
        };

        let admitted = cell
            .get_or_try_init(|| async {
                self.decode_admitted(
                    store,
                    object_meta,
                    metadata_cache,
                    budget,
                    allow_oversize_footer,
                    wants_page_index,
                )
                .await
            })
            .await?;

        Ok(Arc::clone(admitted))
    }

    async fn decode_admitted(
        &self,
        store: &Arc<dyn ObjectStore>,
        object_meta: &ObjectMeta,
        metadata_cache: Option<&Arc<FileMetadataCache>>,
        budget: &Budget,
        allow_oversize_footer: bool,
        wants_page_index: bool,
    ) -> parquet::errors::Result<Arc<AdmittedMetadata>> {
        self.decode_count.fetch_add(1, Ordering::Relaxed);
        let file_size = object_meta.size;
        if file_size < 12 {
            return Err(ParquetError::General(format!(
                "Parquet file {} is smaller than 12 bytes",
                object_meta.location
            )));
        }
        let tail = store
            .get_range(&object_meta.location, file_size - 8..file_size)
            .await
            .map_err(|err| ParquetError::External(Box::new(err)))?;
        let tail_bytes: [u8; 8] = tail
            .as_ref()
            .try_into()
            .map_err(|_| ParquetError::General("truncated Parquet footer tail".into()))?;
        let footer_len = FooterTail::try_from(tail_bytes)?.metadata_length();
        let allowance = (!allow_oversize_footer).then_some(budget.limits.max_metadata_bytes);
        if allowance.is_some_and(|limit| footer_len > limit) {
            return Err(refusal_to_parquet(Error::refusal(
                "metadata_capacity",
                "Parquet footer exceeds metadata allowance",
            )));
        }
        let footer_start = file_size
            .checked_sub(8 + footer_len as u64)
            .filter(|start| *start >= 4)
            .ok_or_else(|| ParquetError::General("invalid Parquet footer length".into()))?;

        // Reserve temporary decode headroom covering the serialized footer and
        // Thrift parse before reading the footer bytes.
        let decode_headroom = footer_len
            .checked_mul(4)
            .ok_or_else(|| refusal_to_parquet(capacity_overflow()))?;
        let mut permit = budget
            .reserve_or_evict_metadata(decode_headroom)
            .map_err(refusal_to_parquet)?;

        let encoded = store
            .get_range(&object_meta.location, footer_start..file_size - 8)
            .await
            .map_err(|err| ParquetError::External(Box::new(err)))?;
        if encoded.len() != footer_len {
            return Err(ParquetError::General(
                "Parquet footer read returned fewer bytes than declared".into(),
            ));
        }
        let mut metadata = ParquetMetaDataReader::decode_metadata(&encoded)?;
        drop(encoded);

        if wants_page_index {
            let bounds =
                crate::storage::page_index_bounds(&metadata, footer_len, footer_start, allowance)
                    .map_err(refusal_to_parquet)?;
            let index_headroom = bounds.decode_headroom().map_err(refusal_to_parquet)?;
            if index_headroom > 0 {
                let extra = budget
                    .reserve_or_evict_metadata(index_headroom)
                    .map_err(refusal_to_parquet)?;
                permit.merge(extra);
            }
            let mut reader = ParquetMetaDataReader::new_with_metadata(metadata)
                .with_page_index_policy(PageIndexPolicy::Optional);
            let fetch = StoreMetadataFetch {
                store: Arc::clone(store),
                location: object_meta.location.clone(),
            };
            reader.load_page_index(fetch).await?;
            metadata = reader.finish()?;
        }

        let metadata = Arc::new(metadata);
        let steady_bytes = metadata.memory_size().saturating_add(128);
        let steady_permit = resize_permit(budget, permit, steady_bytes)?;

        // Try placing the decoded metadata into `AdmittedMetadataCache`. If the
        // cache admits it, transfer ownership to the cache's `HeldMetadata` so
        // steady-state metadata residency is charged once, not twice.
        let owner = if let Some(cache) = metadata_cache
            && steady_bytes <= cache.cache_limit()
        {
            cache.put(
                &object_meta.location,
                CachedFileMetadataEntry::new(
                    object_meta.clone(),
                    Arc::new(CachedParquetMetaData::new(Arc::clone(&metadata))),
                ),
            );
            if let Some(entry) = cache.get(&object_meta.location)
                && entry.is_valid_for(object_meta)
                && entry
                    .file_metadata
                    .as_any()
                    .downcast_ref::<CachedParquetMetaData>()
                    .is_some_and(|cached| Arc::ptr_eq(cached.parquet_metadata(), &metadata))
            {
                drop(steady_permit);
                MetadataOwner::Cached {
                    _entry: entry.file_metadata,
                }
            } else {
                MetadataOwner::Direct(steady_permit)
            }
        } else {
            MetadataOwner::Direct(steady_permit)
        };

        let admitted = Arc::new(AdmittedMetadata::new(metadata, owner));
        self.record_live(object_meta, &admitted);
        Ok(admitted)
    }
}

fn metadata_has_complete_page_index(metadata: &ParquetMetaData) -> bool {
    metadata
        .page_index()
        .is_some_and(|page_index| page_index.is_complete())
}

fn refusal_to_parquet(error: Error) -> ParquetError {
    ParquetError::External(Box::new(error))
}

fn capacity_overflow() -> Error {
    Error::refusal(
        "capacity",
        "Parquet scan admission exceeds addressable bytes",
    )
}

/// Resizes `permit` to hold exactly `target` bytes without releasing below `target`.
fn resize_permit(
    budget: &Budget,
    mut permit: OwnedSemaphorePermit,
    target: usize,
) -> parquet::errors::Result<OwnedSemaphorePermit> {
    let held = permit.num_permits();
    if held == target {
        return Ok(permit);
    }
    if held > target {
        let exact = permit
            .split(target)
            .expect("target is strictly smaller than held permits");
        drop(permit);
        return Ok(exact);
    }
    let delta = target - held;
    let extra = budget
        .reserve_or_evict_metadata(delta)
        .map_err(refusal_to_parquet)?;
    permit.merge(extra);
    Ok(permit)
}

struct StoreMetadataFetch {
    store: Arc<dyn ObjectStore>,
    location: ObjectPath,
}
impl MetadataFetch for StoreMetadataFetch {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        let store = Arc::clone(&self.store);
        let location = self.location.clone();
        async move {
            store
                .get_range(&location, range)
                .await
                .map_err(|err| ParquetError::External(Box::new(err)))
        }
        .boxed()
    }
}

/// Zero-copy [`Bytes`] owner keeping a scan byte-range budget permit alive until dropped.
struct AdmittedBytes {
    bytes: Bytes,
    _permit: OwnedSemaphorePermit,
}
impl AsRef<[u8]> for AdmittedBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

#[derive(Debug)]
struct AdmittedParquetReaders {
    store: Arc<dyn ObjectStore>,
    metadata_cache: Option<Arc<FileMetadataCache>>,
    budget: Budget,
    allow_oversize_footer: bool,
    batch_rows: usize,
}
impl ParquetFileReaderFactory for AdmittedParquetReaders {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        _metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> datafusion::common::Result<Box<dyn AsyncFileReader + Send>> {
        let file_metrics = ParquetFileMetrics::new(
            partition_index,
            partitioned_file.object_meta.location.as_ref(),
            metrics,
        );
        Ok(Box::new(AdmittedParquetFileReader {
            file_metrics,
            store: Arc::clone(&self.store),
            partitioned_file,
            metadata_cache: self.metadata_cache.clone(),
            budget: self.budget.clone(),
            allow_oversize_footer: self.allow_oversize_footer,
            batch_rows: self.batch_rows.max(1),
            admitted_metadata: None,
        }))
    }
}

struct AdmittedParquetFileReader {
    file_metrics: ParquetFileMetrics,
    store: Arc<dyn ObjectStore>,
    partitioned_file: PartitionedFile,
    metadata_cache: Option<Arc<FileMetadataCache>>,
    budget: Budget,
    allow_oversize_footer: bool,
    batch_rows: usize,
    admitted_metadata: Option<Arc<AdmittedMetadata>>,
}
impl AdmittedParquetFileReader {
    /// Estimates compressed buffer + active decode working-set bytes for `range`.
    fn range_charge(&mut self, range: &Range<u64>) -> Result<usize> {
        let compressed = usize::try_from(range.end.saturating_sub(range.start))
            .map_err(|_| capacity_overflow())?;
        if compressed == 0 {
            return Ok(0);
        }
        if self.admitted_metadata.is_none() {
            self.admitted_metadata = self
                .budget
                .parquet_metadata()
                .get_live(&self.partitioned_file.object_meta);
        }
        let Some(admitted) = &self.admitted_metadata else {
            return Ok(compressed);
        };
        let mut decode_working = 0usize;
        let row_groups = admitted.metadata().row_groups();
        let batch_rows = self.batch_rows as u64;
        admitted.for_each_overlapping_row_group(range, |group_index| {
            let group = &row_groups[group_index];
            let rg_rows = u64::try_from(group.num_rows()).unwrap_or(0).max(1);
            let active_rows = batch_rows.min(rg_rows);
            for chunk in group.columns() {
                let (chunk_start, chunk_len) = chunk.byte_range();
                let chunk_end = chunk_start.saturating_add(chunk_len);
                let overlap_start = range.start.max(chunk_start);
                let overlap_end = range.end.min(chunk_end);
                if overlap_end <= overlap_start {
                    continue;
                }
                let overlap = overlap_end - overlap_start;
                let chunk_compressed = u64::try_from(chunk.compressed_size()).unwrap_or(0).max(1);
                let chunk_uncompressed = u64::try_from(chunk.uncompressed_size()).unwrap_or(0);
                if chunk_uncompressed == 0 {
                    continue;
                }
                let fetched_uncompressed = ((u128::from(chunk_uncompressed) * u128::from(overlap))
                    .div_ceil(u128::from(chunk_compressed)))
                .min(u128::from(chunk_uncompressed));
                let batch_decode = ((fetched_uncompressed * u128::from(active_rows))
                    .div_ceil(u128::from(rg_rows)))
                .min(fetched_uncompressed);
                let min_page = fetched_uncompressed.min(MIN_COLUMN_DECODE_WORKING_BYTES as u128);
                let col_decode =
                    usize::try_from(batch_decode.max(min_page)).map_err(|_| capacity_overflow())?;
                decode_working = decode_working
                    .checked_add(col_decode)
                    .ok_or_else(capacity_overflow)?;
            }
            Ok(())
        })?;
        compressed
            .checked_add(decode_working)
            .ok_or_else(capacity_overflow)
    }
}

impl AsyncFileReader for AdmittedParquetFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        let bytes_scanned = range.end.saturating_sub(range.start);
        self.file_metrics.bytes_scanned.add(bytes_scanned as usize);
        let charge = match self.range_charge(&range) {
            Ok(charge) => charge,
            Err(error) => return futures::future::ready(Err(refusal_to_parquet(error))).boxed(),
        };
        let permit = match self.budget.reserve_or_evict_metadata(charge) {
            Ok(permit) => permit,
            Err(error) => return futures::future::ready(Err(refusal_to_parquet(error))).boxed(),
        };
        let store = Arc::clone(&self.store);
        let location = self.partitioned_file.object_meta.location.clone();
        async move {
            let bytes = store
                .get_range(&location, range)
                .await
                .map_err(|err| ParquetError::External(Box::new(err)))?;
            Ok(Bytes::from_owner(AdmittedBytes {
                bytes,
                _permit: permit,
            }))
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>>
    where
        Self: Send,
    {
        let total_scanned: u64 = ranges.iter().map(|r| r.end.saturating_sub(r.start)).sum();
        self.file_metrics.bytes_scanned.add(total_scanned as usize);
        let mut per_range = Vec::with_capacity(ranges.len());
        let mut total_charge = 0usize;
        for range in &ranges {
            let charge = match self.range_charge(range) {
                Ok(charge) => charge,
                Err(error) => {
                    return futures::future::ready(Err(refusal_to_parquet(error))).boxed();
                }
            };
            total_charge = match total_charge.checked_add(charge) {
                Some(sum) => sum,
                None => {
                    return futures::future::ready(Err(refusal_to_parquet(capacity_overflow())))
                        .boxed();
                }
            };
            per_range.push(charge);
        }
        let mut permit = match self.budget.reserve_or_evict_metadata(total_charge) {
            Ok(permit) => permit,
            Err(error) => return futures::future::ready(Err(refusal_to_parquet(error))).boxed(),
        };
        let store = Arc::clone(&self.store);
        let location = self.partitioned_file.object_meta.location.clone();
        async move {
            let buffers = store
                .get_ranges(&location, &ranges)
                .await
                .map_err(|err| ParquetError::External(Box::new(err)))?;
            let count = buffers.len();
            if count == 0 {
                drop(permit);
                return Ok(Vec::new());
            }
            let mut admitted = Vec::with_capacity(count);
            let mut iter = buffers.into_iter().zip(per_range).enumerate();
            while let Some((index, (bytes, charge))) = iter.next() {
                if index + 1 == count {
                    admitted.push(Bytes::from_owner(AdmittedBytes {
                        bytes,
                        _permit: permit,
                    }));
                    break;
                }
                let share = permit
                    .split(charge)
                    .expect("sum of per-range charges equals total permit");
                admitted.push(Bytes::from_owner(AdmittedBytes {
                    bytes,
                    _permit: share,
                }));
            }
            Ok(admitted)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let admitted = self
                .budget
                .parquet_metadata()
                .load(
                    &self.store,
                    &self.partitioned_file.object_meta,
                    self.metadata_cache.as_ref(),
                    &self.budget,
                    self.allow_oversize_footer,
                    options,
                )
                .await?;
            let metadata = Arc::clone(admitted.metadata());
            self.admitted_metadata = Some(admitted);
            Ok(metadata)
        }
        .boxed()
    }
}

/// Physical optimizer rule that installs [`AdmittedParquetReaders`] on native Parquet scans.
#[derive(Debug)]
pub(crate) struct BoundParquetScans {
    budget: Budget,
    allow_oversize_footer: bool,
}
impl BoundParquetScans {
    pub(crate) fn new(budget: Budget, allow_oversize_footer: bool) -> Self {
        Self {
            budget,
            allow_oversize_footer,
        }
    }
}
impl PhysicalOptimizerRule for BoundParquetScans {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let batch_rows = usize::from(config.execution.batch_size).max(1);
        let transformed = plan.transform_up(|node| {
            let Some(exec) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(scan) = exec.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(node));
            };
            let Some(parquet) = scan.file_source().downcast_ref::<ParquetSource>() else {
                return Ok(Transformed::no(node));
            };
            let store = self
                .budget
                .runtime_env()
                .object_store(&scan.object_store_url)
                .map_err(|err| {
                    DataFusionError::Execution(format!(
                        "failed to resolve object store for Parquet scan: {err}"
                    ))
                })?;
            let metadata_cache = Some(
                self.budget
                    .runtime_env()
                    .cache_manager
                    .get_file_metadata_cache(),
            );
            let factory = Arc::new(AdmittedParquetReaders {
                store,
                metadata_cache,
                budget: self.budget.clone(),
                allow_oversize_footer: self.allow_oversize_footer,
                batch_rows,
            });
            let source = parquet.clone().with_parquet_file_reader_factory(factory);
            let next_config = FileScanConfigBuilder::from(scan.clone())
                .with_source(Arc::new(source))
                .build();
            Ok(Transformed::yes(DataSourceExec::from_data_source(
                next_config,
            )))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &str {
        NAME
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{budget::Limits, job::Job};
    use arrow::{
        array::{Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use parquet::{
        arrow::ArrowWriter,
        basic::{Compression, ZstdLevel},
        file::properties::{EnabledStatistics, WriterProperties},
    };
    use std::path::Path;

    fn write_indexed_parquet(path: &Path, rows: i64, page_rows: usize) {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(page_rows)
            .set_write_batch_size(page_rows)
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(path).unwrap(),
            schema.clone(),
            Some(props),
        )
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
    }

    fn write_multi_group_parquet(
        path: &Path,
        groups: usize,
        rows_per_group: usize,
        text_len: usize,
    ) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("body", DataType::Utf8, false),
        ]));
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
            .set_dictionary_enabled(false)
            .set_max_row_group_row_count(Some(rows_per_group))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(path).unwrap(),
            schema.clone(),
            Some(props),
        )
        .unwrap();
        for group in 0..groups {
            let start = (group * rows_per_group) as i64;
            let ids = Int64Array::from_iter_values(start..start + rows_per_group as i64);
            let bodies = StringArray::from_iter_values((0..rows_per_group).map(|row| {
                let prefix = format!("{group:04}-{row:06}-");
                format!(
                    "{prefix}{}",
                    "z".repeat(text_len.saturating_sub(prefix.len()))
                )
            }));
            writer
                .write(
                    &RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), Arc::new(bodies)])
                        .unwrap(),
                )
                .unwrap();
        }
        writer.close().unwrap();
    }

    #[tokio::test]
    async fn directory_parquet_registration_refuses_oversized_metadata_before_decode() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("parts");
        std::fs::create_dir(&dir).unwrap();
        write_indexed_parquet(&dir.join("small.parquet"), 16, 16);
        write_indexed_parquet(&dir.join("large_index.parquet"), 4096, 1);

        let limits = Limits {
            memory_bytes: 128 << 20,
            scratch_bytes: 8 << 20,
            max_metadata_bytes: 4096,
            batch_rows: 32,
            max_batch_bytes: 128 << 10,
            compute_threads: 2,
        };
        let budget = Budget::in_workspace(limits, &root.path().join("scratch")).unwrap();
        let job = Job::from_budget(budget.clone()).unwrap();
        let error = job.register_parquet("parts", &dir).await.unwrap_err();
        assert_eq!(error.code(), "metadata_capacity", "{error}");
        assert_eq!(
            budget
                .runtime_env()
                .cache_manager
                .get_file_metadata_cache()
                .len(),
            0,
            "oversized directory member must be refused before native schema inference"
        );
    }

    #[tokio::test]
    async fn union_all_concurrent_scans_decode_shared_parquet_metadata_once() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("shared.parquet");
        write_multi_group_parquet(&path, 8, 256, 256);

        let limits = Limits {
            compute_threads: 4,
            memory_bytes: 128 << 20,
            batch_rows: 128,
            max_batch_bytes: 4 << 20,
            max_metadata_bytes: 4 << 20,
            ..Limits::default()
        };
        let budget = Budget::in_workspace(limits, &root.path().join("scratch")).unwrap();
        let before = budget.available_bytes();
        let job = Job::from_budget(budget.clone()).unwrap();
        job.register_parquet("src", &path).await.unwrap();

        // Build the physical plan first, then clear the metadata cache so all
        // 3 UNION ALL branches × 4 partitions race on cold metadata execution.
        let frame = job
            .sql(
                "SELECT id FROM src \
                 UNION ALL SELECT id FROM src \
                 UNION ALL SELECT id FROM src",
            )
            .await
            .unwrap();
        let task_ctx = Arc::new(frame.task_ctx());
        let plan = frame.create_physical_plan().await.unwrap();
        drop(frame);
        let cache = budget.runtime_env().cache_manager.get_file_metadata_cache();
        cache.clear();
        assert_eq!(budget.parquet_metadata().decode_count(), 0);

        let batches = datafusion::physical_plan::collect(plan, task_ctx)
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 8 * 256 * 3);
        assert_eq!(
            budget.parquet_metadata().decode_count(),
            1,
            "all concurrent UNION ALL branches and partitions must share one metadata decode"
        );
        drop(batches);
        job.release("src").unwrap();
        drop(job);
        cache.clear();
        assert_eq!(
            budget.available_bytes(),
            before,
            "all metadata and decode permits must release after completion"
        );
    }

    #[tokio::test]
    async fn parquet_scan_reserves_decode_budget_and_releases_on_early_limit() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("streamed.parquet");
        write_multi_group_parquet(&path, 6, 256, 1024);

        let limits = Limits {
            compute_threads: 2,
            memory_bytes: 128 << 20,
            batch_rows: 128,
            max_batch_bytes: 4 << 20,
            max_metadata_bytes: 4 << 20,
            ..Limits::default()
        };
        let budget = Budget::in_workspace(limits, &root.path().join("scratch")).unwrap();
        let before = budget.available_bytes();
        let job = Job::from_budget(budget.clone()).unwrap();
        job.register_parquet("src", &path).await.unwrap();

        let available_after_register = budget.available_bytes();
        budget.restart_shared_available_min();
        let limited = job
            .sql("SELECT id, body FROM src LIMIT 1")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(limited.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert!(
            budget.shared_available_min() < available_after_register,
            "Parquet scan decode must visibly charge the shared budget"
        );
        drop(limited);
        job.release("src").unwrap();
        drop(job);
        budget
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache()
            .clear();
        assert_eq!(
            budget.available_bytes(),
            before,
            "early LIMIT must release every scan permit"
        );
    }

    #[tokio::test]
    async fn oversized_compressible_row_group_refuses_before_decode() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("bomb.parquet");
        // Single row group: 1,024 rows × 16 KiB repetitive text ≈ 16 MiB uncompressed,
        // compressed with Zstd to a few kilobytes.
        write_multi_group_parquet(&path, 1, 1024, 16 << 10);
        assert!(
            std::fs::metadata(&path).unwrap().len() < 128 << 10,
            "fixture must be highly compressible on disk"
        );

        let limits = Limits {
            compute_threads: 1,
            // Shared half is 8 MiB, far larger than the compressed file (< 128 KiB)
            // yet strictly smaller than the 16 MiB uncompressed decode working set.
            memory_bytes: 16 << 20,
            batch_rows: 1024,
            max_batch_bytes: 4 << 20,
            max_metadata_bytes: 1 << 20,
            ..Limits::default()
        };
        let budget = Budget::in_workspace(limits, &root.path().join("scratch")).unwrap();
        let before = budget.available_bytes();
        let job = Job::from_budget(budget.clone()).unwrap();
        job.register_parquet("bomb", &path).await.unwrap();

        let error = match job.sql("SELECT id, body FROM bomb").await {
            Ok(frame) => frame.collect().await.map_err(Error::from).unwrap_err(),
            Err(error) => error,
        };
        assert_eq!(error.code(), "capacity", "{error}");

        job.release("bomb").unwrap();
        drop(job);
        budget
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache()
            .clear();
        assert_eq!(
            budget.available_bytes(),
            before,
            "refused scan must leak zero permits"
        );
    }

    #[tokio::test]
    async fn idle_metadata_cache_entries_evict_to_admit_parquet_scan_decode() {
        let root = tempfile::tempdir().unwrap();
        let idle_path = root.path().join("idle.parquet");
        let active_path = root.path().join("active.parquet");
        write_indexed_parquet(&idle_path, 4096, 1);
        write_multi_group_parquet(&active_path, 2, 128, 512);

        let limits = Limits {
            compute_threads: 1,
            memory_bytes: 64 << 20,
            batch_rows: 128,
            max_batch_bytes: 4 << 20,
            max_metadata_bytes: 2 << 20,
            ..Limits::default()
        };
        let budget = Budget::in_workspace(limits, &root.path().join("scratch")).unwrap();
        let job = Job::from_budget(budget.clone()).unwrap();
        job.register_parquet("idle", &idle_path).await.unwrap();
        // Release the table so its cache entry in `AdmittedMetadataCache` is idle.
        job.release("idle").unwrap();
        let cache = budget.runtime_env().cache_manager.get_file_metadata_cache();
        assert!(cache.len() > 0, "idle entry must reside in metadata cache");
        let available_with_idle = budget.available_bytes();

        job.register_parquet("active", &active_path).await.unwrap();
        // Leave far less than active's single-row-group decode charge (~70 KiB)
        // so only evicting `idle`'s cached page indexes frees enough room.
        let spare = 16 << 10;
        let held = budget
            .reserve(budget.available_bytes().saturating_sub(spare))
            .unwrap();
        let batches = job
            .sql("SELECT id, body FROM active")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            256
        );
        assert!(
            !cache.contains_key(
                &datafusion::object_store::path::Path::from_filesystem_path(&idle_path).unwrap()
            ),
            "idle metadata cache entry must be evicted to satisfy active Parquet scan admission"
        );
        assert!(available_with_idle > spare);
        drop(held);
        drop(batches);
    }
}
