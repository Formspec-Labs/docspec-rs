//! Retained batches own native and retention reservations; either refusal spills once.
// Rust guideline compliant 2026-02-21
use crate::{Error, Result, budget::Budget};
use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use datafusion::{
    catalog::{Session, TableProvider, streaming::StreamingTable},
    common::{
        ColumnStatistics, Statistics, internal_err, stats::Precision, tree_node::TreeNodeRecursion,
    },
    config::ConfigOptions,
    execution::{
        SpillFile, SpillWriter, TaskContext,
        memory_pool::{MemoryConsumer, MemoryReservation},
    },
    logical_expr::{Expr, TableType},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties,
        SendableRecordBatchStream, StatisticsArgs,
        metrics::MetricsSet,
        projection::ProjectionExec,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
    prelude::{ParquetReadOptions, SessionContext},
};
use futures::{StreamExt, TryStreamExt, stream};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::{EnabledStatistics, WriterProperties},
};
use std::{fmt, sync::Arc};

/// Physical storage selected for a reusable SQL step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepStorage {
    View,
    Memory,
    Scratch,
}
impl StepStorage {
    /// The name the step and retain logs and query plans print.
    ///
    /// It is the serde name too, which readers of a job's result.json depend on.
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::View => "view",
            Self::Memory => "memory",
            Self::Scratch => "scratch",
        }
    }
}

#[derive(Debug)]
struct Batches {
    schema: SchemaRef,
    retained: Arc<StepData>,
}

enum StepData {
    Memory {
        batches: Vec<RecordBatch>,
        _reservation: MemoryReservation,
        _retention: MemoryReservation,
    },
    Scratch {
        frame: Box<datafusion::dataframe::DataFrame>,
        _file: Arc<dyn SpillFile>,
    },
}
// Spill files have no Debug; name the storage without dumping retained batches.
impl std::fmt::Debug for StepData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Memory { batches, .. } => f
                .debug_struct("Memory")
                .field("batches", &batches.len())
                .finish_non_exhaustive(),
            Self::Scratch { .. } => f.debug_struct("Scratch").finish_non_exhaustive(),
        }
    }
}
impl PartitionStream for Batches {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _context: Arc<TaskContext>) -> SendableRecordBatchStream {
        // Keep the reservation in the stream, including after the final yield.
        let retained = self.retained.clone();
        match retained.as_ref() {
            StepData::Memory { batches, .. } => {
                let count = batches.len();
                let batches = stream::iter(0..count).map(move |index| {
                    let StepData::Memory { batches, .. } = retained.as_ref() else {
                        unreachable!()
                    };
                    Ok(batches[index].clone())
                });
                Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
            }
            StepData::Scratch { frame, .. } => {
                let frame = frame.as_ref().clone();
                let batches = stream::once(async move { frame.execute_stream().await })
                    .try_flatten()
                    .map(move |batch| {
                        let _keep_alive = &retained;
                        batch
                    });
                Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
            }
        }
    }
}

#[derive(Debug)]
struct ReservedTable {
    table: StreamingTable,
    step: Arc<str>,
    rows: usize,
    bytes: usize,
    column_bytes: Arc<[usize]>,
    storage: StepStorage,
}
#[async_trait::async_trait]
impl TableProvider for ReservedTable {
    fn schema(&self) -> SchemaRef {
        self.table.schema()
    }
    fn table_type(&self) -> TableType {
        TableType::Temporary
    }
    fn statistics(&self) -> Option<Statistics> {
        Some(
            Statistics::new_unknown(&self.schema())
                .with_num_rows(Precision::Exact(self.rows))
                .with_total_byte_size(Precision::Exact(self.bytes)),
        )
    }
    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(RetainedScan {
            input: self.table.scan(session, projection, filters, limit).await?,
            step: self.step.clone(),
            rows: self.rows,
            bytes: self.bytes,
            column_bytes: Arc::clone(&self.column_bytes),
            storage: self.storage,
        }))
    }
}

/// Returns `true` when `plan` is a retained SQL step scan leaf.
pub(crate) fn is_retained_scan(plan: &dyn ExecutionPlan) -> bool {
    plan.is::<RetainedScan>()
}

/// The scan of one retained step, its line in a plan naming the step.
///
/// DataFusion's streaming scan prints no relation, so a plan did not say which
/// of a job's steps a leaf read or how large it was. This leaf is that scan
/// with the step's name, rows and storage appended to its line, as in
/// `StreamingTableExec: partition_sizes=1, projection=[k], step=big,
/// step_rows=300000, storage=memory`. The scan's own name and text stay
/// first, so plan readers that match `StreamingTableExec` still do, and the
/// count is `step_rows`, which no reader can take for a metric such as
/// `output_rows`.
///
/// `statistics_from_inputs` publishes `Precision::Inexact` row and byte
/// estimates collected during materialization without rescanning, adjusted for
/// pushed column projections and `fetch` limits. Paired with
/// `crate::budget::join_selection`, native join selection compares retained
/// steps by projected bytes while refusing to flip a retained step onto the
/// build side against an `Absent` or cardinality-speculative partner. Inexact
/// estimates never authorize exact aggregate folding or limit elimination. The
/// optimizer sees a leaf, so it cannot insert operators between this node and
/// its underlying streaming scan.
#[derive(Debug)]
pub(super) struct RetainedScan {
    input: Arc<dyn ExecutionPlan>,
    step: Arc<str>,
    rows: usize,
    bytes: usize,
    column_bytes: Arc<[usize]>,
    storage: StepStorage,
}
impl RetainedScan {
    /// This step's scan again, over `input` with a projection or limit pushed into it.
    fn over(&self, input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(Self {
            input,
            step: self.step.clone(),
            rows: self.rows,
            bytes: self.bytes,
            column_bytes: Arc::clone(&self.column_bytes),
            storage: self.storage,
        })
    }

    /// Computes inexact row and byte estimates for the scan's current projection and limit.
    ///
    /// Materialized steps always create one stream partition; scaling `fetch` by
    /// `partition_count` keeps the bound consistent with `StreamingTableExec`'s
    /// per-partition limit if multiple partitions ever appear.
    fn estimated_statistics(&self) -> Statistics {
        let partitions = self
            .input
            .properties()
            .output_partitioning()
            .partition_count()
            .max(1);
        let clamped_rows = self.fetch().map_or(self.rows, |fetch| {
            self.rows.min(fetch.saturating_mul(partitions))
        });
        let scale = |bytes: usize| scale_retained_bytes(bytes, self.rows, clamped_rows);
        let projection = self
            .input
            .downcast_ref::<StreamingTableExec>()
            .and_then(|stream| stream.projection().as_deref());
        let (total_bytes, column_statistics) = match projection {
            Some(indices) if indices.iter().all(|&idx| idx < self.column_bytes.len()) => {
                let mut total = 0usize;
                let mut cols = Vec::with_capacity(indices.len());
                for &idx in indices {
                    let col_bytes = scale(self.column_bytes[idx]);
                    total = total.saturating_add(col_bytes);
                    cols.push(ColumnStatistics {
                        byte_size: Precision::Inexact(col_bytes),
                        ..ColumnStatistics::new_unknown()
                    });
                }
                (total, cols)
            }
            None if self.schema().fields().len() == self.column_bytes.len() => {
                let cols = self
                    .column_bytes
                    .iter()
                    .map(|&bytes| ColumnStatistics {
                        byte_size: Precision::Inexact(scale(bytes)),
                        ..ColumnStatistics::new_unknown()
                    })
                    .collect();
                (scale(self.bytes), cols)
            }
            _ => (
                scale(self.bytes),
                Statistics::unknown_column(&self.schema()),
            ),
        };
        Statistics {
            num_rows: Precision::Inexact(clamped_rows),
            total_byte_size: Precision::Inexact(total_bytes),
            column_statistics,
        }
    }
}

fn scale_retained_bytes(bytes: usize, total_rows: usize, clamped_rows: usize) -> usize {
    if clamped_rows == 0 || total_rows == 0 || bytes == 0 {
        return 0;
    }
    if clamped_rows >= total_rows {
        return bytes;
    }
    usize::try_from((bytes as u128 * clamped_rows as u128).div_ceil(total_rows as u128))
        .unwrap_or(usize::MAX)
        .max(1)
}
impl DisplayAs for RetainedScan {
    fn fmt_as(&self, format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.input.fmt_as(format, f)?;
        let (step, rows, storage) = (&self.step, self.rows, self.storage.label());
        // The tree format takes one `key=value` a line.
        if matches!(format, DisplayFormatType::TreeRender) {
            write!(f, "\nstep={step}\nstep_rows={rows}\nstorage={storage}")
        } else {
            write!(f, ", step={step}, step_rows={rows}, storage={storage}")
        }
    }
}
impl ExecutionPlan for RetainedScan {
    fn name(&self) -> &str {
        self.input.name()
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        self.input.apply_expressions(f)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            internal_err!("a retained step's scan has no inputs to replace")
        }
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
    fn metrics(&self) -> Option<MetricsSet> {
        self.input.metrics()
    }
    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> datafusion::common::Result<Arc<Statistics>> {
        let partition_count = self.properties().partitioning.partition_count();
        if let Some(index) = args.partition()
            && index >= partition_count
        {
            return internal_err!(
                "retained step partition {index} is out of range for {partition_count} partitions"
            );
        }
        if args.partition().is_some() && partition_count != 1 {
            return self.input.statistics_from_inputs(&[], args);
        }
        Ok(Arc::new(self.estimated_statistics()))
    }
    fn fetch(&self) -> Option<usize> {
        self.input.fetch()
    }
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(self.over(self.input.with_fetch(limit)?))
    }
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> datafusion::common::Result<Option<Arc<dyn ExecutionPlan>>> {
        let input = self.input.try_swapping_with_projection(projection)?;
        Ok(input.map(|input| self.over(input)))
    }
}

pub(super) async fn materialize(
    job: &super::Job,
    name: &str,
    sql: &str,
) -> Result<(StepStorage, usize, usize)> {
    let (storage, rows, bytes, _) = materialize_with_joins(job, name, sql).await?;
    Ok((storage, rows, bytes))
}

pub(super) async fn materialize_with_joins(
    job: &super::Job,
    name: &str,
    sql: &str,
) -> Result<(StepStorage, usize, usize, Vec<super::metrics::JoinSummary>)> {
    if job.context.table_exist(name)? {
        return Err(Error::refusal("invalid_spec", "named step already exists"));
    }
    let frame = job.sql(sql).await?;
    let schema = super::plan::declared_schema(&frame, &job.budget)?;
    let (plan, stream) = super::plan::execute_plan_stream(frame).await?;
    let (storage, rows, bytes) = retain(&job.context, &job.budget, name, schema, stream).await?;
    Ok((storage, rows, bytes, summarize_joins(&plan)))
}

/// Summarizes each executed `HashJoinExec` in `plan`, naming its build step and row count.
pub(super) fn summarize_joins(plan: &Arc<dyn ExecutionPlan>) -> Vec<super::metrics::JoinSummary> {
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    fn retained_scan_under(plan: &Arc<dyn ExecutionPlan>) -> Option<(&str, usize)> {
        fn collect<'a>(plan: &'a Arc<dyn ExecutionPlan>, out: &mut Vec<(&'a str, usize)>) {
            if let Some(scan) = plan.downcast_ref::<RetainedScan>() {
                out.push((scan.step.as_ref(), scan.rows));
                return;
            }
            for child in plan.children() {
                collect(child, out);
            }
        }
        let mut found = Vec::new();
        collect(plan, &mut found);
        match found.as_slice() {
            [one] => Some(*one),
            _ => None,
        }
    }
    fn walk(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<super::metrics::JoinSummary>) {
        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            let scanned = retained_scan_under(join.left());
            let build_rows = join
                .metrics()
                .and_then(|metrics| metrics.sum_by_name("build_input_rows"))
                .map(|value| value.as_usize() as u64);
            let partition_mode = match join.partition_mode() {
                PartitionMode::CollectLeft => "CollectLeft",
                PartitionMode::Partitioned => "Partitioned",
                PartitionMode::Auto => "Auto",
            };
            out.push(super::metrics::JoinSummary {
                join_type: join.join_type().to_string(),
                partition_mode: partition_mode.to_owned(),
                build_step: scanned.map(|(step, _)| step.to_owned()),
                build_rows,
            });
        }
        for child in plan.children() {
            walk(child, out);
        }
    }
    let mut out = Vec::new();
    walk(plan, &mut out);
    out
}

pub(super) async fn retain(
    context: &SessionContext,
    budget: &Budget,
    name: &str,
    schema: SchemaRef,
    stream: SendableRecordBatchStream,
) -> Result<(StepStorage, usize, usize)> {
    let pool_before = budget.runtime_env().memory_pool.reserved();
    let mut stream = crate::export::portable_stream(stream, schema.clone(), budget);
    let reservation =
        MemoryConsumer::new(format!("SQL step {name}")).register(&budget.runtime_env().memory_pool);
    let retention =
        MemoryConsumer::new(format!("SQL retention {name}")).register(budget.retention_pool());
    let mut batches = Vec::new();
    let mut rows = 0usize;
    let mut bytes = 0usize;
    let mut column_bytes = vec![0usize; schema.fields().len()];
    let mut file = None;
    let mut writer_memory = None;
    let mut spill_metadata: Option<(usize, tokio::sync::OwnedSemaphorePermit)> = None;
    let mut writer: Option<ArrowWriter<Box<dyn SpillWriter>>> = None;
    while let Some(batch) = stream.try_next().await? {
        rows = rows.saturating_add(batch.num_rows());
        let mut size = 0usize;
        for (column, col_bytes) in batch.columns().iter().zip(&mut column_bytes) {
            let col_size = column.get_array_memory_size();
            size = size.saturating_add(col_size);
            *col_bytes = col_bytes.saturating_add(col_size);
        }
        if size > budget.limits.max_batch_bytes {
            return Err(Error::refusal(
                "capacity",
                "named step batch exceeds configured byte allowance",
            ));
        }
        bytes = bytes.saturating_add(size);
        if writer.is_none()
            && (retention.try_grow(size).is_err() || reservation.try_grow(size).is_err())
        {
            let mut permit = budget
                .reserve(budget.limits.max_batch_bytes * 2)
                .map_err(|error| named_spill_capacity(name, error))?;
            let metadata_unit = spill_metadata_unit(&schema)?;
            let mut metadata_permit = budget
                .reserve(0)
                .map_err(|error| named_spill_capacity(name, error))?;
            let temporary = budget
                .runtime_env()
                .disk_manager
                .create_tmp_file("SQL named step")?;
            let props = WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
                // Compute batches need not become individual physical groups.
                // Keep the native default row ceiling and the byte ceiling.
                .set_max_row_group_bytes(Some((budget.limits.max_batch_bytes / 4).max(1)))
                .set_write_batch_size(budget.limits.batch_rows.min(32))
                .set_dictionary_enabled(false)
                // A spill is replayed whole, in order and with no predicate
                // (`Batches::execute`), and the step counts its own rows
                // (`ReservedTable`), so nothing reads statistics or a page index.
                // With them a wide spill's footer and index outweighed its
                // data; `read_spill` asks for no statistics.
                .set_statistics_enabled(EnabledStatistics::None)
                .set_offset_index_disabled(true)
                .build();
            let mut spill =
                ArrowWriter::try_new(temporary.open_writer()?, schema.clone(), Some(props))?;
            for previous in batches.drain(..) {
                super::encoding::write_bounded(
                    &mut spill,
                    &previous,
                    budget,
                    &mut permit,
                    budget.limits.max_batch_bytes * 2,
                    false,
                    false,
                    true,
                    Some(super::encoding::MetadataBound::Spill {
                        step: name,
                        unit: metadata_unit,
                        permit: &mut metadata_permit,
                    }),
                )
                .map_err(|error| named_spill_capacity(name, error))?;
            }
            writer_memory = Some(permit);
            spill_metadata = Some((metadata_unit, metadata_permit));
            reservation.free();
            retention.free();
            file = Some(temporary);
            writer = Some(spill);
        }
        if let Some(writer) = &mut writer {
            let permit = writer_memory.as_mut().expect("spill owns writer_memory");
            let (metadata_unit, metadata_permit) =
                spill_metadata.as_mut().expect("spill owns spill_metadata");
            super::encoding::write_bounded(
                writer,
                &batch,
                budget,
                permit,
                budget.limits.max_batch_bytes * 2,
                false,
                false,
                true,
                Some(super::encoding::MetadataBound::Spill {
                    step: name,
                    unit: *metadata_unit,
                    permit: metadata_permit,
                }),
            )
            .map_err(|error| named_spill_capacity(name, error))?;
        } else {
            batches.push(batch);
        }
    }
    let (storage, retained) = if let Some(writer) = writer {
        writer.close()?;
        drop(writer_memory);
        drop(spill_metadata);
        let file = file.expect("spill owns temporary file");
        let frame = read_spill(budget, file.as_ref(), name).await?;
        (
            StepStorage::Scratch,
            StepData::Scratch {
                frame: Box::new(frame),
                _file: file,
            },
        )
    } else {
        (
            StepStorage::Memory,
            StepData::Memory {
                batches,
                _reservation: reservation,
                _retention: retention,
            },
        )
    };
    let partition = Arc::new(Batches {
        schema: schema.clone(),
        retained: Arc::new(retained),
    });
    let table = ReservedTable {
        table: StreamingTable::try_new(schema, vec![partition])?,
        step: name.into(),
        rows,
        bytes,
        column_bytes: column_bytes.into(),
        storage,
    };
    context.register_table(name, Arc::new(table))?;
    let pool_after = budget.runtime_env().memory_pool.reserved();
    super::metrics::log_retain(name, storage.label(), rows, bytes, pool_before, pool_after);
    Ok((storage, rows, bytes))
}

/// Upper bound on one flushed spill row group's live `RowGroupMetaData`.
///
/// Spills disable statistics and offset indexes (`EnabledStatistics::None`,
/// `set_offset_index_disabled(true)`), and `ColumnDescPtr` is shared across row
/// groups, so each flushed group holds `RowGroupMetaData`, its
/// `Vec<ColumnChunkMetaData>`, and per-column `PageEncodingStats` plus `Vec`
/// growth slack.
fn spill_metadata_unit(schema: &arrow::datatypes::Schema) -> Result<usize> {
    let descriptor = parquet::arrow::ArrowSchemaConverter::new().convert(schema)?;
    Ok(descriptor.columns().iter().fold(
        std::mem::size_of::<parquet::file::metadata::RowGroupMetaData>().saturating_add(256),
        |bytes, _| {
            bytes
                .saturating_add(std::mem::size_of::<
                    parquet::file::metadata::ColumnChunkMetaData,
                >())
                .saturating_add(96)
        },
    ))
}

fn named_spill_capacity(step: &str, error: Error) -> Error {
    match error.code() {
        "capacity" if !error.message().contains("spilled step ") => Error::refusal(
            "capacity",
            format!("spilled step {step}: {}", error.message()),
        ),
        _ => error,
    }
}

/// Reads back step `step`'s spill file through the handle its writer still holds.
///
/// `file` must be the file the step's spill writer has just closed: that, not
/// the handle, is why its footer is charged to the shared budget without being
/// judged by `max_metadata_bytes` (see [`crate::storage::admit_spill_footer`]).
///
/// The scan collects no statistics: a replay is the whole file in order
/// (`Batches::execute`) and the step counts its own rows (`ReservedTable`).
/// No other reader option is set, because none can act:
/// pruning, page-index and filter-pushdown options need a predicate, and none
/// reaches this scan (`ReservedTable` accepts no filters, and the frame runs
/// as built here). The file has no page index either.
///
/// # Errors
/// Refuses with `capacity`, naming the step, when the shared budget cannot
/// hold the footer's charge.
async fn read_spill(
    budget: &Budget,
    file: &dyn SpillFile,
    step: &str,
) -> Result<datafusion::dataframe::DataFrame> {
    let memory = crate::storage::admit_spill_footer(file, budget)
        .await
        .map_err(|error| match error.code() {
            "capacity" => Error::refusal(
                "capacity",
                format!(
                    "spilled step {step}: the shared budget cannot hold its file's footer: {}",
                    error.message()
                ),
            ),
            _ => error,
        })?;
    let reader = retained_reader_from(budget.spill_context(), |options| {
        options.execution.collect_statistics = false;
        options.execution.target_partitions = 1;
        options.execution.parquet.skip_metadata = false;
    });
    scan_retained(reader, Budget::scratch_path(file)?, Arc::new(memory)).await
}

/// Reads a Parquet file the engine keeps beyond one statement: an export or a retained phase.
///
/// `configure` sets the reader's options beyond [`retained_reader`]'s, so each
/// caller says what its read keeps: an export drops each column's own
/// metadata (DataFusion's default, `outputs.<name>` as it has always been read)
/// and a managed job's reopened step keeps it (`Job::reopen_retained`).
pub(super) async fn read_retained(
    budget: &Budget,
    path: &std::path::Path,
    configure: impl FnOnce(&mut ConfigOptions),
) -> Result<datafusion::dataframe::DataFrame> {
    let memory = Arc::new(crate::storage::admit_parquet_footer(path, budget).await?);
    scan_retained(retained_reader(budget, configure), path, memory).await
}

/// A reader for the engine's own Parquet files, its options then set by `configure`.
///
/// A frame from the job's own catalog would retain the table it backs and
/// form a cycle. A fresh context shares the budget's runtime, not a catalog.
fn retained_reader(budget: &Budget, configure: impl FnOnce(&mut ConfigOptions)) -> SessionContext {
    retained_reader_from(budget.context(), configure)
}

fn retained_reader_from(
    reader: SessionContext,
    configure: impl FnOnce(&mut ConfigOptions),
) -> SessionContext {
    {
        let shared = reader.state_ref();
        let mut state = shared.write();
        let options = state.config_mut().options_mut();
        // Private materializations advertise their already normalized portable schema.
        options.execution.parquet.schema_force_view_types = false;
        configure(options);
    }
    reader
}

/// Scans `path` whole through `reader`, keeping its footer admission with the scan.
async fn scan_retained(
    reader: SessionContext,
    path: &std::path::Path,
    memory: Arc<tokio::sync::OwnedSemaphorePermit>,
) -> Result<datafusion::dataframe::DataFrame> {
    let frame = reader
        .read_parquet(
            path.to_string_lossy().as_ref(),
            ParquetReadOptions::default().file_extension(""),
        )
        .await?;
    let datafusion::logical_expr::LogicalPlan::TableScan(scan) = frame.logical_plan() else {
        return Err(Error::refusal(
            "invalid_spec",
            "retained Parquet did not produce a native file scan",
        ));
    };
    let provider = datafusion::datasource::source_as_provider(&scan.source)?;
    Ok(reader.read_table(Arc::new(super::fitting::FittedTable {
        provider,
        metadata_memory: Some(memory),
    }))?)
}

#[cfg(test)]
mod spill_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{budget::Limits, job::Job};
    use arrow::{
        array::{AsArray, Int64Array},
        datatypes::{DataType, Field, Schema},
    };
    use datafusion::{physical_expr::expressions::col, physical_plan::displayable};

    /// A job on two partitions, as the CLI runs queries, with room to keep steps in memory.
    fn job(root: &tempfile::TempDir) -> Job {
        let limits = Limits {
            compute_threads: 2,
            ..Limits::default()
        };
        Job::new(limits, root.path().join("scratch")).unwrap()
    }

    /// Retains `rows` consecutive keys `k`, each with a value `v`, as step `name`.
    async fn retain_keys(job: &Job, name: &str, rows: usize) {
        let sql = format!(
            "SELECT value AS k, value * 2 AS v FROM generate_series(1, {rows}) AS t(value)"
        );
        assert_eq!(
            job.materialize(name, &sql).await.unwrap(),
            StepStorage::Memory
        );
    }

    async fn physical_plan(job: &Job, sql: &str) -> Arc<dyn ExecutionPlan> {
        let frame = job.sql(sql).await.unwrap();
        frame.create_physical_plan().await.unwrap()
    }

    /// Each query's physical plan operator tree as text.
    async fn plans(job: &Job, queries: &[String]) -> Vec<String> {
        let mut plans = Vec::new();
        for sql in queries {
            let plan = physical_plan(job, sql).await;
            plans.push(displayable(plan.as_ref()).indent(true).to_string());
        }
        plans
    }

    /// The physical plan of `sql` as `EXPLAIN` returns it.
    async fn explain(job: &Job, sql: &str) -> String {
        let frame = job.sql(&format!("EXPLAIN {sql}")).await.unwrap();
        let batches = frame.collect().await.unwrap();
        let plans = batches.iter().flat_map(|batch| {
            let plan = batch.column(1).as_string::<i32>();
            (0..batch.num_rows()).map(move |row| plan.value(row).to_owned())
        });
        plans.collect()
    }

    /// The scan beneath `plan`, following each operator's first input.
    fn scan(plan: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
        plan.children().first().copied().map_or(plan, scan)
    }

    /// `plan`'s own line of an `EXPLAIN`.
    fn line(plan: &Arc<dyn ExecutionPlan>) -> String {
        displayable(plan.as_ref()).one_line().to_string()
    }

    /// A retained step that scans as before steps were named: the bare streaming scan.
    #[derive(Debug)]
    struct Unnamed(Arc<dyn TableProvider>);
    #[async_trait::async_trait]
    impl TableProvider for Unnamed {
        fn schema(&self) -> SchemaRef {
            self.0.schema()
        }
        fn table_type(&self) -> TableType {
            self.0.table_type()
        }
        fn statistics(&self) -> Option<Statistics> {
            self.0.statistics()
        }
        async fn scan(
            &self,
            session: &dyn Session,
            projection: Option<&[usize]>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            let step = self.0.downcast_ref::<ReservedTable>();
            let step = step.expect("a retained step");
            step.table.scan(session, projection, filters, limit).await
        }
    }

    #[tokio::test]
    async fn explain_names_the_step_a_scan_reads() {
        let root = tempfile::tempdir().unwrap();
        let job = job(&root);
        retain_keys(&job, "few", 3).await;
        retain_keys(&job, "zero", 0).await;
        // The streaming scan's own text comes first: plan readers match it.
        let few = "StreamingTableExec: partition_sizes=1, projection=[v], fetch=2, \
                   step=few, step_rows=3, storage=memory";
        let zero = "StreamingTableExec: partition_sizes=1, projection=[v], \
                    step=zero, step_rows=0, storage=memory";
        for (sql, scan) in [
            ("SELECT v FROM few LIMIT 2", few),
            ("SELECT v FROM zero", zero),
        ] {
            let text = explain(&job, sql).await;
            assert!(text.contains(scan), "{text}");
        }
    }

    #[test]
    fn storage_labels_are_their_serde_names() {
        // Readers of a job's result.json, the pipeline's among them, read these.
        for storage in [StepStorage::View, StepStorage::Memory, StepStorage::Scratch] {
            assert_eq!(serde_json::to_value(storage).unwrap(), storage.label());
        }
    }

    #[tokio::test]
    async fn non_join_plans_over_retained_steps_match_the_bare_scans() {
        let root = tempfile::tempdir().unwrap();
        let job = job(&root);
        // Non-join operators keep the same operator shape over named retained
        // scans as over bare streaming scans; every scan stays a leaf naming
        // its step.
        let steps = [("big", 300_000), ("few", 3)];
        for (name, rows) in steps {
            retain_keys(&job, name, rows).await;
        }
        let queries = [
            "SELECT k, row_number() OVER (PARTITION BY k % 7 ORDER BY v) AS n FROM big",
            "SELECT k % 7 AS g, count(*) AS n FROM big GROUP BY k % 7",
            "SELECT k, v FROM big ORDER BY v DESC LIMIT 5",
            "SELECT k FROM big UNION ALL SELECT k FROM few",
        ]
        .map(String::from);
        let named = plans(&job, &queries).await;
        for (name, _) in steps {
            let step = job.context.deregister_table(name).unwrap().unwrap();
            job.context
                .register_table(name, Arc::new(Unnamed(step)))
                .unwrap();
        }
        let bare = plans(&job, &queries).await;
        for ((sql, named), bare) in queries.iter().zip(named).zip(bare) {
            let scans = named.matches("StreamingTableExec:").count();
            assert!(scans > 0, "{sql}\n{named}");
            assert_eq!(named.matches(", step=").count(), scans, "{sql}\n{named}");
            let unnamed = steps.iter().fold(named, |text, (step, rows)| {
                let label = format!(", step={step}, step_rows={rows}, storage=memory");
                text.replace(&label, "")
            });
            assert_eq!(unnamed, bare, "{sql}");
        }
    }

    /// Registers `sql`'s batches as an uncounted `StreamingTable` (`Absent` stats).
    async fn register_uncounted(job: &Job, name: &str, sql: &str) {
        #[derive(Debug)]
        struct Uncounted {
            schema: SchemaRef,
            batches: Vec<RecordBatch>,
        }
        impl PartitionStream for Uncounted {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }
            fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
                Box::pin(RecordBatchStreamAdapter::new(
                    self.schema.clone(),
                    stream::iter(self.batches.clone().into_iter().map(Ok)),
                ))
            }
        }
        let frame = job.sql(sql).await.unwrap();
        let schema = Arc::new(frame.schema().as_arrow().clone());
        let batches = frame.collect().await.unwrap();
        let partition = Arc::new(Uncounted {
            schema: schema.clone(),
            batches,
        });
        let table = StreamingTable::try_new(schema, vec![partition]).unwrap();
        job.context.register_table(name, Arc::new(table)).unwrap();
    }

    #[tokio::test]
    async fn retained_scan_publishes_inexact_row_and_byte_estimates() {
        use datafusion::physical_plan::StatisticsContext;
        let root = tempfile::tempdir().unwrap();
        let limits = Limits {
            compute_threads: 2,
            memory_bytes: 8 << 20,
            max_batch_bytes: 64 << 10,
            batch_rows: 1024,
            scratch_bytes: 8 << 20,
            ..Limits::default()
        };
        let job = Job::new(limits.clone(), root.path().join("scratch")).unwrap();
        // Memory step with one narrow and one wide column.
        let (storage, rows, full_bytes) = job
            .materialize_detailed(
                "wide_mem",
                "SELECT value AS k, lpad(cast(value AS varchar), 200, 'x') AS body \
                 FROM generate_series(1, 200) AS t(value)",
            )
            .await
            .unwrap();
        assert_eq!((storage, rows), (StepStorage::Memory, 200));

        // Empty step.
        let (empty_storage, empty_rows, empty_bytes) = job
            .materialize_detailed(
                "empty_mem",
                "SELECT value AS k, lpad(cast(value AS varchar), 200, 'x') AS body \
                 FROM generate_series(1, 1) AS t(value) WHERE value < 0",
            )
            .await
            .unwrap();
        assert_eq!(
            (empty_storage, empty_rows, empty_bytes),
            (StepStorage::Memory, 0, 0)
        );

        // Scratch (spilled) step under temporary pool pressure.
        let pool = job.budget.runtime_env().memory_pool.clone();
        let pressure = MemoryConsumer::new("pressure").register(&pool);
        pressure
            .try_grow(limits.memory_bytes / 2 - pool.reserved() - (32 << 10))
            .unwrap();
        let (scratch_storage, scratch_rows, scratch_bytes) = job
            .materialize_detailed(
                "spilled_step",
                "SELECT value AS k, lpad(cast(value AS varchar), 120, 's') AS body \
                 FROM generate_series(1, 2000) AS t(value)",
            )
            .await
            .unwrap();
        pressure.free();
        assert_eq!(scratch_storage, StepStorage::Scratch);
        assert_eq!(scratch_rows, 2000);
        assert!(scratch_bytes > 0);

        let stats_of = |plan: &Arc<dyn ExecutionPlan>, partition: Option<usize>| {
            let mut args = StatisticsArgs::new();
            if let Some(index) = partition {
                args = args.with_partition(Some(index));
            }
            StatisticsContext::new().compute(plan.as_ref(), &args)
        };

        // Full memory scan: inexact rows, total bytes, and per-column byte sizes.
        let full_plan = physical_plan(&job, "SELECT k, body FROM wide_mem").await;
        let full_leaf = scan(&full_plan);
        let full_stats = stats_of(full_leaf, None).unwrap();
        assert_eq!(full_stats.num_rows, Precision::Inexact(200));
        assert_eq!(full_stats.total_byte_size, Precision::Inexact(full_bytes));
        assert_eq!(full_stats.column_statistics.len(), 2);
        let k_bytes = *full_stats.column_statistics[0]
            .byte_size
            .get_value()
            .expect("projected column k byte size");
        let body_bytes = *full_stats.column_statistics[1]
            .byte_size
            .get_value()
            .expect("projected column body byte size");
        assert!(body_bytes > k_bytes * 10, "body={body_bytes}, k={k_bytes}");
        assert_eq!(k_bytes + body_bytes, full_bytes);
        // Partition 0 returns the same estimate; partition 1 is out of range.
        assert_eq!(stats_of(full_leaf, Some(0)).unwrap(), full_stats);
        assert!(stats_of(full_leaf, Some(1)).is_err());

        // Projected scan only sums the projected column bytes.
        let proj_plan = physical_plan(&job, "SELECT k FROM wide_mem").await;
        let proj_leaf = scan(&proj_plan);
        let proj_stats = stats_of(proj_leaf, None).unwrap();
        assert_eq!(proj_stats.num_rows, Precision::Inexact(200));
        assert_eq!(proj_stats.total_byte_size, Precision::Inexact(k_bytes));
        assert_eq!(proj_stats.column_statistics.len(), 1);
        assert_eq!(
            proj_stats.column_statistics[0].byte_size,
            Precision::Inexact(k_bytes)
        );

        // Fetch clamps rows and scales byte sizes proportionally.
        let limited_leaf = full_leaf.with_fetch(Some(20)).unwrap();
        let limited_stats = stats_of(&limited_leaf, None).unwrap();
        assert_eq!(limited_stats.num_rows, Precision::Inexact(20));
        let limited_bytes = *limited_stats.total_byte_size.get_value().unwrap();
        assert!(limited_bytes > 0 && limited_bytes < full_bytes);
        let zero_fetch = full_leaf.with_fetch(Some(0)).unwrap();
        let zero_fetch_stats = stats_of(&zero_fetch, None).unwrap();
        assert_eq!(zero_fetch_stats.num_rows, Precision::Inexact(0));
        assert_eq!(zero_fetch_stats.total_byte_size, Precision::Inexact(0));

        // Empty step publishes Inexact(0) rows and Inexact(0) bytes.
        let empty_plan = physical_plan(&job, "SELECT k, body FROM empty_mem").await;
        let empty_stats = stats_of(scan(&empty_plan), None).unwrap();
        assert_eq!(empty_stats.num_rows, Precision::Inexact(0));
        assert_eq!(empty_stats.total_byte_size, Precision::Inexact(0));

        // Scratch step publishes its recorded inexact rows and bytes.
        let scratch_plan = physical_plan(&job, "SELECT k, body FROM spilled_step").await;
        let scratch_stats = stats_of(scan(&scratch_plan), None).unwrap();
        assert_eq!(scratch_stats.num_rows, Precision::Inexact(2000));
        assert_eq!(
            scratch_stats.total_byte_size,
            Precision::Inexact(scratch_bytes)
        );

        // Exact aggregate queries are never folded from inexact estimates.
        let count_plan = physical_plan(&job, "SELECT count(*) FROM wide_mem").await;
        let count_plan_text = displayable(count_plan.as_ref()).indent(true).to_string();
        assert!(
            count_plan_text.contains("AggregateExec:")
                && count_plan_text.contains("step=wide_mem")
                && !count_plan_text.contains("PlaceholderRowExec"),
            "inexact stats must not fold count(*):\n{count_plan_text}"
        );
        let count_batches = job
            .sql("SELECT count(*) FROM wide_mem")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            count_batches[0]
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0),
            200
        );

        // Edge cases on RetainedScan::estimated_statistics: projection=None, Some(&[]),
        // reordered projection [1, 0], fetch > rows, and combined projection + fetch.
        let full_leaf = scan(&full_plan);
        let full_leaf_stats = stats_of(full_leaf, None).unwrap();
        let fetch_over = full_leaf.with_fetch(Some(5000)).unwrap();
        assert_eq!(
            stats_of(&fetch_over, None).unwrap().num_rows,
            Precision::Inexact(200)
        );
        assert_eq!(
            stats_of(&fetch_over, None).unwrap().total_byte_size,
            full_leaf_stats.total_byte_size
        );
        let reordered_proj = ProjectionExec::try_new(
            [
                (col("body", &full_leaf.schema()).unwrap(), "body".to_owned()),
                (col("k", &full_leaf.schema()).unwrap(), "k".to_owned()),
            ],
            Arc::clone(&full_plan),
        )
        .unwrap();
        let reordered = full_leaf
            .try_swapping_with_projection(&reordered_proj)
            .unwrap()
            .expect("reordered projection pushes into RetainedScan");
        let reordered_stats = stats_of(&reordered, None).unwrap();
        assert_eq!(
            reordered_stats.column_statistics[0].byte_size,
            full_leaf_stats.column_statistics[1].byte_size
        );
        assert_eq!(
            reordered_stats.column_statistics[1].byte_size,
            full_leaf_stats.column_statistics[0].byte_size
        );
        let reordered_limited = reordered.with_fetch(Some(20)).unwrap();
        let reordered_limited_stats = stats_of(&reordered_limited, None).unwrap();
        assert_eq!(reordered_limited_stats.num_rows, Precision::Inexact(20));
        assert!(
            reordered_limited_stats.total_byte_size.get_value().unwrap()
                < reordered_stats.total_byte_size.get_value().unwrap()
        );
        let empty_proj_plan = physical_plan(&job, "SELECT 1 FROM wide_mem").await;
        let empty_proj_stats = stats_of(scan(&empty_proj_plan), None).unwrap();
        assert_eq!(empty_proj_stats.num_rows, Precision::Inexact(200));
        assert_eq!(empty_proj_stats.total_byte_size, Precision::Inexact(0));
    }

    #[tokio::test]
    async fn join_selection_builds_on_smaller_retained_step_by_rows_and_bytes() {
        let root = tempfile::tempdir().unwrap();
        let job = job(&root);
        // Both big (~9.6 MiB) and mid (~4.8 MiB) exceed DataFusion's 4 MiB
        // single-partition threshold, so the swap stays Partitioned.
        retain_keys(&job, "big", 600_000).await;
        retain_keys(&job, "mid", 300_000).await;
        retain_keys(&job, "few", 3).await;

        // Partitioned swap: big (~9.6 MiB) LEFT JOIN mid (~4.8 MiB) builds on mid.
        let plan_mid = physical_plan(
            &job,
            "SELECT big.k, big.v, mid.v FROM big LEFT JOIN mid ON big.k = mid.k",
        )
        .await;
        let joins_mid = summarize_joins(&plan_mid);
        assert_eq!(joins_mid.len(), 1);
        assert_eq!(joins_mid[0].build_step.as_deref(), Some("mid"));
        assert_eq!(joins_mid[0].partition_mode, "Partitioned");

        // CollectLeft swap: big LEFT JOIN few builds on few in CollectLeft.
        let plan_few = physical_plan(
            &job,
            "SELECT big.k, few.v FROM big LEFT JOIN few ON big.k = few.k",
        )
        .await;
        let joins_few = summarize_joins(&plan_few);
        assert_eq!(joins_few.len(), 1);
        assert_eq!(joins_few[0].build_step.as_deref(), Some("few"));
        assert_eq!(joins_few[0].partition_mode, "CollectLeft");

        // Byte-size dominance: wide (2 rows, ~128 KiB) LEFT JOIN narrow (64 rows, ~1 KiB)
        // builds on narrow even though narrow has 32x more rows.
        job.materialize(
            "wide_small",
            "SELECT value AS k, repeat('w', 65536) AS body FROM generate_series(1, 2) AS t(value)",
        )
        .await
        .unwrap();
        retain_keys(&job, "narrow_many", 64).await;
        let plan_bytes = physical_plan(
            &job,
            "SELECT wide_small.k, wide_small.body, narrow_many.v \
             FROM wide_small LEFT JOIN narrow_many ON wide_small.k = narrow_many.k",
        )
        .await;
        let joins_bytes = summarize_joins(&plan_bytes);
        assert_eq!(joins_bytes.len(), 1);
        assert_eq!(joins_bytes[0].build_step.as_deref(), Some("narrow_many"));
        assert_eq!(joins_bytes[0].partition_mode, "CollectLeft");
        assert_eq!(
            job.sql(
                "SELECT wide_small.k, narrow_many.v \
                 FROM wide_small LEFT JOIN narrow_many ON wide_small.k = narrow_many.k"
            )
            .await
            .unwrap()
            .count()
            .await
            .unwrap(),
            2
        );

        // Empty (0-row) step joined against a wide step always builds on empty in CollectLeft.
        job.materialize(
            "empty_step",
            "SELECT value AS k FROM generate_series(1, 1) AS t(value) WHERE value < 0",
        )
        .await
        .unwrap();
        for sql in [
            "SELECT wide_small.k, wide_small.body FROM wide_small LEFT JOIN empty_step ON wide_small.k = empty_step.k",
            "SELECT empty_step.k, wide_small.body FROM empty_step LEFT JOIN wide_small ON empty_step.k = wide_small.k",
        ] {
            let plan = physical_plan(&job, sql).await;
            let joins = summarize_joins(&plan);
            assert_eq!(joins.len(), 1, "{sql}");
            assert_eq!(joins[0].build_step.as_deref(), Some("empty_step"), "{sql}");
            assert_eq!(joins[0].partition_mode, "CollectLeft", "{sql}");
        }
    }

    #[tokio::test]
    async fn join_selection_guards_absent_and_speculative_filter_partners() {
        let root = tempfile::tempdir().unwrap();
        let job = job(&root);
        // Wide retained step (> 4 MiB) and small retained step (< 4 MiB, fixture scale).
        job.materialize(
            "wide",
            "SELECT value AS k, \
             CASE WHEN value <= 2 THEN 'file' ELSE 'capture' END AS kind, \
             lpad(cast(value AS varchar), 400, 'a') AS c1, \
             lpad(cast(value AS varchar), 400, 'b') AS c2, \
             lpad(cast(value AS varchar), 400, 'c') AS c3, \
             lpad(cast(value AS varchar), 400, 'd') AS c4, \
             lpad(cast(value AS varchar), 400, 'e') AS c5 \
             FROM generate_series(1, 15000) AS t(value)",
        )
        .await
        .unwrap();
        job.materialize(
            "small_wide",
            "SELECT value AS k, \
             CASE WHEN value = 1 THEN 'bad' ELSE 'ok' END AS flag, \
             lpad(cast(value AS varchar), 200, 'w') AS body \
             FROM generate_series(1, 2) AS t(value)",
        )
        .await
        .unwrap();
        retain_keys(&job, "retained_keys", 2).await;
        retain_keys(&job, "few", 3).await;
        register_uncounted(
            &job,
            "uncounted",
            "SELECT value AS k FROM generate_series(1, 2) AS t(value)",
        )
        .await;

        // 1. Absent partner (e.g. json_lines scope keys) on the left of RIGHT SEMI / RIGHT ANTI /
        //    LEFT / RIGHT joins must NOT flip either a small (< 4 MiB) or wide (> 4 MiB)
        //    retained step onto the build side.
        for (sql, expected_type) in [
            (
                "SELECT n.* FROM uncounted s RIGHT SEMI JOIN small_wide n ON n.k = s.k",
                "RightSemi",
            ),
            (
                "SELECT n.k FROM uncounted s RIGHT ANTI JOIN small_wide n ON n.k = s.k",
                "RightAnti",
            ),
            (
                "SELECT s.k, n.body FROM uncounted s RIGHT JOIN small_wide n ON n.k = s.k",
                "Right",
            ),
            (
                "SELECT s.k, w.c1 FROM uncounted s LEFT JOIN wide w ON s.k = w.k",
                "Left",
            ),
        ] {
            let plan = physical_plan(&job, sql).await;
            let joins = summarize_joins(&plan);
            assert_eq!(joins.len(), 1, "{sql}");
            assert_eq!(joins[0].join_type, expected_type, "{sql}");
            assert_eq!(joins[0].build_step, None, "{sql}");
            assert_eq!(joins[0].partition_mode, "Partitioned", "{sql}");
        }

        // 2. Contrast: a reliable small retained step on the LEFT joined against an Absent partner
        //    on the RIGHT stays on the build side and still safely uses CollectLeft.
        let plan_few_right = physical_plan(
            &job,
            "SELECT few.k, uncounted.k FROM few RIGHT JOIN uncounted ON few.k = uncounted.k",
        )
        .await;
        let joins_fr = summarize_joins(&plan_few_right);
        assert_eq!(joins_fr.len(), 1);
        assert_eq!(joins_fr[0].join_type, "Right");
        assert_eq!(joins_fr[0].build_step.as_deref(), Some("few"));
        assert_eq!(joins_fr[0].partition_mode, "CollectLeft");

        // 3. Grouped AggregateExec (SELECT DISTINCT) propagates ungrouped input bytes in DF56.
        //    Here big_distinct's projected `k` column (> 4 MiB across 600k rows collapsing to 2 keys)
        //    strictly exceeds small_wide (~640 B), so unguarded JoinSelection would flip small_wide
        //    onto the build side in CollectLeft. The guard must keep RightAnti on the grouped left.
        job.materialize(
            "big_distinct",
            "SELECT (value % 2) + 1 AS k FROM generate_series(1, 600000) AS t(value)",
        )
        .await
        .unwrap();
        let plan_agg_anti = physical_plan(
            &job,
            "SELECT n.k, n.body FROM (SELECT DISTINCT k FROM big_distinct) d \
             RIGHT ANTI JOIN small_wide n ON d.k = n.k",
        )
        .await;
        let joins_agg = summarize_joins(&plan_agg_anti);
        assert_eq!(joins_agg.len(), 1);
        assert_eq!(joins_agg[0].join_type, "RightAnti");
        assert_ne!(joins_agg[0].build_step.as_deref(), Some("small_wide"));
        assert_eq!(joins_agg[0].partition_mode, "Partitioned");

        // 4. FilterExec heuristic selectivity (0.2x): choose sizes where 0.2 * right < left < right
        //    so unguarded JoinSelection flips right onto the build side, while the guard keeps left.
        job.materialize(
            "mid_50k",
            "SELECT value AS k, lpad(cast(value AS varchar), 25000, 'm') AS pad \
             FROM generate_series(1, 2) AS t(value)",
        )
        .await
        .unwrap();
        job.materialize(
            "wide_128k",
            "SELECT value AS k, CASE WHEN value = 1 THEN 'bad' ELSE 'ok' END AS flag, \
             lpad(cast(value AS varchar), 64000, 'w') AS body \
             FROM generate_series(1, 2) AS t(value)",
        )
        .await
        .unwrap();
        let plan_guard = physical_plan(
            &job,
            "SELECT p.k, p.body, l.pad FROM mid_50k l JOIN wide_128k p ON l.k = p.k \
             WHERE p.flag = 'bad'",
        )
        .await;
        let joins_guard = summarize_joins(&plan_guard);
        assert_eq!(joins_guard.len(), 1);
        assert_eq!(joins_guard[0].build_step.as_deref(), Some("mid_50k"));
        assert_eq!(joins_guard[0].partition_mode, "CollectLeft");

        // 5. Nested joins (semi join passing 100% outer bytes, and inner join under primitive-only
        //    ProjectionExec re-synthesizing primitive width) must be treated as speculative.
        let plan_semi_outer = physical_plan(
            &job,
            "SELECT s.k, n.body FROM \
             (SELECT w.k FROM wide w LEFT SEMI JOIN retained_keys rk ON w.k = rk.k) s \
             RIGHT JOIN small_wide n ON s.k = n.k",
        )
        .await;
        let joins_semi_outer = summarize_joins(&plan_semi_outer);
        assert_eq!(joins_semi_outer.len(), 2);
        assert_eq!(joins_semi_outer[0].join_type, "Right");
        assert_ne!(
            joins_semi_outer[0].build_step.as_deref(),
            Some("small_wide")
        );
        assert_eq!(joins_semi_outer[0].partition_mode, "Partitioned");

        let plan_proj_join = physical_plan(
            &job,
            "SELECT j.k, j.v, n.body FROM \
             (SELECT a.k, b.v FROM big_distinct a JOIN retained_keys b ON a.k = b.k) j \
             RIGHT JOIN small_wide n ON j.k = n.k",
        )
        .await;
        let joins_proj_join = summarize_joins(&plan_proj_join);
        assert_eq!(joins_proj_join.len(), 2);
        assert_eq!(joins_proj_join[0].join_type, "Right");
        assert_ne!(joins_proj_join[0].build_step.as_deref(), Some("small_wide"));
        assert_eq!(joins_proj_join[0].partition_mode, "Partitioned");

        // 6. Two filtered views of the same wide step (secondary_duplicates shape: selective
        //    wide left vs unselective narrow right) must keep o.c2..o.c5 live and NOT swap.
        let plan_sec = physical_plan(
            &job,
            "SELECT o.k, o.c2, o.c3, o.c4, o.c5 FROM \
             (SELECT k, c1, c2, c3, c4, c5 FROM wide WHERE kind = 'file') o \
             LEFT SEMI JOIN \
             (SELECT k, c1 FROM wide WHERE kind = 'capture') c \
             ON o.k = c.k AND o.c1 = c.c1",
        )
        .await;
        let joins_sec = summarize_joins(&plan_sec);
        assert_eq!(joins_sec.len(), 1);
        assert_eq!(joins_sec[0].join_type, "LeftSemi");
        assert_eq!(joins_sec[0].partition_mode, "Partitioned");

        // 7. Absent left RIGHT JOIN (retained JOIN filtered retained) (capture_source_names shape)
        //    must keep the Absent left side on the outer build side.
        let plan_csn = physical_plan(
            &job,
            "SELECT u.k, p.body, rk.v FROM uncounted u RIGHT JOIN (\
                retained_keys rk JOIN small_wide p ON rk.k = p.k\
             ) ON p.k = u.k WHERE p.flag = 'ok'",
        )
        .await;
        let joins_csn = summarize_joins(&plan_csn);
        assert_eq!(joins_csn.len(), 2);
        assert_eq!(joins_csn[0].join_type, "Right");
        assert_eq!(joins_csn[0].build_step, None);

        // 8. Exact(0) provably empty filter short-circuits without recursing into inner filters.
        let plan_empty_filter = physical_plan(
            &job,
            "SELECT z.k, w.c1 FROM \
             (SELECT k FROM (SELECT k FROM wide WHERE kind = 'file') inner_f WHERE false) z \
             RIGHT JOIN wide w ON z.k = w.k",
        )
        .await;
        let joins_empty_filter = summarize_joins(&plan_empty_filter);
        if !joins_empty_filter.is_empty() {
            assert_eq!(joins_empty_filter[0].partition_mode, "CollectLeft");
            assert_ne!(joins_empty_filter[0].build_step.as_deref(), Some("wide"));
        }

        // 9. FULL JOIN, NOT IN (null-aware anti), join_reordering=false, and non-retained parity.
        let plan_full = physical_plan(
            &job,
            "SELECT wide.k, few.v FROM wide FULL OUTER JOIN few ON wide.k = few.k",
        )
        .await;
        let joins_full = summarize_joins(&plan_full);
        assert_eq!(joins_full.len(), 1);
        assert_eq!(joins_full[0].build_step.as_deref(), Some("few"));
        assert_eq!(joins_full[0].partition_mode, "CollectLeft");

        let plan_not_in = physical_plan(
            &job,
            "SELECT wide.k FROM wide WHERE wide.k NOT IN (SELECT k FROM few)",
        )
        .await;
        let joins_not_in = summarize_joins(&plan_not_in);
        assert_eq!(joins_not_in.len(), 1);
        assert_eq!(joins_not_in[0].build_step.as_deref(), Some("few"));
        assert_eq!(joins_not_in[0].partition_mode, "CollectLeft");

        // Non-retained joins delegate directly to native JoinSelection.
        let plan_unretained = physical_plan(
            &job,
            "SELECT a.k, b.k FROM uncounted a JOIN uncounted b ON a.k = b.k",
        )
        .await;
        let joins_unretained = summarize_joins(&plan_unretained);
        assert_eq!(joins_unretained.len(), 1);
        assert_eq!(joins_unretained[0].build_step, None);

        // 10. Nested-loop and cross joins with an Absent left input must NOT swap a small
        //     retained step onto the left build side.
        for sql in [
            "SELECT u.k, small_wide.body FROM uncounted u JOIN small_wide ON u.k < small_wide.k",
            "SELECT u.k, small_wide.body FROM uncounted u CROSS JOIN small_wide",
        ] {
            let plan = physical_plan(&job, sql).await;
            let text = displayable(plan.as_ref()).indent(true).to_string();
            let first_scan = text
                .lines()
                .find(|line| line.contains("StreamingTableExec:"))
                .expect("at least one streaming scan");
            assert!(
                !first_scan.contains("step=small_wide"),
                "must keep Absent left on build side:\n{text}"
            );
        }

        // 11. optimizer.join_reordering = false prevents swapping even between reliable retained steps.
        let no_reorder = job.context.clone();
        no_reorder
            .sql("SET datafusion.optimizer.join_reordering = false")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let no_reorder_plan = no_reorder
            .sql("SELECT wide.k, wide.c1, wide.c2, wide.c3, wide.c4, wide.c5, few.v FROM wide LEFT JOIN few ON wide.k = few.k")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let joins_no_reorder = summarize_joins(&no_reorder_plan);
        assert_eq!(joins_no_reorder.len(), 1);
        assert_eq!(joins_no_reorder[0].build_step.as_deref(), Some("wide"));
        assert_eq!(joins_no_reorder[0].partition_mode, "Partitioned");
    }

    #[tokio::test]
    async fn pushed_limits_and_projections_keep_the_step_named() {
        let root = tempfile::tempdir().unwrap();
        let job = job(&root);
        retain_keys(&job, "few", 3).await;
        // The physical optimizer can push a limit or a projection into a
        // planned scan. The step's name must survive both.
        let plan = physical_plan(&job, "SELECT * FROM few").await;
        let leaf = scan(&plan);
        let limited = leaf.with_fetch(Some(1)).expect("the scan takes a limit");
        let v = (col("v", &leaf.schema()).unwrap(), "v".to_owned());
        let projection = ProjectionExec::try_new([v], leaf.clone()).unwrap();
        let projected = leaf.try_swapping_with_projection(&projection).unwrap();
        let projected = projected.expect("the scan takes a projection");
        for (pushed, text) in [
            (limited, "projection=[k, v], fetch=1"),
            (projected, "projection=[v]"),
        ] {
            let line = line(&pushed);
            let named = format!("{text}, step=few, step_rows=3, storage=memory");
            assert!(line.contains(&named), "{line}");
        }
    }

    #[tokio::test]
    async fn scratch_batches_do_not_reacquire_retained_memory() {
        let root = tempfile::tempdir().unwrap();
        let limits = Limits {
            memory_bytes: 8 << 20,
            max_batch_bytes: 64 << 10,
            batch_rows: 1024,
            scratch_bytes: 8 << 20,
            ..Limits::default()
        };
        let job = Job::new(limits.clone(), root.path().join("scratch")).unwrap();
        let pool = job.budget.runtime_env().memory_pool.clone();
        // Another operator forces the first batch to scratch, then releases
        // its memory while the rest of the input continues streaming.
        let pressure = MemoryConsumer::new("other operator").register(&pool);
        pressure.try_grow(limits.memory_bytes / 2).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(0..1024))],
        )
        .unwrap();
        let input = stream::iter(0..3).map(move |index| {
            if index == 1 {
                pressure.free();
            }
            if index > 0 {
                assert_eq!(
                    pool.reserved(),
                    0,
                    "scratch batches must leave native memory available"
                );
            }
            Ok(batch.clone())
        });
        let input = Box::pin(RecordBatchStreamAdapter::new(schema.clone(), input));
        let (storage, rows, _) = retain(&job.context, &job.budget, "spilled", schema, input)
            .await
            .unwrap();
        assert_eq!(storage, StepStorage::Scratch);
        assert_eq!(rows, 3072);
        assert_eq!(
            job.sql("SELECT * FROM spilled")
                .await
                .unwrap()
                .count()
                .await
                .unwrap(),
            rows
        );
        let text = explain(&job, "SELECT * FROM spilled").await;
        let scan = "step=spilled, step_rows=3072, storage=scratch";
        assert!(text.contains(scan), "{text}");
    }
}
