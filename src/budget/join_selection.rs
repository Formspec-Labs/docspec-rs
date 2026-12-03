//! Guard native join selection so retained-step estimates never flip unsafe joins.
//!
//! Retained SQL steps publish `Precision::Inexact` row and byte estimates through
//! [`crate::job::is_retained_scan`] (`RetainedScan::statistics_from_inputs`).
//! DataFusion's built-in [`JoinSelection`] assumes any `Absent` partner is larger
//! than a small (< 4 MiB) known input (`try_collect_left`), propagates ungrouped
//! input sizes through grouped `AggregateExec` without NDV, propagates 100% outer
//! sizes through semi/anti joins or re-synthesizes primitive widths above inner/outer
//! joins under `ProjectionExec`, and multiplies `FilterExec` inputs by a heuristic
//! `0.2` selectivity without histograms. Together those behaviors flip wide retained
//! steps onto the build side or promote large build sides into `CollectLeft`.
//!
//! This rule wraps DataFusion's [`JoinSelection`]:
//! - Subtrees with no retained scan delegate directly to native [`JoinSelection`].
//! - Joins touching a retained scan run `hash_join_swap_subrule` and only reorder
//!   inputs or swap a right input into `CollectLeft` when both inputs carry
//!   cardinality-faithful row and byte statistics (a positive allowlist of provably
//!   empty plans, leaf sources, ungrouped scalar aggregates, and cardinality-preserving
//!   wrappers). All job inputs are bounded, so symmetric streaming hash-join conversion
//!   is not needed on retained subtrees.
//! - A reliable small left input may still adopt `CollectLeft` without swapping.
// Rust guideline compliant 2026-02-21

use datafusion::{
    common::{
        JoinType, Result,
        config::{ConfigOptions, OptimizerOptions},
        stats::Precision,
    },
    physical_optimizer::{
        PhysicalOptimizerContext, PhysicalOptimizerRule,
        join_selection::{JoinSelection, hash_join_swap_subrule},
    },
    physical_plan::{
        ExecutionPlan, StatisticsArgs,
        aggregates::{AggregateExec, AggregateMode},
        coalesce_partitions::CoalescePartitionsExec,
        coop::CooperativeExec,
        empty::EmptyExec,
        joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode},
        limit::{GlobalLimitExec, LocalLimitExec},
        projection::ProjectionExec,
        repartition::RepartitionExec,
        replace_children_if_necessary,
        sorts::{
            partial_sort::PartialSortExec, sort::SortExec,
            sort_preserving_merge::SortPreservingMergeExec,
        },
        union::UnionExec,
    },
};
use std::sync::Arc;

/// Name of the guarded join-selection rule in the physical optimizer pipeline.
pub(super) const NAME: &str = "guarded_join_selection";

/// Physical optimizer rule that guards native [`JoinSelection`] around retained steps.
#[derive(Debug, Default)]
pub(super) struct Planner {
    native: JoinSelection,
}

impl Planner {
    /// Creates a guarded join-selection rule delegating non-retained subtrees to DataFusion.
    pub(super) fn new() -> Self {
        Self {
            native: JoinSelection::new(),
        }
    }
}

impl PhysicalOptimizerRule for Planner {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let context = datafusion::physical_optimizer::optimizer::ConfigOnlyContext::new(config);
        self.optimize_with_context(plan, &context)
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        optimize_node(plan, context, &self.native)
    }

    fn name(&self) -> &str {
        NAME
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn contains_retained_scan(plan: &dyn ExecutionPlan) -> bool {
    if crate::job::is_retained_scan(plan) {
        return true;
    }
    plan.children()
        .into_iter()
        .any(|child| contains_retained_scan(child.as_ref()))
}

fn optimize_node(
    plan: Arc<dyn ExecutionPlan>,
    context: &dyn PhysicalOptimizerContext,
    native: &JoinSelection,
) -> Result<Arc<dyn ExecutionPlan>> {
    if !contains_retained_scan(plan.as_ref()) {
        return native.optimize_with_context(plan, context);
    }
    let children = plan.children();
    let plan = if children.is_empty() {
        plan
    } else {
        let new_children = children
            .into_iter()
            .map(|child| optimize_node(Arc::clone(child), context, native))
            .collect::<Result<Vec<_>>>()?;
        replace_children_if_necessary(plan, new_children)?
    };
    let plan = hash_join_swap_subrule(plan, context.config_options())?;
    optimize_retained_join(plan, context)
}

/// Returns `true` when `plan`'s row and byte statistics are cardinality-faithful.
///
/// Without column histograms or NDV, `FilterExec` (when not provably empty), grouped
/// `AggregateExec`, nested joins, windows, and unnest operators emit heuristic or
/// ungrouped estimates that can invert narrow/wide ordering. This allowlist accepts only
/// provably empty plans, leaf sources, finalized ungrouped scalar aggregates, and
/// cardinality-preserving wrappers whose children are also faithful.
fn is_cardinality_faithful(
    plan: &Arc<dyn ExecutionPlan>,
    context: &dyn PhysicalOptimizerContext,
) -> Result<bool> {
    if plan.is::<EmptyExec>() {
        return Ok(true);
    }
    let stats = context.compute_statistics(plan, &StatisticsArgs::new())?;
    if stats.num_rows == Precision::Exact(0) {
        return Ok(true);
    }
    let children = plan.children();
    if children.is_empty() {
        return Ok(true);
    }
    if let Some(agg) = plan.downcast_ref::<AggregateExec>() {
        // Ungrouped finalized scalar aggregates (e.g. SELECT count(*)) always emit 1 row.
        return Ok(
            agg.group_expr().is_true_no_grouping() && !matches!(agg.mode(), AggregateMode::Partial)
        );
    }
    let allowed_wrapper = plan.is::<ProjectionExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<RepartitionExec>()
        || plan.is::<SortExec>()
        || plan.is::<PartialSortExec>()
        || plan.is::<SortPreservingMergeExec>()
        || plan.is::<GlobalLimitExec>()
        || plan.is::<LocalLimitExec>()
        || plan.is::<UnionExec>()
        || plan.is::<CooperativeExec>()
        || super::schema_metadata::is_metadata_exec(plan.as_ref())
        || crate::job::is_admitted_plan(plan.as_ref());
    if !allowed_wrapper {
        return Ok(false);
    }
    for child in children {
        if !is_cardinality_faithful(child, context)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Returns `plan`'s faithful byte size when both row count and byte size are reliable.
fn reliable_join_input_bytes(
    plan: &Arc<dyn ExecutionPlan>,
    context: &dyn PhysicalOptimizerContext,
) -> Result<Option<usize>> {
    if !is_cardinality_faithful(plan, context)? {
        return Ok(None);
    }
    let stats = context.compute_statistics(plan, &StatisticsArgs::new())?;
    match (
        stats.total_byte_size.get_value(),
        stats.num_rows.get_value(),
    ) {
        (Some(&byte_size), Some(_)) => Ok(Some(byte_size)),
        _ => Ok(None),
    }
}

fn can_swap_hash_join(hash_join: &HashJoinExec) -> bool {
    hash_join.join_type().supports_swap()
        && (!hash_join.null_aware || *hash_join.join_type() == JoinType::LeftAnti)
}

fn should_swap_reliable(
    left_bytes: Option<usize>,
    right_bytes: Option<usize>,
    config: &ConfigOptions,
) -> bool {
    if !config.optimizer.join_reordering {
        return false;
    }
    matches!((left_bytes, right_bytes), (Some(left), Some(right)) if left > right)
}

fn fits_collect_threshold(byte_size: usize, optimizer: &OptimizerOptions) -> bool {
    byte_size < optimizer.hash_join_single_partition_threshold
}

fn collect_left_in_place(hash_join: &HashJoinExec) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(
        hash_join
            .builder()
            .with_partition_mode(PartitionMode::CollectLeft)
            .build()?,
    ))
}

fn try_collect_left_guarded(
    hash_join: &HashJoinExec,
    left_bytes: Option<usize>,
    right_bytes: Option<usize>,
    config: &ConfigOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let optimizer = &config.optimizer;
    let left_can_collect = left_bytes.is_some_and(|bytes| fits_collect_threshold(bytes, optimizer));
    let right_can_collect =
        right_bytes.is_some_and(|bytes| fits_collect_threshold(bytes, optimizer));
    let both_reliable = left_bytes.is_some() && right_bytes.is_some();

    match (left_can_collect, right_can_collect) {
        (true, true) => {
            if can_swap_hash_join(hash_join)
                && should_swap_reliable(left_bytes, right_bytes, config)
            {
                Ok(Some(hash_join.swap_inputs(PartitionMode::CollectLeft)?))
            } else {
                collect_left_in_place(hash_join).map(Some)
            }
        }
        (true, false) => collect_left_in_place(hash_join).map(Some),
        (false, true) => {
            if both_reliable && optimizer.join_reordering && can_swap_hash_join(hash_join) {
                hash_join.swap_inputs(PartitionMode::CollectLeft).map(Some)
            } else {
                Ok(None)
            }
        }
        (false, false) => Ok(None),
    }
}

fn partitioned_hash_join_guarded(
    hash_join: &HashJoinExec,
    left_bytes: Option<usize>,
    right_bytes: Option<usize>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let partition_mode = if hash_join.null_aware {
        PartitionMode::CollectLeft
    } else {
        PartitionMode::Partitioned
    };
    if can_swap_hash_join(hash_join) && should_swap_reliable(left_bytes, right_bytes, config) {
        hash_join.swap_inputs(partition_mode)
    } else {
        Ok(Arc::new(
            hash_join
                .builder()
                .with_partition_mode(partition_mode)
                .build()?,
        ))
    }
}

fn optimize_retained_join(
    plan: Arc<dyn ExecutionPlan>,
    context: &dyn PhysicalOptimizerContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let config = context.config_options();
    if let Some(hash_join) = plan.downcast_ref::<HashJoinExec>() {
        if !hash_join.dynamic_expressions_produced().is_empty() {
            return Ok(plan);
        }
        let left_bytes = reliable_join_input_bytes(hash_join.left(), context)?;
        let right_bytes = reliable_join_input_bytes(hash_join.right(), context)?;
        match hash_join.partition_mode() {
            PartitionMode::Auto => {
                if let Some(collected) =
                    try_collect_left_guarded(hash_join, left_bytes, right_bytes, config)?
                {
                    Ok(collected)
                } else {
                    partitioned_hash_join_guarded(hash_join, left_bytes, right_bytes, config)
                }
            }
            PartitionMode::CollectLeft => {
                if can_swap_hash_join(hash_join)
                    && should_swap_reliable(left_bytes, right_bytes, config)
                {
                    hash_join.swap_inputs(PartitionMode::CollectLeft)
                } else {
                    collect_left_in_place(hash_join)
                }
            }
            PartitionMode::Partitioned => {
                if can_swap_hash_join(hash_join)
                    && should_swap_reliable(left_bytes, right_bytes, config)
                {
                    hash_join.swap_inputs(PartitionMode::Partitioned)
                } else {
                    Ok(plan)
                }
            }
        }
    } else if let Some(cross_join) = plan.downcast_ref::<CrossJoinExec>() {
        let left_bytes = reliable_join_input_bytes(cross_join.left(), context)?;
        let right_bytes = reliable_join_input_bytes(cross_join.right(), context)?;
        if should_swap_reliable(left_bytes, right_bytes, config) {
            cross_join.swap_inputs()
        } else {
            Ok(plan)
        }
    } else if let Some(nl_join) = plan.downcast_ref::<NestedLoopJoinExec>() {
        let left_bytes = reliable_join_input_bytes(nl_join.left(), context)?;
        let right_bytes = reliable_join_input_bytes(nl_join.right(), context)?;
        if nl_join.join_type().supports_swap()
            && should_swap_reliable(left_bytes, right_bytes, config)
        {
            nl_join.swap_inputs()
        } else {
            Ok(plan)
        }
    } else {
        Ok(plan)
    }
}
