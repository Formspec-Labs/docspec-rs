//! Keep affected native batches consistent with their declared logical metadata.
// Rust guideline compliant 2026-02-21
use arrow::{
    array::{
        Array, ArrayRef, AsArray, FixedSizeListArray, LargeListArray, LargeListViewArray,
        ListArray, ListViewArray, MapArray, StructArray,
    },
    datatypes::{DataType, Field, Metadata, SchemaRef},
    record_batch::{RecordBatch, RecordBatchOptions},
};
use datafusion::{
    catalog::Session,
    common::{
        DFSchema, DFSchemaRef, Result,
        config::ConfigOptions,
        internal_err,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeRewriter},
    },
    execution::{TaskContext, context::QueryPlanner},
    logical_expr::{
        Expr, LogicalPlan,
        logical_plan::{Extension, Union, UserDefinedLogicalNode, UserDefinedLogicalNodeCore},
        physical_planning_context::PhysicalPlanningContext,
    },
    optimizer::{OptimizerConfig, OptimizerRule, analyzer::AnalyzerRule},
    physical_expr::{PhysicalSortExpr, expressions::Column},
    physical_plan::{
        ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
        PhysicalExpr, PlanProperties, SendableRecordBatchStream, SortOrderPushdownResult,
        StatisticsArgs,
        execution_plan::CardinalityEffect,
        filter_pushdown::{
            ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
        },
        projection::ProjectionExec,
        stream::RecordBatchStreamAdapter,
    },
    physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner},
};
use futures::StreamExt;
use std::{fmt, sync::Arc};

#[derive(Debug)]
pub(super) struct Planner;

/// Gives a planned SQL statement the schema metadata its execution declares.
///
/// DataFusion 56 plans `UNION` with every input's tags merged, the last input
/// winning; the analyzer later keeps only the tags all inputs agree on. A
/// frame declares that agreed schema from the start. Before type coercion
/// union inputs may still differ in type, so only the tags are replaced.
pub(crate) fn declared(plan: LogicalPlan) -> Result<LogicalPlan> {
    Ok(plan
        .rewrite_with_subqueries(&mut Reconcile {
            wrap: false,
            coerced: false,
            input_schemas: Vec::new(),
        })?
        .data)
}

fn normalize(plan: LogicalPlan, wrap: bool) -> Result<LogicalPlan> {
    Ok(plan
        .rewrite_with_subqueries(&mut Reconcile {
            wrap,
            coerced: true,
            input_schemas: Vec::new(),
        })?
        .data)
}

struct Reconcile {
    wrap: bool,
    /// Whether type coercion has run, so a union can be rebuilt natively.
    coerced: bool,
    input_schemas: Vec<Vec<DFSchemaRef>>,
}

fn child_schemas(plan: &LogicalPlan) -> Result<Vec<DFSchemaRef>> {
    let mut schemas: Vec<_> = plan
        .inputs()
        .iter()
        .map(|input| input.schema().clone())
        .collect();
    plan.apply_subqueries(|subquery| {
        schemas.push(subquery.schema().clone());
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(schemas)
}

impl TreeNodeRewriter for Reconcile {
    type Node = LogicalPlan;

    fn f_down(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        self.input_schemas.push(child_schemas(&plan)?);
        Ok(Transformed::no(plan))
    }

    fn f_up(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let before = self
            .input_schemas
            .pop()
            .expect("paired native plan traversal");
        let changed_input = before != child_schemas(&plan)?;
        let prior = plan.schema().clone();
        // Native tree rewriting retains cached parent schemas. Reconstruct
        // only ancestors whose relational or embedded declaration changed.
        let plan = if changed_input {
            plan.recompute_schema()?
        } else {
            plan
        };
        let result = self.node(plan)?;
        let changed_schema = result.data.schema() != &prior;
        Ok(Transformed::new(
            result.data,
            result.transformed || changed_schema,
            result.tnr,
        ))
    }
}

impl Reconcile {
    fn node(&self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let wrap = self.wrap;
        if wrap && let LogicalPlan::Projection(projection) = &plan {
            for expr in &projection.expr {
                if expr.exists(|expr| Ok(matches!(expr, Expr::TryCast(_))))? {
                    // DataFusion 53.1's native TryCastExpr kept input tags its
                    // logical TRY_CAST dropped; 55 keeps them in both. Batches
                    // still follow the declared field.
                    return Ok(Transformed::yes(wrapped(plan)));
                }
            }
        }
        let LogicalPlan::Union(union) = plan else {
            return Ok(Transformed::no(plan));
        };
        let prior = union.schema.clone();
        // Derive the schema with the native constructor, then keep only the
        // tags every input agrees on.
        let union = if union.inputs.len() > 1 && self.coerced {
            agreed_tags(Union::try_new(union.inputs)?)?
        } else if union.inputs.len() > 1 {
            agreed_tags(union)?
        } else {
            union
        };
        let needs_adapter = union
            .inputs
            .iter()
            .any(|input| input.schema().as_arrow() != union.schema.as_arrow());
        let changed = union.schema != prior;
        let plan = LogicalPlan::Union(union);
        if wrap && needs_adapter {
            Ok(Transformed::yes(wrapped(plan)))
        } else if changed {
            Ok(Transformed::yes(plan))
        } else {
            Ok(Transformed::no(plan))
        }
    }
}

/// Keeps the schema and field tags that every tagged input states with the
/// same value, as DataFusion 55 did. DataFusion 56 merges them instead, so on
/// disagreement the last input wins and every output row would claim it.
fn agreed_tags(union: Union) -> Result<Union> {
    let inputs: Vec<&DFSchemaRef> = union.inputs.iter().map(|input| input.schema()).collect();
    let width = union.schema.fields().len();
    if inputs.iter().any(|schema| schema.fields().len() != width) {
        return Ok(union);
    }
    let fields = union
        .schema
        .iter()
        .enumerate()
        .map(|(index, (qualifier, field))| {
            let tags = intersect(inputs.iter().map(|schema| schema.field(index).metadata()));
            (
                qualifier.cloned(),
                Arc::new(field.as_ref().clone().with_metadata(tags)),
            )
        })
        .collect();
    let tags = intersect(inputs.iter().map(|schema| schema.metadata()));
    Ok(Union {
        inputs: union.inputs,
        schema: Arc::new(DFSchema::new_with_metadata(fields, tags)?),
    })
}

/// Tags present with equal values in every non-empty map. Untagged inputs,
/// such as `NULL` literals, state nothing and so remove nothing.
fn intersect<'a>(maps: impl IntoIterator<Item = &'a Metadata>) -> Metadata {
    maps.into_iter()
        .filter(|map| !map.is_empty())
        .fold(None, |agreed: Option<Metadata>, map| {
            Some(match agreed {
                None => map.clone(),
                Some(agreed) => agreed
                    .iter()
                    .filter(|(key, value)| map.get(key) == Some(value))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            })
        })
        .unwrap_or_default()
}

fn wrapped(plan: LogicalPlan) -> LogicalPlan {
    LogicalPlan::Extension(Extension {
        node: Arc::new(DeclaredSchema {
            input: Arc::new(plan),
        }),
    })
}

impl AnalyzerRule for Planner {
    fn name(&self) -> &str {
        "schema_metadata"
    }
    fn analyze(&self, plan: LogicalPlan, _options: &ConfigOptions) -> Result<LogicalPlan> {
        normalize(plan, false)
    }
}

impl OptimizerRule for Planner {
    fn name(&self) -> &str {
        "schema_metadata"
    }
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        plan.rewrite_with_subqueries(&mut Reconcile {
            wrap: false,
            coerced: true,
            input_schemas: Vec::new(),
        })
    }
}

#[async_trait::async_trait]
impl QueryPlanner for Planner {
    async fn create_physical_plan(
        &self,
        plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // This hook runs after native logical optimization. Keep all native
        // physical planning and checks; only bridge the metadata discrepancy.
        let plan = normalize(plan.clone(), true)?;
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(Self)])
            .create_physical_plan(&plan, session)
            .await
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
struct DeclaredSchema {
    input: Arc<LogicalPlan>,
}

impl UserDefinedLogicalNodeCore for DeclaredSchema {
    fn name(&self) -> &str {
        "DeclaredSchema"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref()]
    }
    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DeclaredSchema")
    }
    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !exprs.is_empty() || inputs.len() != 1 {
            return internal_err!("Declared schema requires one input and no expressions");
        }
        Ok(Self {
            input: Arc::new(inputs.remove(0)),
        })
    }
}

#[async_trait::async_trait]
impl ExtensionPlanner for Planner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        inputs: &[Arc<dyn ExecutionPlan>],
        _session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<DeclaredSchema>() else {
            return Ok(None);
        };
        let [input] = inputs else {
            return internal_err!("Declared schema requires one physical input");
        };
        let schema = node.input.schema().inner().clone();
        // UNION may advertise the target schema yet emit a child schema.
        // Keep this adapter even when the advertised schemas already agree.
        Ok(Some(Arc::new(MetadataExec::new(input.clone(), schema)?)))
    }
}

#[derive(Debug)]
struct MetadataExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

fn compatible_field(old: &Field, new: &Field) -> bool {
    old.name() == new.name()
        && compatible_data_type(old.data_type(), new.data_type())
        && (!old.is_nullable() || new.is_nullable())
}

fn compatible_data_type(old: &DataType, new: &DataType) -> bool {
    match (old, new) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| compatible_field(x, y))
        }
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b))
        | (DataType::ListView(a), DataType::ListView(b))
        | (DataType::LargeListView(a), DataType::LargeListView(b)) => compatible_field(a, b),
        (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(b, sb)) => {
            sa == sb && compatible_field(a, b)
        }
        (DataType::Map(a, sa), DataType::Map(b, sb)) => sa == sb && compatible_field(a, b),
        _ => old == new,
    }
}

fn adapt_array_to_type(array: ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target {
        return Ok(array);
    }
    match (array.data_type(), target) {
        (DataType::Struct(_), DataType::Struct(target_fields)) => {
            let s = array.as_struct();
            let adapted = s
                .columns()
                .iter()
                .zip(target_fields.iter())
                .map(|(col, field)| adapt_array_to_type(Arc::clone(col), field.data_type()))
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(
                target_fields.clone(),
                adapted,
                s.nulls().cloned(),
                s.len(),
            )?))
        }
        (DataType::List(_), DataType::List(target_field)) => {
            let list = array.as_list::<i32>();
            let adapted = adapt_array_to_type(Arc::clone(list.values()), target_field.data_type())?;
            Ok(Arc::new(ListArray::try_new(
                Arc::clone(target_field),
                list.offsets().clone(),
                adapted,
                list.nulls().cloned(),
            )?))
        }
        (DataType::LargeList(_), DataType::LargeList(target_field)) => {
            let list = array.as_list::<i64>();
            let adapted = adapt_array_to_type(Arc::clone(list.values()), target_field.data_type())?;
            Ok(Arc::new(LargeListArray::try_new(
                Arc::clone(target_field),
                list.offsets().clone(),
                adapted,
                list.nulls().cloned(),
            )?))
        }
        (DataType::FixedSizeList(_, _), DataType::FixedSizeList(target_field, size)) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    datafusion::common::DataFusionError::Internal(
                        "Expected FixedSizeListArray during metadata adaptation".into(),
                    )
                })?;
            let adapted = adapt_array_to_type(Arc::clone(list.values()), target_field.data_type())?;
            Ok(Arc::new(FixedSizeListArray::try_new(
                Arc::clone(target_field),
                *size,
                adapted,
                list.nulls().cloned(),
            )?))
        }
        (DataType::ListView(_), DataType::ListView(target_field)) => {
            let view = array
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| {
                    datafusion::common::DataFusionError::Internal(
                        "Expected ListViewArray during metadata adaptation".into(),
                    )
                })?;
            let adapted = adapt_array_to_type(Arc::clone(view.values()), target_field.data_type())?;
            Ok(Arc::new(ListViewArray::try_new(
                Arc::clone(target_field),
                view.offsets().clone(),
                view.sizes().clone(),
                adapted,
                view.nulls().cloned(),
            )?))
        }
        (DataType::LargeListView(_), DataType::LargeListView(target_field)) => {
            let view = array
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| {
                    datafusion::common::DataFusionError::Internal(
                        "Expected LargeListViewArray during metadata adaptation".into(),
                    )
                })?;
            let adapted = adapt_array_to_type(Arc::clone(view.values()), target_field.data_type())?;
            Ok(Arc::new(LargeListViewArray::try_new(
                Arc::clone(target_field),
                view.offsets().clone(),
                view.sizes().clone(),
                adapted,
                view.nulls().cloned(),
            )?))
        }
        (DataType::Map(_, _), DataType::Map(target_field, keys_sorted)) => {
            let map = array.as_map();
            let adapted_entries =
                adapt_array_to_type(Arc::new(map.entries().clone()), target_field.data_type())?;
            let entries = adapted_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    datafusion::common::DataFusionError::Internal(
                        "Map entries did not adapt to StructArray".into(),
                    )
                })?
                .clone();
            Ok(Arc::new(MapArray::try_new(
                Arc::clone(target_field),
                map.offsets().clone(),
                entries,
                map.nulls().cloned(),
                *keys_sorted,
            )?))
        }
        _ => internal_err!(
            "Metadata adapter cannot convert {} to {}",
            array.data_type(),
            target
        ),
    }
}

impl MetadataExec {
    fn new(input: Arc<dyn ExecutionPlan>, schema: SchemaRef) -> Result<Self> {
        let old = input.schema();
        if old.fields().len() != schema.fields().len()
            || old
                .fields()
                .iter()
                .zip(schema.fields())
                .any(|(a, b)| !compatible_field(a, b))
        {
            return internal_err!(
                "Metadata adapter cannot change names, types, or tighten nullability"
            );
        }
        let eq = match input
            .equivalence_properties()
            .clone()
            .with_new_schema(schema.clone())
        {
            Ok(eq) => eq,
            Err(_) => {
                // Nested Field::metadata or nullability widening preserves Column
                // orderings even when DataFusion's strict DataType equality rejects
                // nested Field differences.
                let orderings = input
                    .equivalence_properties()
                    .oeq_class()
                    .iter()
                    .filter(|lex| {
                        lex.iter().all(|s| {
                            (&*s.expr as &dyn std::any::Any)
                                .downcast_ref::<Column>()
                                .is_some()
                        })
                    })
                    .cloned();
                datafusion::physical_expr::EquivalenceProperties::new_with_orderings(
                    schema, orderings,
                )
            }
        };
        let properties = Arc::new(input.properties().as_ref().clone().with_eq_properties(eq));
        Ok(Self { input, properties })
    }
}

impl DisplayAs for MetadataExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DeclaredSchema")
    }
}

impl ExecutionPlan for MetadataExec {
    fn name(&self) -> &str {
        "DeclaredSchema"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("Declared schema requires one child");
        }
        Ok(Arc::new(Self::new(children.remove(0), self.schema())?))
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.schema();
        let stream = self.input.execute(partition, context)?.map(move |batch| {
            let (_, mut columns, rows) = batch?.into_parts();
            // Move flat column arrays unchanged; only re-wrap containers whose nested Field metadata differs.
            for (column, target_field) in columns.iter_mut().zip(schema.fields().iter()) {
                if column.data_type() != target_field.data_type() {
                    let owned =
                        std::mem::replace(column, Arc::new(arrow::array::NullArray::new(0)));
                    *column = adapt_array_to_type(owned, target_field.data_type())?;
                }
            }
            RecordBatch::try_new_with_options(
                schema.clone(),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )
            .map_err(Into::into)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }
    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<datafusion::common::Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<datafusion::common::Statistics>> {
        Ok(Arc::clone(&input_stats[0]))
    }
    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }
    fn limit_behavior(&self) -> datafusion::physical_plan::LimitBehavior {
        datafusion::physical_plan::LimitBehavior::MoveToInput
    }
    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }
    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(FilterPushdownPropagation::if_all(child_pushdown_result))
    }
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        let schema = self.schema();
        self.input
            .try_pushdown_sort(order)?
            .try_map(|input| Ok(Arc::new(Self::new(input, schema)?) as Arc<dyn ExecutionPlan>))
    }
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // Column pruning is metadata-neutral. Keep expression evaluation in
        // the existing admitted projection path rather than creating it here.
        if !projection.expr().iter().all(|p| p.expr.is::<Column>()) {
            return Ok(None);
        }
        let input = Arc::new(ProjectionExec::try_new(
            projection.expr().to_vec(),
            self.input.clone(),
        )?);
        Ok(Some(Arc::new(Self::new(input, projection.schema())?)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::{ArrayRef, Int64Array},
        datatypes::{DataType, Field, Schema},
    };
    use datafusion::datasource::memory::MemorySourceConfig;
    use futures::TryStreamExt;
    use std::collections::HashMap;

    fn batch(value: Option<i64>, origin: &str) -> (RecordBatch, ArrayRef) {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![value]));
        let metadata = HashMap::from([
            ("common".into(), "unit".into()),
            ("origin".into(), origin.into()),
        ]);
        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new("x", DataType::Int64, value.is_none()).with_metadata(metadata.clone())],
            metadata,
        ));
        (
            RecordBatch::try_new(schema, vec![values.clone()]).unwrap(),
            values,
        )
    }

    #[tokio::test]
    async fn union_reconciles_schema_and_field_tags_without_copying_arrays() {
        for (left_origin, right_origin) in [("left", "right"), ("same", "same")] {
            let context = crate::budget::Budget::new(crate::budget::Limits::default())
                .unwrap()
                .context();
            let (left, values) = batch(Some(7), left_origin);
            let (right, _) = batch(None, right_origin);
            context.register_batch("left_input", left).unwrap();
            context.register_batch("right_input", right).unwrap();
            let frame = context
                .sql("SELECT x FROM left_input UNION ALL SELECT x FROM right_input")
                .await
                .unwrap();
            // Steps and exports declare the optimized plan's schema.
            let declared = frame
                .clone()
                .into_optimized_plan()
                .unwrap()
                .schema()
                .inner()
                .clone();
            let mut expected = HashMap::from([("common".into(), "unit".into())]);
            if left_origin == right_origin {
                expected.insert("origin".into(), left_origin.into());
            }
            assert_eq!(declared.metadata(), &expected);
            assert_eq!(declared.field(0).metadata(), &expected);
            assert!(declared.field(0).is_nullable());
            let batches = frame.collect().await.unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
            assert!(
                batches
                    .iter()
                    .any(|batch| Arc::ptr_eq(batch.column(0), &values))
            );
            assert_eq!(
                batches
                    .iter()
                    .map(|batch| batch.column(0).null_count())
                    .sum::<usize>(),
                1
            );
            for batch in batches {
                assert_eq!(batch.schema(), declared);
            }
        }
    }

    #[tokio::test]
    async fn scalar_subquery_only_changes_rebuild_the_outer_schema() {
        use datafusion::{
            logical_expr::{LogicalPlanBuilder, logical_plan::Subquery},
            optimizer::analyzer::type_coercion::TypeCoercion,
            prelude::SessionContext,
        };
        let context = SessionContext::new();
        context
            .register_batch("left_input", batch(Some(7), "left").0)
            .unwrap();
        context
            .register_batch("right_input", batch(None, "right").0)
            .unwrap();
        let mut inputs = Vec::new();
        for name in ["left_input", "right_input"] {
            inputs.push(Arc::new(
                context.table(name).await.unwrap().into_unoptimized_plan(),
            ));
        }
        // Use native coercion to produce its merged UNION tags before our
        // reconciliation; the scalar result initially inherits those tags.
        let union = TypeCoercion::new()
            .analyze(
                LogicalPlan::Union(Union::try_new(inputs).unwrap()),
                &ConfigOptions::new(),
            )
            .unwrap();
        let subquery = LogicalPlanBuilder::from(union)
            .limit(0, Some(1))
            .unwrap()
            .build()
            .unwrap();
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![
                Expr::ScalarSubquery(Subquery {
                    subquery: Arc::new(subquery),
                    outer_ref_columns: vec![],
                    spans: Default::default(),
                })
                .alias("value"),
            ])
            .unwrap()
            .build()
            .unwrap();
        let expected = HashMap::from([("common".into(), "unit".into())]);
        assert_ne!(plan.schema().field(0).metadata(), &expected);
        for wrap in [false, true] {
            let normalized = normalize(plan.clone(), wrap).unwrap();
            assert_eq!(normalized.schema().field(0).metadata(), &expected);
        }
    }

    #[tokio::test]
    async fn metadata_adapter_preserves_zero_column_rows() {
        let original = Arc::new(Schema::new_with_metadata(
            Vec::<Field>::new(),
            HashMap::from([("origin".into(), "source".into())]),
        ));
        let batch = RecordBatch::try_new_with_options(
            original.clone(),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], original, None).unwrap();
        let target = Arc::new(Schema::empty());
        let plan = MetadataExec::new(input, target.clone()).unwrap();
        let context = crate::budget::Budget::new(crate::budget::Limits::default())
            .unwrap()
            .context();
        let batches: Vec<_> = plan
            .execute(0, context.task_ctx())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert!(batches.iter().all(|batch| batch.schema() == target));
    }

    #[test]
    fn metadata_adapter_refuses_value_schema_changes() {
        let (batch, _) = batch(None, "source");
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None).unwrap();
        for field in [
            Field::new("renamed", DataType::Int64, true),
            Field::new("x", DataType::Utf8, true),
            Field::new("x", DataType::Int64, false),
        ] {
            assert!(MetadataExec::new(input.clone(), Arc::new(Schema::new(vec![field]))).is_err());
        }
    }

    #[tokio::test]
    async fn optimized_union_after_cast_simplification_matches_executed_metadata() {
        let context = crate::budget::Budget::new(crate::budget::Limits::default())
            .unwrap()
            .context();
        let (left, _) = batch(Some(7), "left");
        context.register_batch("left_input", left).unwrap();
        let frame = context
            .sql(
                "SELECT arrow_cast(x, 'Utf8') AS label FROM left_input \
                 UNION ALL SELECT arrow_cast('lit', 'LargeUtf8') AS label",
            )
            .await
            .unwrap();
        let (state, plan) = frame.clone().into_parts();
        let optimized = state.optimize(&plan).unwrap().schema().as_arrow().clone();
        let actual = frame.execute_stream().await.unwrap().schema();
        assert_eq!(optimized, *actual);
        assert_eq!(
            actual.field(0).metadata(),
            &HashMap::from([
                ("common".into(), "unit".into()),
                ("origin".into(), "left".into())
            ])
        );
    }

    #[tokio::test]
    async fn metadata_adapter_allows_nested_field_metadata_and_nullability_widening() {
        use arrow::array::{Int64Array, ListArray, StringArray, StructArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::Fields;
        use datafusion::physical_plan::common::collect;

        let inner_struct_old = Fields::from(vec![Field::new("id", DataType::Int64, false)]);
        let inner_item_old = Arc::new(Field::new("item", DataType::Utf8, false));
        let original = Arc::new(Schema::new(vec![
            Field::new("nested", DataType::Struct(inner_struct_old.clone()), false),
            Field::new("tags", DataType::List(inner_item_old), false),
        ]));
        let batch = RecordBatch::try_new(
            original.clone(),
            vec![
                Arc::new(StructArray::new(
                    inner_struct_old,
                    vec![Arc::new(Int64Array::from(vec![7, 8])) as ArrayRef],
                    None,
                )) as ArrayRef,
                Arc::new(ListArray::new(
                    Arc::new(Field::new("item", DataType::Utf8, false)),
                    OffsetBuffer::new(vec![0, 1, 2].into()),
                    Arc::new(StringArray::from(vec!["a", "b"])),
                    None,
                )) as ArrayRef,
            ],
        )
        .unwrap();

        let inner_struct_new =
            Fields::from(vec![Field::new("id", DataType::Int64, true).with_metadata(
                HashMap::from([("PARQUET:field_id".into(), "11".into())]),
            )]);
        let inner_item_new = Arc::new(
            Field::new("item", DataType::Utf8, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "12".into())])),
        );
        let target = Arc::new(Schema::new(vec![
            Field::new("nested", DataType::Struct(inner_struct_new), true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "10".into())])),
            Field::new("tags", DataType::List(inner_item_new), true),
        ]));

        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], original.clone(), None).unwrap();
        let plan = MetadataExec::new(input, target.clone()).unwrap();
        let task = crate::budget::Budget::new(crate::budget::Limits::default())
            .unwrap()
            .context()
            .task_ctx();
        let collected = collect(plan.execute(0, task).unwrap()).await.unwrap();
        assert_eq!(collected.len(), 1);
        assert_eq!(collected[0].schema(), target);
        let struct_col = collected[0].column(0).as_struct();
        assert_eq!(
            struct_col
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[7, 8]
        );

        // Incompatible nested field name or type must still be refused.
        let wrong_name = Arc::new(Schema::new(vec![
            Field::new(
                "nested",
                DataType::Struct(Fields::from(vec![Field::new(
                    "other",
                    DataType::Int64,
                    false,
                )])),
                false,
            ),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))),
                false,
            ),
        ]));
        let input2 = MemorySourceConfig::try_new_exec(&[vec![]], original, None).unwrap();
        assert!(MetadataExec::new(input2, wrong_name).is_err());
    }
}
