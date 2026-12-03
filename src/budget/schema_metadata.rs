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
            agreed_tags(Union::try_new(union.inputs)?, true)?
        } else if union.inputs.len() > 1 {
            agreed_tags(union, false)?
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
/// Nested `Struct`, list, and `Map` fields reconcile recursively so conflicting
/// child tags such as `PARQUET:field_id` are dropped rather than invented,
/// including when `TypeCoercion` has already cast a branch to the first
/// branch's nested field metadata.
fn agreed_tags(union: Union, coerced: bool) -> Result<Union> {
    let width = union.schema.fields().len();
    if union
        .inputs
        .iter()
        .any(|input| input.schema().fields().len() != width)
    {
        return Ok(union);
    }
    let source_fields: Vec<Vec<Field>> = union
        .inputs
        .iter()
        .map(|input| {
            (0..width)
                .map(|index| union_input_source_field(input, index))
                .collect::<Result<Vec<_>>>()
        })
        .collect::<Result<Vec<_>>>()?;
    let fields: Vec<_> = union
        .schema
        .iter()
        .enumerate()
        .map(|(index, (qualifier, field))| {
            let col_inputs: Vec<&Field> =
                source_fields.iter().map(|fields| &fields[index]).collect();
            (
                qualifier.cloned(),
                Arc::new(agreed_field(field.as_ref(), &col_inputs)),
            )
        })
        .collect();
    let tags = intersect(union.inputs.iter().map(|input| input.schema().metadata()));
    let schema = Arc::new(DFSchema::new_with_metadata(fields, tags)?);
    let inputs = if coerced {
        union
            .inputs
            .into_iter()
            .map(|input| align_union_input_nested_types(input, &schema))
            .collect::<Result<Vec<_>>>()?
    } else {
        union.inputs
    };
    Ok(Union { inputs, schema })
}

/// Returns `true` when `left` and `right` have identical Arrow structure and
/// value types, differing at most in nested metadata, nullability, or list/map
/// wrapper field names.
fn structurally_same_type(left: &DataType, right: &DataType) -> bool {
    match (left, right) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len()
                && a.iter().zip(b.iter()).all(|(fa, fb)| {
                    fa.name() == fb.name() && structurally_same_type(fa.data_type(), fb.data_type())
                })
        }
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b))
        | (DataType::ListView(a), DataType::ListView(b))
        | (DataType::LargeListView(a), DataType::LargeListView(b)) => {
            structurally_same_type(a.data_type(), b.data_type())
        }
        (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(b, sb)) => {
            sa == sb && structurally_same_type(a.data_type(), b.data_type())
        }
        (DataType::Map(a, sa), DataType::Map(b, sb)) => {
            sa == sb && structurally_same_type(a.data_type(), b.data_type())
        }
        _ => left == right,
    }
}

/// Recovers the pre-cast source field for column `index` of a `Union` input so
/// `TypeCoercion`-inserted metadata-only `CAST`s cannot mask conflicting nested
/// field tags, while leaving explicit value-converting user casts intact.
fn union_input_source_field(plan: &LogicalPlan, index: usize) -> Result<Field> {
    use datafusion::logical_expr::{ExprSchemable, expr::Alias};
    if let LogicalPlan::Projection(proj) = plan
        && let Some(expr) = proj.expr.get(index)
    {
        let mut current = match expr {
            Expr::Alias(Alias { expr, .. }) => expr.as_ref(),
            other => other,
        };
        let mut peeled_field = None;
        while let Expr::Cast(cast) = current {
            let (_, source_field) = cast.expr.to_field(proj.input.schema())?;
            if !structurally_same_type(source_field.data_type(), cast.field.data_type()) {
                break;
            }
            peeled_field = Some(source_field.as_ref().clone());
            current = cast.expr.as_ref();
        }
        if let Some(field) = peeled_field {
            return Ok(field);
        }
    }
    Ok(plan.schema().field(index).as_ref().clone())
}

/// Aligns a `Union` branch's nested `DataType` field metadata to `target` when
/// recursive reconciliation dropped or preserved nested tags, leaving branches
/// whose `DataType`s already match untouched.
fn align_union_input_nested_types(
    input: Arc<LogicalPlan>,
    target: &DFSchemaRef,
) -> Result<Arc<LogicalPlan>> {
    use datafusion::logical_expr::{
        ExprSchemable,
        expr::{Alias, Cast},
        logical_plan::Projection,
    };
    let needs_align = input
        .schema()
        .fields()
        .iter()
        .zip(target.fields().iter())
        .any(|(actual, expected)| actual.data_type() != expected.data_type());
    if !needs_align {
        return Ok(input);
    }
    let rewritten = match input.as_ref() {
        LogicalPlan::Projection(proj) => {
            let new_exprs = proj
                .expr
                .iter()
                .enumerate()
                .map(|(idx, expr)| -> Result<Expr> {
                    let (qualifier, actual_field) = proj.schema.qualified_field(idx);
                    let target_dt = target.field(idx).data_type();
                    if actual_field.data_type() == target_dt {
                        return Ok(expr.clone());
                    }
                    let cast_field = Arc::new(
                        actual_field
                            .as_ref()
                            .clone()
                            .with_data_type(target_dt.clone()),
                    );
                    let align_inner = |inner: &Expr| -> Result<Expr> {
                        let mut base = inner;
                        while let Expr::Cast(cast) = base {
                            let (_, source_field) = cast.expr.to_field(proj.input.schema())?;
                            if !structurally_same_type(
                                source_field.data_type(),
                                cast.field.data_type(),
                            ) {
                                break;
                            }
                            base = cast.expr.as_ref();
                        }
                        Ok(Expr::Cast(Cast::new_from_field(
                            Box::new(base.clone()),
                            cast_field.clone(),
                        )))
                    };
                    match expr {
                        Expr::Alias(Alias {
                            expr: inner,
                            relation,
                            name,
                            metadata,
                        }) => Ok(Expr::Alias(Alias {
                            expr: Box::new(align_inner(inner)?),
                            relation: relation.clone(),
                            name: name.clone(),
                            metadata: metadata.clone(),
                        })),
                        Expr::Cast(_) => {
                            let aligned = align_inner(expr)?;
                            if let Some(qualifier) = qualifier {
                                Ok(aligned
                                    .alias_qualified(Some(qualifier.clone()), actual_field.name()))
                            } else if aligned.schema_name().to_string() != *actual_field.name() {
                                Ok(aligned.alias(actual_field.name()))
                            } else {
                                Ok(aligned)
                            }
                        }
                        other => Ok(Expr::Cast(Cast::new_from_field(
                            Box::new(other.clone()),
                            cast_field,
                        ))
                        .alias_qualified(qualifier.cloned(), actual_field.name())),
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            LogicalPlan::Projection(Projection::try_new(new_exprs, proj.input.clone())?)
        }
        _ => {
            let new_exprs = input
                .schema()
                .iter()
                .enumerate()
                .map(|(idx, (qualifier, actual_field))| {
                    let col = Expr::Column(datafusion::common::Column::new(
                        qualifier.cloned(),
                        actual_field.name(),
                    ));
                    let target_dt = target.field(idx).data_type();
                    if actual_field.data_type() == target_dt {
                        col
                    } else {
                        let cast_field = Arc::new(
                            actual_field
                                .as_ref()
                                .clone()
                                .with_data_type(target_dt.clone()),
                        );
                        Expr::Cast(Cast::new_from_field(Box::new(col), cast_field))
                            .alias_qualified(qualifier.cloned(), actual_field.name())
                    }
                })
                .collect();
            LogicalPlan::Projection(Projection::try_new(new_exprs, input)?)
        }
    };
    Ok(Arc::new(rewritten))
}

/// Reconciles `target`'s own metadata and any nested child field metadata
/// across the corresponding `inputs`.
fn agreed_field(target: &Field, inputs: &[&Field]) -> Field {
    let tags = intersect(inputs.iter().map(|field| field.metadata()));
    let input_types: Vec<&DataType> = inputs.iter().map(|field| field.data_type()).collect();
    let data_type = agreed_data_type(target.data_type(), &input_types);
    target.clone().with_data_type(data_type).with_metadata(tags)
}

fn agreed_data_type(target: &DataType, inputs: &[&DataType]) -> DataType {
    match target {
        DataType::Struct(target_fields) => {
            let matching_structs: Vec<&arrow::datatypes::Fields> = inputs
                .iter()
                .filter_map(|ty| match ty {
                    DataType::Struct(fields) if fields.len() == target_fields.len() => Some(fields),
                    _ => None,
                })
                .collect();
            let fields = target_fields
                .iter()
                .enumerate()
                .map(|(idx, child)| {
                    let child_inputs: Vec<&Field> = matching_structs
                        .iter()
                        .map(|fields| fields[idx].as_ref())
                        .collect();
                    Arc::new(agreed_field(child.as_ref(), &child_inputs))
                })
                .collect();
            DataType::Struct(fields)
        }
        DataType::List(target_item) => {
            DataType::List(Arc::new(agreed_list_item(target_item, inputs)))
        }
        DataType::LargeList(target_item) => {
            DataType::LargeList(Arc::new(agreed_list_item(target_item, inputs)))
        }
        DataType::ListView(target_item) => {
            DataType::ListView(Arc::new(agreed_list_item(target_item, inputs)))
        }
        DataType::LargeListView(target_item) => {
            DataType::LargeListView(Arc::new(agreed_list_item(target_item, inputs)))
        }
        DataType::FixedSizeList(target_item, size) => {
            DataType::FixedSizeList(Arc::new(agreed_list_item(target_item, inputs)), *size)
        }
        DataType::Map(target_entries, keys_sorted) => {
            let entry_inputs: Vec<&Field> = inputs
                .iter()
                .filter_map(|ty| match ty {
                    DataType::Map(entries, _) => Some(entries.as_ref()),
                    _ => None,
                })
                .collect();
            DataType::Map(
                Arc::new(agreed_field(target_entries.as_ref(), &entry_inputs)),
                *keys_sorted,
            )
        }
        _ => target.clone(),
    }
}

fn agreed_list_item(target_item: &Field, inputs: &[&DataType]) -> Field {
    let item_inputs: Vec<&Field> = inputs
        .iter()
        .filter_map(|ty| match ty {
            DataType::List(item)
            | DataType::LargeList(item)
            | DataType::ListView(item)
            | DataType::LargeListView(item)
            | DataType::FixedSizeList(item, _) => Some(item.as_ref()),
            _ => None,
        })
        .collect();
    agreed_field(target_item, &item_inputs)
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

/// Returns `true` when `plan` is a schema-metadata wrapper preserving input cardinality.
pub(super) fn is_metadata_exec(plan: &dyn ExecutionPlan) -> bool {
    plan.is::<MetadataExec>()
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
                    .filter(|lex| lex.iter().all(|s| s.expr.is::<Column>()))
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

    #[tokio::test]
    async fn union_reconciles_nested_struct_and_list_field_ids_recursively() {
        use arrow::array::{Float64Array, ListArray, StringArray, StructArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::Fields;

        let make_branch = |lat_id: Option<&str>, lon_id: Option<&str>, item_id: Option<&str>| {
            let mut lat = Field::new("lat", DataType::Float64, false);
            if let Some(id) = lat_id {
                lat = lat.with_metadata(HashMap::from([("PARQUET:field_id".into(), id.into())]));
            }
            let mut lon = Field::new("lon", DataType::Float64, false);
            if let Some(id) = lon_id {
                lon = lon.with_metadata(HashMap::from([("PARQUET:field_id".into(), id.into())]));
            }
            let struct_fields = Fields::from(vec![lat, lon]);
            let mut item = Field::new("element", DataType::Utf8, false);
            if let Some(id) = item_id {
                item = item.with_metadata(HashMap::from([("PARQUET:field_id".into(), id.into())]));
            }
            let item = Arc::new(item);
            let schema = Arc::new(Schema::new(vec![
                Field::new("loc", DataType::Struct(struct_fields.clone()), true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "3".into())])),
                Field::new("tags", DataType::List(item.clone()), true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "6".into())])),
            ]));
            let loc = Arc::new(StructArray::new(
                struct_fields,
                vec![
                    Arc::new(Float64Array::from(vec![1.0])) as ArrayRef,
                    Arc::new(Float64Array::from(vec![2.0])) as ArrayRef,
                ],
                None,
            )) as ArrayRef;
            let tags = Arc::new(ListArray::new(
                item,
                OffsetBuffer::from_lengths([1]),
                Arc::new(StringArray::from(vec!["tag"])),
                None,
            )) as ArrayRef;
            RecordBatch::try_new(schema, vec![loc, tags]).unwrap()
        };

        // Branch 1: lat=4, lon=5, tags.element=7
        // Branch 2: lat=4 (agrees), lon=50 (conflicts!), tags.element=untagged (missing)
        let context = crate::budget::Budget::new(crate::budget::Limits::default())
            .unwrap()
            .context();
        context
            .register_batch("left_nested", make_branch(Some("4"), Some("5"), Some("7")))
            .unwrap();
        context
            .register_batch("right_nested", make_branch(Some("4"), Some("50"), None))
            .unwrap();

        let frame = context
            .sql("SELECT loc, tags FROM left_nested UNION ALL SELECT loc, tags FROM right_nested")
            .await
            .unwrap();
        let declared = frame
            .clone()
            .into_optimized_plan()
            .unwrap()
            .schema()
            .inner()
            .clone();

        let DataType::Struct(loc_fields) = declared.field(0).data_type() else {
            panic!("expected struct");
        };
        assert_eq!(
            loc_fields[0].metadata().get("PARQUET:field_id"),
            Some(&"4".to_owned()),
            "agreeing nested field_id must be preserved"
        );
        assert_eq!(
            loc_fields[1].metadata().get("PARQUET:field_id"),
            None,
            "conflicting nested field_id must be dropped without inventing an id"
        );

        let DataType::List(tag_item) = declared.field(1).data_type() else {
            panic!("expected list");
        };
        assert_eq!(
            tag_item.metadata().get("PARQUET:field_id"),
            Some(&"7".to_owned()),
            "untagged branch must not strip valid nested field_id from tagged branch"
        );

        let batches = frame.collect().await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        for batch in batches {
            assert_eq!(batch.schema(), declared);
        }
    }

    #[tokio::test]
    async fn union_preserves_relation_qualifiers_for_joined_duplicate_nested_columns() {
        use arrow::array::{Float64Array, StructArray};
        use arrow::datatypes::Fields;

        let make_table = |id: i64, lat_id: &str, lon_id: &str| {
            let struct_fields = Fields::from(vec![
                Field::new("lat", DataType::Float64, false)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), lat_id.into())])),
                Field::new("lon", DataType::Float64, false)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), lon_id.into())])),
            ]);
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("loc", DataType::Struct(struct_fields.clone()), false)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "3".into())])),
            ]));
            let loc = Arc::new(StructArray::new(
                struct_fields,
                vec![
                    Arc::new(Float64Array::from(vec![id as f64])) as ArrayRef,
                    Arc::new(Float64Array::from(vec![(id + 10) as f64])) as ArrayRef,
                ],
                None,
            )) as ArrayRef;
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![id])), loc]).unwrap()
        };

        let context = crate::budget::Budget::new(crate::budget::Limits::default())
            .unwrap()
            .context();
        context
            .register_batch("left_a", make_table(1, "4", "5"))
            .unwrap();
        context
            .register_batch("left_b", make_table(1, "14", "15"))
            .unwrap();
        context
            .register_batch("mid_a", make_table(2, "4", "5"))
            .unwrap();
        context
            .register_batch("mid_b", make_table(2, "14", "15"))
            .unwrap();
        context
            .register_batch("right_a", make_table(3, "4", "50"))
            .unwrap();
        context
            .register_batch("right_b", make_table(3, "14", "150"))
            .unwrap();

        // Branch 1 defines distinct output column names (`loc_a`, `loc_b`) for the
        // UNION schema. Branch 2 selects joined duplicate unqualified column names
        // (`c.loc`, `d.loc`) whose nested types initially match Branch 1 (so
        // `TypeCoercion` leaves them as bare qualified `Column`s), while Branch 3
        // forces nested `lon` field_id reconciliation. `align_union_input_nested_types`
        // must preserve `c` and `d` relation qualifiers when rewriting Branch 2 so
        // `Projection::try_new` does not fail with `DuplicateUnqualifiedField`.
        let frame = context
            .sql(
                "SELECT a.loc AS loc_a, b.loc AS loc_b FROM left_a a JOIN left_b b ON a.id = b.id \
                 UNION ALL \
                 SELECT c.loc, d.loc FROM mid_a c JOIN mid_b d ON c.id = d.id \
                 UNION ALL \
                 SELECT e.loc AS loc_a, f.loc AS loc_b FROM right_a e JOIN right_b f ON e.id = f.id",
            )
            .await
            .unwrap();
        let declared = frame
            .clone()
            .into_optimized_plan()
            .unwrap()
            .schema()
            .inner()
            .clone();

        for (col_idx, expected_lat) in [(0, "4"), (1, "14")] {
            let DataType::Struct(fields) = declared.field(col_idx).data_type() else {
                panic!("expected struct at column {col_idx}");
            };
            assert_eq!(
                fields[0].metadata().get("PARQUET:field_id"),
                Some(&expected_lat.to_owned())
            );
            assert_eq!(fields[1].metadata().get("PARQUET:field_id"), None);
        }

        let batches = frame.collect().await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        for batch in batches {
            assert_eq!(batch.schema(), declared);
        }
    }

    #[tokio::test]
    async fn union_reconciles_map_and_large_list_nested_field_ids() {
        use arrow::array::{LargeListArray, MapArray, StringArray, StructArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::Fields;

        let make_branch =
            |key_id: &str, value_id: &str, large_item_id: Option<&str>, k: &str, v: i64| {
                let entry_fields = Fields::from(vec![
                    Field::new("key", DataType::Utf8, false)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), key_id.into())])),
                    Field::new("value", DataType::Int64, true).with_metadata(HashMap::from([(
                        "PARQUET:field_id".into(),
                        value_id.into(),
                    )])),
                ]);
                let entries_field = Arc::new(
                    Field::new("entries", DataType::Struct(entry_fields.clone()), false)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "20".into())])),
                );
                let mut large_item = Field::new("element", DataType::Utf8, false);
                if let Some(id) = large_item_id {
                    large_item = large_item
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), id.into())]));
                }
                let large_item = Arc::new(large_item);

                let schema = Arc::new(Schema::new(vec![
                    Field::new("attrs", DataType::Map(entries_field.clone(), false), true)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "19".into())])),
                    Field::new("labels", DataType::LargeList(large_item.clone()), true)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "23".into())])),
                ]));

                let entries = StructArray::new(
                    entry_fields,
                    vec![
                        Arc::new(StringArray::from(vec![k])) as ArrayRef,
                        Arc::new(Int64Array::from(vec![Some(v)])) as ArrayRef,
                    ],
                    None,
                );
                let attrs = Arc::new(MapArray::new(
                    entries_field,
                    OffsetBuffer::from_lengths([1]),
                    entries,
                    None,
                    false,
                )) as ArrayRef;
                let labels = Arc::new(LargeListArray::new(
                    large_item,
                    OffsetBuffer::<i64>::from_lengths([1]),
                    Arc::new(StringArray::from(vec![k])),
                    None,
                )) as ArrayRef;

                RecordBatch::try_new(schema, vec![attrs, labels]).unwrap()
            };

        let context = crate::budget::Budget::new(crate::budget::Limits::default())
            .unwrap()
            .context();
        context
            .register_batch("left_ml", make_branch("21", "22", Some("24"), "a", 1))
            .unwrap();
        context
            .register_batch("right_ml", make_branch("21", "99", None, "b", 2))
            .unwrap();

        let frame = context
            .sql("SELECT attrs, labels FROM left_ml UNION ALL SELECT attrs, labels FROM right_ml")
            .await
            .unwrap();
        let declared = frame
            .clone()
            .into_optimized_plan()
            .unwrap()
            .schema()
            .inner()
            .clone();

        let DataType::Map(entries_field, false) = declared.field(0).data_type() else {
            panic!("expected Map");
        };
        assert_eq!(
            entries_field.metadata().get("PARQUET:field_id"),
            Some(&"20".to_owned())
        );
        let DataType::Struct(kv_fields) = entries_field.data_type() else {
            panic!("expected Map entries struct");
        };
        assert_eq!(
            kv_fields[0].metadata().get("PARQUET:field_id"),
            Some(&"21".to_owned()),
            "agreeing Map key field_id must be preserved"
        );
        assert_eq!(
            kv_fields[1].metadata().get("PARQUET:field_id"),
            None,
            "conflicting Map value field_id must be dropped"
        );

        let DataType::LargeList(label_item) = declared.field(1).data_type() else {
            panic!("expected LargeList");
        };
        assert_eq!(
            label_item.metadata().get("PARQUET:field_id"),
            Some(&"24".to_owned()),
            "untagged LargeList branch must preserve tagged branch's element field_id"
        );

        let batches = frame.collect().await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        for batch in batches {
            assert_eq!(batch.schema(), declared);
        }
    }

    #[tokio::test]
    async fn union_preserves_explicit_user_cast_during_nested_metadata_reconciliation() {
        use arrow::array::{Int32Array, ListArray};
        use arrow::buffer::OffsetBuffer;

        // Branch 1 holds List<Int32> with nested field_id=99 and explicitly casts
        // to List<Int64>; Branch 2 holds List<Int64> with nested field_id=7.
        // The explicit Int32->Int64 cast must stay intact and not leak field_id=99
        // across a distinct value type.
        let i32_item = Arc::new(
            Field::new("item", DataType::Int32, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "99".into())])),
        );
        let src_i32_schema = Arc::new(Schema::new(vec![Field::new(
            "vals",
            DataType::List(i32_item.clone()),
            true,
        )]));
        let src_i32_batch = RecordBatch::try_new(
            src_i32_schema,
            vec![Arc::new(ListArray::new(
                i32_item,
                OffsetBuffer::from_lengths([2]),
                Arc::new(Int32Array::from(vec![10, 20])),
                None,
            )) as ArrayRef],
        )
        .unwrap();

        let i64_item = Arc::new(
            Field::new("item", DataType::Int64, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "7".into())])),
        );
        let src_i64_schema = Arc::new(Schema::new(vec![Field::new(
            "vals",
            DataType::List(i64_item.clone()),
            true,
        )]));
        let src_i64_batch = RecordBatch::try_new(
            src_i64_schema,
            vec![Arc::new(ListArray::new(
                i64_item,
                OffsetBuffer::from_lengths([1]),
                Arc::new(Int64Array::from(vec![30])),
                None,
            )) as ArrayRef],
        )
        .unwrap();

        let context = crate::budget::Budget::new(crate::budget::Limits::default())
            .unwrap()
            .context();
        context.register_batch("src_i32", src_i32_batch).unwrap();
        context.register_batch("src_i64", src_i64_batch).unwrap();

        let frame = context
            .sql(
                "SELECT arrow_cast(vals, 'List(Int64)') AS vals FROM src_i32 \
                 UNION ALL \
                 SELECT vals FROM src_i64",
            )
            .await
            .unwrap();
        let declared = frame
            .clone()
            .into_optimized_plan()
            .unwrap()
            .schema()
            .inner()
            .clone();

        let DataType::List(item_field) = declared.field(0).data_type() else {
            panic!("expected List");
        };
        assert_eq!(item_field.data_type(), &DataType::Int64);
        assert_eq!(
            item_field.metadata().get("PARQUET:field_id"),
            Some(&"7".to_owned()),
            "explicitly cast branch must not inject pre-cast Int32 field_id to conflict with Int64 branch"
        );

        let batches = frame.collect().await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        for batch in batches {
            assert_eq!(batch.schema(), declared);
        }
    }
}
