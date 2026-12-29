//! Functions written in SQL, placed into the calling query before it is optimized.
// Rust guideline compliant 2026-02-21
use super::{Function, FunctionCall, Interface, invalid, require_columns};
use crate::{Error, Result, job::Job, job::plan};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::{
    common::{
        DFSchema, DataFusionError,
        config::ConfigOptions,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    },
    execution::FunctionRegistry,
    logical_expr::{
        ColumnarValue, Expr, ExprSchemable, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
        Signature, Volatility, cast, expr_rewriter::FunctionRewrite,
    },
    prelude::SessionContext,
    sql::sqlparser::{
        ast::{Query, Statement, Visit, Visitor, visit_expressions},
        dialect::GenericDialect,
        parser::Parser,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::ControlFlow,
    sync::Arc,
};

pub(super) fn require_new_name(context: &SessionContext, name: &str) -> Result<()> {
    if context.udf(name).is_ok() || context.udaf(name).is_ok() || context.udwf(name).is_ok() {
        return Err(invalid(format!(
            "function {name:?} has the name of a built-in SQL function"
        )));
    }
    Ok(())
}

/// ASCII-lowercased function names called directly by `sql`.
///
/// Parses `sql` once as statements, falling back to a single expression for
/// scalar function bodies.
pub(super) fn called_names(sql: &str) -> BTreeSet<String> {
    use datafusion::sql::sqlparser::ast::Expr;
    let dialect = GenericDialect {};
    let mut names = BTreeSet::new();
    let mut collect = |expression: &Expr| {
        if let Expr::Function(call) = expression {
            names.insert(call.name.to_string().trim_matches('"').to_ascii_lowercase());
        }
        ControlFlow::<()>::Continue(())
    };
    if let Ok(statements) = Parser::parse_sql(&dialect, sql) {
        let _ = visit_expressions(&statements, &mut collect);
        return names;
    }
    if let Ok(expression) = Parser::new(&dialect)
        .try_with_sql(sql)
        .and_then(|mut parser| parser.parse_expr())
    {
        let _ = visit_expressions(&expression, &mut collect);
    }
    names
}

/// Lets SQL name a scalar function before its expression is planned.
pub(super) fn declare(
    context: &SessionContext,
    name: &str,
    arguments: &SchemaRef,
    returns: &SchemaRef,
) -> Result<()> {
    require_new_name(context, name)?;
    context.register_udf(ScalarUDF::from(Placeholder {
        name: name.to_owned(),
        signature: Signature::exact(
            arguments
                .fields()
                .iter()
                .map(|field| field.data_type().clone())
                .collect(),
            Volatility::Immutable,
        ),
        returns: returns.field(0).data_type().clone(),
    }));
    Ok(())
}

/// Plans each expression and has every later query use it in place of the call.
pub(super) fn define(
    context: &SessionContext,
    expressions: &[(&Arc<Function>, &String)],
) -> Result<()> {
    let mut bodies = BTreeMap::new();
    for (function, expression) in expressions {
        let Interface::Scalar { arguments, returns } = &function.interface else {
            continue;
        };
        let body = parse(context, arguments, expression)
            .map_err(|error| error.context(format_args!("function {:?}", function.name)))?;
        bodies.insert(
            function.name.clone(),
            Body {
                arguments: arguments.clone(),
                returns: returns.field(0).data_type().clone(),
                body,
            },
        );
    }
    if bodies.is_empty() {
        return Ok(());
    }
    // Expand calls between SQL functions first; what is still changing after as
    // many rounds as there are functions calls itself.
    for round in 0.. {
        let mut changed = false;
        let mut expanded = BTreeMap::new();
        for (name, body) in &bodies {
            let schema = DFSchema::try_from(body.arguments.clone())?;
            let next = body
                .body
                .clone()
                .transform_up(|part| expand(&bodies, part, &schema))?;
            changed |= next.transformed;
            if next.transformed && round >= bodies.len() {
                return Err(invalid(format!("function {name:?} calls itself")));
            }
            expanded.insert(
                name.clone(),
                Body {
                    body: next.data,
                    ..body.clone()
                },
            );
        }
        bodies = expanded;
        if !changed {
            break;
        }
    }
    // Later rewrites see only the call, so apply the engine's own rewrites here.
    let state = context.state();
    for body in bodies.values_mut() {
        let schema = DFSchema::try_from(body.arguments.clone())?;
        for rewrite in state.analyzer().function_rewrites() {
            body.body = std::mem::take(&mut body.body)
                .transform_up(|part| rewrite.rewrite(part, &schema, state.config_options()))?
                .data;
        }
    }
    context
        .clone()
        .register_function_rewrite(Arc::new(Expand(bodies)))?;
    Ok(())
}

fn parse(context: &SessionContext, arguments: &SchemaRef, sql: &str) -> Result<Expr> {
    let schema = DFSchema::try_from(arguments.clone())?;
    let body = context.parse_sql_expr(sql, &schema)?;
    body.apply(|part| {
        if !crate::query::immutable_function(part) {
            return Err(DataFusionError::Plan(
                "reusable SQL requires immutable functions".into(),
            ));
        }
        if matches!(part, Expr::AggregateFunction(_) | Expr::WindowFunction(_)) {
            return Err(DataFusionError::Plan(
                "an expression computes one row; pass aggregates in as arguments instead".into(),
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(body)
}

#[derive(Debug, Clone)]
struct Body {
    arguments: SchemaRef,
    returns: DataType,
    body: Expr,
}

/// Replaces a call with the function's expression over the call's own arguments.
fn expand(
    bodies: &BTreeMap<String, Body>,
    call: Expr,
    schema: &DFSchema,
) -> datafusion::common::Result<Transformed<Expr>> {
    let Expr::ScalarFunction(function) = &call else {
        return Ok(Transformed::no(call));
    };
    if !function.func.inner().is::<Placeholder>() {
        return Ok(Transformed::no(call));
    }
    let body = bodies.get(function.func.name()).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "function {:?} is not defined",
            function.func.name()
        ))
    })?;
    let typed = |value: Expr, kind: &DataType, schema: &DFSchema| {
        Ok::<_, DataFusionError>(if &value.get_type(schema)? == kind {
            value
        } else {
            cast(value, kind.clone())
        })
    };
    let arguments = body
        .arguments
        .fields()
        .iter()
        .zip(&function.args)
        .map(|(field, value)| {
            Ok((
                field.name().as_str(),
                typed(value.clone(), field.data_type(), schema)?,
            ))
        })
        .collect::<datafusion::common::Result<BTreeMap<_, _>>>()?;
    let expression = body
        .body
        .clone()
        // Downwards without revisiting, so an argument's own columns stay as they are.
        .transform_down(|part| {
            Ok(match &part {
                Expr::Column(column) => match arguments.get(column.name.as_str()) {
                    Some(value) => Transformed::new(value.clone(), true, TreeNodeRecursion::Jump),
                    None => Transformed::no(part),
                },
                _ => Transformed::no(part),
            })
        })?
        .data;
    Ok(Transformed::yes(cast(expression, body.returns.clone())))
}

/// The analyzer step that puts SQL functions into each query.
#[derive(Debug)]
struct Expand(BTreeMap<String, Body>);
impl FunctionRewrite for Expand {
    fn name(&self) -> &str {
        "expand_catalog_sql"
    }
    fn rewrite(
        &self,
        expression: Expr,
        schema: &DFSchema,
        _: &ConfigOptions,
    ) -> datafusion::common::Result<Transformed<Expr>> {
        expand(&self.0, expression, schema)
    }
}

/// Carries a SQL function's name and types until the analyzer replaces the call.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Placeholder {
    name: String,
    signature: Signature,
    returns: DataType,
}
impl ScalarUDFImpl for Placeholder {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(self.returns.clone())
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        Err(DataFusionError::Internal(format!(
            "SQL function {:?} was not expanded",
            self.name
        )))
    }
}

/// Registers a table function written in SQL as the view `name`.
pub(super) async fn view(
    job: &Job,
    name: &str,
    query: &str,
    call: &FunctionCall,
    inputs: &BTreeMap<String, SchemaRef>,
    returns: &SchemaRef,
) -> Result<()> {
    let query = query.trim().trim_end_matches(';');
    require_only_inputs(query, inputs)?;
    for (input, declared) in inputs {
        let frame = job.sql(&call.inputs[input]).await?;
        let actual = plan::declared_schema(&frame, &job.budget)?;
        require_columns(&format!("input {input:?}"), &actual, declared)?;
    }
    // Two layers: an input query that names a table of the job must not find
    // another input of the same name instead.
    let mut tables = Vec::new();
    for (index, sql) in call.inputs.values().enumerate() {
        tables.push(format!("__docspec_input_{index} AS (\n{sql}\n)"));
    }
    for (index, input) in call.inputs.keys().enumerate() {
        tables.push(format!(
            "\"{}\" AS (SELECT * FROM __docspec_input_{index})",
            input.replace('"', "\"\"")
        ));
    }
    let with = if tables.is_empty() {
        String::new()
    } else {
        format!("WITH {} ", tables.join(", "))
    };
    let frame = job
        .sql_bound(
            &format!("{with}SELECT * FROM (\n{query}\n)"),
            &call.parameters,
        )
        .await?;
    let actual = plan::declared_schema(&frame, &job.budget)?;
    require_columns(
        &format!("the result of function {:?}", call.name),
        &actual,
        returns,
    )?;
    job.register_frame(name, frame)
}

/// Refuses a query that reads anything its entry does not declare as an input.
fn require_only_inputs(query: &str, inputs: &BTreeMap<String, SchemaRef>) -> Result<()> {
    #[derive(Default)]
    struct Relations {
        read: BTreeSet<String>,
        defined: BTreeSet<String>,
    }
    impl Visitor for Relations {
        type Break = ();
        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            for table in query.with.iter().flat_map(|with| &with.cte_tables) {
                self.defined
                    .insert(identifier(&table.alias.name.to_string()));
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_relation(
            &mut self,
            relation: &datafusion::sql::sqlparser::ast::ObjectName,
        ) -> ControlFlow<()> {
            self.read.insert(identifier(&relation.to_string()));
            ControlFlow::Continue(())
        }
    }
    let statements = Parser::parse_sql(&GenericDialect {}, query)
        .map_err(|error| Error::refusal("invalid_sql", error.to_string()))?;
    if !matches!(statements.as_slice(), [Statement::Query(_)]) {
        return Err(Error::refusal(
            "invalid_sql",
            "a function's query must be one SELECT statement",
        ));
    }
    let mut relations = Relations::default();
    let _ = statements.visit(&mut relations);
    let unknown = relations
        .read
        .iter()
        .filter(|name| !inputs.contains_key(*name) && !relations.defined.contains(*name))
        .collect::<Vec<_>>();
    if unknown.is_empty() {
        return Ok(());
    }
    Err(invalid(format!(
        "the query reads {unknown:?}, which its entry does not declare as inputs"
    )))
}

/// A table name as the engine resolves it: lowercase unless quoted.
fn identifier(name: &str) -> String {
    name.strip_prefix('"')
        .and_then(|name| name.strip_suffix('"'))
        .map_or_else(|| name.to_lowercase(), |name| name.replace("\"\"", "\""))
}
