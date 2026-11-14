// Rust guideline compliant 2026-02-21
//! Bounded read-only SQL AST validation for disclosed analyst queries in `owner-worker`.

use super::exact::BridgeError;
use datafusion::sql::sqlparser::{
    ast::{Expr, ObjectName, ObjectNamePart, Query, Statement, TableFactor, Visit, Visitor},
    dialect::GenericDialect,
    parser::Parser,
};
use std::{collections::BTreeSet, ops::ControlFlow};

const BLOCKED_TABLE_FUNCTIONS: &[&str] = &[
    "read_parquet",
    "parquet_scan",
    "read_csv",
    "csv_scan",
    "read_json",
    "json_scan",
    "read_ndjson",
    "ndjson_scan",
    "iceberg_scan",
    "delta_scan",
    "arrow_scan",
    "glob",
    "http_get",
    "load_extension",
    "copy_to",
];

fn object_name_single_ident(name: &ObjectName) -> Option<String> {
    if name.0.len() != 1 {
        return None;
    }
    match &name.0[0] {
        ObjectNamePart::Identifier(ident) => Some(ident.value.clone()),
        _ => None,
    }
}

struct ReadOnlySqlValidator<'a> {
    allowed_tables_lower: BTreeSet<String>,
    cte_names_lower: BTreeSet<String>,
    referenced_lower: BTreeSet<String>,
    _marker: std::marker::PhantomData<&'a ()>,
}

impl Visitor for ReadOnlySqlValidator<'_> {
    type Break = BridgeError;

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                let name = cte.alias.name.value.to_ascii_lowercase();
                if name.starts_with("__raw_") {
                    return ControlFlow::Break(BridgeError::new(
                        "native_scope_refused",
                        "CATALOG-SQL-SCOPE: Reserved table alias prefix is not permitted.",
                        409,
                    ));
                }
                self.cte_names_lower.insert(name);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, table_factor: &TableFactor) -> ControlFlow<Self::Break> {
        match table_factor {
            TableFactor::Table { name, args, .. } => {
                if args.is_some() {
                    return ControlFlow::Break(BridgeError::new(
                        "native_scope_refused",
                        "CATALOG-SQL-SCOPE: Table-valued functions are not permitted in read-only SQL.",
                        409,
                    ));
                }
                let Some(ident) = object_name_single_ident(name) else {
                    return ControlFlow::Break(BridgeError::new(
                        "native_scope_refused",
                        format!(
                            "CATALOG-SQL-SCOPE: Qualified or external table reference {:?} is not permitted.",
                            name.to_string()
                        ),
                        409,
                    ));
                };
                let lower = ident.to_ascii_lowercase();
                if lower.starts_with("__raw_") {
                    return ControlFlow::Break(BridgeError::new(
                        "native_scope_refused",
                        "CATALOG-SQL-SCOPE: Internal backing tables are not permitted.",
                        409,
                    ));
                }
                if !self.cte_names_lower.contains(&lower) {
                    if !self.allowed_tables_lower.contains(&lower) {
                        return ControlFlow::Break(BridgeError::new(
                            "native_scope_refused",
                            format!(
                                "CATALOG-SQL-SCOPE: Table {ident:?} is not in the disclosed catalog tables."
                            ),
                            409,
                        ));
                    }
                    self.referenced_lower.insert(lower);
                }
            }
            TableFactor::Function { name, .. } => {
                return ControlFlow::Break(BridgeError::new(
                    "native_scope_refused",
                    format!(
                        "CATALOG-SQL-SCOPE: Table function {:?} is not permitted in read-only SQL.",
                        name.to_string()
                    ),
                    409,
                ));
            }
            TableFactor::Derived { .. }
            | TableFactor::NestedJoin { .. }
            | TableFactor::Pivot { .. }
            | TableFactor::Unpivot { .. } => {}
            _ => {
                return ControlFlow::Break(BridgeError::new(
                    "native_scope_refused",
                    "CATALOG-SQL-SCOPE: Unsupported table factor in read-only SQL.",
                    409,
                ));
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::Function(function) = expression {
            let fn_name = function.name.to_string().to_ascii_lowercase();
            if BLOCKED_TABLE_FUNCTIONS.contains(&fn_name.as_str()) {
                return ControlFlow::Break(BridgeError::new(
                    "native_scope_refused",
                    format!(
                        "CATALOG-SQL-SCOPE: Function {:?} is not permitted in read-only SQL.",
                        function.name.to_string()
                    ),
                    409,
                ));
            }
        }
        ControlFlow::Continue(())
    }
}

/// Validates a single read-only `SELECT` or `WITH ... SELECT` statement against disclosed tables.
///
/// Returns the canonical normalized SQL string (single query without trailing semicolon) and
/// deduplicated lowercase names of disclosed tables referenced by the query.
pub(crate) fn validate_readonly_sql(
    sql: &str,
    allowed_tables: &BTreeSet<String>,
) -> Result<(String, BTreeSet<String>), BridgeError> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err(BridgeError::new(
            "invalid_request",
            "SQL query text must be non-empty.",
            400,
        ));
    }
    let statements = Parser::parse_sql(&GenericDialect {}, trimmed).map_err(|err| {
        BridgeError::new(
            "invalid_request",
            format!("Invalid SQL syntax: {err}"),
            400,
        )
    })?;
    if statements.len() != 1 || !matches!(statements[0], Statement::Query(_)) {
        return Err(BridgeError::new(
            "invalid_request",
            "Only a single read-only SELECT or WITH query statement is permitted.",
            400,
        ));
    }

    let mut validator = ReadOnlySqlValidator {
        allowed_tables_lower: allowed_tables
            .iter()
            .map(|s| s.to_ascii_lowercase())
            .collect(),
        cte_names_lower: BTreeSet::new(),
        referenced_lower: BTreeSet::new(),
        _marker: std::marker::PhantomData,
    };
    if let ControlFlow::Break(err) = statements[0].visit(&mut validator) {
        return Err(err);
    }

    let clean_sql = trimmed.trim_end_matches(';').trim().to_owned();
    Ok((clean_sql, validator.referenced_lower))
}

pub(crate) fn quote_sql_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}
