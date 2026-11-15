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

#[derive(Debug, Default)]
struct QueryScope {
    pending_ctes: Vec<String>,
    active_ctes: BTreeSet<String>,
}

struct ReadOnlySqlValidator<'a> {
    allowed_tables_lower: BTreeSet<String>,
    scopes: Vec<QueryScope>,
    referenced_lower: BTreeSet<String>,
    _marker: std::marker::PhantomData<&'a ()>,
}

impl ReadOnlySqlValidator<'_> {
    fn is_cte(&self, name: &str) -> bool {
        self.scopes
            .iter()
            .any(|scope| scope.active_ctes.contains(name))
    }

    pub(crate) fn validate_query(&mut self, query: &Query) -> Result<(), BridgeError> {
        if let ControlFlow::Break(err) = query.visit(self) {
            Err(err)
        } else {
            Ok(())
        }
    }
}

impl Visitor for ReadOnlySqlValidator<'_> {
    type Break = BridgeError;

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        let mut pending = Vec::new();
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
                pending.push(name);
            }
        }
        // Reverse so that pop() retrieves the CTEs in definition order
        pending.reverse();
        self.scopes.push(QueryScope {
            pending_ctes: pending,
            active_ctes: BTreeSet::new(),
        });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.scopes.pop();
        if let Some(parent_scope) = self.scopes.last_mut()
            && let Some(finished_cte) = parent_scope.pending_ctes.pop()
        {
            parent_scope.active_ctes.insert(finished_cte);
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
                if !self.is_cte(&lower) {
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
        BridgeError::new("invalid_request", format!("Invalid SQL syntax: {err}"), 400)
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
        scopes: Vec::new(),
        referenced_lower: BTreeSet::new(),
        _marker: std::marker::PhantomData,
    };
    match &statements[0] {
        Statement::Query(query) => {
            validator.validate_query(query)?;
        }
        _ => {
            return Err(BridgeError::new(
                "invalid_request",
                "Only a single read-only SELECT or WITH query statement is permitted.",
                400,
            ));
        }
    }

    let clean_sql = trimmed.trim_end_matches(';').trim().to_owned();
    Ok((clean_sql, validator.referenced_lower))
}

pub(crate) fn quote_sql_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hierarchical_cte_self_reference_disclosed_table() {
        let mut allowed = BTreeSet::new();
        allowed.insert("t".to_string());

        // WITH t AS (SELECT * FROM t) SELECT * FROM t
        // The inner `t` references the disclosed table `t`.
        // The outer `t` references the CTE `t`.
        let (sql, referenced) =
            validate_readonly_sql("WITH t AS (SELECT * FROM t) SELECT * FROM t", &allowed)
                .expect("validation should succeed");

        assert_eq!(sql, "WITH t AS (SELECT * FROM t) SELECT * FROM t");
        assert!(
            referenced.contains("t"),
            "inner `t` must be registered in referenced tables"
        );
        assert_eq!(referenced.len(), 1);
    }

    #[test]
    fn test_hierarchical_cte_chained_scoping() {
        let mut allowed = BTreeSet::new();
        allowed.insert("base".to_string());

        let (sql, referenced) = validate_readonly_sql(
            "WITH t1 AS (SELECT * FROM base), t2 AS (SELECT * FROM t1) SELECT * FROM t2",
            &allowed,
        )
        .expect("chained CTEs should succeed");

        assert_eq!(
            sql,
            "WITH t1 AS (SELECT * FROM base), t2 AS (SELECT * FROM t1) SELECT * FROM t2"
        );
        assert_eq!(referenced, BTreeSet::from(["base".to_string()]));
    }

    #[test]
    fn test_cte_referencing_non_disclosed_fails() {
        let allowed = BTreeSet::new();
        let err = validate_readonly_sql(
            "WITH t AS (SELECT * FROM unknown) SELECT * FROM t",
            &allowed,
        )
        .unwrap_err();
        assert_eq!(err.code, "native_scope_refused");
    }

    #[test]
    fn test_cte_reserved_alias_prefix_rejected() {
        let allowed = BTreeSet::new();
        let err = validate_readonly_sql(
            "WITH __raw_secret AS (SELECT 1) SELECT * FROM __raw_secret",
            &allowed,
        )
        .unwrap_err();
        assert_eq!(err.code, "native_scope_refused");
    }
}
