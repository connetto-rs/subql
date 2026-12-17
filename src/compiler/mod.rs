//! SQL compilation pipeline: parse -> normalize -> compile to VM bytecode

pub mod canonicalize;
mod columns_read;
pub mod parser;
pub mod prefilter;
pub mod sql_shape;
pub(crate) mod storage_layout;

pub use canonicalize::{hash_sql, normalize_sql, PredicateHash};
pub use columns_read::ColumnsRead;
pub use literals::{parse_custom_literal, SqlLiteralParse};
pub use parser::{
    derive_update_follow_select, derive_update_follow_select_with_set_binds, parse_and_compile,
    parse_and_resolve_hash, parse_compile_and_normalize, parse_compile_normalize_and_prefilter,
    parse_compile_normalize_and_prefilter_with_binds, CompiledQuery,
};
pub use prefilter::{PlannerAtom, PlannerValue, PrefilterPlan};
pub use sql_predicate_vm::{bytecode, literals, value_cmp, vm};
pub use sql_predicate_vm::{BytecodeProgram, CompileError, Instruction, Tri, MAX_TERMS_PER_FILTER};
pub use sql_shape::{AggHaving, AggSpec, HavingFunction, HavingOp, HavingSubject, QueryProjection};
pub use vm::{Possible, Vm, VmError};

/// Delimit `name` the way `dialect` does, leaving it bare for a dialect that
/// names no quoting style.
///
/// The one place subql decides how a runtime-supplied identifier is spelled.
/// A delimited identifier escapes its own delimiter by doubling it, and
/// sqlparser's [`Ident`](sqlparser::ast::Ident) renderer is what knows that, so
/// this returns the node rather than text and lets the caller render it. Every
/// hand-built variant of this that subql used to carry got the doubling either
/// right by accident or wrong by omission.
pub(crate) fn quoted_ident(
    dialect: &dyn sqlparser::dialect::Dialect,
    name: &str,
) -> sqlparser::ast::Ident {
    use sqlparser::ast::Ident;

    dialect
        .identifier_quote_style(name)
        .map_or_else(|| Ident::new(name), |quote| Ident::with_quote(quote, name))
}

/// Which placeholder form a dialect's server takes for an ordered, unnamed bind
/// list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BindPlaceholder {
    /// `$1`, `$2`, numbered from one. Postgres.
    Numbered,
    /// One `?` per bind, consumed left to right.
    Positional,
}

pub(crate) fn bind_placeholder(dialect: &dyn sqlparser::dialect::Dialect) -> BindPlaceholder {
    use sqlparser::dialect::PostgreSqlDialect;

    if dialect.is::<PostgreSqlDialect>() {
        return BindPlaceholder::Numbered;
    }
    if dialect.is_identifier_start('$') {
        BindPlaceholder::Positional
    } else {
        BindPlaceholder::Numbered
    }
}

#[cfg(test)]
mod tests {
    use super::{bind_placeholder, quoted_ident};
    use sqlparser::ast::{Expr, SelectItem, SetExpr, Statement};
    use sqlparser::dialect::{Dialect, PostgreSqlDialect};

    #[test]
    fn quoting_round_trips_every_dialect_delimiter() {
        let dialects: [&dyn Dialect; 1] = [&PostgreSqlDialect {}];
        for dialect in dialects {
            let delimiter = dialect
                .identifier_quote_style("x")
                .expect("every supported dialect delimits identifiers");
            let name = alloc::format!("a{delimiter}b");
            let rendered = quoted_ident(dialect, &name).to_string();

            let sql = alloc::format!("SELECT {rendered} FROM t");
            let mut parsed = sqlparser::parser::Parser::parse_sql(dialect, &sql)
                .unwrap_or_else(|e| panic!("`{sql}` must re-parse, got {e}"));
            let Statement::Query(query) = parsed.remove(0) else {
                panic!("a SELECT");
            };
            let SetExpr::Select(select) = *query.body else {
                panic!("a plain SELECT");
            };
            let Some(SelectItem::UnnamedExpr(Expr::Identifier(ident))) = select.projection.first()
            else {
                panic!("expected a bare identifier, got {:?}", select.projection);
            };
            assert_eq!(
                ident.value, name,
                "delimiter {delimiter:?} did not round trip, rendered as `{rendered}`"
            );
        }
    }

    #[test]
    fn bind_placeholder_syntax_per_dialect() {
        use super::BindPlaceholder;

        assert_eq!(
            bind_placeholder(&PostgreSqlDialect {}),
            BindPlaceholder::Numbered
        );
    }
}
