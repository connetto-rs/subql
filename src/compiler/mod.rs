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
    #[test]
    fn quoting_round_trips_every_dialect_delimiter() {
        let database =
            crate::testdb::database(r#"CREATE TABLE t (id INT PRIMARY KEY, "a""b" INT);"#);
        let select = crate::compiler::parser::derive_update_follow_select(
            r#"UPDATE t SET id = 2 WHERE "a""b" = 7"#,
            &sqlparser::dialect::PostgreSqlDialect {},
        )
        .expect("the follow query builds");
        assert_eq!(select, r#"SELECT * FROM t WHERE "a""b" = 7"#);
        let compiled = crate::compiler::parser::parse_compile_normalize_and_prefilter::<
            crate::backend::Pg18,
        >(&select, &database)
        .expect("the generated query compiles");
        let table = crate::catalog_helpers::table_id::<crate::backend::Postgres>(&database, "t")
            .expect("t exists");
        let mut engine = crate::SubscriptionEngine::<
            crate::testing::TestEvent<crate::backend::Pg18>,
            crate::DefaultIds,
        >::new(database);
        engine
            .register_select(1, select)
            .expect("the generated query registers");
        assert_eq!(compiled.table_id, table);
        let event = crate::testing::TestEvent::insert(
            table,
            vec![crate::backend::Value::Int(1), crate::backend::Value::Int(7)],
        );
        assert_eq!(
            engine
                .consumers(&event)
                .expect("dispatch succeeds")
                .inserted(),
            &[1]
        );
    }
}
