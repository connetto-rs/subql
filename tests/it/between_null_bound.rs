use crate::common::semantics::served;
use subql::backend::{Backend, Postgres, Value};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, b BIGINT, n BIGINT)";

/// Whether a row with `b = 0` and `n` NULL is delivered, the filter served in
/// process.
fn delivers<B>(predicate: &str) -> bool
where
    B: Backend<Int = i64> + subql::compiler::SqlLiteralParse + core::fmt::Debug,
    B::Dialect: sqlparser::dialect::Dialect + Default + 'static,
{
    crate::common::semantics::notifies::<B>(
        DDL,
        "t",
        &format!("SELECT * FROM t WHERE {predicate}"),
        vec![Value::Int(1), Value::Int(0), Value::Null],
    )
}

/// The decided side answers, and a `NULL` bound on the undecided side
/// leaves the whole unknown.
#[test]
fn a_null_bound_leaves_only_its_own_side_unknown() {
    for (predicate, selected) in [
        ("b NOT BETWEEN 1 AND NULL", true),
        ("b NOT BETWEEN NULL AND (-1)", true),
        ("b BETWEEN 1 AND NULL", false),
        ("b NOT BETWEEN (-1) AND NULL", false),
        ("b BETWEEN (-1) AND NULL", false),
        ("b NOT BETWEEN NULL AND 1", false),
    ] {
        assert_eq!(
            delivers::<Postgres>(predicate),
            selected,
            "PostgreSQL {predicate}"
        );
    }
    for (predicate, selected) in [
        ("b NOT BETWEEN 1 AND n", true),
        ("n NOT BETWEEN 1 AND 2", false),
    ] {
        assert_eq!(
            delivers::<Postgres>(predicate),
            selected,
            "PostgreSQL {predicate}"
        );
    }
}

/// PostgreSQL types a `NULL` bound by the tested side.
#[test]
fn a_null_bound_is_served_on_postgres() {
    for predicate in [
        "b BETWEEN NULL AND (b - 1)",
        "b BETWEEN (b - 1) AND NULL",
        "b BETWEEN ((NULL)) AND n",
    ] {
        let sql = format!("SELECT * FROM t WHERE {predicate}");
        assert!(
            served::<Postgres>(DDL, &sql),
            "PostgreSQL serves {predicate}"
        );
    }
}
