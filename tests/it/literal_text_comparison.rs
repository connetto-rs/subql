use subql::backend::{Backend, Postgres, Value};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT)";

/// `None` when `predicate` is not served in process, otherwise whether it
/// delivers the row `(1, 0)`.
fn delivers<B>(predicate: &str) -> Option<bool>
where
    B: Backend<Int = i64> + subql::compiler::SqlLiteralParse + core::fmt::Debug,
    B::Dialect: sqlparser::dialect::Dialect + Default + 'static,
{
    let sql = format!("SELECT * FROM t WHERE {predicate}");
    crate::common::semantics::served::<B>(DDL, &sql).then(|| {
        crate::common::semantics::notifies::<B>(DDL, "t", &sql, vec![Value::Int(1), Value::Int(0)])
    })
}

#[test]
fn two_strings_are_a_read_where_the_default_is_unnamed() {
    for predicate in ["'a%' < 'A'", "'b' >= 'B'"] {
        assert_eq!(
            delivers::<Postgres>(predicate),
            None,
            "PostgreSQL routes {predicate}"
        );
    }
    for (predicate, selected) in [("'a' = 'A'", false), ("'a' LIKE 'a%'", true)] {
        assert_eq!(
            delivers::<Postgres>(predicate),
            Some(selected),
            "PostgreSQL compares the bytes of {predicate}"
        );
    }
}
