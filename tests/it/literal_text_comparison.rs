use subql::backend::{Pg18, PgVersion, Value};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT)";

/// `None` when `predicate` is not served in process, otherwise whether it
/// delivers the row `(1, 0)`.
fn delivers<V>(predicate: &str) -> Option<bool>
where
    V: PgVersion + 'static,
{
    let sql = format!("SELECT * FROM t WHERE {predicate}");
    crate::common::semantics::served::<V>(DDL, &sql).then(|| {
        crate::common::semantics::notifies::<V>(DDL, "t", &sql, vec![Value::Int(1), Value::Int(0)])
    })
}

#[test]
fn two_strings_are_a_read_where_the_default_is_unnamed() {
    for predicate in ["'a%' < 'A'", "'b' >= 'B'"] {
        assert_eq!(
            delivers::<Pg18>(predicate),
            None,
            "PostgreSQL routes {predicate}"
        );
    }
    for (predicate, selected) in [("'a' = 'A'", false), ("'a' LIKE 'a%'", true)] {
        assert_eq!(
            delivers::<Pg18>(predicate),
            Some(selected),
            "PostgreSQL compares the bytes of {predicate}"
        );
    }
}
