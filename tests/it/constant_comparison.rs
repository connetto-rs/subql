//! A comparison with no column on either side.
//!
//! Every engine answers `1 = 7` and `(1 + 2) > 0`, so a filter spelling one
//! is valid SQL whose answer is the same for every row. subql types a
//! literal from the column beside it, and with no column there each engine
//! types the literals by its own rules.

use subql::backend::{Pg18, PgVersion, Postgres, Value};

/// Whether `predicate` over `ddl` registers, then `None` when it is not
/// served in process, otherwise whether it delivers `row`.
fn answers<V>(ddl: &str, predicate: &str, row: Vec<Value<Postgres<V>>>) -> Option<bool>
where
    V: PgVersion + 'static,
{
    let sql = format!("SELECT * FROM t WHERE {predicate}");
    let registered = crate::common::semantics::register::<V>(ddl, &sql);
    registered
        .not_served_because
        .is_none()
        .then(|| crate::common::semantics::notifies::<V>(ddl, "t", &sql, row))
}

#[test]
fn literal_arithmetic_beside_a_column_of_another_kind_follows_each_engine() {
    const KINDS: &str = "CREATE TABLE t (id INT PRIMARY KEY, r DOUBLE PRECISION, f BOOLEAN)";
    let sql = |predicate: &str| format!("SELECT * FROM t WHERE {predicate}");
    for (predicate, expected) in [
        ("1 = 7", false),
        ("(1 + 2) > 0", true),
        ("1 / 2 = 0", true),
        ("1 / 2 > 0", false),
        ("1 = 1.0", true),
        ("1 + 0.5 = 1.5", true),
    ] {
        assert_eq!(
            answers::<Pg18>(
                KINDS,
                predicate,
                vec![Value::Int(1), Value::Float(0.25), Value::Bool(true)]
            ),
            Some(expected),
            "{predicate}"
        );
    }
    assert_eq!(
        answers::<Pg18>(
            KINDS,
            "r > (1 / 2)",
            vec![Value::Int(1), Value::Float(0.25), Value::Bool(true)]
        ),
        Some(true)
    );
    for predicate in ["f > (1 - 1)", "f = (0 + 1)"] {
        assert!(
            !crate::common::semantics::served::<Pg18>(KINDS, &sql(predicate)),
            "PostgreSQL, {predicate}"
        );
    }
}
