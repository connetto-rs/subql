//! A comparison with no column on either side.
//!
//! Every engine answers `1 = 7` and `(1 + 2) > 0`, so a filter spelling one
//! is valid SQL whose answer is the same for every row. subql types a
//! literal from the column beside it, and with no column there each engine
//! types the literals by its own rules.
use subql::backend::{Backend, Postgres, Value};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT, s TEXT)";

/// Whether `predicate` over `ddl` registers, then `None` when it is not
/// served in process, otherwise whether it delivers `row`.
fn answers<B>(ddl: &str, predicate: &str, row: Vec<Value<B>>) -> Option<bool>
where
    B: Backend + subql::compiler::SqlLiteralParse + core::fmt::Debug,
    B::Dialect: sqlparser::dialect::Dialect + Default + 'static,
{
    let sql = format!("SELECT * FROM t WHERE {predicate}");
    let registered = crate::common::semantics::register::<B>(ddl, &sql);
    registered
        .not_served_because
        .is_none()
        .then(|| crate::common::semantics::notifies::<B>(ddl, "t", &sql, row))
}

/// Whether `predicate` registers, then `None` when it is not served in
/// process, otherwise whether it delivers the row `(1, 0, 'a')`.
fn delivers<B>(predicate: &str) -> Option<bool>
where
    B: Backend<Int = i64, String = String> + subql::compiler::SqlLiteralParse + core::fmt::Debug,
    B::Dialect: sqlparser::dialect::Dialect + Default + 'static,
{
    answers::<B>(
        DDL,
        predicate,
        vec![Value::Int(1), Value::Int(0), Value::String("a".into())],
    )
}

/// Integers compared with integers are served, with every engine's answer.
#[test]
fn integers_compared_with_no_column_are_served() {
    for (predicate, expected) in [
        ("1 = 7", false),
        ("1 = 1", true),
        ("(1 + 2) > 0", true),
        ("(2 * 3) <> 6", false),
    ] {
        assert_eq!(
            delivers::<Postgres>(predicate),
            Some(expected),
            "PostgreSQL, {predicate}"
        );
    }
    assert_eq!(delivers::<Postgres>("1 IS NOT DISTINCT FROM 1"), Some(true));
}

#[test]
fn integer_division_with_no_column_follows_each_engine() {
    assert_eq!(delivers::<Postgres>("(1 / 2) = 0"), Some(true));
}

#[test]
fn literal_arithmetic_beside_a_column_of_another_kind_follows_each_engine() {
    const KINDS: &str = "CREATE TABLE t (id INT PRIMARY KEY, r DOUBLE PRECISION, f BOOLEAN)";
    let sql = |predicate: &str| format!("SELECT * FROM t WHERE {predicate}");
    assert_eq!(
        answers::<Postgres>(
            KINDS,
            "r > (1 / 2)",
            vec![Value::Int(1), Value::Float(0.25), Value::Bool(true)]
        ),
        Some(true)
    );
    for predicate in ["f > (1 - 1)", "f = (0 + 1)"] {
        assert!(
            !crate::common::semantics::served::<Postgres>(KINDS, &sql(predicate)),
            "PostgreSQL, {predicate}"
        );
    }
}

#[test]
fn literals_of_two_kinds_with_no_column_follow_each_engine() {
    for predicate in ["1 < 2.5", "(1 + 2.5) > 0"] {
        assert_eq!(
            delivers::<Postgres>(predicate),
            Some(true),
            "PostgreSQL, {predicate}"
        );
    }
    assert_eq!(delivers::<Postgres>("'1' = 1"), None);
}

#[test]
fn boolean_conditions_preserve_their_truth_on_every_backend() {
    for (predicate, expected) in [
        ("TRUE", true),
        ("FALSE", false),
        ("(FALSE)", false),
        ("NOT FALSE", true),
        ("TRUE AND n = 0", true),
        ("FALSE AND n = 0", false),
        ("n = 0 AND TRUE", true),
        ("n = 0 AND FALSE", false),
        ("TRUE OR n = 1", true),
        ("FALSE OR n = 0", true),
        ("n = 1 OR TRUE", true),
        ("n = 1 OR FALSE", false),
    ] {
        assert_eq!(
            delivers::<Postgres>(predicate),
            Some(expected),
            "{predicate}"
        );
    }
}
