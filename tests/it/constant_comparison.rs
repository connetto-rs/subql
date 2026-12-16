//! A comparison with no column on either side.
//!
//! Every engine answers `1 = 7` and `(1 + 2) > 0`, so a filter spelling one
//! is valid SQL whose answer is the same for every row. subql types a
//! literal from the column beside it, and with no column there each engine
//! types the literals by its own rules.
use subql::backend::{Backend, MySql, Postgres, SQLite, Value};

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
        assert_eq!(
            delivers::<MySql>(predicate),
            Some(expected),
            "MySQL, {predicate}"
        );
        assert_eq!(
            delivers::<SQLite>(predicate),
            Some(expected),
            "SQLite, {predicate}"
        );
    }
    // MySQL spells null-safe equality `<=>`.
    assert_eq!(delivers::<Postgres>("1 IS NOT DISTINCT FROM 1"), Some(true));
    assert_eq!(delivers::<SQLite>("1 IS NOT DISTINCT FROM 1"), Some(true));
    assert_eq!(delivers::<MySql>("1 <=> 1"), Some(true));
}

/// Integer division truncates on PostgreSQL and SQLite and yields a decimal
/// on MySQL, so `1 / 2 = 0` holds on the first two only.
#[test]
fn integer_division_with_no_column_follows_each_engine() {
    assert_eq!(delivers::<Postgres>("(1 / 2) = 0"), Some(true));
    assert_eq!(delivers::<SQLite>("(1 / 2) = 0"), Some(true));
    assert_ne!(delivers::<MySql>("(1 / 2) = 0"), Some(true));
}

/// Arithmetic over literals beside a column of another kind is computed at
/// the literals' own types where subql knows the engine's typing, and left
/// to the engine otherwise. Measured on the row `(1, 0.25, true)`,
/// PostgreSQL 18 and SQLite divide `1 / 2` to the integer `0`, so
/// `r > (1 / 2)` holds there, MySQL 8.4 divides it to `0.5000`, and
/// PostgreSQL has no operator comparing a boolean with an integer.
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
    // SQLite carries a `BOOLEAN` as its integer.
    assert_eq!(
        answers::<SQLite>(
            KINDS,
            "r > (1 / 2)",
            vec![Value::Int(1), Value::Float(0.25), Value::Int(1)]
        ),
        Some(true)
    );
    assert!(
        crate::common::semantics::register::<MySql>(KINDS, &sql("r > (1 / 2)"))
            .not_served_because
            .is_some()
    );
    for predicate in ["f > (1 - 1)", "f = (0 + 1)"] {
        assert!(
            !crate::common::semantics::served::<Postgres>(KINDS, &sql(predicate)),
            "PostgreSQL, {predicate}"
        );
        assert!(
            crate::common::semantics::register::<MySql>(KINDS, &sql(predicate))
                .not_served_because
                .is_some(),
            "MySQL, {predicate}"
        );
        assert!(
            crate::common::semantics::register::<SQLite>(KINDS, &sql(predicate))
                .not_served_because
                .is_some(),
            "SQLite, {predicate}"
        );
    }
}

/// Literals of two kinds are compared where subql knows the engine's typing
/// and left to the engine otherwise. Measured on PostgreSQL 18 and MySQL
/// 8.4, `1 < 2.5` and `(1 + 2.5) > 0` hold.
#[test]
fn literals_of_two_kinds_with_no_column_follow_each_engine() {
    for predicate in ["1 < 2.5", "(1 + 2.5) > 0"] {
        assert_eq!(
            delivers::<Postgres>(predicate),
            Some(true),
            "PostgreSQL, {predicate}"
        );
        assert_eq!(
            delivers::<MySql>(predicate),
            Some(true),
            "MySQL, {predicate}"
        );
        assert_eq!(delivers::<SQLite>(predicate), None, "SQLite, {predicate}");
    }
    assert_eq!(delivers::<Postgres>("'1' = 1"), None);
    assert_eq!(delivers::<MySql>("'1' = 1"), None);
    assert_eq!(delivers::<SQLite>("'1' = 1"), None);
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
        assert_eq!(delivers::<MySql>(predicate), Some(expected), "{predicate}");
        assert_eq!(delivers::<SQLite>(predicate), Some(expected), "{predicate}");
    }
}
