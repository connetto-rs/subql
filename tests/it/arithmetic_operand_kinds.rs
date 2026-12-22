//! Arithmetic over operands whose kinds it is not computed over.
//!
//! Registration refuses such a pair, so it reaches evaluation only through a
//! cell whose kind contradicts its column's declared type, or a promoted
//! integer beside a float on a backend that cannot convert one. Neither has
//! the answer `NULL`, so the subscription is refused rather than answered.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, PgVersion, Postgres, Value};
use subql::compiler::vm::refusal::{ArithmeticOp, EvaluationRefusal};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, ConsumerNotifications, DefaultIds, SubscriptionEngine, SubscriptionRequest,
};

/// Register `predicate` over `t` and insert `row`.
fn dispatch<V>(
    predicate: &str,
    row: Vec<Value<Postgres<V>>>,
) -> ConsumerNotifications<DefaultIds, subql::NoCheckpoint, V>
where
    V: PgVersion + 'static,
{
    let db = crate::common::catalog("CREATE TABLE t (id INT PRIMARY KEY, n BIGINT, d NUMERIC)");
    let table = catalog_helpers::table_id::<Postgres>(&db, "t").expect("t is in the catalog");

    let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds> = SubscriptionEngine::new(db);
    let registered = engine
        .register(SubscriptionRequest::new(
            1u64,
            format!("SELECT * FROM t WHERE {predicate}"),
        ))
        .expect("the predicate registers");
    assert!(
        registered.not_served_because.is_none(),
        "{predicate} is served in process"
    );
    engine
        .consumers(&TestEvent::insert(table, row))
        .expect("dispatch succeeds")
}

fn refused<V: PgVersion + 'static>(
    notifications: &ConsumerNotifications<DefaultIds, subql::NoCheckpoint, V>,
) -> Vec<EvaluationRefusal> {
    notifications
        .evaluation_failures()
        .iter()
        .map(|failure| failure.refusal)
        .collect()
}

/// A cell of the wrong kind under each operator is refused, never read as
/// `NULL`, which `IS NULL` would select.
#[test]
fn a_cell_of_the_wrong_kind_is_refused_under_every_operator() {
    let decimal = || Value::Decimal(crate::common::decimal("5"));
    for (predicate, row, operation) in [
        (
            "(d + 1) IS NULL",
            vec![Value::Int(1), Value::Int(2), Value::Int(5)],
            ArithmeticOp::Add,
        ),
        (
            "(d - 1) IS NULL",
            vec![Value::Int(1), Value::Int(2), Value::Int(5)],
            ArithmeticOp::Subtract,
        ),
        (
            "(d * 2) IS NULL",
            vec![Value::Int(1), Value::Int(2), Value::Int(5)],
            ArithmeticOp::Multiply,
        ),
        (
            "(d / 2) IS NULL",
            vec![Value::Int(1), Value::Int(2), Value::Int(5)],
            ArithmeticOp::Divide,
        ),
        (
            "(n % 2) IS NULL",
            vec![Value::Int(1), decimal(), decimal()],
            ArithmeticOp::Modulo,
        ),
        (
            "(- n) IS NULL",
            vec![Value::Int(1), Value::String("5".into()), decimal()],
            ArithmeticOp::Negate,
        ),
    ] {
        let notifications = dispatch::<Pg18>(predicate, row);
        assert_eq!(
            refused(&notifications),
            vec![EvaluationRefusal::OperandKinds { operation }],
            "{predicate}"
        );
        assert!(notifications.inserted().is_empty(), "{predicate}");
    }
}

/// PostgreSQL reads the untyped `'x'` beside the integer `1` as an integer
/// while parsing, so the subscription is refused with its `22P02`, whatever
/// side of the outer arithmetic the mismatched pair sits on.
#[test]
fn an_arithmetic_naming_two_literal_kinds_is_refused() {
    for predicate in ["id = (1 + 'x') + 2", "id = 2 + (1 + 'x')"] {
        let reason = crate::common::refused_by_postgres::<Pg18>(
            "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT)",
            &format!("SELECT * FROM t WHERE {predicate}"),
        );
        assert!(reason.contains("22P02"), "{predicate}: {reason}");
    }
}
