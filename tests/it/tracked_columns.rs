//! Columns a subscription tracks without projecting them, reported when they alone change.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, RegisterError, SubscriptionEngine, SubscriptionRequest};

const DDL: &str =
    "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, quantity INT, status TEXT); \
                   CREATE TABLE bag (a INT, b INT, c INT)";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

fn engine() -> (Engine, subql::TableId) {
    let database = crate::common::catalog(DDL);
    let table = catalog_helpers::table_id::<Postgres>(&database, "orders").unwrap();
    (SubscriptionEngine::new(database), table)
}

fn row(price: f64, quantity: i64, status: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(2),
        Value::Float(price),
        Value::Int(quantity),
        Value::String(status.into()),
    ]
}

fn updated(engine: &mut Engine, event: &TestEvent<Pg18>) -> Vec<u64> {
    let mut updated = engine.consumers(event).unwrap().updated().to_vec();
    updated.sort_unstable();
    updated
}

#[test]
fn subscriptions_over_one_statement_report_only_their_own_tracked_columns() {
    let (mut engine, table) = engine();
    let sql = "SELECT id, status FROM orders WHERE status = 'open'";
    for (consumer, tracked) in [(1u64, vec!["quantity"]), (2, vec!["price"]), (3, vec![])] {
        engine
            .register(SubscriptionRequest::new(consumer, sql).tracked_columns(tracked))
            .unwrap();
    }
    let before = row(1.0, 2, "open");
    assert_eq!(
        updated(
            &mut engine,
            &TestEvent::update(table, before.clone(), before.clone())
        ),
        [] as [u64; 0],
    );
    let mut renamed = before.clone();
    renamed[0] = Value::Int(3);
    assert_eq!(
        updated(
            &mut engine,
            &TestEvent::update(table, before.clone(), renamed)
        ),
        [1, 2, 3],
    );
    assert_eq!(
        updated(
            &mut engine,
            &TestEvent::update(table, before.clone(), row(1.0, 0, "open"))
        ),
        [1]
    );
    assert_eq!(
        updated(
            &mut engine,
            &TestEvent::update(table, before, row(9.0, 2, "open"))
        ),
        [2]
    );
}

/// An old image that does not carry a tracked cell, as PostgreSQL's default
/// replica identity sends it, cannot show the column unchanged.
#[test]
fn an_old_image_lacking_a_tracked_cell_reports_the_update() {
    let database = crate::common::catalog(DDL);
    let bag = catalog_helpers::table_id::<Postgres>(&database, "bag").unwrap();
    let mut engine: Engine = SubscriptionEngine::new(database);
    engine
        .register(SubscriptionRequest::new(1u64, "SELECT a FROM bag").tracked_columns(["c"]))
        .unwrap();
    let old = vec![Value::Int(1), Value::Int(2), Value::Missing];
    let new = vec![Value::Int(1), Value::Int(2), Value::Int(3)];
    let notifications = engine.consumers(&TestEvent::update(bag, old, new)).unwrap();
    assert_eq!(
        notifications
            .unanswered()
            .iter()
            .map(|entry| entry.column)
            .collect::<Vec<_>>(),
        [] as [u16; 0]
    );
    assert_eq!(notifications.updated(), [1]);
}

#[test]
fn a_subscription_answered_as_a_value_refuses_tracked_columns() {
    let (mut engine, _) = engine();
    for sql in [
        "SELECT COUNT(*) FROM orders",
        "SELECT status, SUM(quantity) FROM orders GROUP BY status",
        "SELECT MAX(quantity) FROM orders",
    ] {
        assert!(
            matches!(
                engine.register(SubscriptionRequest::new(1u64, sql).tracked_columns(["price"])),
                Err(RegisterError::TrackedColumnsWithoutRows)
            ),
            "{sql}"
        );
    }
}
