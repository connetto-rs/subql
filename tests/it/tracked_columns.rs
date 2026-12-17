//! Columns a subscription tracks without projecting them, reported when they alone change.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, RowKind, ScalarFamily, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, DefaultIds, DispatchError, QueryProjection, RegisterError,
    StoppedSubscription, SubscriptionEngine, SubscriptionRequest, Tier, ValueError,
};

use crate::common::altered_cell::AlteredCell;

const DDL: &str =
    "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, quantity INT, status TEXT); \
                   CREATE TABLE bag (a INT, b INT, c INT)";

type Engine = SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB>;

fn engine() -> (Engine, subql::TableId) {
    let database = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    let table = catalog_helpers::table_id::<Postgres, _>(&database, "orders").unwrap();
    (
        SubscriptionEngine::new(database, PostgreSqlDialect {}),
        table,
    )
}

fn row(price: f64, quantity: i64, status: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(2),
        Value::Float(price),
        Value::Int(quantity),
        Value::String(status.into()),
    ]
}

fn updated(engine: &mut Engine, event: &TestEvent<Postgres>) -> Vec<u64> {
    let mut updated = engine.consumers(event).unwrap().updated().to_vec();
    updated.sort_unstable();
    updated
}

#[test]
fn an_update_of_a_tracked_column_alone_is_reported() {
    let (mut engine, table) = engine();
    engine
        .register(
            SubscriptionRequest::new(1u64, "SELECT id, status FROM orders")
                .tracked_columns(["quantity"]),
        )
        .unwrap();
    let before = row(1.0, 2, "open");
    assert_eq!(
        updated(
            &mut engine,
            &TestEvent::update(table, before.clone(), row(1.0, 0, "open"))
        ),
        [1],
        "the tracked quantity changed"
    );
    assert_eq!(
        updated(
            &mut engine,
            &TestEvent::update(table, before.clone(), row(9.0, 2, "open"))
        ),
        [] as [u64; 0],
        "only the untracked price changed"
    );
    assert_eq!(
        updated(
            &mut engine,
            &TestEvent::update(table, before, row(1.0, 2, "closed"))
        ),
        [1],
        "a projected column changed"
    );
}

#[test]
fn subscriptions_over_one_statement_report_only_their_own_tracked_columns() {
    let (mut engine, table) = engine();
    let sql = "SELECT id, status FROM orders WHERE status = 'open'";
    for (consumer, tracked) in [(1u64, vec!["quantity"]), (2, vec!["price"]), (3, vec![])] {
        let registered = engine
            .register(SubscriptionRequest::new(consumer, sql).tracked_columns(tracked))
            .unwrap();
        assert!(
            registered.served().unwrap().created_new_predicate,
            "consumer {consumer} shares a predicate tracking other columns"
        );
    }
    let before = row(1.0, 2, "open");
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
    let database = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    let bag = catalog_helpers::table_id::<Postgres, _>(&database, "bag").unwrap();
    let mut engine: Engine = SubscriptionEngine::new(database, PostgreSqlDialect {});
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

/// A tracked cell that no longer decodes stops the subscription, in either image.
#[test]
fn an_undecodable_tracked_cell_stops_the_subscription() {
    for image in [RowKind::Old, RowKind::New] {
        let database = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
        let table = catalog_helpers::table_id::<Postgres, _>(&database, "orders").unwrap();
        let mut engine: SubscriptionEngine<AlteredCell<TestEvent<Postgres>>, DefaultIds, ParserDB> =
            SubscriptionEngine::new(database, PostgreSqlDialect {});
        engine
            .register(
                SubscriptionRequest::new(1u64, "SELECT id, status FROM orders")
                    .tracked_columns(["quantity"]),
            )
            .unwrap();
        let event = AlteredCell::new(
            TestEvent::update(table, row(1.0, 2, "open"), row(1.0, 0, "open")),
            image,
            2,
            ScalarFamily::Int,
            true,
        );
        let notifications = engine.consumers(&event).unwrap();
        assert_eq!(notifications.updated(), [] as [u64; 0], "{image:?}");
        assert!(
            matches!(
                notifications.stopped(),
                [StoppedSubscription {
                    consumer_id: 1,
                    error: DispatchError::Value(ValueError::Builtin { column: 2, .. }),
                    ..
                }]
            ),
            "{image:?}"
        );
    }
}

#[test]
fn tracked_columns_are_resolved_as_the_database_stores_them() {
    let (mut engine, _) = engine();
    let registered = engine
        .register(
            SubscriptionRequest::new(1u64, "SELECT status, id FROM orders")
                .tracked_columns(["quantity", "price", "quantity", "status"]),
        )
        .unwrap();
    assert_eq!(
        registered.served().unwrap().projection,
        QueryProjection::Columns {
            columns: vec![3, 0],
            carries_key: true,
            tracked: vec![1, 2],
        },
        "ascending, once each, and without the projected status"
    );
    assert!(matches!(
        engine.register(
            SubscriptionRequest::new(2u64, "SELECT id, status FROM orders")
                .tracked_columns(["Quantity"])
        ),
        Err(RegisterError::UnknownColumn { column, .. }) if column == "Quantity"
    ));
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

/// An aggregate on a row-security table read per consumer is still a value.
#[test]
fn a_value_read_per_consumer_refuses_tracked_columns() {
    let database = ParserDB::parse(
        &PostgreSqlDialect {},
        "CREATE TABLE notes (id INT PRIMARY KEY, status TEXT); \
         ALTER TABLE notes ENABLE ROW LEVEL SECURITY;",
    )
    .unwrap();
    let mut engine: Engine = SubscriptionEngine::new(database, PostgreSqlDialect {});
    for sql in [
        "SELECT COUNT(*) FROM notes",
        "SELECT status, COUNT(*) FROM notes GROUP BY status",
    ] {
        assert!(
            engine
                .register(SubscriptionRequest::new(1u64, sql).database_reads_per_consumer())
                .is_ok(),
            "{sql}"
        );
        assert!(
            matches!(
                engine.register(
                    SubscriptionRequest::new(2u64, sql)
                        .tracked_columns(["status"])
                        .database_reads_per_consumer()
                ),
                Err(RegisterError::TrackedColumnsWithoutRows)
            ),
            "{sql}"
        );
    }
}

/// `SELECT *` and the keyed and whole re-reads report an UPDATE of any column
/// already, so a tracked column there is checked and changes nothing.
#[test]
fn row_tiers_following_every_column_check_tracked_columns() {
    let (mut engine, table) = engine();
    for (consumer, sql) in [
        (1u64, "SELECT * FROM orders"),
        (
            2,
            "SELECT id, status FROM orders WHERE lower(status) = 'open'",
        ),
        (3, "SELECT o.id FROM orders o JOIN bag b ON b.a = o.id"),
    ] {
        let registered = engine
            .register(SubscriptionRequest::new(consumer, sql).tracked_columns(["quantity"]))
            .unwrap();
        assert_eq!(
            matches!(registered.tier, Tier::InProcess(_)),
            consumer == 1,
            "{sql}"
        );
        assert!(
            matches!(
                engine.register(
                    SubscriptionRequest::new(consumer + 10, sql).tracked_columns(["missing"])
                ),
                Err(RegisterError::UnknownColumn { column, .. }) if column == "missing"
            ),
            "{sql}"
        );
    }
    let output = engine
        .dispatch(
            &TestEvent::update(table, row(1.0, 2, "open"), row(1.0, 0, "open"))
                .with_pk_columns([0u16]),
        )
        .unwrap();
    assert_eq!(output.notifications().updated(), [1]);
    let mut read = output
        .triggers()
        .iter()
        .map(|trigger| trigger.consumer_id)
        .collect::<Vec<_>>();
    read.sort_unstable();
    assert_eq!(read, [2, 3]);
}

#[test]
fn unregistering_the_statement_ends_a_subscription_tracking_columns() {
    let (mut engine, _) = engine();
    let sql = "SELECT id, status FROM orders";
    engine
        .register(SubscriptionRequest::new(1u64, sql).tracked_columns(["quantity"]))
        .unwrap();
    engine
        .register(SubscriptionRequest::new(1u64, sql))
        .unwrap();
    let report = engine.unregister_query(1, sql).unwrap();
    assert_eq!(report.removed_bindings, 2);
    assert_eq!(engine.subscription_count(), 0);
}
