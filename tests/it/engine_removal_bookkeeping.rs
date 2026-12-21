//! What removal leaves behind in the engine's own indexes.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT);";
const PAID: &str = "SELECT * FROM orders WHERE status = 'paid'";
const SHIPPED: &str = "SELECT * FROM orders WHERE status = 'shipped'";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

fn catalog() -> ParserDB {
    ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("parse DDL")
}

fn orders() -> subql::TableId {
    catalog_helpers::table_id::<Postgres, _>(&catalog(), "orders").expect("orders")
}

fn paid_row(id: i64) -> TestEvent<Pg18> {
    TestEvent::insert(
        orders(),
        vec![
            Value::Int(id),
            Value::Float(5.0),
            Value::String("paid".into()),
        ],
    )
    .with_pk_columns([0u16])
}

/// Ending an answer forgets it was asked, so asking again serves the consumer.
#[test]
fn an_ended_answer_can_be_asked_for_again() {
    let mut engine = Engine::new(catalog());
    let ended = engine
        .register(SubscriptionRequest::new(1u64, PAID))
        .expect("registers")
        .subscription_id;
    engine
        .register(SubscriptionRequest::new(2u64, PAID))
        .expect("a second consumer keeps the predicate alive");
    assert!(engine.unregister_subscription(ended), "the answer ends");

    engine
        .register(SubscriptionRequest::new(1u64, PAID))
        .expect("the same answer registers again");

    let mut told = engine
        .consumers(&paid_row(1))
        .expect("the event dispatches")
        .inserted()
        .to_vec();
    told.sort_unstable();
    assert_eq!(told, [1, 2], "the consumer that asked again is told again");
}

/// Ending by statement reports what it removed.
///
/// One statement can hold several answers, and the report is how a
/// caller learns how many went. A count that never rises, or one that
/// counts the wrong set, tells them nothing happened.
#[test]
fn ending_by_statement_reports_what_went() {
    let mut engine = Engine::new(catalog());
    engine
        .register(SubscriptionRequest::new(1u64, PAID))
        .expect("registers");
    engine
        .register(SubscriptionRequest::new(1u64, SHIPPED))
        .expect("a second statement for the same consumer registers");

    let report = engine
        .unregister_query(1u64, PAID)
        .expect("the statement names a predicate");
    assert_eq!(report.removed_bindings, 1, "one answer held that statement");
    assert_eq!(
        report.removed_predicates, 1,
        "and it was the last one on that predicate"
    );
    assert_eq!(engine.subscription_count(), 1, "the other statement stays");

    let notified = engine
        .consumers(&paid_row(1))
        .expect("the event dispatches");
    assert!(
        notified.inserted().is_empty(),
        "and the ended statement answers nobody, got {:?}",
        notified.inserted()
    );
}
