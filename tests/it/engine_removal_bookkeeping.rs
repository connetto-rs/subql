//! What removal leaves behind in the engine's own indexes.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::PgDieselDatabase;
use subql::{
    catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, SubscriptionScope,
};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT);";
const PAID: &str = "SELECT * FROM orders WHERE status = 'paid'";
const SHIPPED: &str = "SELECT * FROM orders WHERE status = 'shipped'";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

fn catalog() -> PgDieselDatabase {
    crate::common::catalog(DDL)
}

fn orders() -> subql::TableId {
    catalog_helpers::table_id::<Postgres>(&catalog(), "orders").expect("orders")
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
    {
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

    {
        let mut engine = Engine::new(catalog());
        let first = engine
            .register(
                SubscriptionRequest::new(1u64, "SELECT MIN(price) FROM orders")
                    .scope(SubscriptionScope::Session(7)),
            )
            .expect("the first read answer registers")
            .subscription_id;
        engine
            .register(
                SubscriptionRequest::new(2u64, "SELECT MAX(price) FROM orders")
                    .scope(SubscriptionScope::Session(7)),
            )
            .expect("the second registers");
        assert_eq!(engine.reread_count(), 2);

        assert!(engine.unregister_reread(first), "one of the two ends");
        assert_eq!(engine.reread_count(), 1, "the other is still live");

        let report = engine.unregister_session(7);
        assert_eq!(
            report.removed_reads, 1,
            "ending the session reaches the answer that stayed"
        );
        assert_eq!(engine.reread_count(), 0, "and it is gone now");
    }

    {
        let mut engine = Engine::new(catalog());
        let ending = engine
            .register(SubscriptionRequest::new(1u64, SHIPPED))
            .expect("the answer that will end registers")
            .subscription_id;
        engine
            .register(SubscriptionRequest::new(1u64, PAID))
            .expect("the answer that stays registers");

        assert!(engine.unregister_subscription(ending), "one of them ends");

        let notified = engine
            .consumers(&paid_row(1))
            .expect("the event dispatches");
        assert_eq!(
            notified.inserted(),
            &[1],
            "the consumer still holds an answer, so it still has a name"
        );
    }

    {
        let mut engine = Engine::new(catalog());
        let only = engine
            .register(SubscriptionRequest::new(1u64, PAID))
            .expect("registers")
            .subscription_id;
        engine
            .register(SubscriptionRequest::new(2u64, PAID))
            .expect("a second consumer on the same predicate registers");

        assert!(engine.unregister_subscription(only), "its only answer ends");

        let notified = engine
            .consumers(&paid_row(1))
            .expect("the event dispatches");
        assert_eq!(
            notified.inserted(),
            &[2],
            "the consumer that ended is not named, and the other still is"
        );
    }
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
