#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};

use subql::compiler::vm::refusal::{ArithmeticOp, EvaluationRefusal};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, qty BIGINT, rate DOUBLE PRECISION)";

macro_rules! dispatch {
    ($version:ty, $ddl:expr, $predicate:expr, $cells:expr) => {{
        let db = crate::common::catalog($ddl);
        let table = catalog_helpers::table_id::<Postgres>(&db, "t").expect("t is in the catalog");
        let mut engine: SubscriptionEngine<TestEvent<$version>, DefaultIds> =
            SubscriptionEngine::new(db);

        let registered = engine
            .register(SubscriptionRequest::new(1u64, $predicate))
            .expect("the predicate registers");
        assert!(
            registered.not_served_because.is_none(),
            "this case is about in-process evaluation, but the predicate was refused: {:?}",
            registered.not_served_because
        );
        engine
            .consumers(&TestEvent::insert(table, $cells))
            .expect("dispatch succeeds")
    }};
}

/// `(id, qty, rate)`.
fn row(qty: i64, rate: f64) -> Vec<Value<Postgres>> {
    vec![Value::Int(1), Value::Int(qty), Value::Float(rate)]
}

#[test]
fn modulo_has_no_overflow_case() {
    let notifications = dispatch!(
        Pg18,
        DDL,
        "SELECT * FROM t WHERE qty % -1 = 0",
        row(i64::MIN, 1.0)
    );
    assert!(
        notifications.evaluation_failures().is_empty(),
        "no engine refuses this: {:?}",
        notifications.evaluation_failures()
    );
    assert_eq!(notifications.inserted(), &[1], "the remainder is 0");
}

/// `dispatch` reports a refused aggregate beside the refused rows, with its
/// consumer, rather than answering the event with nothing at all.
#[test]
fn dispatch_reports_a_refused_aggregate() {
    for (predicate, operation) in [
        ("100 / qty > 0", ArithmeticOp::Divide),
        ("100.0 / rate > 0", ArithmeticOp::Divide),
        ("100 % qty > 0", ArithmeticOp::Modulo),
    ] {
        let db = crate::common::catalog(DDL);
        let table = catalog_helpers::table_id::<Postgres>(&db, "t").expect("t is in the catalog");
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(db);

        let subscription = engine
            .register(SubscriptionRequest::new(
                7u64,
                format!("SELECT COUNT(*) FROM t WHERE {predicate}"),
            ))
            .expect("the aggregate registers")
            .subscription_id;
        subql::Install::install(
            &mut engine,
            subscription,
            subql::AggregateSeedInstall {
                rows: vec![vec![Value::Int(0)]],
                fence: None,
            },
        )
        .expect("the count seeds");

        let output = engine
            .dispatch(&TestEvent::insert(table, row(0, 0.0)))
            .expect("dispatch succeeds");

        assert_eq!(
            output
                .notifications()
                .evaluation_failures()
                .iter()
                .map(|failure| (
                    failure.subscription_id,
                    failure.consumer_id,
                    failure.refusal
                ))
                .collect::<Vec<_>>(),
            vec![(
                subscription,
                7,
                EvaluationRefusal::DivisionByZero { operation }
            )]
        );
        assert!(
            output.aggregate_updates().is_empty(),
            "the refused row is not folded"
        );
    }
}
