#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, Value};
use subql::compiler::vm::refusal::{ArithmeticOp, EvaluationRefusal};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, qty BIGINT, rate DOUBLE PRECISION)";

macro_rules! dispatch {
    ($backend:ty, $dialect:ty, $ddl:expr, $predicate:expr, $cells:expr) => {{
        let db =
            ParserDB::parse(crate::common::parser_dialect::<$dialect>(), $ddl).expect("DDL parses");
        let table = catalog_helpers::table_id::<subql::backend::Postgres, _>(&db, "t")
            .expect("t is in the catalog");
        let mut engine: SubscriptionEngine<TestEvent<$backend>, DefaultIds, ParserDB> =
            SubscriptionEngine::new(db, <$dialect>::default());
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

/// The finding: PostgreSQL raises, so the subscription's evaluation fails
/// rather than quietly not matching.
#[test]
fn pg_division_by_zero_fails_the_subscription() {
    let notifications = dispatch!(
        Postgres,
        PostgreSqlDialect,
        DDL,
        "SELECT * FROM t WHERE 100 / qty > 0",
        row(0, 1.0)
    );
    assert_eq!(
        notifications
            .evaluation_failures()
            .iter()
            .map(|failure| failure.refusal)
            .collect::<Vec<_>>(),
        vec![EvaluationRefusal::DivisionByZero {
            operation: ArithmeticOp::Divide,
        }],
        "the report names the operator that could not be evaluated"
    );
    assert_eq!(notifications.inserted(), &[] as &[u64]);
}

/// Modulo raises the same error, measured, so it is not left behind.
#[test]
fn pg_modulo_by_zero_fails_the_subscription() {
    let notifications = dispatch!(
        Postgres,
        PostgreSqlDialect,
        DDL,
        "SELECT * FROM t WHERE 100 % qty > 0",
        row(0, 1.0)
    );
    assert_eq!(
        notifications
            .evaluation_failures()
            .iter()
            .map(|failure| failure.refusal)
            .collect::<Vec<_>>(),
        vec![EvaluationRefusal::DivisionByZero {
            operation: ArithmeticOp::Modulo,
        }],
    );
}

/// Float division raises too: the rule is the operator's, not the integer
/// type's.
#[test]
fn pg_float_division_by_zero_fails_the_subscription() {
    let notifications = dispatch!(
        Postgres,
        PostgreSqlDialect,
        DDL,
        "SELECT * FROM t WHERE 100.0 / rate > 0",
        row(1, 0.0)
    );
    assert_eq!(
        notifications
            .evaluation_failures()
            .iter()
            .map(|failure| failure.refusal)
            .collect::<Vec<_>>(),
        vec![EvaluationRefusal::DivisionByZero {
            operation: ArithmeticOp::Divide,
        }],
        "measured as ERROR for float8 as well as for bigint"
    );
}

/// The control: a divisor that is not zero is unaffected on every backend.
#[test]
fn sound_division_still_answers() {
    let notifications = dispatch!(
        Postgres,
        PostgreSqlDialect,
        DDL,
        "SELECT * FROM t WHERE 100 / qty > 9",
        row(10, 1.0)
    );
    assert_eq!(notifications.evaluation_failures(), []);
    assert_eq!(notifications.inserted(), &[1], "100 / 10 is above 9");
}

#[test]
fn the_one_quotient_that_does_not_fit_is_an_overflow() {
    let notifications = dispatch!(
        Postgres,
        PostgreSqlDialect,
        DDL,
        "SELECT * FROM t WHERE qty / -1 > 0",
        row(i64::MIN, 1.0)
    );
    assert_eq!(
        notifications
            .evaluation_failures()
            .iter()
            .map(|failure| failure.refusal)
            .collect::<Vec<_>>(),
        vec![EvaluationRefusal::IntegerOverflow {
            operation: ArithmeticOp::Divide,
        }],
        "measured as `bigint out of range`, not as a division error"
    );
}

#[test]
fn modulo_has_no_overflow_case() {
    let notifications = dispatch!(
        Postgres,
        PostgreSqlDialect,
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

/// An update refused on both row images reports the refusal met first, the
/// old image's, as PostgreSQL raises the first error it reaches.
#[test]
fn an_aggregate_refused_on_both_images_reports_the_first_refusal() {
    let db = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("DDL parses");
    let table = catalog_helpers::table_id::<Postgres, _>(&db, "t").expect("t is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db, PostgreSqlDialect {});
    let subscription = engine
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT COUNT(*) FROM t WHERE qty * 4611686018427387904 > 0 AND 100 / (qty - 1) > 0",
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

    // The old image overflows the product, the new one divides by zero.
    let output = engine
        .aggregate_updates(&TestEvent::update(table, row(2, 1.0), row(1, 1.0)))
        .expect("dispatch succeeds");

    assert_eq!(
        output.evaluation_failures,
        vec![(
            subscription,
            EvaluationRefusal::IntegerOverflow {
                operation: ArithmeticOp::Multiply,
            }
        )]
    );
}

/// `dispatch` reports a refused aggregate beside the refused rows, with its
/// consumer, rather than answering the event with nothing at all.
#[test]
fn dispatch_reports_a_refused_aggregate() {
    let db = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("DDL parses");
    let table = catalog_helpers::table_id::<Postgres, _>(&db, "t").expect("t is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db, PostgreSqlDialect {});
    let subscription = engine
        .register(SubscriptionRequest::new(
            7u64,
            "SELECT COUNT(*) FROM t WHERE 100 / qty > 0",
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
        .dispatch(&TestEvent::insert(table, row(0, 1.0)))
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
            EvaluationRefusal::DivisionByZero {
                operation: ArithmeticOp::Divide,
            }
        )]
    );
    assert!(
        output.aggregate_updates().is_empty(),
        "the refused row is not folded"
    );
}
