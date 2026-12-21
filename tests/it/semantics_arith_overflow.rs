#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};

use subql::compiler::vm::refusal::{ArithmeticOp, EvaluationRefusal};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, DefaultIds, EvaluationFailure, SubscriptionEngine, SubscriptionRequest,
};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, qty BIGINT)";
const OVERFLOWS: &str = "SELECT * FROM t WHERE qty + 9223372036854775807 > 0";

/// The granularity is the subscription, not the consumer: one consumer
/// holding two subscriptions, one of which overflows, is answered for the
/// sound one and told which of the two failed.
#[test]
fn one_consumer_with_two_subscriptions_fails_only_the_overflowing_one() {
    let db = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("DDL parses");
    let table = catalog_helpers::table_id::<Postgres, _>(&db, "t").expect("t is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db);

    let overflowing = engine
        .register(SubscriptionRequest::new(7u64, OVERFLOWS))
        .expect("the overflowing predicate registers")
        .subscription_id;
    let sound = engine
        .register(SubscriptionRequest::new(
            7u64,
            "SELECT * FROM t WHERE qty > 0",
        ))
        .expect("the sound predicate registers")
        .subscription_id;
    assert_ne!(overflowing, sound, "two subscriptions, one consumer");

    let notifications = engine
        .consumers(&TestEvent::insert(
            table,
            vec![Value::Int(1), Value::Int(1)],
        ))
        .expect("dispatch succeeds");

    assert_eq!(
        notifications.inserted(),
        &[7],
        "the consumer is notified for the sound subscription"
    );
    assert_eq!(
        notifications.evaluation_failures(),
        &[EvaluationFailure {
            subscription_id: overflowing,
            consumer_id: 7u64,
            refusal: EvaluationRefusal::IntegerOverflow {
                operation: ArithmeticOp::Add,
            },
        }],
        "and the failure names the one subscription that could not be evaluated"
    );
}

/// Failure isolation inside one predicate, which is the case a whole-bitmap
/// refusal gets wrong.
///
/// Behind the membership-term feature, since a shared predicate whose
/// subscribers differ is exactly what a term produces.
///
/// Two subscribers share one compiled predicate carrying a membership term
/// or-ed with overflowing arithmetic. For the subscriber the term admits,
/// the `OR` short-circuits and the arithmetic is never reached, so that
/// subscription is answered. For the other the term is false, the
/// arithmetic runs, and only that subscription fails.
#[cfg(feature = "membership-term")]
#[test]
fn a_term_that_short_circuits_the_overflow_keeps_its_subscriber_answered() {
    use subql::testing::deployment;

    const DDL_TERM: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE project_members(project_id INTEGER REFERENCES projects(id), \
         user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE docs(id INTEGER PRIMARY KEY, project_id INTEGER, qty BIGINT);";
    const PREDICATE: &str = "SELECT * FROM docs WHERE project_id IN \
         (SELECT project_id FROM project_members \
          WHERE user_id = current_setting('app.user_id', true)) \
         OR qty + 9223372036854775807 > 0";

    let db = deployment::db(DDL_TERM);
    let docs =
        catalog_helpers::table_id::<Postgres, _>(&db, "docs").expect("docs is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db).with_deployment(deployment::callers());

    let subscribe = |consumer: u64, projects: &[i64]| {
        SubscriptionRequest::new(consumer, PREDICATE)
            .subscriber(Value::String(format!("user{consumer}")))
            .term_values(
                vec!["project_id"],
                projects
                    .iter()
                    .copied()
                    .map(|project| {
                        (
                            Value::String(format!("user{consumer}")),
                            vec![Value::Int(project)],
                        )
                    })
                    .collect(),
            )
    };

    let admitted = engine
        .register(subscribe(1, &[7]))
        .expect("the term registers")
        .subscription_id;
    let refused = engine
        .register(subscribe(2, &[9]))
        .expect("the term registers")
        .subscription_id;
    assert_ne!(admitted, refused, "one predicate, two subscriptions");

    // The row belongs to project 7, so the term admits consumer 1 only.
    let notifications = engine
        .consumers(&TestEvent::insert(
            docs,
            vec![Value::Int(1), Value::Int(7), Value::Int(1)],
        ))
        .expect("dispatch succeeds");

    assert_eq!(
        notifications.inserted(),
        &[1],
        "the admitted subscriber's OR short-circuits before the arithmetic"
    );
    assert_eq!(
        notifications
            .evaluation_failures()
            .iter()
            .map(|failure| failure.subscription_id)
            .collect::<Vec<_>>(),
        vec![refused],
        "and only the subscriber whose term is false reached the overflow"
    );
}

/// The update case, which an insert-only test misses: one row version is
/// served and the other refused, so a delta exists for the served half.
/// Folding it would move the total by a row the filter never judged, so the
/// subscription must get the stop and no update at all. Both directions.
#[test]
fn an_aggregate_update_refused_on_one_version_folds_nothing() {
    // The first disjunct short-circuits for a negative `qty`; a positive one
    // reaches the arithmetic and overflows.
    const FILTER: &str = "SELECT COUNT(*) FROM t WHERE qty < 0 OR qty + 9223372036854775807 > 0";

    for (old, new, label) in [
        (-1i64, 1i64, "old served, new refused"),
        (1, -1, "the mirror"),
    ] {
        let db = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("DDL parses");
        let table =
            catalog_helpers::table_id::<Postgres, _>(&db, "t").expect("t is in the catalog");
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
            SubscriptionEngine::new(db);

        let subscription = engine
            .register(SubscriptionRequest::new(9u64, FILTER))
            .expect("the aggregate registers")
            .subscription_id;

        // Seeded, or the fold reports nothing whatever the deltas say and
        // the assertion below would hold vacuously.
        subql::Install::install(
            &mut engine,
            subscription,
            subql::AggregateSeedInstall {
                rows: vec![vec![Value::Int(4)]],
                fence: None,
            },
        )
        .expect("the seed installs");

        let row = |qty: i64| vec![Value::Int(1), Value::Int(qty)];
        let event = TestEvent::update(table, row(old), row(new)).with_pk_columns([0u16]);
        let output = engine.aggregate_updates(&event).expect("maintenance runs");

        assert!(
            output.updates.is_empty(),
            "{label}: nothing may fold, got {:?}",
            output.updates
        );
        assert_eq!(
            output
                .evaluation_failures
                .iter()
                .map(|(subscription, _)| *subscription)
                .collect::<Vec<_>>(),
            vec![subscription],
            "{label}: the failure names the subscription"
        );
        assert!(
            output.transitions.is_empty() && output.triggers.is_empty(),
            "{label}: no read is triggered, it would raise the same error"
        );
    }
}
