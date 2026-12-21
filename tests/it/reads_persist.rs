//! Answers that need a database read survive a restart, come back not knowing
//! their value, and are dropped one at a time when their table moves.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, DefaultIds, DropReason, SubscriptionEngine, SubscriptionRequest, Tier,
};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT);\
                   CREATE TABLE managers (id INT PRIMARY KEY);";

/// The same catalog with one more column on `orders`, which is what a schema
/// change looks like to the loader.
const WIDER_DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT, \
                         note TEXT);\
                         CREATE TABLE managers (id INT PRIMARY KEY);";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

fn catalog(ddl: &str) -> ParserDB {
    ParserDB::parse(&PostgreSqlDialect {}, ddl).expect("parse DDL")
}

const EXTREME: &str = "SELECT MIN(price) FROM orders";
const KEYED: &str = "SELECT * FROM orders WHERE lower(status) = 'paid'";

/// Register both re-read shapes into a fresh store, then restore from it.
fn save_then_restore(restore_ddl: &str) -> (subql::RestoredReads, Engine) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().to_path_buf();

    let (mut engine, first) = Engine::with_storage(catalog(DDL), path.clone())
        .expect("open store")
        .into_parts();
    assert!(
        first.restored.is_empty() && first.dropped.is_empty(),
        "an empty store restores nothing"
    );
    engine
        .register(SubscriptionRequest::new(1u64, EXTREME))
        .expect("extreme registers");
    engine
        .register(SubscriptionRequest::new(2u64, KEYED))
        .expect("keyed registers");
    assert_eq!(engine.reread_count(), 2);
    drop(engine);

    let (restored_engine, report) = Engine::with_storage(catalog(restore_ddl), path)
        .expect("reopen store")
        .into_parts();
    // The directory has to outlive the reopen, so it is dropped here.
    drop(dir);
    (report, restored_engine)
}

#[test]
fn restored_fixed_tiers_report_exact_executable_queries() {
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().to_path_buf();
    let (mut engine, _) = Engine::with_storage(catalog(DDL), path.clone())
        .expect("open store")
        .into_parts();
    let bind = Value::String("paid".into());
    let scalar = engine
        .register(
            SubscriptionRequest::new(1u64, "SELECT MIN(price) FROM orders WHERE status = $1")
                .binds(vec![bind.clone()]),
        )
        .expect("scalar registers");
    let keyed = engine
        .register(
            SubscriptionRequest::new(2u64, "SELECT * FROM orders WHERE lower(status) = $1")
                .binds(vec![bind.clone()]),
        )
        .expect("keyed read registers");
    let whole_sql = "SELECT * FROM orders WHERE lower(status) = $1 \
                     AND id IN (SELECT id FROM managers)";
    let whole = engine
        .register(SubscriptionRequest::new(3u64, whole_sql).binds(vec![bind.clone()]))
        .expect("whole read registers");
    drop(engine);

    let (_engine, report) = Engine::with_storage(catalog(DDL), path)
        .expect("reopen store")
        .into_parts();
    let expected = [
        (
            scalar.subscription_id,
            "SELECT MIN(price) AS v FROM orders WHERE status = $1",
        ),
        (
            keyed.subscription_id,
            "SELECT \"id\", \"price\", \"status\" FROM orders WHERE lower(status) = $1",
        ),
        (
            whole.subscription_id,
            "SELECT \"id\", \"price\", \"status\" FROM orders WHERE lower(status) = $1 \
             AND id IN (SELECT id FROM managers)",
        ),
    ];
    for (subscription_id, sql) in expected {
        let restored = report
            .restored
            .iter()
            .find(|read| read.subscription_id == subscription_id)
            .expect("registered read restores");
        let query = match &restored.tier {
            Tier::Scalar { query, .. }
            | Tier::KeyedRows { query, .. }
            | Tier::WholeRows { query, .. } => query,
            other => panic!("expected fixed read tier, got {other:?}"),
        };
        assert_eq!(query.sql(), sql);
        assert_eq!(query.binds(), std::slice::from_ref(&bind));
    }
}

/// A restored answer knows nothing yet, so its first change asks for a read
/// rather than reporting a value it never had.
#[test]
fn a_restored_answer_asks_before_it_answers() {
    let (report, engine) = save_then_restore(DDL);
    let extreme = report
        .restored
        .iter()
        .find(|r| matches!(r.tier, Tier::Scalar { .. }))
        .expect("the extreme came back");

    let table =
        catalog_helpers::table_id::<Postgres, _>(&catalog(DDL), "orders").expect("orders resolves");
    let event = TestEvent::<Pg18>::insert(
        table,
        vec![
            subql::backend::Value::Int(1),
            subql::backend::Value::Float(5.0),
            subql::backend::Value::String("paid".into()),
        ],
    )
    .with_pk_columns([0u16]);

    let mut engine = engine;
    let notifications = engine.dispatch(&event).expect("dispatch");

    assert!(
        notifications.scalar_updates().is_empty(),
        "a restored answer has no value to report, got {:?}",
        notifications.scalar_updates()
    );
    assert!(
        notifications
            .triggers()
            .iter()
            .any(|t| t.subscription_id == extreme.subscription_id),
        "it asks for the read that fills it in"
    );
}

/// A column added to `orders` drops the answers reading it, and says which
/// table moved. Nothing else is disturbed.
#[test]
fn an_answer_whose_table_moved_is_dropped_and_named() {
    let (report, engine) = save_then_restore(WIDER_DDL);

    assert!(
        report.restored.is_empty(),
        "both answers read `orders`, so neither fits the new shape"
    );
    assert_eq!(engine.reread_count(), 0, "and neither is live");

    let table = catalog_helpers::table_id::<Postgres, _>(&catalog(WIDER_DDL), "orders")
        .expect("orders resolves");
    let mut dropped: Vec<u64> = report.dropped.iter().map(|d| d.subscription_id).collect();
    dropped.sort_unstable();
    assert_eq!(dropped, vec![1, 2]);
    for entry in &report.dropped {
        assert_eq!(
            entry.reason,
            DropReason::TableChanged { table_id: table },
            "the reason names the table that moved"
        );
        assert!(
            entry.sql == EXTREME || entry.sql == KEYED,
            "and carries the statement, so a caller can register it again"
        );
    }
}

/// Ending an answer by id ends it, whichever registry holds it.
///
/// One counter hands out ids for the answers the engine maintains and the
/// answers a read serves alike, so an id names one answer and a caller
/// holding it has no way to know which registry took it. A removal that
/// reports `false` is saying no such answer exists, which for a live one
/// is the opposite of the truth.
#[test]
fn ending_a_read_answer_by_id_reports_the_truth() {
    let dir = tempfile::tempdir().expect("temp dir");
    let mut engine = Engine::with_storage(catalog(DDL), dir.path().to_path_buf())
        .expect("open store")
        .into_parts()
        .0;
    let answer = engine
        .register(SubscriptionRequest::new(1u64, EXTREME))
        .expect("the extreme registers")
        .subscription_id;
    assert_eq!(engine.reread_count(), 1);

    assert!(
        engine.unregister_subscription(answer),
        "the answer existed, so ending it succeeded"
    );
    assert_eq!(engine.reread_count(), 0, "and it is gone");
    assert!(
        !engine.unregister_subscription(answer),
        "the second ending finds nothing, which is what false means"
    );
}
