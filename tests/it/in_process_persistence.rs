//! Statements of the answers the engine maintains itself, across a restart.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::Postgres;
use subql::testing::TestEvent;
use subql::{catalog_helpers, SubscriptionRequest};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT);\
                   CREATE TABLE invoices (id INT PRIMARY KEY, state TEXT);";

use crate::common::store::{StoredEngine, TempStore};

fn catalog() -> ParserDB {
    ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("parse DDL")
}

fn table(name: &str) -> subql::TableId {
    catalog_helpers::table_id::<Postgres, _>(&catalog(), name).expect("the table exists")
}

/// A registration that snapshots itself saves its own statement.
///
/// Under `DurabilityMode::Required` the registration snapshots the table
/// before it returns, so the statement has to be kept before that snapshot
/// rather than after the call. Kept after, the snapshot writes every
/// statement except the one that caused it.
#[test]
fn a_registration_that_forces_a_snapshot_saves_its_own_statement() {
    let store = TempStore::new();
    let mut engine = store.open(catalog());
    engine.set_durability_mode(subql::DurabilityMode::Required);
    // Rotation is what makes a registration snapshot, and this makes the
    // first one rotate.
    engine.set_rotation_threshold(0);
    engine
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT * FROM orders WHERE status = 'paid'",
        ))
        .expect("the filter registers");
    // No snapshot by hand: the durability mode is what writes.
    drop(engine);

    let restored = StoredEngine::with_storage(catalog(), store.path()).expect("reopen");
    assert_eq!(
        restored.reads().in_process.len(),
        1,
        "the registration that forced the snapshot is in it"
    );
}

/// A statement whose predicate was never saved does not come back.
///
/// The reads file covers every subscription while a shard covers one
/// table, so snapshotting one table writes statements for answers whose
/// predicates are not on disk. Reporting those would tell a caller an
/// answer came back when nothing answers.
#[test]
fn a_statement_without_its_predicate_is_not_reported() {
    let store = TempStore::new();
    let mut engine = store.open(catalog());
    let on_orders = engine
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT * FROM orders WHERE status = 'paid'",
        ))
        .expect("the orders filter registers")
        .subscription_id;
    engine
        .register(SubscriptionRequest::new(
            2u64,
            "SELECT * FROM invoices WHERE state = 'open'",
        ))
        .expect("the invoices filter registers");

    // Only one table's predicates reach disk.
    engine.snapshot_table(table("orders")).expect("snapshot");
    drop(engine);

    let restored = StoredEngine::with_storage(catalog(), store.path()).expect("reopen");
    let reported: Vec<u64> = restored
        .reads()
        .in_process
        .iter()
        .map(|answer| answer.subscription_id)
        .collect();
    assert_eq!(
        reported,
        vec![on_orders],
        "only the answer whose predicate came back is reported"
    );
}

/// Ending a session ends its answers on disk too.
///
/// A session's answers go through the same removal as any other, but the
/// tables they were on are collected as the loop runs, and a collection
/// that never fills leaves every shard naming answers the session took
/// with it.
#[test]
fn ending_a_session_stops_its_answers_coming_back() {
    let store = TempStore::new();
    let mut engine = store.open(catalog());
    engine
        .register(
            SubscriptionRequest::new(1u64, "SELECT * FROM orders WHERE status = 'paid'")
                .scope(subql::SubscriptionScope::Session(7)),
        )
        .expect("the session's filter registers");
    engine
        .register(
            SubscriptionRequest::new(2u64, "SELECT MIN(price) FROM orders")
                .scope(subql::SubscriptionScope::Session(7)),
        )
        .expect("the session's read answer registers");
    engine.snapshot_table(table("orders")).expect("snapshot");

    let report = engine.unregister_session(7);
    assert_eq!(report.removed_bindings, 1, "the session held one answer");
    assert_eq!(report.removed_predicates, 1, "whose predicate went with it");
    assert_eq!(report.removed_consumers, 1, "as did its consumer");
    assert_eq!(report.removed_reads, 1, "and one answer a read served");
    drop(engine);

    let (mut restored, reads) = store.open_reporting(catalog());
    assert_eq!(
        restored.subscription_count(),
        0,
        "the session's maintained answer does not come back"
    );
    assert!(
        reads.restored.is_empty(),
        "nor the one a read served, got {:?}",
        reads.restored
    );
    assert_eq!(
        restored.reread_count(),
        0,
        "and the read registry is empty, not merely unreported"
    );
    let notified = restored
        .consumers(&TestEvent::insert(
            table("orders"),
            vec![
                subql::backend::Value::Int(1),
                subql::backend::Value::Float(5.0),
                subql::backend::Value::String("paid".into()),
            ],
        ))
        .expect("the event dispatches");
    assert!(
        notified.inserted().is_empty(),
        "and nobody is notified for it, got {:?}",
        notified.inserted()
    );
}

/// Under `Required`, a batch that cannot be written is not registered.
///
/// The mode is a promise that a registration the caller is told
/// succeeded is on disk. When the write fails before anything is
/// committed, keeping the answers in memory breaks that promise in the
/// direction that matters, since the caller holds ids for answers a
/// restart will not bring back.
#[test]
fn a_batch_that_cannot_be_written_is_rolled_back() {
    let store = TempStore::new();
    let path = store.path();
    let mut engine = store.open(catalog());
    engine.set_durability_mode(subql::DurabilityMode::Required);
    engine.set_rotation_threshold(0);

    // The store's directory is gone, so every write into it fails. The
    // premise is asserted rather than assumed, because a fault that
    // silently does not happen leaves a test that proves nothing.
    std::fs::remove_dir_all(&path).expect("remove the store directory");
    assert!(
        engine.snapshot_table(table("orders")).is_err(),
        "the fixture has to make writing fail to test what happens when it does"
    );

    let results = engine.register_batch(vec![
        SubscriptionRequest::new(1u64, "SELECT * FROM orders WHERE status = 'paid'"),
        SubscriptionRequest::new(2u64, "SELECT * FROM orders WHERE status = 'shipped'"),
    ]);

    assert!(
        results.iter().all(std::result::Result::is_err),
        "every answer in the batch is refused, got {results:?}"
    );
    assert_eq!(
        engine.subscription_count(),
        0,
        "and none of them is left registered behind the refusal"
    );
}

/// A column subset comes back from its shard still tracking its columns, and
/// registering the same request again finds the restored subscription.
#[test]
fn a_column_subset_comes_back_tracking_its_columns() {
    let store = TempStore::new();
    let mut engine = store.open(catalog());
    let request = || {
        SubscriptionRequest::new(1u64, "SELECT id, status FROM orders").tracked_columns(["price"])
    };
    let registered = engine.register(request()).expect("the subset registers");
    engine.snapshot_table(table("orders")).expect("snapshot");
    drop(engine);

    let mut restored = store.open(catalog());
    let row = |price: f64| {
        vec![
            subql::backend::Value::Int(1),
            subql::backend::Value::Float(price),
            subql::backend::Value::String("paid".into()),
        ]
    };
    let repriced = restored
        .consumers(&TestEvent::update(table("orders"), row(1.0), row(2.0)))
        .expect("dispatch");
    assert_eq!(repriced.updated(), [1u64], "the price is tracked");
    assert_eq!(
        restored
            .register(request())
            .expect("registers again")
            .subscription_id,
        registered.subscription_id
    );
}
