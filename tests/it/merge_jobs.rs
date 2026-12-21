//! A background merge is reachable for as long as it is outstanding.
#![allow(clippy::unwrap_used)]

use subql::PgDieselDatabase;

use subql::backend::{Pg18, Postgres};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT);\
     CREATE TABLE customers (id INT PRIMARY KEY, name TEXT);";

use crate::common::store::TempStore;

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

fn catalog() -> PgDieselDatabase {
    crate::common::catalog(DDL)
}

/// An engine with one shard file on disk, and the path to it.
fn engine_with_a_shard() -> (TempStore, Engine, std::path::PathBuf) {
    let store = TempStore::new();
    let path = store.path();
    let mut engine = store.open(catalog());
    let orders = catalog_helpers::table_id::<Postgres>(&catalog(), "orders").expect("orders");
    engine
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT * FROM orders WHERE status = 'paid'",
        ))
        .expect("the filter registers");
    engine.snapshot_table(orders).expect("write the shard");
    let shard = path.join(format!("table_{orders}.shard"));
    assert!(shard.exists(), "the snapshot wrote {}", shard.display());
    (store, engine, shard)
}

/// A merge that fails does not take the applied ones with it.
///
/// Swapping a merged shard into the live partition cannot be undone, and
/// the job is gone from the manager once it is, so a report lost to a later
/// failure is lost for good.
#[test]
fn a_failed_merge_keeps_the_reports_of_the_merges_already_applied() {
    {
        let (dir, mut engine, shard) = engine_with_a_shard();
        let orders = catalog_helpers::table_id::<Postgres>(&catalog(), "orders").expect("orders");

        let corrupt = dir.path().join("corrupt.shard");
        std::fs::write(&corrupt, b"not a shard at all").expect("write the corrupt shard");

        let good = engine
            .merge_shards_background(orders, &[shard])
            .expect("the first merge starts");
        let bad = engine
            .merge_shards_background(orders, &[corrupt])
            .expect("the second merge starts");
        assert!(good < bad, "the drain runs in job order");
        for job in [good, bad] {
            assert!(engine
                .wait_for_merge(job, std::time::Duration::from_secs(10))
                .unwrap());
        }
        let error = engine
            .complete_ready_merges()
            .expect_err("both merges are ready by now, and the corrupt one fails");
        assert_eq!(
            error.applied.len(),
            1,
            "the merge applied before the failure is still reported"
        );
        assert!(
            engine.pending_merges().is_empty(),
            "both jobs are done with, one applied and one failed"
        );
    }

    {
        let (_dir, mut engine, shard) = engine_with_a_shard();

        let _ = engine
            .merge_shards_background(
                catalog_helpers::table_id::<Postgres>(&catalog(), "orders").expect("orders"),
                &[shard],
            )
            .expect("the merge starts");
        assert_eq!(
            engine.pending_merges().len(),
            1,
            "the merge is outstanding and nameable"
        );

        for job in engine.pending_merges() {
            assert!(engine
                .wait_for_merge(job, std::time::Duration::from_secs(10))
                .unwrap());
        }
        let reports = engine.complete_ready_merges().expect("the drain runs");

        assert_eq!(reports.len(), 1, "the dropped merge is swapped in");
        assert!(
            engine.pending_merges().is_empty(),
            "nothing is left outstanding"
        );
    }
}

/// A merge that would drop a live answer is refused, not applied.
///
/// A merge reads a shard from disk in the background while the engine
/// keeps registering. Swapping its payload into the live partition
/// cannot be undone, so a payload that does not carry every answer the
/// partition currently holds would silently unsubscribe whoever
/// registered while the merge was running.
#[test]
fn a_merge_missing_a_live_answer_is_refused() {
    let (_store, mut engine, shard) = engine_with_a_shard();
    let orders = catalog_helpers::table_id::<Postgres>(&catalog(), "orders").expect("orders");

    let _ = engine
        .merge_shards_background(orders, &[shard])
        .expect("the merge starts");

    // Registered after the merge read its input, so the payload coming
    // back cannot know about it.
    engine
        .register(SubscriptionRequest::new(
            2u64,
            "SELECT * FROM orders WHERE status = 'shipped'",
        ))
        .expect("the late answer registers");

    for job in engine.pending_merges() {
        assert!(engine
            .wait_for_merge(job, std::time::Duration::from_secs(10))
            .unwrap());
    }
    let outcome = engine.complete_ready_merges();

    let Err(error) = outcome else {
        panic!("the merge was applied, dropping a live answer: {outcome:?}");
    };
    assert!(
        format!("{error}").contains("missing live subscriptions"),
        "refused for the right reason, got {error}"
    );
    assert_eq!(
        engine.subscription_count(),
        2,
        "and both answers are still registered"
    );
}

/// Applying a merge keeps the other tables' answers on their shards.
///
/// Completing a merge rebuilds the engine's map from answer to table,
/// which every table shares. The map is what tells a later removal which
/// table to write back, so rebuilding it for the merged table has to
/// spare the rows belonging to the others. Losing them costs no answer
/// immediately, and surfaces on the next restart as an answer that was
/// ended coming back.
#[test]
fn a_merge_on_one_table_keeps_the_answers_on_another() {
    let (store, mut engine, shard) = engine_with_a_shard();
    let orders = catalog_helpers::table_id::<Postgres>(&catalog(), "orders").expect("orders");
    let customers =
        catalog_helpers::table_id::<Postgres>(&catalog(), "customers").expect("customers");

    let elsewhere = engine
        .register(SubscriptionRequest::new(
            7u64,
            "SELECT * FROM customers WHERE id = 1",
        ))
        .expect("the answer on the other table registers")
        .subscription_id;
    engine
        .snapshot_table(customers)
        .expect("the other table reaches disk");

    let _ = engine
        .merge_shards_background(orders, &[shard])
        .expect("the merge starts");
    for job in engine.pending_merges() {
        assert!(engine
            .wait_for_merge(job, std::time::Duration::from_secs(10))
            .unwrap());
    }
    let reports = engine.complete_ready_merges().expect("the drain runs");
    assert_ne!(reports, []);

    assert!(
        engine.unregister_subscription(elsewhere),
        "the answer on the untouched table ends"
    );
    drop(engine);

    let reopened = store.open(catalog());
    assert_eq!(
        reopened.subscription_count(),
        1,
        "only the merged table's answer comes back, not the ended one"
    );
}
