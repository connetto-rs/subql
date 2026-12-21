//! The engine reached through its traits, and the rotation boundary.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;

use subql::backend::Postgres;
use subql::testing::TestEvent;
use subql::{catalog_helpers, DurableShardMerge, SubscriptionRequest};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT);";
const FILTER: &str = "SELECT * FROM orders WHERE status = 'paid'";

use crate::common::store::TempStore;

fn catalog() -> ParserDB {
    ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("parse DDL")
}

fn orders() -> subql::TableId {
    catalog_helpers::table_id::<Postgres, _>(&catalog(), "orders").expect("orders")
}

/// Merging through the trait starts and completes a job.
#[test]
fn the_merge_trait_runs_a_merge() {
    let store = TempStore::new();
    let path = store.path();
    let mut engine = store.open(catalog());
    let answer = engine
        .register(SubscriptionRequest::new(1u64, FILTER))
        .expect("registers")
        .subscription_id;
    engine.snapshot_table(orders()).expect("write the shard");
    let shard = path.join(format!("table_{}.shard", orders()));

    let before = engine.active_merge_jobs();
    let job = DurableShardMerge::merge_shards_background(&mut engine, orders(), &[shard])
        .expect("the trait starts a merge");
    let outstanding = engine.active_merge_jobs();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut report = None;
    while std::time::Instant::now() < deadline {
        report = DurableShardMerge::try_complete_merge(&mut engine, job).expect("the trait polls");
        if report.is_some() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let report = report.expect("the trait completes the merge rather than polling forever");
    assert_eq!(
        (before, outstanding, engine.active_merge_jobs()),
        (0, 1, 0),
        "none before, one while it runs, none once it is swapped in"
    );
    assert_eq!(report.input_shards, 1, "the shard it was given");
    assert_eq!(report.output_predicates, 1, "carrying the one predicate");
    assert_eq!(report.output_bindings, 1, "and the one binding");

    // The swap put a rebuilt partition in place of the live one, so the
    // answer still has to be there and still has to match. A completion
    // that reported success without rebuilding leaves this passing only
    // by accident, which is why the report above is checked as well.
    assert_eq!(
        engine.subscription_count(),
        1,
        "the answer survived the swap"
    );
    let notified = engine
        .consumers(
            &TestEvent::insert(
                orders(),
                vec![
                    subql::backend::Value::Int(1),
                    subql::backend::Value::Float(5.0),
                    subql::backend::Value::String("paid".into()),
                ],
            )
            .with_pk_columns([0u16]),
        )
        .expect("the event dispatches");
    assert_eq!(
        notified.inserted(),
        &[1],
        "and the rebuilt partition still routes to it"
    );
    assert!(
        engine.unregister_subscription(answer),
        "the rebuilt state knows the answer by its own id"
    );
}
