//! Aggregate maintenance restored from the store across a restart.
//!
//! The shards bring an aggregate's bindings back live, so the restarted
//! engine still folds events against it and a stop condition still changes
//! its tier. The registration metadata that change reads has to come back
//! with the store, or the first event the stream cannot answer fails the
//! dispatch.
#![expect(
    clippy::unwrap_used,
    reason = "a setup step that fails leaves nothing for the test to say"
)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggregateSeedInstall, DefaultIds, Install, MaintenanceStopReason,
    SubscriptionEngine, SubscriptionRequest, TableId,
};

type Event = TestEvent<Postgres>;
type Engine = SubscriptionEngine<Event, DefaultIds, ParserDB>;

const DDL: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)";
const AGGREGATE_SQL: &str = "SELECT COUNT(*) FROM t WHERE a > 1";

/// The parsed catalog and the table id its one table resolves to.
fn catalog() -> (ParserDB, TableId) {
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    let table = catalog_helpers::table_id::<Postgres, _>(&catalog, "t").unwrap();
    (catalog, table)
}

#[test]
fn a_restored_aggregate_transitions_when_the_stream_cannot_answer() {
    let store = tempfile::tempdir().unwrap();
    let (first_catalog, table) = catalog();

    // Register the aggregate against the store, seed it from its own
    // numbers, and put the shard and the reads file on disk before the
    // restart.
    let mut first = Engine::with_storage(
        first_catalog,
        PostgreSqlDialect {},
        store.path().to_path_buf(),
    )
    .unwrap()
    .into_parts()
    .0;
    first.set_rotation_threshold(0);
    let registered = first
        .register(SubscriptionRequest::new(1u64, AGGREGATE_SQL))
        .unwrap();
    let subscription = registered.subscription_id;
    Install::install(
        &mut first,
        subscription,
        AggregateSeedInstall {
            rows: vec![vec![Value::Int(2)]],
            fence: None,
        },
    )
    .unwrap();
    first.snapshot_table(table).unwrap();
    drop(first);

    // The restart brings the bindings back. The first UPDATE whose old
    // image is missing omits the column the filter reads, so maintenance
    // stops and the tier must change to a read.
    let (second_catalog, _) = catalog();
    let restored = Engine::with_storage(
        second_catalog,
        PostgreSqlDialect {},
        store.path().to_path_buf(),
    )
    .unwrap();
    let (mut restarted, _) = restored.into_parts();
    restarted.set_rotation_threshold(0);
    let event = TestEvent::update(table, Vec::new(), vec![Value::Int(1), Value::Int(0)])
        .with_pk_columns([0u16])
        .with_changed_columns([1u16]);
    let settled = restarted.dispatch(&event).unwrap_or_else(|error| {
        panic!("the restored aggregate changes tier after the restart {error}")
    });
    assert!(
        settled.transitions().iter().any(|transition| {
            transition.subscription_id == subscription
                && matches!(
                    transition.reason,
                    MaintenanceStopReason::MissingOldRow { .. }
                )
        }),
        "the stop changes the restored aggregate's tier"
    );
}
