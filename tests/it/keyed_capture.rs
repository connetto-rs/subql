//! Keyed subscriptions retain their bound query when a change has no readable key.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    DefaultIds, Install, MaintenanceStopReason, SubscriptionEngine, SubscriptionRequest, Tier,
    TierKind, WholeRowsInstall,
};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, status TEXT);";

fn row(id: i64, status: &str) -> Vec<Value<Postgres>> {
    vec![Value::Int(id), Value::String(status.into())]
}

#[test]
fn a_change_with_no_readable_key_transitions_to_whole_rows() {
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("catalog");
    let table = subql::catalog_helpers::table_id::<subql::backend::Postgres, _>(&catalog, "orders")
        .expect("orders");
    let mut registry = SubscriptionEngine::<TestEvent<Postgres>, DefaultIds, ParserDB>::new(
        catalog,
        PostgreSqlDialect {},
    );
    let bound_sql = "SELECT * FROM orders WHERE lower(status) = $1";
    let registered = registry
        .register(
            SubscriptionRequest::new(1u64, bound_sql).binds(vec![Value::String("paid".into())]),
        )
        .expect("keyed read registers");
    assert!(matches!(registered.tier, Tier::KeyedRows { .. }));

    let event = TestEvent::<Postgres>::update(table, row(1, "paid"), row(1, "paid"));
    let output = registry.dispatch(&event).expect("transition succeeds");

    assert_eq!(output.transitions().len(), 1);
    let transition = &output.transitions()[0];
    assert_eq!(transition.subscription_id, registered.subscription_id);
    assert_eq!(transition.from, TierKind::KeyedRows);
    assert_eq!(
        transition.reason,
        MaintenanceStopReason::KeyedChangeWithoutKey { table_id: table }
    );
    let Tier::WholeRows { query, .. } = &transition.to else {
        panic!("expected whole-row transition")
    };
    // The keyed read names the catalog's columns instead of the wildcard.
    assert_eq!(
        query.sql(),
        "SELECT \"id\", \"status\" FROM orders WHERE lower(status) = $1"
    );
    assert_eq!(query.binds(), &[Value::String("paid".into())]);
    assert_eq!(
        output.triggers()[0].subscription_id,
        registered.subscription_id
    );
    let installed = Install::install(
        &mut registry,
        registered.subscription_id,
        WholeRowsInstall::<Postgres, subql::NoCheckpoint> {
            generation: 1,
            pages: Vec::new(),
        },
    )
    .expect("the original id now accepts whole-row results");
    assert!(installed.is_empty());
}

#[test]
fn a_column_subset_under_an_evaluable_filter_reads_nothing() {
    const WIDE: &str = "CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, note TEXT)";
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, WIDE).expect("catalog");
    let table = subql::catalog_helpers::table_id::<subql::backend::Postgres, _>(&catalog, "orders")
        .expect("orders");
    let mut engine = SubscriptionEngine::<TestEvent<Postgres>, DefaultIds, ParserDB>::new(
        catalog,
        PostgreSqlDialect {},
    );
    let registered = engine
        .register(SubscriptionRequest::<DefaultIds, Postgres>::new(
            1u64,
            "SELECT id, status FROM orders WHERE status = 'paid'",
        ))
        .expect("registers");
    assert!(
        matches!(registered.tier, Tier::InProcess(_)),
        "{:?}",
        registered.tier
    );
    let cells = |note: &str| {
        vec![
            Value::Int(1),
            Value::String("paid".into()),
            Value::String(note.into()),
        ]
    };
    let applied = engine
        .dispatch(
            &TestEvent::<Postgres>::update(table, cells("a"), cells("b")).with_pk_columns([0u16]),
        )
        .expect("apply");
    assert_eq!(applied.notifications().updated(), &[] as &[u64]);
    assert!(applied.triggers().is_empty());
}
