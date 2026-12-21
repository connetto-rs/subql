//! Updates with missing old cells preserve unanswered and unchanged-column semantics.

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, ConsumerNotifications, DefaultIds, SubscriptionEngine, SubscriptionRequest,
};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)";

fn row(id: i64, a: Value<Postgres>, b: Value<Postgres>) -> Vec<Value<Postgres>> {
    vec![Value::Int(id), a, b]
}

/// Register `a = 0` and apply one update of `old` to `new`, `changed` naming
/// the columns the event lists as changed.
fn update(
    old: Vec<Value<Postgres>>,
    new: Vec<Value<Postgres>>,
    changed: &[u16],
) -> ConsumerNotifications<DefaultIds, subql::NoCheckpoint, Pg18> {
    let database = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("DDL parses");
    let table = catalog_helpers::table_id::<Postgres, _>(&database, "t").expect("t resolves");
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database);
    let registered = engine
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT * FROM t WHERE a = 0",
        ))
        .expect("the filter registers");
    assert!(
        registered.not_served_because.is_none(),
        "the filter is served in process"
    );
    engine
        .consumers(
            &TestEvent::update(table, old, new)
                .with_pk_columns([0u16])
                .with_changed_columns(changed.iter().copied()),
        )
        .expect("dispatch succeeds")
}

fn unanswered(
    notifications: &ConsumerNotifications<DefaultIds, subql::NoCheckpoint, Pg18>,
) -> Vec<u64> {
    notifications
        .unanswered()
        .iter()
        .map(|cell| cell.consumer_id)
        .collect()
}

/// The same update over a row the filter keeps. `a` holds its new value in
/// the old row too, so the row was already in the answer and is updated.
#[test]
fn an_unchanged_matching_row_is_updated_rather_than_inserted() {
    let notifications = update(
        row(5, Value::Missing, Value::Int(1)),
        row(5, Value::Int(0), Value::Int(2)),
        &[2],
    );
    assert_eq!(notifications.updated(), [1]);
    assert_eq!(notifications.inserted(), &[] as &[u64]);
    assert_eq!(unanswered(&notifications), [] as [u64; 0]);
}
