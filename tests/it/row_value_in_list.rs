//! A row-value `IN` over a list of rows is matched in process when every
//! row is as wide as the tested row and holds literals or binds.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, PgVersion, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, Tier};

/// Register `sql` with two `(quantity, status)` rows bound, then insert one
/// row per pairing of their fields and report which rows matched.
fn matched_rows<V>(ddl: &str, sql: &str) -> Vec<(i64, &'static str)>
where
    V: PgVersion + 'static,
{
    let database = crate::common::catalog(ddl);
    let table = catalog_helpers::table_id::<Postgres<V>>(&database, "orders").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds> =
        SubscriptionEngine::new(database);
    let registered = engine
        .register(SubscriptionRequest::new(1u64, sql).binds(vec![
            Value::Int(3),
            Value::String("seed".into()),
            Value::Int(7),
            Value::String("live".into()),
        ]))
        .unwrap();
    assert!(
        matches!(registered.tier, Tier::InProcess(_)) && registered.not_served_because.is_none(),
        "`{sql}` is matched in process"
    );
    let mut matched = Vec::new();
    for (id, (quantity, status)) in [(3, "seed"), (7, "live"), (3, "live"), (7, "seed")]
        .into_iter()
        .enumerate()
    {
        let event = TestEvent::<V>::insert(
            table,
            vec![
                Value::Int(i64::try_from(id).unwrap()),
                Value::Int(quantity),
                Value::String(status.into()),
            ],
        )
        .with_pk_columns([0u16]);
        if !engine.consumers(&event).unwrap().inserted().is_empty() {
            matched.push((quantity, status));
        }
    }
    matched
}

#[test]
fn a_numbered_bind_list_matches_only_its_rows() {
    assert_eq!(
        matched_rows::<Pg18>(
            "CREATE TABLE orders (id INT PRIMARY KEY, quantity INT, status TEXT);",
            "SELECT * FROM orders WHERE (quantity, status) IN (($1, $2), ($3, $4))",
        ),
        [(3, "seed"), (7, "live")]
    );
    let rows = std::iter::repeat_n("(3, 'seed')", 128)
        .chain(["(7, 'live')"])
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        matched_rows::<Pg18>(
            "CREATE TABLE orders (id INT PRIMARY KEY, quantity INT, status TEXT);",
            &format!("SELECT * FROM orders WHERE (quantity, status) IN ({rows})"),
        ),
        [(3, "seed"), (7, "live")],
    );
    for sql in [
        "SELECT * FROM orders WHERE (quantity, status) IN ((3, 'seed', 1))",
        "SELECT * FROM orders WHERE (quantity, status) IN ((id, 'seed'))",
    ] {
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(crate::common::catalog(
                "CREATE TABLE orders (id INT PRIMARY KEY, quantity INT, status TEXT);",
            ));
        match engine.register(SubscriptionRequest::new(1u64, sql)) {
            Ok(registered) => assert!(!matches!(registered.tier, Tier::InProcess(_)), "{sql}"),
            Err(subql::RegisterError::UnsupportedSql(_)) => {}
            other => panic!("unexpected routing for {sql}, {other:?}"),
        }
    }
}
