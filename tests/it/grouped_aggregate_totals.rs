//! Grouped aggregates keep one running value per encoded group, remove a group
//! when its source-row count reaches zero, and install every seed row at once.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    AggValue, AggregateSeedInstall, AggregateValueChange, DefaultIds, Install, PgLsn,
    SubscriptionEngine, SubscriptionRequest, TableId,
};

use crate::common::postgres_engine;

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT, status TEXT);";

type Event = TestEvent<Pg18, PgLsn>;
type Engine = SubscriptionEngine<Event, DefaultIds, ParserDB>;

fn register(engine: &mut Engine) -> u64 {
    engine
        .register(SubscriptionRequest::new(
            7u64,
            "SELECT region, COUNT(*) FROM orders GROUP BY region",
        ))
        .expect("grouped count registers")
        .subscription_id
}

fn row(id: i64, region: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(id),
        Value::String(region.into()),
        Value::Int(1),
        Value::String("paid".into()),
    ]
}

fn insert(table: TableId, id: i64, region: &str, lsn: u64) -> Event {
    TestEvent::insert(table, row(id, region))
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(lsn))
}

fn delete(table: TableId, id: i64, region: &str, lsn: u64) -> Event {
    TestEvent::delete(table, row(id, region))
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(lsn))
}

fn seed(
    engine: &mut Engine,
    subscription: u64,
    rows: Vec<Vec<Value<Postgres>>>,
    fence: Option<PgLsn>,
) -> Vec<subql::AggregateValueUpdate<DefaultIds>> {
    Install::install(engine, subscription, AggregateSeedInstall { rows, fence })
        .expect("all grouped seed rows install together")
        .updates
}

fn one(
    updates: &[subql::AggregateValueUpdate<DefaultIds>],
) -> &subql::AggregateValueUpdate<DefaultIds> {
    assert_eq!(
        updates.len(),
        1,
        "expected one changed group, got {updates:?}"
    );
    &updates[0]
}

#[test]
fn a_group_that_empties_is_removed_and_comes_back_under_the_same_key() {
    let (mut engine, orders) = postgres_engine(DDL);
    let subscription = register(&mut engine);
    let opening = seed(
        &mut engine,
        subscription,
        vec![vec![
            Value::String("north".into()),
            Value::Int(1),
            Value::Int(1),
        ]],
        None,
    );
    let north_group = one(&opening)
        .group
        .as_ref()
        .expect("grouped update carries identity");
    assert_eq!(north_group.values, vec![Value::String("north".into())]);
    let north = north_group.key.clone();
    assert_eq!(
        one(&opening).change,
        AggregateValueChange::Set(subql::AggregateResultValue::Folded(AggValue::CountStar(1)))
    );

    let removed = engine
        .aggregate_updates(&delete(orders, 1, "north", 10))
        .expect("delete folds");
    assert_eq!(
        one(&removed).group.as_ref().map(|group| &group.key),
        Some(&north)
    );
    assert_eq!(one(&removed).change, AggregateValueChange::Remove);
    assert_eq!(
        one(&removed)
            .group
            .as_ref()
            .map(|group| group.values.as_slice()),
        Some([Value::String("north".into())].as_slice())
    );

    let returned = engine
        .aggregate_updates(&insert(orders, 2, "north", 20))
        .expect("insert folds");
    assert_eq!(
        one(&returned).group.as_ref().map(|group| &group.key),
        Some(&north)
    );
    assert_eq!(
        one(&returned)
            .group
            .as_ref()
            .map(|group| group.values.as_slice()),
        Some([Value::String("north".into())].as_slice())
    );
    assert_eq!(
        one(&returned).change,
        AggregateValueChange::Set(subql::AggregateResultValue::Folded(AggValue::CountStar(1)))
    );
}

#[test]
fn empty_and_refill_during_the_seed_read_uses_position_and_row_count_together() {
    let (mut engine, orders) = postgres_engine(DDL);
    let subscription = register(&mut engine);

    // The read is taken at 25. It already contains the south insert at 20 and
    // sees north empty after its delete at 21. North is refilled at 30, after
    // the read. Replaying the already-read south insert would make its count
    // two, so this checks the position comparison and row-count path together.
    assert!(engine
        .aggregate_updates(&insert(orders, 3, "south", 20))
        .expect("south insert queues")
        .is_empty());
    assert!(engine
        .aggregate_updates(&delete(orders, 1, "north", 21))
        .expect("north delete queues")
        .is_empty());
    assert!(engine
        .aggregate_updates(&insert(orders, 2, "north", 30))
        .expect("north insert queues")
        .is_empty());

    let opening = seed(
        &mut engine,
        subscription,
        vec![vec![
            Value::String("south".into()),
            Value::Int(1),
            Value::Int(1),
        ]],
        Some(PgLsn(25)),
    );
    assert_eq!(opening.len(), 2, "south from the read, north after it");
    assert!(
        opening.iter().all(|update| {
            update.change
                == AggregateValueChange::Set(subql::AggregateResultValue::Folded(
                    AggValue::CountStar(1),
                ))
        }),
        "an already-read insert must not be counted twice: {opening:?}"
    );

    let removed = engine
        .aggregate_updates(&delete(orders, 2, "north", 40))
        .expect("delete folds");
    assert_eq!(one(&removed).change, AggregateValueChange::Remove);
}

#[test]
fn a_grouped_query_naming_a_missing_column_is_refused_with_its_name() {
    for sql in [
        "SELECT region, COUNT(*) FROM orders GROUP BY nope",
        "SELECT nope, COUNT(*) FROM orders GROUP BY region",
        "SELECT nope, MIN(amount) FROM orders GROUP BY region",
    ] {
        let (mut engine, orders): (Engine, _) = postgres_engine(DDL);
        let error = engine
            .register(SubscriptionRequest::new(7u64, sql))
            .expect_err(sql);
        assert!(
            matches!(
                &error,
                subql::RegisterError::UnknownColumn { table_id, column }
                    if *table_id == orders && column == "nope"
            ),
            "{sql}: {error:?}"
        );
    }
}
