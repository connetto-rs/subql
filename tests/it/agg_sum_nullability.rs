//! `SUM` returns `NULL` when no rows contribute a value.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, AggregateInstallError, AggregateValueUpdate, DefaultIds,
    NumericValue, PgLsn, SubscriptionEngine, SubscriptionRequest, TableId,
};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, amount INT, status TEXT);";
const SUM: &str = "SELECT SUM(amount) FROM orders WHERE status = 'paid'";

type Event = TestEvent<Pg18, PgLsn>;
type Engine = SubscriptionEngine<Event, DefaultIds>;

/// An engine holding one seeded `SUM` subscription, seeded from the
/// component row `[sum, count]` the bootstrap projects.
fn seeded(sum: Value<Postgres>, count: i64) -> (Engine, TableId, u64, AggValue) {
    let database = crate::common::catalog(DDL);
    let orders = catalog_helpers::table_id::<Postgres>(&database, "orders").unwrap();

    let mut engine: Engine = SubscriptionEngine::new(database);
    let subscription = engine
        .register(SubscriptionRequest::new(7, SUM))
        .unwrap()
        .subscription_id;
    let value = install(&mut engine, subscription, vec![sum, Value::Int(count)]).unwrap();
    (engine, orders, subscription, value)
}

fn install(
    engine: &mut Engine,
    subscription: u64,
    row: Vec<Value<Postgres>>,
) -> Result<AggValue, AggregateInstallError> {
    subql::Install::install(
        engine,
        subscription,
        subql::AggregateSeedInstall {
            rows: vec![row],
            fence: Some(PgLsn(10)),
        },
    )
    .map(|updates| folded(&updates))
}

fn folded(updates: &[AggregateValueUpdate<DefaultIds>]) -> AggValue {
    assert_eq!(updates.len(), 1, "an ungrouped total reports one value");
    updates[0].folded_value().expect("the total is set")
}

/// The same order leaving the table.
fn deleted(orders: TableId, id: i64, amount: Value<Postgres>, lsn: u64) -> Event {
    TestEvent::delete(
        orders,
        vec![Value::Int(id), amount, Value::String("paid".into())],
    )
    .with_pk_columns([0u16])
    .with_checkpoint(PgLsn(lsn))
}

/// Removing a zero-valued row is reported for the same reason, in the
/// other direction.
#[test]
fn removing_a_zero_valued_row_empties_the_sum() {
    let (mut engine, orders, _subscription, value) = seeded(Value::Null, 0);
    assert_eq!(value, AggValue::Sum(None));
    let inserted = |id, amount, position| {
        TestEvent::insert(
            orders,
            vec![Value::Int(id), amount, Value::String("paid".into())],
        )
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(position))
    };
    assert!(engine
        .aggregate_updates(&inserted(2, Value::Null, 11))
        .unwrap()
        .updates
        .is_empty());
    assert_eq!(
        folded(
            &engine
                .aggregate_updates(&inserted(1, Value::Int(0), 12))
                .unwrap()
        ),
        AggValue::Sum(Some(NumericValue::Integer(0)))
    );

    let updates = engine
        .aggregate_updates(&deleted(orders, 1, Value::Int(0), 20))
        .unwrap();
    assert_eq!(
        folded(&updates),
        AggValue::Sum(None),
        "the last contributor left, so the sum is NULL again"
    );
    assert!(engine
        .aggregate_updates(&deleted(orders, 2, Value::Null, 30))
        .unwrap()
        .updates
        .is_empty());
}
