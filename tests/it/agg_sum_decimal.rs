//! `NUMERIC` aggregates fold changes after their seed.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, DefaultIds, NumericValue, PgLsn, SubscriptionEngine,
    SubscriptionRequest, TableId, Tier,
};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, amount NUMERIC, \
                   whole INT, approx DOUBLE PRECISION)";

type Event = TestEvent<Pg18, PgLsn>;
type Engine = SubscriptionEngine<Event, DefaultIds>;

/// Register `sql`, assert the engine serves it in process, and seed it
/// empty so that every number the test sees came from a fold.
fn served(sql: &str, components: Vec<Value<Postgres>>) -> (Engine, TableId) {
    let database = crate::common::catalog(DDL);
    let table = catalog_helpers::table_id::<Postgres>(&database, "t").unwrap();

    let mut engine: Engine = SubscriptionEngine::new(database);
    let registered = engine
        .register(SubscriptionRequest::new(7, sql))
        .expect("the aggregate registers");
    assert!(
        matches!(registered.tier, Tier::InProcess(_)),
        "`{sql}` is served in process, got {:?}",
        registered.tier
    );
    assert!(
        registered.not_served_because.is_none(),
        "`{sql}` is served, so it carries no reason not to be: {:?}",
        registered.not_served_because
    );
    subql::Install::install(
        &mut engine,
        registered.subscription_id,
        subql::AggregateSeedInstall {
            rows: vec![components],
            fence: Some(PgLsn(5)),
        },
    )
    .expect("the empty seed lands");
    (engine, table)
}

/// `(id, amount, whole, approx)`.
fn row(identifier: i64, amount: Value<Postgres>) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(identifier),
        amount,
        Value::Int(1),
        Value::Float(1.0),
    ]
}

fn inserted(
    engine: &mut Engine,
    table: TableId,
    amount: Value<Postgres>,
    lsn: u64,
) -> Option<AggValue> {
    let event = TestEvent::insert(table, row(i64::try_from(lsn).unwrap(), amount))
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(lsn));
    engine
        .aggregate_updates(&event)
        .expect("the event folds")
        .updates
        .first()
        .and_then(subql::AggregateValueUpdate::folded_value)
}

fn decimal(text: &str) -> Value<Postgres> {
    Value::Decimal(crate::common::decimal(text))
}

/// The folded cell keeps every digit it carried, not the nearest double.
///
/// `9007199254740993.25` is unrepresentable in `f64`, which would answer
/// `9007199254740992`, so this separates "the decimal reaches the fold"
/// from "the decimal reaches the fold intact".
#[test]
fn a_decimal_row_folds_exactly() {
    let (mut engine, table) = served(
        "SELECT SUM(amount) FROM t",
        vec![Value::Null, Value::Int(0)],
    );
    assert_eq!(
        inserted(&mut engine, table, decimal("9007199254740993.25"), 10),
        Some(AggValue::Sum(Some(NumericValue::Decimal(
            "9007199254740993.25".parse().expect("decimal result")
        )))),
        "the cell is added as itself rather than through a double"
    );
    assert_eq!(
        inserted(&mut engine, table, decimal("0.75"), 20),
        Some(AggValue::Sum(Some(NumericValue::Decimal(
            "9007199254740994.00".parse().expect("decimal result")
        )))),
    );
}

/// A column type registration refuses is refused at registration, with the
/// reason on the registration, rather than being served and then skipped.
#[test]
fn an_unfoldable_column_is_refused_rather_than_ignored() {
    let database = crate::common::catalog("CREATE TABLE u (id INT PRIMARY KEY, label TEXT)");
    let mut engine: Engine = SubscriptionEngine::new(database);
    let registered = engine
        .register(SubscriptionRequest::new(7, "SELECT SUM(label) FROM u"))
        .expect("it registers on a re-read tier");
    assert!(
        matches!(
            registered.not_served_because,
            Some(subql::NotServed::UnfoldableAggregate { .. })
        ),
        "expected a typed reason naming the column, got {:?}",
        registered.not_served_because
    );
}
