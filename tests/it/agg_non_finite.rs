//! PostgreSQL aggregates retain non-finite floating values.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, DefaultIds, NumericValue, PgLsn, SubscriptionEngine,
    SubscriptionRequest, TableId,
};

const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, approx DOUBLE PRECISION)";

/// One change in a stream: a row arriving, or the same row leaving.
#[derive(Clone, Copy)]
enum Change {
    Inserted(f64),
    Deleted(f64),
}

/// Fold `changes` in order against `sql` and answer the value the engine
/// last reported, so a removal can be asked about as well as an arrival.
fn pg_stream(sql: &str, changes: &[Change], components: usize) -> Option<AggValue> {
    let database = ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).unwrap();
    let table: TableId = catalog_helpers::table_id::<Postgres, _>(&database, "t").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<Pg18, PgLsn>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database);
    let registered = engine.register(SubscriptionRequest::new(7, sql)).unwrap();
    assert!(registered.not_served_because.is_none());
    let mut seed: Vec<Value<Postgres>> = (0..components).map(|_| Value::Null).collect();
    if let Some(last) = seed.last_mut() {
        *last = Value::Int(0);
    }
    subql::Install::install(
        &mut engine,
        registered.subscription_id,
        subql::AggregateSeedInstall {
            rows: vec![seed],
            fence: Some(PgLsn(5)),
        },
    )
    .expect("the empty seed lands");

    let mut last = None;
    for (index, change) in changes.iter().enumerate() {
        let lsn = 10 + u64::try_from(index).unwrap() * 10;
        let row = |value: f64| vec![Value::Int(i64::try_from(lsn).unwrap()), Value::Float(value)];
        let event = match *change {
            Change::Inserted(value) => TestEvent::insert(table, row(value)),
            Change::Deleted(value) => TestEvent::delete(table, row(value)),
        }
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(lsn));
        let output = engine.aggregate_updates(&event).expect("the event folds");
        assert!(
            output.transitions.is_empty(),
            "every answer here is representable, so no tier changes"
        );
        if let Some(value) = output
            .updates
            .first()
            .and_then(subql::AggregateValueUpdate::folded_value)
        {
            last = Some(value);
        }
    }
    last
}

/// An infinity of each sign is `NaN` while both are live, and the total
/// recovers when one leaves.
///
/// Measured: `{Infinity, -Infinity}` sums to `NaN` on PostgreSQL, which
/// is IEEE, and deleting the negative one leaves `Infinity`.
#[test]
fn pg_opposite_infinities_are_nan_until_one_leaves() {
    let both = pg_stream(
        "SELECT SUM(approx) FROM t",
        &[
            Change::Inserted(f64::INFINITY),
            Change::Inserted(f64::NEG_INFINITY),
        ],
        2,
    );
    let Some(AggValue::Sum(Some(NumericValue::Double(value)))) = both else {
        panic!("expected a double total, got {both:?}")
    };
    assert!(value.is_nan(), "both signs live is NaN, measured");

    assert_eq!(
        pg_stream(
            "SELECT SUM(approx) FROM t",
            &[
                Change::Inserted(f64::INFINITY),
                Change::Inserted(f64::NEG_INFINITY),
                Change::Deleted(f64::NEG_INFINITY),
            ],
            2,
        ),
        Some(AggValue::Sum(Some(NumericValue::Double(f64::INFINITY)))),
        "and one leaving restores the other's infinity"
    );
}
