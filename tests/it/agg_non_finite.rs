//! PostgreSQL aggregates retain non-finite floating values.
#![allow(clippy::unwrap_used)]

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
    Updated(f64, f64),
}

/// Fold `changes` in order against `sql` and answer the value the engine
/// last reported, so a removal can be asked about as well as an arrival.
fn pg_stream(sql: &str, changes: &[Change], components: usize) -> Option<AggValue> {
    let mut seed: Vec<Value<Postgres>> = (0..components).map(|_| Value::Null).collect();
    if let Some(last) = seed.last_mut() {
        *last = Value::Int(0);
    }
    pg_seeded_stream(sql, changes, seed)
}

fn pg_seeded_stream(sql: &str, changes: &[Change], seed: Vec<Value<Postgres>>) -> Option<AggValue> {
    let database = crate::common::catalog(PG_DDL);
    let table: TableId = catalog_helpers::table_id::<Postgres>(&database, "t").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<Pg18, PgLsn>, DefaultIds> =
        SubscriptionEngine::new(database);
    let registered = engine.register(SubscriptionRequest::new(7, sql)).unwrap();
    assert!(registered.not_served_because.is_none());
    let seeded = subql::Install::install(
        &mut engine,
        registered.subscription_id,
        subql::AggregateSeedInstall {
            rows: vec![seed],
            fence: Some(PgLsn(5)),
        },
    )
    .expect("the empty seed lands");

    let mut last = seeded
        .updates
        .first()
        .and_then(subql::AggregateValueUpdate::folded_value);
    for (index, change) in changes.iter().enumerate() {
        let lsn = 10 + u64::try_from(index).unwrap() * 10;
        let row = |value: f64| vec![Value::Int(i64::try_from(lsn).unwrap()), Value::Float(value)];
        let event = match *change {
            Change::Inserted(value) => TestEvent::insert(table, row(value)),
            Change::Deleted(value) => TestEvent::delete(table, row(value)),
            Change::Updated(before, after) => TestEvent::update(table, row(before), row(after)),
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
    for function in ["SUM", "AVG"] {
        for initial in [f64::INFINITY, f64::NAN] {
            let seeded = pg_seeded_stream(
                &format!("SELECT {function}(approx) FROM t"),
                &[],
                vec![Value::Float(initial), Value::Int(1)],
            )
            .unwrap();
            let value = match seeded {
                AggValue::Sum(Some(NumericValue::Double(value)))
                | AggValue::Avg(Some(NumericValue::Double(value))) => value,
                other => panic!("unexpected seed {other:?}"),
            };
            if initial.is_nan() {
                assert!(value.is_nan());
            } else {
                assert_eq!(value.to_bits(), initial.to_bits());
            }
        }
    }
    for (function, components) in [("SUM", 2), ("AVG", 2), ("VAR_POP", 3), ("COUNT", 1)] {
        let statement = format!("SELECT {function}(approx) FROM t");
        for non_finite in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            let result = pg_stream(
                &statement,
                &[Change::Inserted(2.0), Change::Inserted(non_finite)],
                components,
            )
            .unwrap();
            match result {
                AggValue::CountColumn(count) => assert_eq!(count, 2),
                AggValue::Sum(Some(NumericValue::Double(value)))
                | AggValue::Avg(Some(NumericValue::Double(value))) => {
                    if non_finite.is_nan() {
                        assert!(value.is_nan());
                    } else {
                        assert_eq!(value.to_bits(), non_finite.to_bits());
                    }
                }
                AggValue::VarPop(Some(value)) => assert!(value.is_nan()),
                other => panic!("unexpected aggregate {other:?}"),
            }
            for removal in [
                Change::Deleted(non_finite),
                Change::Updated(non_finite, 2.0),
            ] {
                let recovered = pg_stream(
                    &statement,
                    &[Change::Inserted(2.0), Change::Inserted(non_finite), removal],
                    components,
                )
                .unwrap();
                let updated = matches!(removal, Change::Updated(_, _));
                assert_eq!(
                    recovered,
                    match function {
                        "SUM" => AggValue::Sum(Some(NumericValue::Double(if updated {
                            4.0
                        } else {
                            2.0
                        }))),
                        "AVG" => AggValue::Avg(Some(NumericValue::Double(2.0))),
                        "VAR_POP" => AggValue::VarPop(Some(0.0)),
                        "COUNT" => AggValue::CountColumn(if updated { 2 } else { 1 }),
                        _ => unreachable!(),
                    }
                );
            }
        }
    }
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
