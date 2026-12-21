//! Bootstrap and reset path for in-process delta aggregators.
//!
//! `Served::aggregate_bootstrap` bundles a runnable component seed
//! query per `AggSpec` with its decode kinds, and
//! `Install<AggregateSeedInstall>` decodes the returned component
//! row into the running total the engine holds. Together they let a caller
//! start an in-process aggregate and start it over after the resets subql
//! mandates (a permission change, through `reset_aggregate_value`), the same
//! courtesy `Tier::Scalar` already gives `MIN`/`MAX`.

#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{AggValue, DefaultIds, NumericValue, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, amount INT, status TEXT, \
                   big BIGINT);";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

fn engine() -> Engine {
    let db = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    SubscriptionEngine::new(db)
}

/// Register `sql`, hand it `row` as its starting numbers, and answer with the
/// value it then holds. Nothing has been folded against it, so the read cannot
/// have raced a change and needs no stream position.
fn seeded_value(sql: &str, row: &[Value<Postgres>]) -> AggValue {
    let mut engine = engine();
    let registered = engine
        .register(SubscriptionRequest::<DefaultIds, Pg18>::new(1u64, sql))
        .unwrap();
    let updates = subql::Install::install(
        &mut engine,
        registered.subscription_id,
        subql::AggregateSeedInstall {
            rows: vec![row.to_vec()],
            fence: None,
        },
    )
    .expect("the starting numbers land");
    assert_eq!(updates.len(), 1);
    updates[0]
        .folded_value()
        .expect("ungrouped install sets a value")
}

#[test]
fn a_seed_row_decodes_into_the_value_it_describes() {
    // COUNT family: single `c` component.
    assert_eq!(
        seeded_value("SELECT COUNT(*) FROM t", &[Value::Int(5)]),
        AggValue::CountStar(5),
    );
    assert_eq!(
        seeded_value("SELECT COUNT(amount) FROM t", &[Value::Int(3)]),
        AggValue::CountColumn(3),
    );
    // SUM: `(s, c)` components. The total decodes in the type the engine
    // sums into, which for this `INT` column is a `bigint`.
    assert_eq!(
        seeded_value(
            "SELECT SUM(amount) FROM t",
            &[Value::Int(10), Value::Int(1)]
        ),
        AggValue::Sum(Some(NumericValue::Integer(10))),
    );
    assert_eq!(
        seeded_value(
            "SELECT SUM(amount) FROM t",
            &[Value::Int(-4), Value::Int(2)]
        ),
        AggValue::Sum(Some(NumericValue::Integer(-4))),
    );
    // AVG: `(s, c)` components.
    assert_eq!(
        seeded_value(
            "SELECT AVG(amount) FROM t",
            &[Value::Int(10), Value::Int(4)],
        ),
        // A mean is PostgreSQL's own numeric division of the total by the
        // count: sixteen significant digits.
        AggValue::Avg(Some(NumericValue::Decimal(crate::common::decimal(
            "2.5000000000000000"
        )))),
    );
    // VAR_POP: `(sum, squared_deviations, count)`. Amounts [2, 4, 6] give
    // sum 12, deviations 8 (4 + 0 + 4) and n 3, which is what the server
    // hands back as `var_pop(x) * count(x)`.
    assert_eq!(
        seeded_value(
            "SELECT VAR_POP(amount) FROM t",
            &[Value::Float(12.0), Value::Float(8.0), Value::Int(3)],
        ),
        AggValue::VarPop(Some(8.0 / 3.0)),
    );
    // STDDEV_POP over the same components is its square root.
    assert_eq!(
        seeded_value(
            "SELECT STDDEV_POP(amount) FROM t",
            &[Value::Float(12.0), Value::Float(8.0), Value::Int(3)],
        ),
        AggValue::StddevPop(Some((8.0f64 / 3.0).sqrt())),
    );
}
