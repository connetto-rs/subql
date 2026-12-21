#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, TableId};

type PgEngine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

const PG_DDL: &str = "CREATE TABLE readings (id INT PRIMARY KEY, value DOUBLE PRECISION, \
                      whole INT, exact NUMERIC)";

fn pg_engine() -> (PgEngine, TableId) {
    let db = crate::common::catalog(PG_DDL);
    let table =
        catalog_helpers::table_id::<Postgres>(&db, "readings").expect("readings is in the catalog");
    (SubscriptionEngine::new(db), table)
}

/// The same row over the wider PostgreSQL schema.
fn pg_nan_row() -> Vec<Value<Postgres>> {
    vec![
        Value::Int(1),
        Value::Float(f64::NAN),
        Value::Int(1),
        Value::Decimal(crate::common::decimal("1")),
    ]
}

/// Whether the one subscription registered for `predicate` sees the NaN row.
fn pg_notifies(predicate: &str) -> bool {
    let (mut engine, table) = pg_engine();
    let registered = engine
        .register(SubscriptionRequest::new(1u64, predicate))
        .expect("the predicate registers");
    assert!(
        registered.not_served_because.is_none(),
        "`{predicate}` is served in process, and this one was refused: {:?}",
        registered.not_served_because
    );
    let notifications = engine
        .consumers(&TestEvent::insert(table, pg_nan_row()))
        .expect("dispatch succeeds");
    !notifications.inserted().is_empty()
}

/// PostgreSQL's NaN order survives a widened comparison, which is where
/// the rule stopped short.
///
/// Measured on PostgreSQL 16.15 with `f = 'NaN'::float8`, `i = 1::int`
/// and `x = 1::numeric`:
///
/// ```text
/// f > i    t        f > x    t        i < f    t
/// ```
///
/// The engine widens the other operand and then applies its own float
/// order, so every one of those is true. `537ea04` wrote that order into
/// `Postgres::compare_scalars`, whose float arm only matches when both
/// operands are already floats: a float against an `int` or a `numeric`
/// fell through to the cross-kind path, which widened both sides and then
/// asked IEEE `partial_cmp`, getting `None` and dropping the row.
#[test]
fn pg_nan_outranks_a_widened_operand() {
    for predicate in [
        "value > whole",
        "value >= whole",
        "value > exact",
        "value >= exact",
        "value = value",
        "value = 'NaN'",
        "value >= 'NaN'",
        "whole < value",
        "exact < value",
        "whole <= value",
        "exact <= value",
        "value > 0",
        "value >= 1",
    ] {
        assert!(
            pg_notifies(&format!("SELECT * FROM readings WHERE {predicate}")),
            "`{predicate}` is true for a NaN row, because NaN outranks every number \
             the engine widens to a double"
        );
    }
    for predicate in [
        "value < whole",
        "value <= whole",
        "value < exact",
        "value <> value",
        "value < 'NaN'",
        "value > 'NaN'",
        "whole > value",
        "exact > value",
        "whole >= value",
        "exact >= value",
        "value < 0",
        "value <= 1",
    ] {
        assert!(
            !pg_notifies(&format!("SELECT * FROM readings WHERE {predicate}")),
            "`{predicate}` is false for a NaN row: nothing is above NaN"
        );
    }
}
