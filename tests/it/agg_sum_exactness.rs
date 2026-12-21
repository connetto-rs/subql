//! PostgreSQL `SUM` preserves its result type, precision, and range.
#![allow(clippy::unwrap_used)]

use subql::backend::{Backend, Pg18, PgVersion, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, DefaultIds, MaintenanceStopReason, NumericValue, PgLsn,
    SubscriptionEngine, SubscriptionRequest, TableId,
};

const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, small INT, big BIGINT, \
                      exact NUMERIC, approx DOUBLE PRECISION, single REAL)";

const BIG: usize = 2;

/// One seeded `SUM` subscription over `column`, seeded empty.
struct Folding<V: PgVersion + 'static> {
    engine: SubscriptionEngine<TestEvent<V, PgLsn>, DefaultIds>,
    table: TableId,
    arity: usize,
    lsn: u64,
}

impl<V: PgVersion + 'static> Folding<V> {
    /// Fold one row whose summed column holds `cell`, and answer the value
    /// the engine now reports, or `None` when it stopped maintaining the
    /// total instead.
    fn fold(&mut self, at: usize, cell: Value<Postgres<V>>) -> Option<AggValue> {
        self.lsn += 10;
        let mut cells = empty_row(self.arity);
        cells[0] = Value::Int(i64::try_from(self.lsn).unwrap());
        cells[at] = cell;
        let event = TestEvent::insert(self.table, cells)
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(self.lsn));
        let output = self.engine.aggregate_updates(&event).unwrap();
        if !output.transitions.is_empty() {
            return None;
        }
        output
            .updates
            .first()
            .and_then(subql::AggregateValueUpdate::folded_value)
    }

    /// Why the engine stopped maintaining the total, if it did. A stop
    /// leaves the subscription on a re-read tier, which the transition
    /// reports.
    fn stop(&mut self, at: usize, cell: Value<Postgres<V>>) -> Option<MaintenanceStopReason> {
        self.lsn += 10;
        let mut cells = empty_row(self.arity);
        cells[0] = Value::Int(i64::try_from(self.lsn).unwrap());
        cells[at] = cell;
        let event = TestEvent::insert(self.table, cells)
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(self.lsn));
        self.engine
            .aggregate_updates(&event)
            .unwrap()
            .transitions
            .first()
            .map(|transition| transition.reason.clone())
    }
}

fn empty_row<V: PgVersion + 'static>(arity: usize) -> Vec<Value<Postgres<V>>> {
    (0..arity).map(|_| Value::Null).collect()
}

/// Register `SELECT SUM(column)` over `ddl` and seed it empty, so every
/// number the test sees came from the fold rather than from a seed.
fn folding<V>(ddl: &str, column: &str, arity: usize) -> Folding<V>
where
    V: PgVersion + 'static,
{
    let database = crate::common::catalog(ddl);

    let table = catalog_helpers::table_id::<Postgres>(&database, "t").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<V, PgLsn>, DefaultIds> =
        SubscriptionEngine::new(database);
    let subscription = engine
        .register(SubscriptionRequest::new(
            7,
            format!("SELECT SUM({column}) FROM t"),
        ))
        .unwrap()
        .subscription_id;
    install(&mut engine, subscription, vec![Value::Null, Value::Int(0)])
        .expect("the empty seed lands");
    Folding {
        engine,
        table,
        arity,
        lsn: 5,
    }
}

/// Install one seed component row and answer the value it reports.
fn install<V: PgVersion + 'static>(
    engine: &mut SubscriptionEngine<TestEvent<V, PgLsn>, DefaultIds>,
    subscription: u64,
    row: Vec<Value<Postgres<V>>>,
) -> Option<AggValue> {
    subql::Install::install(
        engine,
        subscription,
        subql::AggregateSeedInstall {
            rows: vec![row],
            fence: Some(PgLsn(5)),
        },
    )
    .expect("the seed lands")
    .updates
    .first()
    .and_then(subql::AggregateValueUpdate::folded_value)
}

fn pg(column: &str) -> Folding<Pg18> {
    folding(PG_DDL, column, 6)
}

fn decimal(text: &str) -> NumericValue {
    NumericValue::Decimal(text.parse().expect("decimal result"))
}

/// PostgreSQL sums a `bigint` into `numeric`, so the total passes
/// `i64::MAX` without any boundary at all.
#[test]
fn pg_bigint_sum_past_i64_max_is_exact() {
    for (column, ordinal, cell, expected) in [
        (
            "small",
            1,
            Value::Int(i64::from(i32::MAX)),
            NumericValue::Integer(4_294_967_294),
        ),
        (
            "exact",
            3,
            Value::Decimal(crate::common::decimal("1.250")),
            decimal("2.500"),
        ),
        ("approx", 4, Value::Float(0.25), NumericValue::Double(0.5)),
        ("single", 5, Value::Float(0.25), NumericValue::Double(0.5)),
    ] {
        let mut folding = pg(column);
        folding.fold(ordinal, cell.clone());
        assert_eq!(
            folding.fold(ordinal, cell),
            Some(AggValue::Sum(Some(expected)))
        );
    }
    let mut seeded: SubscriptionEngine<TestEvent<Pg18, PgLsn>, DefaultIds> =
        SubscriptionEngine::new(crate::common::catalog(PG_DDL));
    let subscription = seeded
        .register(SubscriptionRequest::new(7, "SELECT SUM(exact) FROM t"))
        .unwrap()
        .subscription_id;
    assert_eq!(
        install(
            &mut seeded,
            subscription,
            vec![
                Value::Decimal(crate::common::decimal("9007199254740993.250")),
                Value::Int(1),
            ]
        ),
        Some(AggValue::Sum(Some(decimal("9007199254740993.250"))))
    );
    let mut single = pg("single");
    single.fold(5, Value::Float(16_777_216.0));
    assert_eq!(
        single.fold(5, Value::Float(1.0)),
        Some(AggValue::Sum(Some(NumericValue::Double(16_777_216.0))))
    );
    let mut folding = pg("big");
    folding.fold(BIG, Value::Int(i64::MAX));
    assert_eq!(
        folding.fold(BIG, Value::Int(i64::MAX)),
        Some(AggValue::Sum(Some(decimal("18446744073709551614")))),
        "measured: PostgreSQL answers 18446744073709551614"
    );
}

/// PostgreSQL's `numeric` is bounded at 131072 integer digits and raises
/// past it, measured, so the fold stops rather than reporting a total the
/// server would refuse to compute.
#[test]
fn pg_numeric_sum_past_the_server_limit_fails_typed() {
    for (column, ordinal, maximum) in [("single", 5, f64::from(f32::MAX)), ("approx", 4, f64::MAX)]
    {
        let mut folding = pg(column);
        folding.fold(ordinal, Value::Float(maximum));
        assert!(matches!(
            folding.stop(ordinal, Value::Float(maximum)),
            Some(MaintenanceStopReason::SumOutOfRange { .. })
        ));
    }
    let huge: <Postgres as Backend>::Decimal = crate::common::decimal(&"9".repeat(131_072));
    let mut folding = pg("exact");
    folding.fold(3, Value::Decimal(huge.clone()));
    let stop = folding.stop(3, Value::Decimal(huge));
    assert!(
        matches!(stop, Some(MaintenanceStopReason::SumOutOfRange { .. })),
        "expected the server's own refusal, got {stop:?}"
    );
}
