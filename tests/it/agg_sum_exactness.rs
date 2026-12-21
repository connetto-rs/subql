//! PostgreSQL `SUM` preserves its result type, precision, and range.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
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
    engine: SubscriptionEngine<TestEvent<V, PgLsn>, DefaultIds, ParserDB>,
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
    let database = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, ddl).unwrap();

    let table = catalog_helpers::table_id::<Postgres, _>(&database, "t").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<V, PgLsn>, DefaultIds, ParserDB> =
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
    engine: &mut SubscriptionEngine<TestEvent<V, PgLsn>, DefaultIds, ParserDB>,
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
    NumericValue::Decimal(crate::common::decimal(text))
}

/// PostgreSQL sums a `bigint` into `numeric`, so the total passes
/// `i64::MAX` without any boundary at all.
#[test]
fn pg_bigint_sum_past_i64_max_is_exact() {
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
    let huge: <Postgres as Backend>::Decimal = crate::common::decimal(&"9".repeat(131_072));
    let mut folding = pg("exact");
    folding.fold(3, Value::Decimal(huge.clone()));
    let stop = folding.stop(3, Value::Decimal(huge));
    assert!(
        matches!(stop, Some(MaintenanceStopReason::SumOutOfRange { .. })),
        "expected the server's own refusal, got {stop:?}"
    );
}
