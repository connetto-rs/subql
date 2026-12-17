//! PostgreSQL `AVG` preserves the result type and division precision.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Backend, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, DefaultIds, NumericValue, PgLsn, SubscriptionEngine,
    SubscriptionRequest, TableId,
};

const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, small INT, big BIGINT, \
                      exact NUMERIC, approx DOUBLE PRECISION, single REAL)";

const SMALL: usize = 1;
const BIG: usize = 2;
const EXACT: usize = 3;
/// The single-precision column, last in the PostgreSQL schema.
const SINGLE: usize = 5;
/// `0.1` as a `real` cell arrives already rounded to single precision.
const TENTH: f64 = 0.100_000_001_490_116_12;

/// A backend on the standard carriers, which is what a running value is
/// written in.
trait Averaging: Backend<Int = i64, Float = f64> + subql::compiler::SqlLiteralParse {}

impl<B> Averaging for B where B: Backend<Int = i64, Float = f64> + subql::compiler::SqlLiteralParse {}

/// One seeded `AVG` subscription, seeded empty so every number came from a
/// fold.
struct Folding<B: Averaging> {
    engine: SubscriptionEngine<TestEvent<B, PgLsn>, DefaultIds, ParserDB>,
    table: TableId,
    arity: usize,
    lsn: u64,
}

impl<B: Averaging> Folding<B> {
    /// Fold one row and answer the mean the engine now reports.
    fn fold(&mut self, at: usize, cell: Value<B>) -> Option<AggValue> {
        self.lsn += 10;
        let mut cells: Vec<Value<B>> = (0..self.arity).map(|_| Value::Null).collect();
        cells[0] = Value::Int(i64::try_from(self.lsn).unwrap());
        cells[at] = cell;
        let event = TestEvent::insert(self.table, cells)
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(self.lsn));
        self.engine
            .aggregate_updates(&event)
            .expect("the event folds")
            .updates
            .first()
            .and_then(subql::AggregateValueUpdate::folded_value)
    }
}

fn folding<B, D>(ddl: &str, dialect: D, column: &str, arity: usize) -> Folding<B>
where
    B: Averaging<Dialect = D>,
    D: sqlparser::dialect::Dialect,
{
    let database = ParserDB::parse(&PostgreSqlDialect {}, ddl).unwrap();
    let table = catalog_helpers::table_id::<Postgres, _>(&database, "t").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<B, PgLsn>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database, dialect);
    let registered = engine
        .register(SubscriptionRequest::new(
            7,
            format!("SELECT AVG({column}) FROM t"),
        ))
        .unwrap();
    assert!(
        registered.not_served_because.is_none(),
        "`AVG({column})` is served in process, and this one was refused"
    );
    subql::Install::install(
        &mut engine,
        registered.subscription_id,
        subql::AggregateSeedInstall {
            rows: vec![vec![Value::Null, Value::Int(0)]],
            fence: Some(PgLsn(5)),
        },
    )
    .expect("the empty seed lands");
    Folding {
        engine,
        table,
        arity,
        lsn: 5,
    }
}

fn pg(column: &str) -> Folding<Postgres> {
    folding(PG_DDL, PostgreSqlDialect {}, column, 6)
}

fn decimal(text: &str) -> AggValue {
    AggValue::Avg(Some(NumericValue::Decimal(crate::common::decimal(text))))
}

/// PostgreSQL's mean of an integer column is a `numeric`, at the scale its
/// own division picks.
#[test]
fn pg_avg_of_int_is_exact() {
    let mut folding = pg("small");
    folding.fold(SMALL, Value::Int(1));
    assert_eq!(
        folding.fold(SMALL, Value::Int(2)),
        Some(decimal("1.5000000000000000")),
        "measured: sixteen significant digits, which is scale 16 here"
    );
}

/// The digits an `f64` mean lost: two rows of `9007199254740993` average
/// to themselves, and `f64` answers `9007199254740992`.
#[test]
fn avg_past_2_53_is_exact() {
    let mut pg_folding = pg("big");
    pg_folding.fold(BIG, Value::Int(9_007_199_254_740_993));
    assert_eq!(
        pg_folding.fold(BIG, Value::Int(9_007_199_254_740_993)),
        Some(decimal("9007199254740993.0000")),
        "measured: scale 4, because the quotient's leading word is wide"
    );
}

/// A decimal column's mean keeps the scale that division picks, which is
/// wider than the column's own.
#[test]
fn pg_avg_of_numeric_takes_the_division_scale() {
    let mut folding = pg("exact");
    folding.fold(EXACT, Value::Decimal(crate::common::decimal("0.10")));
    assert_eq!(
        folding.fold(EXACT, Value::Decimal(crate::common::decimal("0.20"))),
        Some(decimal("0.15000000000000000000")),
        "measured: scale 20"
    );
}

/// A double-precision column averages into a double.
#[test]
fn a_float_column_averages_into_a_double() {
    let mut folding = pg("approx");
    folding.fold(4, Value::Float(1.5));
    assert_eq!(
        folding.fold(4, Value::Float(2.5)),
        Some(AggValue::Avg(Some(NumericValue::Double(2.0)))),
        "measured: avg(double precision) is a double"
    );
}

/// A mean over a `real` column is the double quotient of a double sum,
/// even though the sum of the same column is single precision.
///
/// Measured on PostgreSQL 16.15: `pg_typeof(AVG(v))` over a `real`
/// column is `double precision`, and three rows of `0.1` answer
/// `0.10000000149011612`. That is the double sum,
/// `0.30000000447034836`, divided by three. Rounding the total at single
/// precision first would give `0.30000001192092896 / 3`, a different
/// number, so the accumulator's width is the aggregate's and not the
/// column's: `SUM(real)` narrows and `AVG(real)` does not.
#[test]
fn pg_avg_of_a_real_column_is_the_double_quotient() {
    let mut folding = pg("single");
    folding.fold(SINGLE, Value::Float(TENTH));
    folding.fold(SINGLE, Value::Float(TENTH));
    assert_eq!(
        folding.fold(SINGLE, Value::Float(TENTH)),
        Some(AggValue::Avg(Some(NumericValue::Double(
            0.100_000_001_490_116_12
        )))),
        "the mean PostgreSQL itself answers"
    );
}
