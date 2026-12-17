//! PostgreSQL `SUM` preserves its result type, precision, and range.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Backend, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, DefaultIds, MaintenanceStopReason, NumericValue, PgLsn,
    SubscriptionEngine, SubscriptionRequest, TableId,
};

const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, small INT, big BIGINT, \
                      exact NUMERIC, approx DOUBLE PRECISION, single REAL)";

const SMALL: usize = 1;
const BIG: usize = 2;
/// The single-precision column.
const SINGLE: usize = 5;
/// The double-precision column.
const APPROX: usize = 4;

/// `0.1` as a `real` cell arrives off the wire already rounded to
/// single precision, which is what Phase 9a59536 made the decoder do.
const TENTH: f64 = 0.100_000_001_490_116_12;

/// A backend on the standard carriers, which is what an aggregate's
/// running value is written in.
trait Summing: Backend<Int = i64, Float = f64> + subql::compiler::SqlLiteralParse {}

impl<B> Summing for B where B: Backend<Int = i64, Float = f64> + subql::compiler::SqlLiteralParse {}

/// One seeded `SUM` subscription over `column`, seeded empty.
struct Folding<B: Summing> {
    engine: SubscriptionEngine<TestEvent<B, PgLsn>, DefaultIds, ParserDB>,
    table: TableId,
    arity: usize,
    lsn: u64,
}

impl<B: Summing> Folding<B> {
    /// Fold one row whose summed column holds `cell`, and answer the value
    /// the engine now reports, or `None` when it stopped maintaining the
    /// total instead.
    fn fold(&mut self, at: usize, cell: Value<B>) -> Option<AggValue> {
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
    fn stop(&mut self, at: usize, cell: Value<B>) -> Option<MaintenanceStopReason> {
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

fn empty_row<B: Summing>(arity: usize) -> Vec<Value<B>> {
    (0..arity).map(|_| Value::Null).collect()
}

/// Register `SELECT SUM(column)` over `ddl` and seed it empty, so every
/// number the test sees came from the fold rather than from a seed.
fn folding<B, D>(ddl: &str, dialect: D, column: &str, arity: usize) -> Folding<B>
where
    B: Summing<Dialect = D>,
    D: sqlparser::dialect::Dialect + Default,
{
    let database = ParserDB::parse(crate::common::parser_dialect::<D>(), ddl).unwrap();
    let table = catalog_helpers::table_id::<Postgres, _>(&database, "t").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<B, PgLsn>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database, dialect);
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
fn install<B: Summing>(
    engine: &mut SubscriptionEngine<TestEvent<B, PgLsn>, DefaultIds, ParserDB>,
    subscription: u64,
    row: Vec<Value<B>>,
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

fn pg(column: &str) -> Folding<Postgres> {
    folding(PG_DDL, PostgreSqlDialect {}, column, 6)
}

/// A floating total reported as a double.
const fn single(value: f64) -> AggValue {
    AggValue::Sum(Some(NumericValue::Double(value)))
}

fn decimal(text: &str) -> NumericValue {
    NumericValue::Decimal(crate::common::decimal(text))
}

/// An exact sum preserves integer values above `2^53`.
#[test]
fn bigint_sum_past_2_53_is_exact() {
    assert_eq!(
        pg("big").fold(BIG, Value::Int(9_007_199_254_740_993)),
        Some(AggValue::Sum(Some(decimal("9007199254740993")))),
        "PostgreSQL sums a bigint into numeric, which is exact"
    );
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

/// A `smallint` or `int` column sums into `bigint` there, not into
/// `numeric`, so the reported total is an integer.
#[test]
fn pg_int_sum_is_a_bigint() {
    assert_eq!(
        pg("small").fold(SMALL, Value::Int(2_147_483_647)),
        Some(AggValue::Sum(Some(NumericValue::Integer(2_147_483_647)))),
        "measured: pg_typeof(sum(int)) is bigint"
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

/// A decimal sum keeps the scale its values carry, measured: `0.10 + 0.20`
/// is `0.30` at scale two rather than `0.3`.
#[test]
fn numeric_sum_keeps_its_scale() {
    let mut folding = pg("exact");
    folding.fold(3, Value::Decimal(crate::common::decimal("0.10")));
    let total = folding.fold(3, Value::Decimal(crate::common::decimal("0.20")));
    assert_eq!(
        total,
        Some(AggValue::Sum(Some(decimal("0.30")))),
        "the total is 0.30"
    );
    let AggValue::Sum(Some(NumericValue::Decimal(value))) = total.unwrap() else {
        panic!("a numeric sum reports a decimal")
    };
    assert_eq!(value.as_bigint_and_exponent().1, 2, "at scale two");
}

/// A double-precision column sums into a double.
#[test]
fn float_sum_stays_double() {
    assert_eq!(
        pg("approx").fold(4, Value::Float(1.5)),
        Some(AggValue::Sum(Some(NumericValue::Double(1.5))))
    );
}

/// A seed carries the total in the same type the fold keeps it in, so a
/// subscription that starts from a database read starts exact.
///
/// The value is chosen to be unrepresentable in `f64`: decoding the
/// component as a double would answer `9007199254740992.2`, and the digit
/// it loses is the one this asserts.
#[test]
fn a_decimal_seed_decodes_exactly() {
    let database = ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).unwrap();
    let mut engine: SubscriptionEngine<TestEvent<Postgres, PgLsn>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database, PostgreSqlDialect {});
    let registered = engine
        .register(SubscriptionRequest::new(7, "SELECT SUM(exact) FROM t"))
        .unwrap();
    let subql::Tier::InProcess(served) = &registered.tier else {
        panic!(
            "an aggregate over a numeric column folds, got {:?}",
            registered.tier
        )
    };
    let bootstrap = served
        .aggregate_bootstrap
        .clone()
        .expect("an in-process fold seeds");
    assert_eq!(
        bootstrap.kinds,
        vec![
            subql::backend::ScalarFamily::Decimal,
            subql::backend::ScalarFamily::Int
        ],
        "a numeric total is read back as a decimal, not as a double"
    );

    let value = install(
        &mut engine,
        registered.subscription_id,
        vec![
            Value::Decimal(crate::common::decimal("9007199254740993.25")),
            Value::Int(3),
        ],
    );
    assert_eq!(
        value,
        Some(AggValue::Sum(Some(decimal("9007199254740993.25")))),
        "every digit the read returned survives the seed"
    );
}

/// PostgreSQL sums a `real` column at single precision.
#[test]
fn pg_sums_a_real_column_at_single_precision() {
    let mut folding = pg("single");
    assert_eq!(
        folding.fold(SINGLE, Value::Float(TENTH)),
        Some(single(TENTH))
    );
    assert_eq!(
        folding.fold(SINGLE, Value::Float(TENTH)),
        Some(single(0.200_000_002_980_232_24)),
        "two tenths in single precision"
    );
    assert_eq!(
        folding.fold(SINGLE, Value::Float(TENTH)),
        Some(single(0.300_000_011_920_928_96)),
        "and three, which is what PostgreSQL prints as 0.3"
    );
}

/// The rounding is not cosmetic: single precision drops what it cannot
/// hold.
///
/// Measured: `16777216, 1, 1` in a `real` column answers
/// `1.6777216e+07`, both additions lost, where the same rows in
/// `double precision` answer `16777218`. A double accumulator is
/// therefore wrong by two whole units after two ordinary rows.
#[test]
fn a_real_total_drops_what_single_precision_cannot_hold() {
    let mut folding = pg("single");
    assert_eq!(
        folding.fold(SINGLE, Value::Float(16_777_216.0)),
        Some(single(16_777_216.0))
    );
    assert_eq!(
        folding.fold(SINGLE, Value::Float(1.0)),
        Some(single(16_777_216.0)),
        "the unit does not fit beside 2^24 and is lost, as the engine loses it"
    );
    assert_eq!(
        folding.fold(SINGLE, Value::Float(1.0)),
        Some(single(16_777_216.0)),
        "and the second is lost the same way"
    );
}

/// A `real` total that leaves single precision is where PostgreSQL
/// itself raises, so maintenance stops rather than reporting an infinity
/// the engine would never return.
///
/// Measured: two rows of `3e38` in a `real` column answer
/// `ERROR: value out of range: overflow`. A finite pair with a
/// non-finite total is the same boundary the integer and decimal rules
/// already report, and it is distinct from a non-finite *input*, which
/// Phase c003686 measured folding through to a non-finite answer.
#[test]
fn a_real_total_past_single_precision_stops_maintenance() {
    let mut folding = pg("single");
    // `3e38` is not a single-precision number, and a `real` column
    // carries the nearest one that is.
    assert_eq!(
        folding.fold(SINGLE, Value::Float(3e38)),
        Some(single(3.000_000_005_497_755_8e38))
    );
    assert_eq!(
        folding.stop(SINGLE, Value::Float(3e38)),
        Some(MaintenanceStopReason::SumOutOfRange { table_id: 0 }),
        "PostgreSQL answers `value out of range: overflow`, so there is no total to report"
    );
}

/// A double-precision total outside its range stops maintenance.
#[test]
fn pg_double_total_past_its_range_stops_maintenance() {
    let mut folding = pg("approx");
    assert_eq!(
        folding.fold(APPROX, Value::Float(1e308)),
        Some(AggValue::Sum(Some(NumericValue::Double(1e308))))
    );
    let stop = folding.stop(APPROX, Value::Float(1e308));
    assert!(
        matches!(stop, Some(MaintenanceStopReason::SumOutOfRange { .. })),
        "measured: PostgreSQL answers `value out of range: overflow`, got {stop:?}"
    );
}
