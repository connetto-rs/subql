//! PostgreSQL variance remains stable at large means.
#![allow(
    clippy::unwrap_used,
    // Row identifiers are whole numbers.
    clippy::cast_possible_truncation,
    clippy::float_cmp
)]

use sql_traits::structs::ParserDB;

use subql::backend::{Pg18, PgVersion, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, DefaultIds, PgLsn, SubscriptionEngine, SubscriptionRequest, TableId,
    Tier,
};

const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, x DOUBLE PRECISION)";

const ROWS: [f64; 3] = [100_000_000.0, 100_000_001.0, 100_000_002.0];

struct Folding2<V: PgVersion + 'static> {
    engine: SubscriptionEngine<TestEvent<V, PgLsn>, DefaultIds, ParserDB>,
    table: TableId,
    lsn: u64,
}

impl<V: PgVersion + 'static> Folding2<V> {
    /// Insert one row and answer the value the engine now reports.
    fn insert(&mut self, x: f64) -> Option<AggValue> {
        self.lsn += 10;
        self.dispatch(TestEvent::insert(
            self.table,
            vec![Value::Int(x as i64), Value::Float(x)],
        ))
    }

    /// Delete one row and answer the value the engine now reports.
    fn delete(&mut self, x: f64) -> Option<AggValue> {
        self.lsn += 10;
        self.dispatch(TestEvent::delete(
            self.table,
            vec![Value::Int(x as i64), Value::Float(x)],
        ))
    }

    fn dispatch(&mut self, event: TestEvent<V, PgLsn>) -> Option<AggValue> {
        let event = event
            .with_pk_columns([0u16])
            .with_checkpoint(PgLsn(self.lsn));
        let output = self
            .engine
            .aggregate_updates(&event)
            .expect("the event folds");
        assert!(
            output.transitions.is_empty(),
            "a variance fold reports a number, and this one changed tier"
        );
        output
            .updates
            .first()
            .and_then(subql::AggregateValueUpdate::folded_value)
    }

    /// The real this aggregate reports right now.
    fn real(&mut self, x: f64, inserting: bool) -> f64 {
        let value = if inserting {
            self.insert(x)
        } else {
            self.delete(x)
        };
        let value = match value {
            Some(
                AggValue::VarPop(Some(value))
                | AggValue::VarSamp(Some(value))
                | AggValue::StddevPop(Some(value))
                | AggValue::StddevSamp(Some(value)),
            ) => value,
            other => panic!("the variance family reports a real, got {other:?}"),
        };
        value
    }
}

/// Register `sql`, seed it from `components`, and answer the fold plus the
/// seed query the engine rendered.
fn folding<V>(ddl: &str, sql: &str, components: Vec<Value<Postgres<V>>>) -> (Folding2<V>, String)
where
    V: PgVersion + 'static,
{
    let database = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, ddl).unwrap();

    let table = catalog_helpers::table_id::<Postgres, _>(&database, "t").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<V, PgLsn>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database);
    let registered = engine.register(SubscriptionRequest::new(7, sql)).unwrap();
    let Tier::InProcess(served) = &registered.tier else {
        panic!("a variance aggregate folds in process")
    };
    let seed_sql = served
        .aggregate_bootstrap
        .as_ref()
        .expect("a fold seeds")
        .query
        .sql()
        .to_string();
    subql::Install::install(
        &mut engine,
        registered.subscription_id,
        subql::AggregateSeedInstall {
            rows: vec![components],
            fence: Some(PgLsn(5)),
        },
    )
    .expect("the seed lands");
    (
        Folding2 {
            engine,
            table,
            lsn: 5,
        },
        seed_sql,
    )
}

/// An empty seed: no sum, no deviation, no rows.
fn empty<V: PgVersion + 'static>() -> Vec<Value<Postgres<V>>> {
    vec![Value::Null, Value::Null, Value::Int(0)]
}

fn pg(sql: &str) -> Folding2<Pg18> {
    folding(PG_DDL, sql, empty()).0
}

/// The sample forms, measured on the same three rows.
#[test]
fn the_sample_forms_match_the_engine() {
    let mut folding = pg("SELECT VAR_SAMP(x) FROM t");
    folding.insert(ROWS[0]);
    folding.insert(ROWS[1]);
    assert_eq!(folding.real(ROWS[2], true), 1.0, "measured: var_samp is 1");

    let mut stddev = pg("SELECT STDDEV_POP(x) FROM t");
    stddev.insert(ROWS[0]);
    stddev.insert(ROWS[1]);
    assert_eq!(
        stddev.real(ROWS[2], true),
        0.816_496_580_927_726,
        "measured: stddev_pop is 0.816496580927726"
    );
}
