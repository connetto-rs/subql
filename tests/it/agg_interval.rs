//! `SUM` and `AVG` over a PostgreSQL `interval` column, maintained in
//! process.
//!
//! Both answer an interval. The total keeps months, days and microseconds
//! apart, the mean divides it as `interval_div` does, and a seed reads the
//! finite rows apart from the infinite ones so that removing an infinity
//! leaves the right total behind.

#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Interval, Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, AggregateInstallError, AggregateSeedInstall, AggregateValueUpdate,
    DefaultIds, Install, NumericValue, PgLsn, SubscriptionEngine, SubscriptionRequest, TableId,
};

const DDL: &str = "CREATE TABLE shifts (id INT PRIMARY KEY, crew TEXT, span INTERVAL);";

type Event = TestEvent<Pg18, PgLsn>;
type Engine = SubscriptionEngine<Event, DefaultIds, ParserDB>;

fn engine() -> (Engine, TableId) {
    let database = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    let shifts = catalog_helpers::table_id::<Postgres, _>(&database, "shifts").unwrap();
    (SubscriptionEngine::new(database), shifts)
}

fn interval(text: &str) -> Interval {
    Interval::parse(text).unwrap()
}

fn row(id: i64, crew: &str, span: Option<&str>) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(id),
        Value::String(crew.into()),
        span.map_or(Value::Null, |span| Value::Interval(interval(span))),
    ]
}

fn insert(shifts: TableId, id: i64, crew: &str, span: Option<&str>, lsn: u64) -> Event {
    TestEvent::insert(shifts, row(id, crew, span))
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(lsn))
}

fn delete(shifts: TableId, id: i64, crew: &str, span: Option<&str>, lsn: u64) -> Event {
    TestEvent::delete(shifts, row(id, crew, span))
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(lsn))
}

fn change(shifts: TableId, id: i64, from: &str, to: &str, lsn: u64) -> Event {
    TestEvent::update(shifts, row(id, "a", Some(from)), row(id, "a", Some(to)))
        .with_pk_columns([0u16])
        .with_changed_columns([2u16])
        .with_checkpoint(PgLsn(lsn))
}

/// The four seed components: finite sum, finite count, and each infinity's count.
fn seed_row(sum: Option<&str>, finite: i64, infinite: i64, negative: i64) -> Vec<Value<Postgres>> {
    vec![
        sum.map_or(Value::Null, |sum| Value::Interval(interval(sum))),
        Value::Int(finite),
        Value::Int(infinite),
        Value::Int(negative),
    ]
}

fn register(engine: &mut Engine, id: u64, sql: &str) -> subql::AggregateBootstrap<Pg18> {
    engine
        .register(SubscriptionRequest::new(id, sql))
        .unwrap()
        .served()
        .expect("maintained in process")
        .aggregate_bootstrap
        .clone()
        .expect("an aggregate carries its seed query")
}

fn install(
    engine: &mut Engine,
    id: u64,
    rows: Vec<Vec<Value<Postgres>>>,
) -> Result<Vec<AggregateValueUpdate<DefaultIds>>, AggregateInstallError> {
    Install::install(engine, id, AggregateSeedInstall { rows, fence: None }).map(|u| u.updates)
}

fn value(updates: &[AggregateValueUpdate<DefaultIds>]) -> AggValue {
    assert_eq!(updates.len(), 1, "{updates:?}");
    updates[0].folded_value().unwrap()
}

fn printed(value: &AggValue) -> String {
    value.to_string()
}

/// `SUM` keeps the fields apart and `AVG` divides as PostgreSQL does, and
/// both follow inserts, updates and deletes back to NULL.
#[test]
fn sum_and_avg_follow_every_change() {
    let (mut engine, shifts) = engine();
    register(&mut engine, 1, "SELECT SUM(span) FROM shifts");
    register(&mut engine, 2, "SELECT AVG(span) FROM shifts");
    assert_eq!(
        printed(&value(
            &install(&mut engine, 1, vec![seed_row(Some("1 mon"), 1, 0, 0)]).unwrap()
        )),
        "1 mon"
    );
    install(&mut engine, 2, vec![seed_row(Some("1 mon"), 1, 0, 0)]).unwrap();

    let answers = |engine: &mut Engine, event: &Event| -> Vec<String> {
        let mut updates = engine.aggregate_updates(event).unwrap();
        updates.sort_by_key(|update| update.subscription);
        updates
            .iter()
            .map(|u| printed(&u.folded_value().unwrap()))
            .collect()
    };
    assert_eq!(
        answers(&mut engine, &insert(shifts, 2, "a", Some("1 day"), 10)),
        ["1 mon 1 day", "15 days 12:00:00"]
    );
    assert_eq!(
        answers(&mut engine, &insert(shifts, 3, "a", Some("00:00:01"), 11)),
        ["1 mon 1 day 00:00:01", "10 days 08:00:00.333333"]
    );
    assert_eq!(
        answers(&mut engine, &insert(shifts, 4, "a", None, 12)),
        Vec::<String>::new(),
        "a NULL interval moves neither"
    );
    // PostgreSQL 16 answers this mean, the day's remainder cascading below zero.
    assert_eq!(
        answers(
            &mut engine,
            &change(shifts, 2, "1 day", "-1 days +02:00:00", 13)
        ),
        ["1 mon -1 days +02:00:01", "10 days -07:19:59.666667"]
    );
    for (id, span, lsn) in [(1, "1 mon", 14), (2, "-1 days +02:00:00", 15)] {
        answers(&mut engine, &delete(shifts, id, "a", Some(span), lsn));
    }
    let updates = engine
        .aggregate_updates(&delete(shifts, 3, "a", Some("00:00:01"), 16))
        .unwrap();
    assert!(updates.iter().all(|update| matches!(
        update.folded_value(),
        Some(AggValue::Sum(None) | AggValue::Avg(None))
    )));
}

/// Infinities of both signs and a field leaving its range are PostgreSQL's
/// `interval out of range`, so the total stops and a read answers.
#[test]
fn a_total_postgres_raises_on_stops_maintenance() {
    let (mut engine, shifts) = engine();
    register(&mut engine, 1, "SELECT SUM(span) FROM shifts");
    assert_eq!(
        install(&mut engine, 1, vec![seed_row(None, 0, 1, 1)]).err(),
        Some(AggregateInstallError::SumOutOfRange(1))
    );
    install(
        &mut engine,
        1,
        vec![seed_row(Some("2000000000 mons"), 1, 0, 0)],
    )
    .unwrap();
    let transitions = engine
        .aggregate_updates(&insert(shifts, 2, "a", Some("2000000000 mons"), 10))
        .unwrap()
        .transitions;
    assert!(
        matches!(
            transitions.first().map(|transition| &transition.reason),
            Some(subql::MaintenanceStopReason::SumOutOfRange { .. })
        ),
        "{transitions:?}"
    );
}

/// Interval variance and `HAVING` over interval values require re-execution.
#[test]
fn what_is_not_maintained_is_read() {
    for statement in [
        "SELECT VAR_POP(span) FROM shifts",
        "SELECT crew, SUM(span) FROM shifts GROUP BY crew HAVING SUM(span) > 1",
        "SELECT crew, AVG(span) FROM shifts GROUP BY crew HAVING COUNT(span) > 1",
    ] {
        let registered = crate::common::semantics::register::<Pg18>(DDL, statement);
        assert!(registered.not_served_because.is_some(), "{statement}");
    }
    assert!(crate::common::semantics::register::<Pg18>(
        DDL,
        "SELECT crew, SUM(span) FROM shifts GROUP BY crew HAVING COUNT(*) > 1"
    )
    .not_served_because
    .is_none());
}

/// The replay detector folds an interval `SUM` from its retained rows,
/// empties it on a truncate as PostgreSQL's empty `sum` answers, and
/// carries it through a checkpoint.
#[test]
fn the_replay_detector_folds_an_interval_sum() {
    use subql::{ReplayAnswer, ReplayDetector, ReplayTable, ReplayValue};

    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    let shifts = catalog_helpers::table_id::<Postgres, _>(&catalog, "shifts").unwrap();
    let engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(catalog.clone());
    let spec = || SubscriptionRequest::new(1, "SELECT SUM(span) FROM shifts");
    let mut detector: ReplayDetector<Pg18> = engine
        .replay_detector(
            &spec(),
            vec![ReplayTable {
                table_id: shifts,
                rows: vec![row(1, "a", Some("1 mon")), row(2, "a", Some("infinity"))],
            }],
        )
        .unwrap();
    let sum = |detector: &ReplayDetector<Pg18>| match detector.answer() {
        ReplayAnswer::Scalar(ReplayValue::Folded(AggValue::Sum(sum))) => sum.clone(),
        other => panic!("{other:?}"),
    };
    assert_eq!(
        sum(&detector),
        Some(NumericValue::Interval(interval("infinity")))
    );
    let removal =
        TestEvent::<Pg18>::delete(shifts, row(2, "a", Some("infinity"))).with_pk_columns([0u16]);
    assert!(detector.apply_transaction(&[removal], &catalog).unwrap());
    assert_eq!(
        sum(&detector),
        Some(NumericValue::Interval(interval("1 mon")))
    );
    let truncate = TestEvent::<Pg18>::truncate(shifts);
    assert!(detector.apply_transaction(&[truncate], &catalog).unwrap());
    assert_eq!(sum(&detector), None);

    let bytes = detector.checkpoint().unwrap();
    let restored: ReplayDetector<Pg18> = engine.restore_replay_detector(&spec(), &bytes).unwrap();
    assert_eq!(restored.answer(), detector.answer());
}
