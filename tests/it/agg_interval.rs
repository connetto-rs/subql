//! `SUM` and `AVG` over a PostgreSQL `interval` column, maintained in
//! process.
//!
//! Both answer an interval. The total keeps months, days and microseconds
//! apart, the mean divides it as `interval_div` does, and a seed reads the
//! finite rows apart from the infinite ones so that removing an infinity
//! leaves the right total behind.

#![allow(clippy::unwrap_used)]

use subql::backend::{Interval, Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, AggregateInstallError, AggregateSeedInstall, AggregateValueUpdate,
    DefaultIds, Install, NumericValue, PgLsn, SubscriptionEngine, SubscriptionRequest, TableId,
};

const DDL: &str = "CREATE TABLE shifts (id INT PRIMARY KEY, crew TEXT, span INTERVAL);";

type Event = TestEvent<Pg18, PgLsn>;
type Engine = SubscriptionEngine<Event, DefaultIds>;

fn engine() -> (Engine, TableId) {
    let database = crate::common::catalog(DDL);
    let shifts = catalog_helpers::table_id::<Postgres>(&database, "shifts").unwrap();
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
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn sum_and_avg_follow_every_change() {
    for (total, count, expected) in [
        ("1 day", 7, "03:25:42.857143"),
        ("2000000000:00:00", 2, "1000000000:00:00"),
        ("infinity", 1, "infinity"),
    ] {
        let (mut probe, _) = engine();
        register(&mut probe, 1, "SELECT AVG(span) FROM shifts");
        let seed = if total == "infinity" {
            seed_row(None, 0, count, 0)
        } else {
            seed_row(Some(total), count, 0, 0)
        };
        let seeded = value(&install(&mut probe, 1, vec![seed]).unwrap());
        assert_eq!(
            seeded,
            AggValue::Avg(Some(NumericValue::Interval(interval(expected))))
        );
    }
    {
        let (mut probe, table) = engine();
        register(&mut probe, 1, "SELECT SUM(span) FROM shifts");
        assert_eq!(
            value(&install(&mut probe, 1, vec![seed_row(None, 0, 0, 0)]).unwrap()),
            AggValue::Sum(None)
        );
        probe.reset_aggregate_value(1);
        install(&mut probe, 1, vec![seed_row(Some("1 day"), 1, 1, 0)]).unwrap();
        assert_eq!(
            value(
                &probe
                    .aggregate_updates(&delete(table, 2, "a", Some("infinity"), 10))
                    .unwrap()
            ),
            AggValue::Sum(Some(NumericValue::Interval(interval("1 day"))))
        );
        register(
            &mut probe,
            2,
            "SELECT crew, SUM(span) FROM shifts GROUP BY crew",
        );
        install(&mut probe, 2, Vec::new()).unwrap();
        register(&mut probe, 3, "SELECT COUNT(span) FROM shifts");
        install(&mut probe, 3, vec![vec![Value::Int(0)]]).unwrap();
        for (identifier, crew, span) in [(3, "a", "1 day"), (4, "b", "2 days")] {
            let updates = probe
                .aggregate_updates(&insert(table, identifier, crew, Some(span), 20))
                .unwrap();
            let count = updates
                .iter()
                .find(|update| update.subscription == 3)
                .unwrap();
            assert_eq!(
                count.folded_value(),
                Some(AggValue::CountColumn(identifier - 2))
            );
            let grouped = updates
                .iter()
                .find(|update| update.subscription == 2)
                .unwrap();
            assert_eq!(
                grouped.group.as_ref().unwrap().values,
                vec![Value::String(crew.into())]
            );
            assert_eq!(
                grouped.folded_value(),
                Some(AggValue::Sum(Some(NumericValue::Interval(interval(span)))))
            );
        }
    }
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
    for total in ["2000000000 days", "2000000000:00:00"] {
        let (mut probe, table) = engine();
        register(&mut probe, 1, "SELECT SUM(span) FROM shifts");
        install(&mut probe, 1, vec![seed_row(Some(total), 1, 0, 0)]).unwrap();
        let updates = probe
            .aggregate_updates(&insert(table, 2, "a", Some(total), 10))
            .unwrap();
        assert_eq!(
            updates.transitions[0].reason,
            subql::MaintenanceStopReason::SumOutOfRange { table_id: table }
        );
    }
    {
        let (mut probe, table) = engine();
        register(&mut probe, 1, "SELECT SUM(span) FROM shifts");
        install(&mut probe, 1, vec![seed_row(None, 0, 0, 0)]).unwrap();
        let malformed = TestEvent::insert(
            table,
            vec![Value::Int(1), Value::String("a".into()), Value::Int(1)],
        )
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(10));
        assert_eq!(
            probe.aggregate_updates(&malformed).unwrap().transitions[0].reason,
            subql::MaintenanceStopReason::SumOutOfRange { table_id: table }
        );
        register(
            &mut probe,
            2,
            "SELECT crew, SUM(span) FROM shifts GROUP BY crew",
        );
        let mut invalid = vec![Value::String("a".into())];
        invalid.extend(seed_row(None, 0, 1, 1));
        invalid.push(Value::Int(2));
        assert_eq!(
            install(&mut probe, 2, vec![invalid]).err(),
            Some(AggregateInstallError::SumOutOfRange(2))
        );
    }
    {
        let catalog =
            crate::common::catalog("CREATE TABLE totals (id INT PRIMARY KEY, amount NUMERIC)");
        let table = catalog_helpers::table_id::<Postgres>(&catalog, "totals").unwrap();
        let mut probe: Engine = SubscriptionEngine::new(catalog);
        register(&mut probe, 1, "SELECT SUM(amount) FROM totals");
        install(&mut probe, 1, vec![vec![Value::Null, Value::Int(0)]]).unwrap();
        let malformed = TestEvent::insert(
            table,
            vec![Value::Int(1), Value::Interval(interval("1 day"))],
        )
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(10));
        assert_eq!(
            probe.aggregate_updates(&malformed).unwrap().transitions[0].reason,
            subql::MaintenanceStopReason::SumOutOfRange { table_id: table }
        );
    }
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
        assert!(
            !matches!(registered.tier, subql::Tier::InProcess(_)),
            "{statement}"
        );
        assert!(
            matches!(
                registered.not_served_because,
                Some(
                    subql::NotServed::UnfoldableAggregate { .. }
                        | subql::NotServed::UnsupportedSql(_)
                )
            ),
            "{statement}"
        );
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

    let catalog = crate::common::catalog(DDL);
    let shifts = catalog_helpers::table_id::<Postgres>(&catalog, "shifts").unwrap();
    let engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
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
