//! PostgreSQL `interval` predicates answered in process.
//!
//! PostgreSQL compares intervals by span, a month as 30 days and a day as 24
//! hours, so `1 mon` equals `30 days` though the two print differently.
//! Engines without the type re-read every interval predicate, as do the
//! aggregates and the arithmetic over one, which the engine does not model.

#![allow(clippy::unwrap_used)]

use crate::common::semantics::{notifies, register};
use subql::backend::{Interval, Pg18, Postgres, Value};

const DDL: &str = "CREATE TABLE shifts (id INT PRIMARY KEY, span INTERVAL);";

fn shift(span: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(1),
        Value::Interval(Interval::parse(span).unwrap()),
    ]
}

fn reaches(predicate: &str, span: &str) -> bool {
    notifies::<Pg18>(
        DDL,
        "shifts",
        &format!("SELECT * FROM shifts WHERE {predicate}"),
        shift(span),
    )
}

/// A quoted literal and a typed `interval` literal both read as PostgreSQL's
/// `interval_in` reads them, and equality is by span.
#[test]
fn equality_is_by_span_for_every_literal_spelling() {
    for predicate in [
        "span = '01:00:00'",
        "span = '1 hour'",
        "span = interval '60 minutes'",
        "span = interval '1' hour",
        "'PT1H' = span",
    ] {
        assert!(reaches(predicate, "01:00:00"), "{predicate}");
        assert!(!reaches(predicate, "00:02:00"), "{predicate}");
    }
    assert!(reaches("span = '1 mon'", "30 days"));
    assert!(reaches("span <> '1 mon'", "31 days"));
    assert!(!reaches("span <> '1 mon'", "720:00:00"));
    for (predicate, span, expected) in [
        ("span < '1 mon'", "29 days", true),
        ("span > '1 mon'", "31 days", true),
        ("span > '1 mon'", "30 days", false),
        ("span IN ('1 mon', '1 hour')", "30 days", true),
        ("span IN ('1 mon', '1 hour')", "2 hours", false),
        ("span BETWEEN '1 mon' AND '31 days'", "720 hours", true),
    ] {
        assert_eq!(reaches(predicate, span), expected, "{predicate}");
    }
    let (mut engine, table) = engine();
    engine
        .register(
            subql::SubscriptionRequest::new(1u64, "SELECT * FROM shifts WHERE span = $1")
                .binds(vec![Value::Interval(Interval::parse("1 mon").unwrap())]),
        )
        .unwrap();
    assert_eq!(
        engine
            .consumers(&subql::testing::TestEvent::insert(table, shift("30 days")))
            .unwrap()
            .inserted(),
        &[1],
    );
    assert_eq!(
        engine
            .consumers(&subql::testing::TestEvent::insert(table, shift("31 days")))
            .unwrap()
            .inserted(),
        [0_u64; 0]
    );
}

type PgEngine = subql::SubscriptionEngine<subql::testing::TestEvent<Pg18>, subql::DefaultIds>;

fn engine() -> (PgEngine, subql::TableId) {
    let db = crate::common::catalog(DDL);
    let table = subql::catalog_helpers::table_id::<Postgres>(&db, "shifts").unwrap();
    (subql::SubscriptionEngine::new(db), table)
}

/// Text that PostgreSQL would refuse as an interval, a field list or a
/// value PostgreSQL's grammar has no production for, or a number where an
/// interval is compared, refuses the predicate rather than registering one
/// that could never match.
#[test]
fn an_unreadable_interval_literal_is_refused() {
    let (mut engine, _) = engine();
    for predicate in [
        "span = '1 fortnight'",
        "span = 3600",
        "span = interval '1' week",
        "span = interval '1' hour(2)",
        "span = interval '1' second(2,3)",
        "span = interval x hour",
        "span IN (interval '1' week)",
        "span IN ('1 fortnight')",
        "span IN (interval '1 fortnight')",
    ] {
        assert!(
            engine
                .register(subql::SubscriptionRequest::new(
                    1u64,
                    format!("SELECT * FROM shifts WHERE {predicate}")
                ))
                .is_err(),
            "{predicate}"
        );
    }
}

/// Grouping by an interval is read from the database, and PostgreSQL refuses
/// to compare an integer with one.
#[test]
fn interval_grouping_is_reread() {
    let statement = "SELECT span, COUNT(*) FROM shifts GROUP BY span";
    let registered = register::<Pg18>(DDL, statement);
    assert!(
        registered.not_served_because.is_some(),
        "{statement} is served in process"
    );
    let statement = "SELECT * FROM shifts WHERE id = interval '1 hour'";
    let reason = crate::common::refused_by_postgres::<Pg18>(DDL, statement);
    assert!(reason.contains("42883"), "{statement}: {reason}");
}
