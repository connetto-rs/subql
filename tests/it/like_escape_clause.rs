#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, PgVersion, Postgres, Value};
use subql::testing::TestEvent;
use subql::PgDieselDatabase;
use subql::{catalog_helpers, DefaultIds, NotServed, SubscriptionEngine, SubscriptionRequest};

const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, label TEXT COLLATE \"C\")";

/// What an engine did with `predicate` over one row whose `label` is `text`.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Selected,
    NotSelected,
    /// The row was refused, as an engine that raises refuses it.
    Refused,
    /// Not served in process.
    Routed,
}

fn outcome<V>(ddl: &str, predicate: &str, text: &str) -> Outcome
where
    V: PgVersion + 'static,
{
    let database = crate::common::catalog(ddl);

    let table = catalog_helpers::table_id::<Postgres>(&database, "t").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds> =
        SubscriptionEngine::new(database);
    let registered = engine
        .register(SubscriptionRequest::new(
            7u64,
            format!("SELECT * FROM t WHERE {predicate}"),
        ))
        .unwrap_or_else(|error| panic!("{predicate} registers on some tier, got {error:?}"));
    if let Some(reason) = registered.not_served_because {
        assert!(
            matches!(reason, NotServed::UnsupportedSql(_)),
            "{predicate}: {reason}"
        );
        return Outcome::Routed;
    }
    let notifications = engine
        .consumers(&TestEvent::insert(
            table,
            vec![Value::Int(1), Value::String(text.to_string())],
        ))
        .unwrap();
    if !notifications.evaluation_failures().is_empty() {
        Outcome::Refused
    } else if notifications.inserted().is_empty() {
        Outcome::NotSelected
    } else {
        Outcome::Selected
    }
}

fn pg(predicate: &str, text: &str) -> Outcome {
    outcome::<Pg18>(PG_DDL, predicate, text)
}

/// A clause an engine rejects or reads by a setting subql cannot see is
/// routed to the engine.
#[test]
fn a_clause_the_engine_rejects_or_reads_by_setting_is_routed() {
    {
        for predicate in ["label LIKE 'ab' ESCAPE 'xy'", "label LIKE 'ab' ESCAPE NULL"] {
            assert_eq!(
                pg(predicate, "ab"),
                Outcome::Routed,
                "PostgreSQL {predicate}"
            );
        }
        assert_eq!(pg("label LIKE 'aé%b' ESCAPE 'é'", "a%b"), Outcome::Selected);
    }

    {
        assert_eq!(pg("label LIKE 'a!' ESCAPE '!'", "ab"), Outcome::Refused);
    }
}

/// The escape is part of what a filter asks, so two escapes over one pattern
/// are two predicates and never share an answer.
#[test]
fn two_escapes_over_one_pattern_are_two_predicates() {
    {
        let database = crate::common::catalog(PG_DDL);
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(database);

        let mut hashes = Vec::new();
        for (consumer, predicate) in [
            (1u64, "label LIKE 'a!%' ESCAPE '!'"),
            (2u64, r"label LIKE 'a!%' ESCAPE '\'"),
            (3u64, "label LIKE 'a!%'"),
        ] {
            let registered = engine
                .register(SubscriptionRequest::new(
                    consumer,
                    format!("SELECT * FROM t WHERE {predicate}"),
                ))
                .unwrap();
            let subql::Tier::InProcess(served) = registered.tier else {
                panic!("{predicate} is served in process");
            };
            assert!(served.created_new_predicate, "{predicate}");
            hashes.push(served.predicate_hash);
        }
        hashes.sort_unstable();
        hashes.dedup();
        assert_eq!(hashes.len(), 3);
        let table = catalog_helpers::table_id::<Postgres>(&engine_database(), "t").unwrap();

        let notified = engine
            .consumers(&TestEvent::insert(
                table,
                vec![Value::Int(1), Value::String("a%".into())],
            ))
            .unwrap()
            .inserted()
            .to_vec();
        assert_eq!(notified, vec![1], "only `!` escapes the `%`");
    }

    {
        use Outcome::{NotSelected, Selected};
        for (predicate, text, expected) in [
            ("label LIKE 'a!%b' ESCAPE '!'", "a%b", Selected),
            ("label LIKE 'a!%b' ESCAPE '!'", "axb", NotSelected),
            ("label LIKE 'a!_b' ESCAPE '!'", "axb", NotSelected),
            ("label LIKE 'a!b' ESCAPE '!'", "ab", Selected),
            ("label LIKE 'a%%' ESCAPE '%'", "a%", Selected),
            ("label LIKE 'a%%' ESCAPE '%'", "ab", NotSelected),
            ("label LIKE 'a!' ESCAPE '!'", "a", NotSelected),
            ("label NOT LIKE 'a!%b' ESCAPE '!'", "axb", Selected),
        ] {
            assert_eq!(
                pg(predicate, text),
                expected,
                "PostgreSQL {predicate} over {text}"
            );
        }
    }

    {
        assert_eq!(
            pg(r"label LIKE 'a\%' ESCAPE '!'", r"a\xyz"),
            Outcome::Selected
        );
        assert_eq!(
            pg(r"label LIKE 'a\%' ESCAPE '!'", "a%"),
            Outcome::NotSelected
        );
        assert_eq!(pg("label LIKE 'a%b' ESCAPE ''", "axb"), Outcome::Selected);
        assert_eq!(pg(r"label LIKE 'a\%' ESCAPE ''", r"a\x"), Outcome::Selected);
    }

    {
        assert_eq!(
            pg("label ILIKE 'A!%B' ESCAPE '!'", "a%b"),
            Outcome::Selected
        );
        assert_eq!(
            pg("label ILIKE 'A!%B' ESCAPE '!'", "axb"),
            Outcome::NotSelected
        );
    }
}

fn engine_database() -> PgDieselDatabase {
    crate::common::catalog(PG_DDL)
}
