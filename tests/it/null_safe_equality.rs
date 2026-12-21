#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, PgVersion, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, NotServed, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n INT, m INT)";

fn not_served<V>(ddl: &str, predicate: &str) -> Option<NotServed<V>>
where
    V: PgVersion + 'static,
{
    let database = crate::common::catalog(ddl);
    let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds> =
        SubscriptionEngine::new(database);
    engine
        .register(SubscriptionRequest::new(
            7u64,
            format!("SELECT * FROM t WHERE {predicate}"),
        ))
        .unwrap_or_else(|error| panic!("{predicate} registers on some tier, got {error:?}"))
        .not_served_because
}

/// A cell the event did not carry is not `NULL`, so a null-safe comparison
/// reading it has no answer, in either polarity, and names the column.
#[test]
fn a_missing_cell_leaves_null_safe_equality_unanswered() {
    {
        for predicate in [
            "n IS NOT DISTINCT FROM NULL",
            "n IS DISTINCT FROM NULL",
            "n IS DISTINCT FROM 3",
            "NOT (n IS NOT DISTINCT FROM m)",
        ] {
            let database = crate::common::catalog(DDL);
            let table = catalog_helpers::table_id::<Postgres>(&database, "t").unwrap();
            let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
                SubscriptionEngine::new(database);
            engine
                .register(SubscriptionRequest::new(
                    1u64,
                    format!("SELECT * FROM t WHERE {predicate}"),
                ))
                .unwrap();
            let notifications = engine
                .consumers(&TestEvent::insert(
                    table,
                    vec![Value::Int(1), Value::Missing, Value::Null],
                ))
                .unwrap();
            assert!(notifications.inserted().is_empty(), "{predicate}");
            assert_eq!(
                notifications
                    .unanswered()
                    .iter()
                    .map(|entry| entry.column)
                    .collect::<Vec<_>>(),
                vec![1],
                "{predicate} is unanswered for want of `n`"
            );
        }
    }

    {
        for predicate in [
            "n IS NOT DISTINCT FROM m",
            "n IS DISTINCT FROM 3",
            "NOT (n IS DISTINCT FROM NULL)",
        ] {
            assert_eq!(
                not_served::<Pg18>(DDL, predicate),
                None,
                "PostgreSQL serves {predicate}"
            );
        }
        for predicate in ["n <=> m", "NOT (n <=> 3)", "n <=> NULL"] {
            assert!(
                not_served::<Pg18>(DDL, predicate).is_some(),
                "PostgreSQL rejects {predicate}"
            );
        }
    }

    {
        const PG_DDL: &str = "CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', \
                          deterministic = false); \
                          CREATE TABLE t (id INT PRIMARY KEY, label TEXT, \
                          strict TEXT COLLATE \"C\", folded TEXT COLLATE \"ci\", n INT, big BIGINT, \
                          doc JSON, bin JSONB)";
        let outcome = |predicate: &str| -> Result<bool, subql::RegisterError> {
            let database = crate::common::catalog(PG_DDL);
            let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
                SubscriptionEngine::new(database);
            engine
                .register(SubscriptionRequest::new(
                    7u64,
                    format!("SELECT * FROM t WHERE {predicate}"),
                ))
                .map(|registered| registered.not_served_because.is_none())
        };
        for (left, right) in [
            ("label", "'a'"),
            ("strict", "'a'"),
            ("label", "strict"),
            ("folded", "'a'"),
            ("n", "big"),
            ("doc", "'{}'"),
            ("bin", "'{}'"),
        ] {
            let equality = outcome(&format!("{left} = {right}"));
            let null_safe = outcome(&format!("{left} IS NOT DISTINCT FROM {right}"));
            assert_eq!(
                null_safe.map_err(|error| error.to_string()),
                equality.map_err(|error| error.to_string()),
                "{left} against {right}"
            );
        }
    }
}

/// Two spellings of one null-safe equality or truth test are one predicate,
/// as two spellings of `=` are.
#[test]
fn spellings_of_one_null_safe_equality_share_a_predicate() {
    fn created<V>(spellings: [&str; 2]) -> Vec<bool>
    where
        V: PgVersion + 'static,
    {
        let database = crate::common::catalog(DDL);
        let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds> =
            SubscriptionEngine::new(database);
        spellings
            .iter()
            .enumerate()
            .map(|(consumer, predicate)| {
                let registered = engine
                    .register(SubscriptionRequest::new(
                        u64::try_from(consumer).unwrap(),
                        format!("SELECT * FROM t WHERE {predicate}"),
                    ))
                    .unwrap();
                let subql::Tier::InProcess(served) = registered.tier else {
                    panic!("{predicate} is served in process");
                };
                served.created_new_predicate
            })
            .collect()
    }
    for spellings in [
        ["n IS NOT DISTINCT FROM m", "M IS NOT DISTINCT FROM (N)"],
        ["n IS DISTINCT FROM 3", "(N) IS DISTINCT FROM 3"],
        ["(n = m) IS TRUE", "(M = N) IS TRUE"],
    ] {
        assert_eq!(
            created::<Pg18>(spellings),
            vec![true, false],
            "{spellings:?}"
        );
    }
}
