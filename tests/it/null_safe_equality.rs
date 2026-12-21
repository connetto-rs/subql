#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, PgVersion, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n INT, m INT)";

/// A cell the event did not carry is not `NULL`, so a null-safe comparison
/// reading it has no answer, in either polarity, and names the column.
#[test]
fn a_missing_cell_leaves_null_safe_equality_unanswered() {
    for predicate in [
        "n IS NOT DISTINCT FROM NULL",
        "n IS DISTINCT FROM NULL",
        "n IS DISTINCT FROM 3",
        "NOT (n IS NOT DISTINCT FROM m)",
    ] {
        let database = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
        let table = catalog_helpers::table_id::<Postgres, _>(&database, "t").unwrap();
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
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

/// Two spellings of one null-safe equality or truth test are one predicate,
/// as two spellings of `=` are.
#[test]
fn spellings_of_one_null_safe_equality_share_a_predicate() {
    fn created<V>(spellings: [&str; 2]) -> Vec<bool>
    where
        V: PgVersion + 'static,
    {
        let database = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, DDL).unwrap();
        let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds, ParserDB> =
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
