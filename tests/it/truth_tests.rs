#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Backend, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, NotServed, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n INT, m INT, flag BOOLEAN)";

/// Why `predicate` over `t` is not served in process, `None` when it is.
fn not_served<B, D>(dialect: D, predicate: &str) -> Option<NotServed<B>>
where
    B: Backend<Dialect = D> + subql::compiler::SqlLiteralParse,
    D: sqlparser::dialect::Dialect,
{
    let database = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    let mut engine: SubscriptionEngine<TestEvent<B>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database, dialect);
    engine
        .register(SubscriptionRequest::new(
            7u64,
            format!("SELECT * FROM t WHERE {predicate}"),
        ))
        .unwrap_or_else(|error| panic!("{predicate} registers on some tier, got {error:?}"))
        .not_served_because
}

const EVERYWHERE: [&str; 6] = [
    "(n = m) IS TRUE",
    "(n = m) IS NOT TRUE",
    "(n = m) IS FALSE",
    "(n = m) IS NOT FALSE",
    "flag IS TRUE",
    "NOT ((n > 1 AND m < 5) IS FALSE)",
];

const UNKNOWN: [&str; 3] = [
    "(n = m) IS UNKNOWN",
    "(n = m) IS NOT UNKNOWN",
    "flag IS NOT UNKNOWN",
];

#[test]
fn each_engine_serves_the_truth_tests_it_accepts() {
    for predicate in EVERYWHERE.iter().chain(&UNKNOWN) {
        assert_eq!(
            not_served::<Postgres, _>(PostgreSqlDialect {}, predicate),
            None,
            "PostgreSQL serves {predicate}"
        );
    }
}

/// A non-boolean operand is where the engines disagree, so it is left to
/// the engine: PostgreSQL raises and the others read a number's truth.
#[test]
fn a_non_boolean_operand_is_left_to_the_engine() {
    for predicate in [
        "n IS TRUE",
        "(n + 1) IS NOT FALSE",
        "n AND flag",
        "COALESCE(n, 0)",
        "NOT (n + 1)",
    ] {
        assert!(
            not_served::<Postgres, _>(PostgreSqlDialect {}, predicate).is_some(),
            "PostgreSQL routes {predicate}"
        );
    }
}

/// A cell the event did not carry is not `NULL`. A truth test reading it
/// has no answer, although it maps a present `NULL` decisively, and a
/// present `NULL` beside an absent cell it never reads still answers.
#[test]
fn a_missing_cell_leaves_a_truth_test_unanswered() {
    let dispatch = |predicate: &str, row: Vec<Value<Postgres>>| {
        let database = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
        let table = catalog_helpers::table_id::<Postgres, _>(&database, "t").unwrap();
        let mut engine: SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB> =
            SubscriptionEngine::new(database, PostgreSqlDialect {});
        engine
            .register(SubscriptionRequest::new(
                1u64,
                format!("SELECT * FROM t WHERE {predicate}"),
            ))
            .unwrap();
        let notifications = engine.consumers(&TestEvent::insert(table, row)).unwrap();
        (
            notifications.inserted().to_vec(),
            notifications
                .unanswered()
                .iter()
                .map(|entry| entry.column)
                .collect::<Vec<_>>(),
        )
    };
    let n_missing = || vec![Value::Int(1), Value::Missing, Value::Int(3), Value::Null];
    for predicate in [
        "(n = m) IS NOT TRUE",
        "(n = m) IS UNKNOWN",
        "(n = m) IS FALSE",
        "NOT ((n = m) IS NOT UNKNOWN)",
    ] {
        assert_eq!(
            dispatch(predicate, n_missing()),
            (vec![], vec![1]),
            "{predicate} is unanswered for want of `n`"
        );
    }
    // A decisive conjunct settles the condition although `n` is absent, so
    // the test answers.
    assert_eq!(
        dispatch("(m = 4 AND n = 3) IS FALSE", n_missing()),
        (vec![1], vec![]),
        "`m = 4` is false, so the conjunction is false whatever `n` holds"
    );
    // `flag` is a present `NULL`, so the conjunction is false or unknown and
    // never true whatever `n` holds, which settles the test although `n` is
    // absent.
    assert_eq!(
        dispatch(
            "(n = 3 AND flag) IS TRUE",
            vec![Value::Int(1), Value::Missing, Value::Int(3), Value::Null]
        ),
        (vec![], vec![]),
        "a conjunction a `NULL` keeps from being true is not `TRUE`"
    );
    assert_eq!(
        dispatch("flag IS UNKNOWN", n_missing()),
        (vec![1], vec![]),
        "a present `NULL` is unknown, and that is an answer"
    );
    assert_eq!(
        dispatch(
            "flag IS UNKNOWN",
            vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Missing]
        ),
        (vec![], vec![3]),
        "an absent flag might hold anything"
    );
}
