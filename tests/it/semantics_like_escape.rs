#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, DefaultIds, EvaluationRefusal, SubscriptionEngine, SubscriptionRequest,
};

const DDL: &str = "CREATE TABLE names (id INT PRIMARY KEY, name TEXT)";

fn pg_notifies(predicate: &str, name: &str) -> bool {
    crate::common::semantics::notifies::<Pg18>(
        DDL,
        "names",
        predicate,
        vec![Value::Int(1), Value::String(name.to_string())],
    )
}

/// The finding: an escaped wildcard is a literal wildcard character.
#[test]
fn like_backslash_escapes_a_wildcard() {
    assert!(
        pg_notifies(r"SELECT * FROM names WHERE name LIKE 'a\%b'", "a%b"),
        "the escaped percent sign matches a literal percent sign"
    );
    assert!(
        !pg_notifies(r"SELECT * FROM names WHERE name LIKE 'a\%b'", "axxb"),
        "an escaped percent sign is no longer a wildcard"
    );
    assert!(
        pg_notifies(r"SELECT * FROM names WHERE name LIKE 'a\_b'", "a_b"),
        "the same rule holds for the single-character wildcard"
    );
    assert!(
        !pg_notifies(r"SELECT * FROM names WHERE name LIKE 'a\_b'", "axb"),
        "an escaped underscore is no longer a wildcard"
    );
}

/// A pattern whose last character is the escape character escapes nothing.
/// Measured on 16.11: PostgreSQL raises `LIKE pattern must not end with
/// escape character` once its matcher reaches that character with input
/// still to read, and answers false when the input ran out first. So the
/// row that still has input to match is a per-subscription evaluation
/// failure, and the row that does not is a plain no-match.
///
/// The walk has reproduced that condition since this phase landed; what was
/// missing was a channel to report it, which the overflow work built.
#[test]
fn a_pattern_ending_with_the_escape_fails_the_subscription() {
    let db = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("DDL parses");
    let table =
        catalog_helpers::table_id::<Postgres, _>(&db, "names").expect("names is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db);
    let subscription = engine
        .register(SubscriptionRequest::new(
            1u64,
            r"SELECT * FROM names WHERE name LIKE 'a\'",
        ))
        .expect("the predicate registers")
        .subscription_id;

    let dispatch = |engine: &mut SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>,
                    name: &str| {
        engine
            .consumers(&TestEvent::insert(
                table,
                vec![Value::Int(1), Value::String(name.to_string())],
            ))
            .expect("dispatch succeeds")
    };

    // Input remains when the matcher arrives, which is what PostgreSQL
    // refuses.
    let refused = dispatch(&mut engine, "ab");
    assert_eq!(
        refused
            .evaluation_failures()
            .iter()
            .map(|failure| (failure.subscription_id, failure.refusal))
            .collect::<Vec<_>>(),
        vec![(subscription, EvaluationRefusal::LikePatternEndsWithEscape)],
        "the report names the subscription and the malformed pattern"
    );
    assert_eq!(refused.inserted(), &[] as &[u64]);

    // The input ran out first, so the server answers false and so does this.
    let exhausted = dispatch(&mut engine, "a");
    assert!(
        exhausted.evaluation_failures().is_empty(),
        "PostgreSQL answers false here rather than raising"
    );
    assert_eq!(exhausted.inserted(), &[] as &[u64]);
}
