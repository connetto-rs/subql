//! A row-value `IN` over a list of bound rows is matched in process.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use subql::backend::{Backend, Postgres, SQLite, Value};
use subql::compiler::SqlLiteralParse;
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, Tier};

/// Register `sql` with two `(quantity, status)` rows bound, then insert one
/// row per pairing of their fields and report which rows matched.
fn matched_rows<B>(ddl: &str, sql: &str) -> Vec<(i64, &'static str)>
where
    B: Backend<Int = i64, String = String> + SqlLiteralParse + 'static,
    B::Dialect: sqlparser::dialect::Dialect + Default,
{
    let database = ParserDB::parse::<B::Dialect>(ddl).unwrap();
    let table = catalog_helpers::table_id::<B, _>(&database, "orders").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<B>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database, B::Dialect::default());
    let registered = engine
        .register(SubscriptionRequest::new(1u64, sql).binds(vec![
            Value::Int(3),
            Value::String("seed".into()),
            Value::Int(7),
            Value::String("live".into()),
        ]))
        .unwrap();
    assert!(
        matches!(registered.tier, Tier::InProcess(_)) && registered.not_served_because.is_none(),
        "`{sql}` is matched in process"
    );
    let mut matched = Vec::new();
    for (id, (quantity, status)) in [(3, "seed"), (7, "live"), (3, "live"), (7, "seed")]
        .into_iter()
        .enumerate()
    {
        let event = TestEvent::<B>::insert(
            table,
            vec![
                Value::Int(i64::try_from(id).unwrap()),
                Value::Int(quantity),
                Value::String(status.into()),
            ],
        )
        .with_pk_columns([0u16]);
        if !engine.consumers(&event).unwrap().inserted().is_empty() {
            matched.push((quantity, status));
        }
    }
    matched
}

#[test]
fn a_numbered_bind_list_matches_only_its_rows() {
    assert_eq!(
        matched_rows::<Postgres>(
            "CREATE TABLE orders (id INT PRIMARY KEY, quantity INT, status TEXT);",
            "SELECT * FROM orders WHERE (quantity, status) IN (($1, $2), ($3, $4))",
        ),
        [(3, "seed"), (7, "live")]
    );
}

#[test]
fn a_positional_bind_list_matches_only_its_rows() {
    assert_eq!(
        matched_rows::<SQLite>(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, quantity INTEGER, status TEXT);",
            "SELECT * FROM orders WHERE (quantity, status) NOT IN ((?, ?), (?, ?))",
        ),
        [(3, "live"), (7, "seed")]
    );
}

/// A list longer than the expression depth limit is matched in process, so
/// its rows nest as a balanced disjunction rather than a chain of `OR`s.
#[test]
fn a_list_past_the_depth_limit_matches_in_process() {
    let database = ParserDB::parse::<sqlparser::dialect::PostgreSqlDialect>(
        "CREATE TABLE orders (id INT PRIMARY KEY, quantity INT, status TEXT);",
    )
    .unwrap();
    let table = catalog_helpers::table_id::<Postgres, _>(&database, "orders").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database, sqlparser::dialect::PostgreSqlDialect {});
    let rows: Vec<String> = (0..200).map(|n| format!("({n}, 's{n}')")).collect();
    let sql = format!(
        "SELECT * FROM orders WHERE (quantity, status) IN ({})",
        rows.join(", ")
    );
    let registered = engine
        .register(SubscriptionRequest::new(1u64, sql))
        .unwrap();
    assert!(
        matches!(registered.tier, Tier::InProcess(_)) && registered.not_served_because.is_none(),
        "a 200-row list is matched in process"
    );
    let matches = |engine: &mut SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB>,
                   status: &str| {
        let event = TestEvent::<Postgres>::insert(
            table,
            vec![Value::Int(1), Value::Int(150), Value::String(status.into())],
        )
        .with_pk_columns([0u16]);
        !engine.consumers(&event).unwrap().inserted().is_empty()
    };
    assert!(matches(&mut engine, "s150"), "its 151st row matches");
    assert!(
        !matches(&mut engine, "s151"),
        "a row pairing two of its fields does not"
    );
}
