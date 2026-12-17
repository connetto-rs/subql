#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;

use subql::backend::{Pg18, PgVersion, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, NotServed, SubscriptionEngine, SubscriptionRequest};

/// `label` carries the database default collation, `strict` carries `C`.
const PG_DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, label TEXT, \
                      strict TEXT COLLATE \"C\")";

/// Register `predicate`, insert one row whose text column holds `text`,
/// and answer whether the row matched. `None` when the predicate is not
/// served in process.
fn matched<V>(ddl: &str, predicate: &str, column: usize, text: &str) -> Option<bool>
where
    V: PgVersion + 'static,
{
    let database = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, ddl).unwrap();
    let table = catalog_helpers::table_id::<Postgres, _>(&database, "t").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database);
    let registered = engine
        .register(SubscriptionRequest::new(7, predicate))
        .expect("the predicate registers on some tier");
    if registered.not_served_because.is_some() {
        return None;
    }
    let mut cells: Vec<Value<Postgres<V>>> = (0..3).map(|_| Value::Null).collect();
    cells[0] = Value::Int(1);
    cells[column] = Value::String(text.to_string());
    Some(
        !engine
            .consumers(&TestEvent::insert(table, cells))
            .expect("dispatch succeeds")
            .inserted()
            .is_empty(),
    )
}

/// Why a predicate is not served, or `None` when it is.
fn refusal<V>(ddl: &str, predicate: &str) -> Option<NotServed<V>>
where
    V: PgVersion + 'static,
{
    let database = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, ddl).unwrap();
    let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database);
    engine
        .register(SubscriptionRequest::new(7, predicate))
        .expect("the predicate registers on some tier")
        .not_served_because
}

fn pg(predicate: &str, column: usize, text: &str) -> Option<bool> {
    matched::<Pg18>(PG_DDL, predicate, column, text)
}

/// The finding: `ILIKE` is served only where the collation folds ASCII
/// only, since no other folding is reproducible.
#[test]
fn ilike_is_restricted_to_a_reproducible_collation() {
    let refused = refusal::<Pg18>(PG_DDL, "SELECT * FROM t WHERE label ILIKE 'abc'");
    assert!(
        matches!(refused, Some(NotServed::CollationNotReproducible { .. })),
        "the database default folds by locale, which is not reproducible, got {refused:?}"
    );
    assert!(
        refusal::<Pg18>(PG_DDL, "SELECT * FROM t WHERE strict ILIKE 'abc'",).is_none(),
        "a `C` collation folds ASCII only, which is exactly reproducible"
    );
}

/// The length-changing fold: `lower('İ')` is one character on the server
/// and two in Rust, so `_` must not match what Rust's folding produced.
#[test]
fn ilike_underscore_survives_a_length_changing_fold() {
    assert_eq!(
        pg("SELECT * FROM t WHERE strict ILIKE 'i_'", 2, "İ"),
        Some(false),
        "measured: the server answers false, and Rust's two-character fold answered true"
    );
    assert_eq!(
        pg("SELECT * FROM t WHERE strict ILIKE '_'", 2, "İ"),
        Some(true),
        "measured: one character, so one wildcard matches it"
    );
    assert_eq!(
        pg("SELECT * FROM t WHERE strict ILIKE 'i'", 2, "İ"),
        Some(false),
        "measured: a `C` collation folds ASCII only, so this letter is not `i`"
    );
}

/// Non-ASCII stays untouched under the collation subql serves, measured.
#[test]
fn ilike_leaves_non_ascii_alone_under_the_c_collation() {
    assert_eq!(
        pg("SELECT * FROM t WHERE strict ILIKE 'ä'", 2, "Ä"),
        Some(false),
        "measured: `C` folds ASCII only, so these two are not equal"
    );
    assert_eq!(
        pg("SELECT * FROM t WHERE strict ILIKE 'σοφος'", 2, "ΣΟΦΟΣ"),
        Some(false),
        "measured: the server answers false here even under its own locale"
    );
}

/// ASCII `ILIKE` is the control, and it matches in either direction.
#[test]
fn ascii_ilike_matches_either_way() {
    assert_eq!(
        pg("SELECT * FROM t WHERE strict ILIKE 'abc'", 2, "ABC"),
        Some(true)
    );
    assert_eq!(
        pg("SELECT * FROM t WHERE strict ILIKE 'A%'", 2, "abc"),
        Some(true)
    );
}

/// PostgreSQL's `LIKE` is case-sensitive under every collation, measured,
/// so it is untouched.
#[test]
fn pg_like_stays_case_sensitive() {
    assert_eq!(
        pg("SELECT * FROM t WHERE label LIKE 'abc'", 1, "ABC"),
        Some(false),
        "measured: `'ABC' LIKE 'abc'` is false on PostgreSQL"
    );
}
