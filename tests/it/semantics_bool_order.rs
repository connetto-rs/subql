#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

type PgEngine = SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB>;

const PG_DDL: &str = "CREATE TABLE flags (id INT PRIMARY KEY, flag BOOLEAN)";

/// Whether the one subscription registered for `predicate` sees a row whose
/// `flag` cell is `cell`.
fn pg_notifies(predicate: &str, cell: Value<Postgres>) -> bool {
    let db = ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).expect("DDL parses");
    let table = catalog_helpers::table_id::<subql::backend::Postgres, _>(&db, "flags")
        .expect("flags is in the catalog");
    let mut engine: PgEngine = SubscriptionEngine::new(db, PostgreSqlDialect {});
    engine
        .register(SubscriptionRequest::new(1u64, predicate))
        .expect("the predicate registers");
    let notifications = engine
        .consumers(&TestEvent::insert(table, vec![Value::Int(1), cell]))
        .expect("dispatch succeeds");
    !notifications.inserted().is_empty()
}

/// The finding: `flag > false` on a true row is a row in PostgreSQL, and the
/// rest of the order follows from the same rule.
#[test]
fn bool_ordering_matches_the_engine() {
    assert!(
        pg_notifies("SELECT * FROM flags WHERE flag > false", Value::Bool(true)),
        "PostgreSQL sorts false below true, so a true row is above the bound"
    );
    assert!(
        !pg_notifies("SELECT * FROM flags WHERE flag > false", Value::Bool(false)),
        "a false row is not above false"
    );
    assert!(
        pg_notifies("SELECT * FROM flags WHERE flag < true", Value::Bool(false)),
        "the other direction follows the same order"
    );
    assert!(
        pg_notifies("SELECT * FROM flags WHERE flag >= true", Value::Bool(true)),
        "an inclusive bound holds at the value itself"
    );
}
