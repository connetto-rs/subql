//! Shared registration and dispatch helpers.

use sql_traits::structs::ParserDB;

use subql::backend::Pg18;
use subql::backend::PgVersion;
use subql::backend::Postgres;
use subql::backend::Value;
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, Registered, SubscriptionEngine, SubscriptionRequest};

/// Register `predicate` over `table` and insert `row`, answering the consumers it reached and the columns it left unanswered.
pub fn dispatch(
    ddl: &str,
    table: &str,
    predicate: &str,
    row: Vec<Value<Postgres>>,
) -> (Vec<u64>, Vec<u16>) {
    let database =
        ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, ddl).expect("DDL parses");
    let table_id = catalog_helpers::table_id::<Postgres, _>(&database, table)
        .expect("the table is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(database);
    engine
        .register(SubscriptionRequest::new(
            1u64,
            format!("SELECT * FROM {table} WHERE {predicate}"),
        ))
        .expect("registration succeeds");
    let notifications = engine
        .consumers(&TestEvent::insert(table_id, row))
        .expect("dispatch succeeds");
    (
        notifications.inserted().to_vec(),
        notifications
            .unanswered()
            .iter()
            .map(|entry| entry.column)
            .collect(),
    )
}

/// Register `predicate`, assert it is answered in process, and report
/// whether an insert of `cells` into `table` reaches a consumer.
pub fn notifies<V>(ddl: &str, table: &str, predicate: &str, cells: Vec<Value<Postgres<V>>>) -> bool
where
    V: PgVersion + 'static,
{
    let db = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, ddl).expect("DDL parses");
    // Every copy resolved the table through `Postgres` whatever the backend.
    let table_id =
        catalog_helpers::table_id::<Postgres, _>(&db, table).expect("the table is in the catalog");
    let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db);
    let registered = engine
        .register(SubscriptionRequest::new(1u64, predicate))
        .expect("the predicate registers");
    assert!(
        registered.not_served_because.is_none(),
        "{predicate} is meant to be answered in process, and it was refused: {:?}",
        registered.not_served_because
    );
    let notifications = engine
        .consumers(&TestEvent::insert(table_id, cells))
        .expect("dispatch succeeds");
    !notifications.inserted().is_empty()
}

/// The registration for `predicate`, for the tests that assert a tier or a
/// refusal cause rather than an answer.
pub fn register<V>(ddl: &str, predicate: &str) -> Registered<V>
where
    V: PgVersion + 'static,
{
    let db = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, ddl).expect("DDL parses");
    let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db);
    engine
        .register(SubscriptionRequest::new(1u64, predicate))
        .expect("registration succeeds, in process or as a read")
}

/// Whether `predicate` is answered in process. A registration that fails,
/// as a statement the engine itself would refuse does, is not.
pub fn served<V>(ddl: &str, predicate: &str) -> bool
where
    V: PgVersion + 'static,
{
    let db = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, ddl).expect("DDL parses");
    let mut engine: SubscriptionEngine<TestEvent<V>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db);
    engine
        .register(SubscriptionRequest::new(1u64, predicate))
        .is_ok_and(|registered| registered.not_served_because.is_none())
}
