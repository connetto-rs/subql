//! `Value::Uuid` and `Value::Decimal` binds through placeholder resolution,
//! end to end against the parser-backed catalog and the `TestEvent` harness.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::{PostgreSqlDialect, SQLiteDialect};
use subql::backend::{Postgres, SQLite, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, TableId};

type PgEngine = SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB>;
type SqliteEngine = SubscriptionEngine<TestEvent<SQLite>, DefaultIds, ParserDB>;

const KEY: &str = "550e8400-e29b-41d4-a716-446655440000";
const OTHER_KEY: &str = "550e8400-e29b-41d4-a716-44665544ffff";
const PRICE: &str = "12345678901234567890.123456789";
const NEIGHBOUR_PRICE: &str = "12345678901234567890.123456788";

fn pg_engine() -> (PgEngine, TableId) {
    let db = ParserDB::parse(
        &PostgreSqlDialect {},
        "CREATE TABLE t (id INT PRIMARY KEY, key UUID, price NUMERIC);",
    )
    .expect("parse DDL");
    let table_id = catalog_helpers::table_id::<Postgres, _>(&db, "t").expect("table t exists");
    (SubscriptionEngine::new(db, PostgreSqlDialect {}), table_id)
}

fn pg_row(table_id: TableId, id: i64, key: &str, price: &str) -> TestEvent<Postgres> {
    TestEvent::<Postgres>::insert(
        table_id,
        vec![
            Value::Int(id),
            Value::Uuid(sql_values::postgres::PgUuid::parse(key).unwrap()),
            Value::Decimal(crate::common::decimal(price)),
        ],
    )
    .with_pk_columns([0u16])
}

fn matched(engine: &mut PgEngine, event: &TestEvent<Postgres>) -> Vec<u64> {
    let mut ids = engine
        .consumers(event)
        .expect("dispatch")
        .inserted()
        .to_vec();
    ids.sort_unstable();
    ids
}

/// Each bind fires on exactly the rows its inline literal fires on.
#[test]
fn uuid_and_decimal_binds_match_as_their_inline_literals() {
    let (mut engine, table_id) = pg_engine();
    let requests = [
        SubscriptionRequest::new(1u64, format!("SELECT * FROM t WHERE key = '{KEY}'")),
        SubscriptionRequest::new(2u64, "SELECT * FROM t WHERE key = $1").binds(vec![Value::Uuid(
            sql_values::postgres::PgUuid::parse(KEY).unwrap(),
        )]),
        SubscriptionRequest::new(3u64, format!("SELECT * FROM t WHERE price = {PRICE}")),
        SubscriptionRequest::new(4u64, "SELECT * FROM t WHERE price = $1")
            .binds(vec![Value::Decimal(crate::common::decimal(PRICE))]),
    ];
    for request in requests {
        engine.register(request).expect("registers");
    }

    assert_eq!(
        matched(&mut engine, &pg_row(table_id, 1, KEY, PRICE)),
        vec![1, 2, 3, 4]
    );
    assert_eq!(
        matched(
            &mut engine,
            &pg_row(table_id, 2, OTHER_KEY, NEIGHBOUR_PRICE)
        ),
        Vec::<u64>::new()
    );
}

/// An ordered comparison reads the decimal bind exactly, so the row one unit
/// in the last place below the bind stays outside `price >= $1`.
#[test]
fn an_ordered_decimal_bind_compares_without_rounding() {
    let (mut engine, table_id) = pg_engine();
    let bound = crate::common::decimal(PRICE);
    engine
        .register(
            SubscriptionRequest::new(1u64, "SELECT * FROM t WHERE price >= $1")
                .binds(vec![Value::Decimal(bound)]),
        )
        .expect("registers");

    assert_eq!(
        matched(&mut engine, &pg_row(table_id, 1, KEY, PRICE)),
        vec![1]
    );
    assert_eq!(
        matched(&mut engine, &pg_row(table_id, 2, KEY, NEIGHBOUR_PRICE)),
        Vec::<u64>::new()
    );
}

/// SQLite carries a uuid as its text and binds it through a positional `?`.
#[test]
fn a_positional_uuid_bind_matches_on_sqlite() {
    let db = ParserDB::parse(
        &SQLiteDialect {},
        "CREATE TABLE u (id UUID PRIMARY KEY, name TEXT);",
    )
    .expect("parse DDL");
    let table_id = catalog_helpers::table_id::<Postgres, _>(&db, "u").expect("table u exists");
    let mut engine: SqliteEngine = SubscriptionEngine::new(db, SQLiteDialect {});
    engine
        .register(
            SubscriptionRequest::new(1u64, "SELECT * FROM u WHERE id = ?")
                .binds(vec![Value::Uuid(KEY.into())]),
        )
        .expect("registers");

    let row = |key: &str| {
        TestEvent::<SQLite>::insert(table_id, vec![Value::Uuid(key.into()), Value::Null])
            .with_pk_columns([0u16])
    };
    assert_eq!(
        engine
            .consumers(&row(KEY))
            .expect("dispatch")
            .inserted()
            .to_vec(),
        vec![1u64]
    );
    assert_eq!(
        engine
            .consumers(&row(OTHER_KEY))
            .expect("dispatch")
            .inserted()
            .to_vec(),
        Vec::<u64>::new()
    );
}
