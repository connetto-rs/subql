//! UUID and decimal binds retain their PostgreSQL comparison semantics.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest, TableId};

type PgEngine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;

const KEY: &str = "550e8400-e29b-41d4-a716-446655440000";
const OTHER_KEY: &str = "550e8400-e29b-41d4-a716-44665544ffff";
const PRICE: &str = "12345678901234567890.123456789";
const NEIGHBOUR_PRICE: &str = "12345678901234567890.123456788";

fn pg_engine() -> (PgEngine, TableId) {
    let db =
        crate::common::catalog("CREATE TABLE t (id INT PRIMARY KEY, key UUID, price NUMERIC);");
    let table_id = catalog_helpers::table_id::<Postgres>(&db, "t").expect("table t exists");
    (SubscriptionEngine::new(db), table_id)
}

fn pg_row(table_id: TableId, id: i64, key: &str, price: &str) -> TestEvent<Pg18> {
    TestEvent::<Pg18>::insert(
        table_id,
        vec![
            Value::Int(id),
            Value::Uuid(sql_values::postgres::PgUuid::parse(key).unwrap()),
            Value::Decimal(crate::common::decimal(price)),
        ],
    )
    .with_pk_columns([0u16])
}

fn matched(engine: &mut PgEngine, event: &TestEvent<Pg18>) -> Vec<u64> {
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
