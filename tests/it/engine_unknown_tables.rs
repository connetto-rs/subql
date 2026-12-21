//! What an event for a table nobody subscribes to answers, and what a
//! reopened store hands out as the next identity.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, DefaultIds, DispatchError, SubscriptionEngine, SubscriptionRequest, TableId,
};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT);\
                   CREATE TABLE invoices (id INT PRIMARY KEY, state TEXT);";

use crate::common::store::TempStore;

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

fn catalog() -> ParserDB {
    ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("parse DDL")
}

fn table(name: &str) -> TableId {
    catalog_helpers::table_id::<Postgres, _>(&catalog(), name).expect("the table is in the catalog")
}

/// A table the catalog does not have at all is an error, on both paths.
///
/// That is a caller bug or schema drift rather than an uninteresting
/// change, and answering it with a quiet empty success hides both.
#[test]
fn a_table_outside_the_catalog_is_refused() {
    let mut engine = Engine::new(catalog());
    engine
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT * FROM orders WHERE status = 'paid'",
        ))
        .expect("registers");

    let absent = TableId::from(9999u32);
    let event = TestEvent::insert(absent, vec![Value::Int(1)]).with_pk_columns([0u16]);

    assert!(
        matches!(
            engine.consumers(&event),
            Err(DispatchError::UnknownTableId(id)) if id == absent
        ),
        "the id nobody can resolve is named"
    );
    assert!(
        matches!(
            engine.dispatch(&event),
            Err(DispatchError::UnknownTableId(id)) if id == absent
        ),
        "and dispatch refuses it too"
    );
}

/// A reopened store never hands out an identity it already gave away.
///
/// One counter serves every answer, and restoring has to move it past
/// the highest identity it brought back. Leaving it where it was hands
/// the next registration an identity a restored answer already holds,
/// and then ending one of them ends the other.
#[test]
fn a_reopened_store_hands_out_a_fresh_identity() {
    let store = TempStore::new();
    let mut engine = store.open(catalog());
    let mut restored_ids = Vec::new();
    for consumer in 1u64..=3 {
        restored_ids.push(
            engine
                .register(SubscriptionRequest::new(
                    consumer,
                    format!("SELECT * FROM orders WHERE status = 'paid{consumer}'"),
                ))
                .expect("registers")
                .subscription_id,
        );
    }
    engine.snapshot_table(table("orders")).expect("snapshot");
    drop(engine);

    let mut reopened = store.open(catalog());
    assert_eq!(reopened.subscription_count(), 3, "all three came back");

    let fresh = reopened
        .register(SubscriptionRequest::new(
            9u64,
            "SELECT * FROM orders WHERE status = 'shipped'",
        ))
        .expect("a new answer registers")
        .subscription_id;

    assert!(
        !restored_ids.contains(&fresh),
        "the new identity {fresh} collides with a restored one, {restored_ids:?}"
    );
    assert_eq!(
        reopened.subscription_count(),
        4,
        "and it is a fourth answer rather than a replacement"
    );
}
