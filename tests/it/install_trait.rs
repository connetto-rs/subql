//! `Install<T>` uses concrete Rust input structs, and the registry dispatch
//! output carries every database read an event requires.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use subql::backend::{Pg18, Value};
use subql::testing::TestEvent;
use subql::{
    AggValue, AggregateSeedInstall, DefaultIds, Install, InstallError, SubscriptionEngine,
    SubscriptionRequest, TableId, WholeRowsInstall,
};

use crate::common::postgres_engine;

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, price FLOAT, status TEXT);\
                   CREATE TABLE managers (id INT PRIMARY KEY);";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

fn register(engine: &mut Engine, consumer: u64, sql: &str) -> subql::Registered {
    engine
        .register(SubscriptionRequest::new(consumer, sql))
        .unwrap_or_else(|e| panic!("`{sql}` registers: {e:?}"))
}

#[test]
fn a_concrete_input_for_the_wrong_tier_is_rejected() {
    let (mut engine, _) = postgres_engine(DDL);
    let registered = register(&mut engine, 11, "SELECT MIN(price) FROM orders");

    let wrong = Install::install(
        &mut engine,
        registered.subscription_id,
        WholeRowsInstall::<Pg18> {
            generation: 1,
            pages: Vec::new(),
        },
    );
    assert!(matches!(
        wrong,
        Err(InstallError::WrongTier {
            subscription,
            input: "WholeRowsInstall",
        }) if subscription == registered.subscription_id
    ));
}

fn insert(table: TableId, id: i64, price: f64) -> TestEvent<Pg18> {
    TestEvent::<Pg18>::insert(
        table,
        vec![
            Value::Int(id),
            Value::Float(price),
            Value::String("paid".into()),
        ],
    )
    .with_pk_columns([0u16])
}

#[test]
fn a_seeded_aggregate_updates_without_a_trigger() {
    let (mut engine, table) = postgres_engine(DDL);
    let registered = register(&mut engine, 13, "SELECT COUNT(*) FROM orders");
    Install::install(
        &mut engine,
        registered.subscription_id,
        AggregateSeedInstall {
            rows: vec![vec![Value::Int(0)]],
            fence: None,
        },
    )
    .expect("seed");

    let output = engine.dispatch(&insert(table, 1, 5.0)).expect("dispatch");

    assert!(output.triggers().is_empty());
    assert_eq!(
        output.aggregate_updates()[0].change,
        subql::AggregateValueChange::Set(subql::AggregateResultValue::Folded(AggValue::CountStar(
            1
        ),))
    );
}
