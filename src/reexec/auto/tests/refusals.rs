//! A filter the engine refuses to evaluate for one row, on the tiers that
//! keep an extreme. The refusal cannot say whether the row belongs, so the
//! tier reads the database rather than taking the row as excluded.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;
use crate::backend::{Pg18, Postgres};

/// `id / quantity` divides by zero when `quantity` is 0, which PostgreSQL
/// refuses.
const REFUSING_FILTER: &str = "WHERE (id / quantity) > 0";

fn row(id: i64, price: f64, quantity: i64) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(id),
        Value::Float(price),
        Value::Int(quantity),
        Value::String("paid".into()),
    ]
}

fn grouped_minimum(
    engine: &mut AutoResolvingEngine<
        TestEvent<Pg18>,
        DefaultIds,
        ParserDB,
        SyncMode<MockConnector>,
    >,
) {
    let subscription = engine
        .register(
            SubscriptionRequest::new(
                1u64,
                format!("SELECT status, MIN(price) FROM orders {REFUSING_FILTER} GROUP BY status"),
            ),
            (),
        )
        .expect("grouped minimum registers")
        .subscription_id;
    crate::Install::install(
        &mut engine.inner,
        subscription,
        crate::GroupedScalarSeedInstall {
            rows: vec![vec![
                Value::String("paid".into()),
                Value::Float(5.0),
                Value::Int(1),
            ]],
            fence: None,
        },
    )
    .expect("group map installs");
}

#[test]
fn a_refused_row_arriving_reads_its_group() {
    let (mut engine, table) = engine_with_values(Vec::new());
    grouped_minimum(&mut engine);
    engine
        .apply_leaving_reads_queued(
            &TestEvent::<Pg18>::insert(table, row(3, 1.0, 0)).with_pk_columns([0u16]),
        )
        .expect("the insert dispatches");
    assert_eq!(engine.pending_read_count(), 1, "the group is read");
}
