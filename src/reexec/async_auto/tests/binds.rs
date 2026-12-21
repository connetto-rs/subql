//! Registration binds reaching each tier's read.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;

#[test]
fn async_keyed_event_scopes_registration_binds() {
    let (mut engine, table) = engine_with_values(vec![]);
    engine
        .register(
            SubscriptionRequest::new(1u64, "SELECT * FROM orders WHERE lower(status) = $1")
                .binds(vec![Value::String("paid".into())]),
            (),
        )
        .expect("keyed read registers");

    engine
        .apply_leaving_reads_queued(&delete_event(table, 1, 5.0))
        .unwrap();
    let _ = block_on(engine.resolve_collect());
    let queries = engine.connector().page_queries.lock();
    assert_eq!(queries.len(), 1);
    assert_eq!(
        queries[0].sql(),
        "SELECT \"id\", \"price\", \"quantity\", \"status\" FROM orders WHERE (lower(status) = $1) AND \"id\" IN (1)"
    );
    assert_eq!(queries[0].binds(), &[Value::String("paid".into())]);
    drop(queries);
}
