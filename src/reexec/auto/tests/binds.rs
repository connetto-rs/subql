//! Registration binds reaching each tier's read.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;

/// A keyed read asks about the row the event says is its own.
///
/// The key is built from the columns the event declares as its
/// primary key, in `KeyedQuery::on_event`, so a declaration naming
/// the wrong column asks the database about the wrong row. Two
/// inserts are used rather than one, and their ids differ, because
/// one insert cannot tell a correct declaration from one naming a
/// column that happens to hold the same value in every fixture row:
/// `quantity` is always 1 here, so pointing the key at it collapses
/// both rows onto a single key and the read asks about half of what
/// changed.
///
/// The delete path is covered by
/// `sync_grouped_scoped_read_orders_registration_binds`. This is the insert
/// path, which nothing depended on: pointing the shared fixture's
/// insert at another column reddened no test in the suite.
#[test]
fn sync_keyed_insert_asks_about_the_declared_key() {
    let (mut engine, table) = engine_with_values(vec![]);
    engine
        .register(
            SubscriptionRequest::new(1u64, "SELECT * FROM orders WHERE lower(status) = 'paid'"),
            (),
        )
        .expect("keyed read registers");

    engine
        .apply_leaving_reads_queued(&insert_event(table, 1, 5.0))
        .unwrap();
    engine
        .apply_leaving_reads_queued(&insert_event(table, 2, 6.0))
        .unwrap();
    let _ = engine.resolve_collect();

    let queries = engine.connector().page_queries.borrow();
    assert_eq!(queries.len(), 1, "both keys are asked in one read");
    assert_eq!(
        queries[0].sql(),
        "SELECT \"id\", \"price\", \"quantity\", \"status\" FROM orders WHERE (lower(status) = 'paid') AND \"id\" IN (1, 2)",
        "the read names the id column and both ids"
    );
}

#[test]
fn sync_grouped_scoped_read_orders_registration_binds() {
    let (mut engine, table) = engine_with_values(vec![]);
    let subscription = engine
        .register(
            SubscriptionRequest::new(
                1u64,
                "SELECT status, MIN(price) FROM orders WHERE quantity > $1 GROUP BY status",
            )
            .binds(vec![Value::Int(0)]),
            (),
        )
        .expect("grouped read registers")
        .subscription_id;
    engine
        .connector()
        .cursor_pages
        .borrow_mut()
        .push(crate::reexec::RowPage {
            columns: vec!["status".into(), "v".into(), "c1".into()],
            rows: vec![vec![
                Value::String("paid".into()),
                Value::Float(5.0),
                Value::Int(2),
            ]],
            more: false,
        });
    assert!(matches!(
        engine.snapshot(subscription).unwrap(),
        Some(SnapshotResult::GroupedAggregate { .. })
    ));
    assert_eq!(
        engine.connector().cursor_queries.borrow()[0].binds(),
        &[Value::Int(0)]
    );
    engine.connector().push_page(crate::reexec::RowPage {
        columns: vec!["v".into(), "c1".into()],
        rows: vec![vec![Value::Float(9.0), Value::Int(1)]],
        more: false,
    });
    engine
        .apply_leaving_reads_queued(&delete_event(table, 1, 5.0))
        .unwrap();
    let delivered = engine.resolve_collect().unwrap();
    assert_eq!(delivered.aggregate_updates.len(), 1);
    let queries = engine.connector().page_queries.borrow();
    assert_eq!(queries.len(), 1);
    assert_eq!(
        queries[0].sql(),
        "SELECT MIN(\"price\") AS v, COUNT(*) AS c1 FROM orders WHERE (quantity > $1) AND \"status\" = $2"
    );
    assert_eq!(
        queries[0].binds(),
        &[Value::Int(0), Value::String("paid".into())]
    );
    drop(queries);
    assert_other_tiers_preserve_binds();
}

fn assert_other_tiers_preserve_binds() {
    for query in [
        "SELECT MIN(price) FROM orders WHERE quantity > $1",
        "SELECT * FROM orders WHERE lower(status) = 'paid' AND quantity > $1",
        "SELECT DISTINCT status FROM orders WHERE quantity > $1",
    ] {
        let (mut engine, table) = engine_with_values(vec![Value::Float(9.0), Value::Float(5.0)]);
        let registered = engine
            .register(
                SubscriptionRequest::new(1u64, query).binds(vec![Value::Int(0)]),
                (),
            )
            .unwrap();
        engine
            .connector()
            .cursor_pages
            .borrow_mut()
            .push(crate::reexec::RowPage {
                columns: vec![
                    "id".into(),
                    "price".into(),
                    "quantity".into(),
                    "status".into(),
                ],
                rows: vec![row(1, 5.0)],
                more: false,
            });
        assert!(engine
            .snapshot(registered.subscription_id)
            .unwrap()
            .is_some());
        engine.connector().push_page(crate::reexec::RowPage {
            columns: vec![
                "id".into(),
                "price".into(),
                "quantity".into(),
                "status".into(),
            ],
            rows: vec![],
            more: false,
        });
        engine
            .connector()
            .cursor_pages
            .borrow_mut()
            .push(crate::reexec::RowPage {
                columns: vec!["status".into()],
                rows: vec![vec![Value::String("paid".into())]],
                more: false,
            });
        let reads = engine
            .apply(&delete_event(table, 1, 5.0))
            .unwrap()
            .resolve_collect()
            .reads
            .unwrap();
        assert_eq!(
            reads.scalar_updates.len() + reads.row_deltas.len() + reads.rows_updates.len(),
            1
        );
        for query in engine
            .connector()
            .scalar_queries
            .borrow()
            .iter()
            .chain(engine.connector().cursor_queries.borrow().iter())
            .chain(engine.connector().page_queries.borrow().iter())
        {
            assert_eq!(query.binds(), &[Value::Int(0)]);
        }
        if matches!(registered.tier, Tier::KeyedRows { .. }) {
            assert!(engine.connector().page_queries.borrow()[0]
                .sql()
                .starts_with("SELECT \"id\", \"price\", \"quantity\", \"status\""));
        }
    }
}

#[test]
fn registration_request_metadata_comes_from_consumed_request() {
    let session = 91u64;
    let request = DisagreeingRegistrationRequest(
        SubscriptionRequest::new(1u64, "SELECT * FROM orders ORDER BY id DESC LIMIT $1")
            .binds(vec![Value::Int(3)])
            .scope(SubscriptionScope::Session(session)),
    );
    let (mut engine, table) = engine_with_values(vec![]);
    let subscription = engine
        .register(request, ())
        .expect("request registers")
        .subscription_id;

    let _ = engine.snapshot(subscription);
    let queries = engine.connector().cursor_queries.borrow();
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].binds(), &[Value::Int(3)]);
    drop(queries);

    engine
        .apply_leaving_reads_queued(&insert_event(table, 1, 5.0))
        .unwrap();
    assert_eq!(engine.pending_read_count(), 1);
    engine.unregister_session(session);
    assert_eq!(engine.pending_read_count(), 0);
    assert!(engine.resolve_collect().unwrap().rows_updates.is_empty());
    engine
        .apply_leaving_reads_queued(&insert_event(table, 2, 6.0))
        .unwrap();
    assert_eq!(engine.pending_read_count(), 0);
    assert!(engine.snapshot(subscription).unwrap().is_none());
}
