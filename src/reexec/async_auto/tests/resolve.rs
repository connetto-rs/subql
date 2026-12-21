//! The resolve path: what a triggered read answers, and how it fails.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;
use crate::backend::Pg18;

/// Full path through the async engine: register, snapshot (which
/// installs), unrelated insert (no connector call), delete of the
/// extreme (one connector call, ScalarUpdate emitted).
#[test]
fn async_engine_dispatch_round_trip() {
    // Two values for: snapshot bootstrap (5.0), delete re-execution (9.0).
    // Mock pops from the back so push in reverse order.
    let (mut e, tid) = engine_with_values(vec![Value::Float(9.0), Value::Float(5.0)]);

    let qid = crate::reexec::test_fixtures::register_scalar_query(
        &mut e,
        1u64,
        "SELECT MIN(price) FROM orders",
    );

    // Snapshot bootstraps. Future is Send-bound and ready immediately.
    let snap = block_on(e.snapshot(qid))
        .unwrap()
        .expect("subscription_id exists");
    match snap {
        SnapshotResult::Scalar(Value::Float(v), None) => {
            assert!((v - 5.0).abs() < f64::EPSILON);
        }
        other => panic!("expected Scalar(5.0, None), got {other:?}"),
    }
    assert_eq!(e.connector().call_count(), 1);

    // Insert above the extreme: in-process Unchanged, no connector call.
    let n = e
        .apply_leaving_reads_queued(&insert_event(tid, 2, 9.0))
        .unwrap();
    assert!(n.scalar_updates.is_empty());
    assert_eq!(e.connector().call_count(), 1);

    // Delete the extreme: trigger -> connector -> ScalarUpdate.
    let settled = block_on(
        e.apply(&delete_event(tid, 1, 5.0))
            .unwrap()
            .resolve_collect(),
    );
    let n = settled.reads.unwrap();
    assert_eq!(n.scalar_updates.len(), 1);
    assert_eq!(n.scalar_updates[0].subscription_id, qid);
    assert_eq!(n.scalar_updates[0].value, Value::Float(9.0));
    assert_eq!(e.connector().call_count(), 2);
}

/// `unrelated-column` UPDATE skip optimization still works under
/// the async engine.
#[test]
fn async_engine_unrelated_column_update_skips_connector() {
    let (mut e, tid) = engine_with_values(vec![]);
    crate::reexec::test_fixtures::bootstrap_scalar_query(
        &mut e,
        1u64,
        "SELECT MAX(price) FROM orders",
        10.0,
    );

    let event = update_status_only(tid, 1, 10.0);

    let n = e.apply_leaving_reads_queued(&event).unwrap();
    assert!(n.scalar_updates.is_empty());
    assert_eq!(n.outstanding, 0, "nothing was queued either");
    assert_eq!(e.connector().call_count(), 0);
}

#[test]
fn permanent_read_failure_stops_only_its_subscription() {
    for cursor_failure in [false, true] {
        let (mut engine, table) = engine_with_values(vec![Value::Float(9.0)]);
        let healthy = crate::reexec::test_fixtures::bootstrap_scalar_query(
            &mut engine,
            22,
            "SELECT MIN(price) FROM orders",
            5.0,
        );
        let failed = if cursor_failure {
            let registered = engine
                .register(
                    SubscriptionRequest::new(11u64, "SELECT DISTINCT status FROM orders"),
                    (),
                )
                .unwrap();
            *engine.connector().cursor_failure.lock() = Some(MockError::Permanent);
            registered.subscription_id
        } else {
            engine
                .connector()
                .scalar_failures
                .lock()
                .extend([None, Some(MockError::Permanent)]);
            crate::reexec::test_fixtures::bootstrap_scalar_query(
                &mut engine,
                11,
                "SELECT MAX(price) FROM orders",
                5.0,
            )
        };
        engine
            .apply_leaving_reads_queued(&delete_event(table, 1, 5.0))
            .unwrap();
        let deliveries = block_on(engine.resolve_collect()).unwrap();
        assert_eq!(deliveries.stopped.len(), 1);
        assert_eq!(deliveries.scalar_updates.len(), 1);
        let stopped = &deliveries.stopped[0];
        assert!(matches!(
            stopped.error,
            ReExecError::Connector {
                error: MockError::Permanent,
                ..
            } | ReExecError::Cursor {
                error: crate::reexec::CursorError::Connector(MockError::Permanent),
                ..
            }
        ));
        if cursor_failure {
            assert_eq!(stopped.subscription_id, failed);
            assert_eq!(deliveries.scalar_updates[0].subscription_id, healthy);
        }
        assert_ne!(
            deliveries.scalar_updates[0].subscription_id,
            stopped.subscription_id
        );
        assert_eq!(engine.pending_read_count(), 0);
        assert!(!engine.unregister_subscription(stopped.subscription_id));
        assert!(block_on(engine.snapshot(stopped.subscription_id))
            .unwrap()
            .is_none());
        engine.connector().values.lock().push(Value::Float(12.0));
        engine
            .apply_leaving_reads_queued(&delete_event(table, 2, 9.0))
            .unwrap();
        let next = block_on(engine.resolve_collect()).unwrap();
        assert_eq!(next.scalar_updates.len(), 1);
        assert_ne!(
            next.scalar_updates[0].subscription_id,
            stopped.subscription_id
        );
    }
}

#[test]
fn transient_read_failure_keeps_subscription_and_delivers_healthy_answer() {
    let (mut engine, table_id) = engine_with_values(vec![Value::Float(9.0)]);
    for consumer_id in [11, 22] {
        crate::reexec::test_fixtures::bootstrap_scalar_query(
            &mut engine,
            consumer_id,
            "SELECT MIN(price) FROM orders",
            5.0,
        );
    }
    engine
        .connector()
        .scalar_failures
        .lock()
        .extend([None, Some(MockError::Unstaged("temporarily unavailable"))]);
    engine
        .apply_leaving_reads_queued(&delete_event(table_id, 1, 5.0))
        .unwrap();
    let mut deliveries = crate::reexec::ResolvedReads::default();
    let failure = block_on(engine.resolve(|delivery| deliveries.push(delivery))).unwrap_err();
    let ReExecError::Connector { subscription, .. } = failure else {
        panic!("expected connector failure");
    };
    assert!(deliveries.stopped.is_empty());
    assert_eq!(deliveries.scalar_updates.len(), 1);
    assert_ne!(deliveries.scalar_updates[0].subscription_id, subscription);
    assert!(engine.contexts.contains_key(&subscription));
    assert_eq!(engine.pending_read_count(), 1);
    engine.connector().values.lock().push(Value::Float(12.0));
    let retried = block_on(engine.resolve_collect()).unwrap();
    assert_eq!(retried.scalar_updates.len(), 1);
    assert_eq!(retried.scalar_updates[0].subscription_id, subscription);
    assert_eq!(engine.pending_read_count(), 0);
}

#[test]
fn permanent_outcome_discards_same_subscription_answers_in_either_order() {
    for permanent_first in [false, true] {
        let (mut engine, table) = engine_with_values(vec![]);
        let registered = engine
            .register(
                SubscriptionRequest::new(
                    11u64,
                    "SELECT status, MIN(price) FROM orders GROUP BY status",
                ),
                (),
            )
            .unwrap();
        crate::Install::install(
            &mut engine,
            registered.subscription_id,
            crate::GroupedScalarSeedInstall {
                rows: ["paid", "open"]
                    .into_iter()
                    .map(|status| {
                        vec![
                            Value::String(status.into()),
                            Value::Float(5.0),
                            Value::Int(2),
                        ]
                    })
                    .collect(),
                fence: None,
            },
        )
        .unwrap();
        engine
            .connector()
            .pages
            .lock()
            .push(crate::reexec::RowPage {
                columns: vec!["v".into(), "c1".into()],
                rows: vec![vec![Value::Float(9.0), Value::Int(1)]],
                more: false,
            });
        let failures = if permanent_first {
            [None, Some(MockError::Permanent)]
        } else {
            [Some(MockError::Permanent), None]
        };
        engine.connector().page_failures.lock().extend(failures);
        for (identifier, status) in [(1, "paid"), (2, "open")] {
            let mut cells = row(identifier, 5.0);
            cells[3] = Value::String(status.into());
            engine
                .apply_leaving_reads_queued(
                    &TestEvent::<Pg18>::delete(table, cells).with_pk_columns([0u16]),
                )
                .unwrap();
        }
        assert_eq!(engine.pending_read_count(), 2);
        let delivered = block_on(engine.resolve_collect()).unwrap();
        assert_eq!(delivered.stopped.len(), 1);
        assert_eq!(
            delivered.stopped[0].subscription_id,
            registered.subscription_id
        );
        assert!(delivered.aggregate_updates.is_empty());
        assert!(delivered.scalar_updates.is_empty());
        assert!(delivered.rows_updates.is_empty());
        assert_eq!(engine.pending_read_count(), 0);
        assert!(!engine.unregister_subscription(registered.subscription_id));
    }
}

#[test]
fn whole_read_with_queued_fence_delivers_buffered_pages() {
    let (mut engine, table_id) = engine_with_values(vec![]);
    engine.inner = engine.inner.with_max_changes_during_aggregate_read(1);
    let subscription_id = engine
        .register(
            SubscriptionRequest::new(
                11u64,
                "SELECT status, MIN(price) FROM orders GROUP BY status",
            ),
            (),
        )
        .unwrap()
        .subscription_id;
    crate::Install::install(
        &mut engine.inner,
        subscription_id,
        crate::GroupedScalarSeedInstall {
            rows: vec![vec![
                Value::String("paid".into()),
                Value::Float(5.0),
                Value::Int(1),
            ]],
            fence: None,
        },
    )
    .unwrap();
    engine
        .apply_leaving_reads_queued(&insert_event(table_id, 2, 7.0).with_checkpoint(NoCheckpoint))
        .unwrap();
    let triggers = engine.pending_reads.snapshot();
    assert_eq!(triggers.len(), 1);
    assert!(matches!(
        triggers[0].read,
        crate::reexec::ReExecutionRead::Fence
    ));
    let missing_old = TestEvent::<Pg18>::update(table_id, vec![], row(2, 9.0))
        .with_pk_columns([0u16])
        .with_changed_columns([3u16]);
    let dispatched = engine.apply_leaving_reads_queued(&missing_old).unwrap();
    assert_eq!(dispatched.transitions.len(), 1);
    assert!(matches!(
        dispatched.transitions[0].to,
        Tier::WholeRows { .. }
    ));
    let triggers = engine.pending_reads.snapshot();
    assert_eq!(triggers.len(), 2);
    assert!(triggers
        .iter()
        .all(|trigger| trigger.subscription_id == subscription_id));
    assert!(triggers
        .iter()
        .any(|trigger| matches!(trigger.read, crate::reexec::ReExecutionRead::Subscription)));
    let columns = vec!["status".into(), "min".into()];
    let expected_rows = [
        vec![Value::String("paid".into()), Value::Float(5.0)],
        vec![Value::String("pending".into()), Value::Float(9.0)],
    ];
    for (index, expected_row) in expected_rows.iter().enumerate() {
        engine
            .connector()
            .cursor_pages
            .lock()
            .push(crate::reexec::RowPage {
                columns: columns.clone(),
                rows: vec![expected_row.clone()],
                more: index == 0,
            });
    }
    let log = Arc::clone(&engine.connector().log);
    let mut deliveries = crate::reexec::ResolvedReads::default();
    block_on(engine.resolve(|delivery| {
        log.lock().push("deliver");
        deliveries.push(delivery);
    }))
    .unwrap();
    assert_eq!(
        &*log.lock(),
        &["open", "fetch", "fetch", "close", "deliver", "deliver"]
    );
    assert_eq!(deliveries.rows_updates.len(), 2);
    for (index, page) in deliveries.rows_updates.iter().enumerate() {
        assert_eq!(page.subscription_id, subscription_id);
        assert_eq!(page.consumer_id, 11);
        assert_eq!(page.generation, 1);
        assert_eq!(page.columns, columns);
        assert_eq!(page.rows, vec![expected_rows[index].clone()]);
        assert_eq!(page.more, index == 0);
    }
    assert!(deliveries.stopped.is_empty());
    assert_eq!(engine.pending_read_count(), 0);
    assert!(engine.unregister_subscription(subscription_id));
}
