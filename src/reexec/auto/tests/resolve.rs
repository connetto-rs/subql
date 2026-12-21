//! The resolve path: what a triggered read answers, and how it fails.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;
use crate::backend::Pg18;

/// `snapshot(subscription_id)` reads through the connector and installs the
/// value so subsequent dispatches see it as the current state.
#[test]
fn snapshot_installs_via_connector() {
    let (mut e, tid) = engine_with_values(vec![Value::Float(12.5)]);
    let qid = crate::reexec::test_fixtures::register_scalar_query(
        &mut e,
        1u64,
        "SELECT MIN(price) FROM orders",
    );

    // No bootstrap install: snapshot does it.
    let snap = e.snapshot(qid).unwrap().expect("subscription_id exists");
    match snap {
        SnapshotResult::Scalar(value, fence) => {
            assert_eq!(value, Value::Float(12.5));
            // MockConnector reports no fence.
            assert!(fence.is_none());
        }
        other => panic!("a scalar capture snapshots as a scalar, got {other:?}"),
    }
    assert_eq!(e.connector().call_count(), 1);

    // After snapshot, the engine treats 12.5 as the current MIN.
    // An insert below it (e.g. 9.0) becomes the new in-process MIN.
    let n = e
        .apply_leaving_reads_queued(&insert_event(tid, 2, 9.0))
        .unwrap();
    assert_eq!(n.scalar_updates.len(), 1);
    assert_eq!(n.scalar_updates[0].value, Value::Float(9.0));
    assert_eq!(e.connector().call_count(), 1);
}

/// The two-stage contract: one event applies exactly once however its
/// reads fare. The fused dispatch this replaced could only retry a
/// failed read by redispatching the event, which folded the delete into
/// the count a second time. So a drain that fails still owes the caller
/// what the fold produced, since nothing offers it a second time.
#[test]
fn applied_event_survives_failed_resolve() {
    let (mut e, tid) = engine_with_values(vec![]);
    let count = e
        .register(
            SubscriptionRequest::new(1u64, "SELECT COUNT(*) FROM orders"),
            (),
        )
        .unwrap()
        .subscription_id;
    crate::Install::install(
        &mut e,
        count,
        crate::AggregateSeedInstall {
            rows: vec![vec![Value::Int(5)]],
            fence: None,
        },
    )
    .unwrap();
    let minimum = e
        .register(
            SubscriptionRequest::new(2u64, "SELECT MIN(price) FROM orders"),
            (),
        )
        .unwrap()
        .subscription_id;
    crate::Install::install(
        &mut e,
        minimum,
        crate::ScalarInstall {
            value: Value::Float(5.0),
            checkpoint: None::<crate::NoCheckpoint>,
            fence: None,
        },
    )
    .unwrap();

    // The delete folds the count in memory and queues the MIN re-read, and
    // the read fails because the connector has no value staged.
    let settled = e
        .apply(&delete_event(tid, 1, 5.0))
        .unwrap()
        .resolve_collect();
    assert!(matches!(
        settled.reads,
        Err(ReExecError::Connector { subscription, .. }) if subscription == minimum
    ));
    assert_eq!(
        settled.dispatched.outstanding, 1,
        "the displaced MIN queued a read"
    );
    assert_eq!(settled.dispatched.aggregate_updates.len(), 1);
    assert_eq!(
        settled.dispatched.aggregate_updates[0].folded_value(),
        Some(crate::AggValue::CountStar(4)),
        "the fold arrives with the failure, not instead of it"
    );
    assert_eq!(e.pending_read_count(), 1, "a failed read stays queued");

    // Retrying resolves the read alone: no second application.
    e.connector().values.borrow_mut().push(Value::Float(7.0));
    let resolved = e.resolve_collect().unwrap();
    assert_eq!(resolved.scalar_updates.len(), 1);
    assert_eq!(resolved.scalar_updates[0].value, Value::Float(7.0));
    assert_eq!(e.pending_read_count(), 0);
    assert_eq!(
        e.connector().call_count(),
        2,
        "one failed try, one successful retry, never a redispatch"
    );
}

/// An in-process row subscription whose predicate read a cell the event
/// did not carry is re-executed against the database, which is the half
/// of the missing-cell work the core cannot do: it holds no connector.
///
/// The core reports; the wrapper owns the connector and turns the report
/// into a read, which is the same ladder every other unresolvable
/// maintenance takes.
#[test]
fn an_unanswered_cell_is_re_executed_by_the_auto_engine() {
    let (mut e, tid) = engine_with_values(vec![]);
    e.register(
        SubscriptionRequest::new(1u64, "SELECT * FROM orders WHERE status = 'paid'"),
        (),
    )
    .expect("the filter is served in process");
    e.connector()
        .cursor_pages
        .borrow_mut()
        .push(crate::reexec::RowPage {
            columns: vec![String::from("id"), String::from("status")],
            rows: vec![vec![Value::Int(1), Value::String("paid".into())]],
            more: false,
        });

    // The row image omits `status`, which the predicate reads, so the
    // event cannot answer it: an unchanged TOASTed column arrives this
    // way.
    let mut cells = row(1, 5.0);
    cells[3] = Value::Missing;
    let event = TestEvent::<Pg18>::update(tid, row(1, 5.0), cells)
        .with_pk_columns([0u16])
        .with_changed_columns([1u16]);

    let applied = e
        .apply_leaving_reads_queued(&event)
        .expect("the event applies");
    assert_eq!(
        applied.engine.unanswered().len(),
        1,
        "the core reports the subscription it could not answer"
    );
    assert_eq!(
        e.pending_read_count(),
        1,
        "and the wrapper queues a read for it"
    );

    let resolved = e.resolve_collect().expect("the read resolves");
    assert_eq!(
        resolved.rows_updates.len(),
        1,
        "the subscriber is given the answer the database holds"
    );
    assert_eq!(
        resolved.rows_updates[0].subscription_id,
        applied.engine.unanswered()[0].subscription_id
    );
}

/// Retaining the query does not make an in-process filter snapshottable.
/// The stream is how that answer is produced, so priming it from the
/// database was never part of its contract and still reads nothing.
#[test]
fn a_stream_served_filter_is_not_snapshotted() {
    let (mut e, _) = engine_with_values(vec![]);
    let id = e
        .register(
            SubscriptionRequest::new(1u64, "SELECT * FROM orders WHERE status = 'paid'"),
            (),
        )
        .expect("the filter is served in process")
        .subscription_id;

    assert!(
        e.snapshot(id).unwrap().is_none(),
        "the stream answers this subscription, so there is nothing to prime"
    );
    assert_eq!(
        e.connector().call_count(),
        0,
        "and no read is issued for it"
    );
    let aggregate = e
        .register(
            SubscriptionRequest::new(2u64, "SELECT COUNT(*) FROM orders"),
            (),
        )
        .unwrap()
        .subscription_id;
    assert!(e.snapshot(aggregate).unwrap().is_none());
    assert!(e.snapshot(u64::MAX).unwrap().is_none());
    assert_eq!(e.connector().call_count(), 0);
}
