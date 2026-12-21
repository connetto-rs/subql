//! The queue of pending reads: coalescing, displacement and reclamation.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;
use crate::backend::Pg18;

/// One drain hands back both halves, what the event answered in process
/// and what its queued reads answered.
#[test]
fn the_drain_hands_back_the_notifications_with_the_resolved_reads() {
    assert_dispatch_deliveries(false);
}

fn assert_dispatch_deliveries(use_sink: bool) {
    let (mut e, tid) = engine_with_values(vec![Value::Float(7.0)]);
    let min_id = crate::reexec::test_fixtures::bootstrap_scalar_query(
        &mut e,
        1u64,
        "SELECT MIN(price) FROM orders",
        5.0,
    );
    e.register(
        SubscriptionRequest::new(2u64, "SELECT * FROM orders WHERE price < 100"),
        (),
    )
    .expect("an in-process row subscription registers");

    let dispatch = e
        .apply(&delete_event(tid, 1, 5.0))
        .expect("the event applies");
    let (dispatched, reads) = if use_sink {
        let mut deliveries = crate::reexec::ResolvedReads::default();
        let settled = dispatch.resolve(|delivery| deliveries.push(delivery));
        settled.reads.expect("the queued read runs");
        (settled.dispatched, deliveries)
    } else {
        let settled = dispatch.resolve_collect();
        (
            settled.dispatched,
            settled.reads.expect("the queued read runs"),
        )
    };

    assert_eq!(
        dispatched.engine.deleted(),
        &[2],
        "the in-process subscription is answered without a read"
    );
    assert_eq!(
        dispatched.outstanding, 1,
        "the displaced extreme queued one read"
    );
    assert_eq!(
        reads.scalar_updates.len(),
        1,
        "and the same drain delivered its answer"
    );
    assert_eq!(reads.scalar_updates[0].subscription_id, min_id);
    assert_eq!(reads.scalar_updates[0].value, Value::Float(7.0));
    assert_eq!(e.pending_read_count(), 0, "the drain emptied the queue");
}

/// T4.1 + T4.2: a batch of 3 events that displace the same captured
/// query's extreme produces ONE connector call (dedup), and engine
/// notifications come back in input order.
#[test]
fn applied_burst_coalesces_repeated_triggers() {
    // Connector serves a single value, which is what we expect since
    // the trigger should be deduplicated to one call.
    let (mut e, tid) = engine_with_values(vec![Value::Float(99.0)]);
    // Bootstrap: extreme is 5.0.
    crate::reexec::test_fixtures::bootstrap_scalar_query(
        &mut e,
        1u64,
        "SELECT MIN(price) FROM orders",
        5.0,
    );

    // Three DELETEs of the current extreme. Each one in isolation
    // would emit a trigger, the batch should collapse them.
    let events = [
        delete_event(tid, 1, 5.0),
        delete_event(tid, 2, 5.0),
        delete_event(tid, 3, 5.0),
    ];

    let per_event: Vec<_> = events
        .iter()
        .map(|ev| e.apply_leaving_reads_queued(ev).unwrap())
        .collect();
    let resolve_outcome = e.resolve_collect().unwrap();
    assert_eq!(
        per_event.len(),
        3,
        "per_event must align positionally with input"
    );
    assert_eq!(
        e.connector().call_count(),
        1,
        "three displacing events must collapse to one connector call"
    );
    assert_eq!(resolve_outcome.scalar_updates.len(), 1);
    assert_eq!(resolve_outcome.scalar_updates[0].value, Value::Float(99.0));
    assert_eq!(e.pending_read_count(), 0, "auto-resolving drains reads");
}

/// An install failure is deterministic: the database answer does not
/// match the subscription, and the same read returns the same answer.
/// The failing read is dropped rather than requeued, exactly as the
/// resolve contract documents, so it cannot block every read behind it.
#[test]
fn a_failed_install_drops_the_read_instead_of_requeueing_it() {
    let (mut engine, table) = engine_with_values(Vec::new());
    let subscription = engine
        .register(
            SubscriptionRequest::new(
                1u64,
                "SELECT status, MIN(price) FROM orders GROUP BY status",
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
                Value::Int(2),
            ]],
            fence: None,
        },
    )
    .expect("group map installs");
    engine
        .apply_leaving_reads_queued(
            &TestEvent::<Pg18>::delete(
                table,
                vec![
                    Value::Int(1),
                    Value::Float(5.0),
                    Value::Int(1),
                    Value::String("paid".into()),
                ],
            )
            .with_pk_columns([0u16]),
        )
        .expect("the displacing delete dispatches");
    assert_eq!(
        engine.pending_read_count(),
        1,
        "the displacement queues one read"
    );
    // The re-read answers two rows for a one-group read, which can never
    // install: retrying it would return the same malformed answer.
    engine.connector().push_page(crate::reexec::RowPage {
        columns: vec!["min".into(), "n".into()],
        rows: vec![
            vec![Value::Float(6.0), Value::Int(1)],
            vec![Value::Float(7.0), Value::Int(1)],
        ],
        more: false,
    });
    let error = engine.resolve_collect().unwrap_err();
    assert!(
        matches!(error, crate::reexec::ReExecError::AggregateInstall(_)),
        "the row count mismatch reports as an aggregate install failure, got {error:?}"
    );
    assert_eq!(
        engine.pending_read_count(),
        0,
        "a non-retryable read is dropped, never requeued"
    );
    engine
        .resolve_collect()
        .expect("the next resolve is a clean no-op");
}

/// A row moving between groups reads for the one it left, only.
///
/// The group it left lost its minimum and cannot know the next one
/// without asking. The group it joined gained a value below its own
/// minimum, which is the answer already, so asking would cost a read to
/// learn what the fold just computed.
#[test]
fn a_row_moving_groups_reads_for_the_group_it_left() {
    let (mut engine, table) = engine_with_values(Vec::new());
    let subscription = engine
        .register(
            SubscriptionRequest::new(
                1u64,
                "SELECT status, MIN(price) FROM orders GROUP BY status",
            ),
            (),
        )
        .expect("grouped minimum registers")
        .subscription_id;
    crate::Install::install(
        &mut engine.inner,
        subscription,
        crate::GroupedScalarSeedInstall {
            rows: vec![
                vec![
                    Value::String("paid".into()),
                    Value::Float(5.0),
                    Value::Int(2),
                ],
                vec![
                    Value::String("void".into()),
                    Value::Float(7.0),
                    Value::Int(2),
                ],
            ],
            fence: None,
        },
    )
    .expect("group map installs");

    // The row holding the minimum of `paid` becomes a `void` row, so the
    // group it left and the group it joined are both displaced.
    let moved = TestEvent::<Pg18>::update(
        table,
        vec![
            Value::Int(1),
            Value::Float(5.0),
            Value::Int(1),
            Value::String("paid".into()),
        ],
        vec![
            Value::Int(1),
            Value::Float(5.0),
            Value::Int(1),
            Value::String("void".into()),
        ],
    )
    .with_pk_columns([0u16])
    .with_changed_columns([3u16]);

    engine
        .apply_leaving_reads_queued(&moved)
        .expect("the move dispatches");

    assert_eq!(
        engine.pending_read_count(),
        1,
        "one read, and it has to be for the right group"
    );

    // Which group, not merely how many: resolving asks the connector,
    // and the mock records the query before refusing to answer it.
    let _ = engine.resolve_collect();
    let asked = engine.connector().page_queries.borrow();
    let binds: Vec<_> = asked
        .iter()
        .flat_map(|query| query.binds().iter().cloned())
        .collect();
    assert!(
        binds.contains(&Value::String("paid".into())),
        "the read names the group the row left, got {binds:?}"
    );
    assert!(
        !binds.contains(&Value::String("void".into())),
        "and not the group it joined, whose minimum the fold already knows"
    );
}
