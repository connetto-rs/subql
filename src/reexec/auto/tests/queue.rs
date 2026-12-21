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

#[test]
fn applied_burst_coalesces_repeated_triggers() {
    let (mut engine, table) = engine_with_values(vec![Value::Float(99.0), Value::Float(88.0)]);
    for (consumer, query) in [
        (1, "SELECT MIN(price) FROM orders"),
        (2, "SELECT MAX(price) FROM orders"),
    ] {
        crate::reexec::test_fixtures::bootstrap_scalar_query(&mut engine, consumer, query, 5.0);
    }
    let grouped = engine
        .register(
            SubscriptionRequest::new(
                3u64,
                "SELECT status, MIN(price) FROM orders GROUP BY status",
            ),
            (),
        )
        .unwrap()
        .subscription_id;
    crate::Install::install(
        &mut engine,
        grouped,
        crate::GroupedScalarSeedInstall {
            rows: ["paid", "open"]
                .into_iter()
                .map(|status| {
                    vec![
                        Value::String(status.into()),
                        Value::Float(5.0),
                        Value::Int(5),
                    ]
                })
                .collect(),
            fence: None,
        },
    )
    .unwrap();
    for _ in 0..2 {
        engine.connector().push_page(crate::reexec::RowPage {
            columns: vec!["v".into(), "c1".into()],
            rows: vec![vec![Value::Float(9.0), Value::Int(1)]],
            more: false,
        });
    }
    for identifier in [1, 2, 3] {
        let dispatched = engine
            .apply_leaving_reads_queued(&delete_event(table, identifier, 5.0))
            .unwrap();
        assert_eq!(dispatched.outstanding, 3);
    }
    let mut cells = row(4, 5.0);
    cells[3] = Value::String("open".into());
    let dispatched = engine
        .apply_leaving_reads_queued(
            &TestEvent::<Pg18>::delete(table, cells).with_pk_columns([0u16]),
        )
        .unwrap();
    assert_eq!(dispatched.outstanding, 4);
    let resolved = engine.resolve_collect().unwrap();
    assert_eq!(engine.connector().call_count(), 2);
    assert_eq!(engine.connector().page_queries.borrow().len(), 2);
    assert_eq!(resolved.scalar_updates.len(), 2);
    assert!(resolved
        .scalar_updates
        .iter()
        .any(|update| update.value == Value::Float(99.0)));
    assert!(resolved
        .scalar_updates
        .iter()
        .any(|update| update.value == Value::Float(88.0)));
    assert_eq!(resolved.aggregate_updates.len(), 2);
    assert!(resolved
        .aggregate_updates
        .iter()
        .all(|update| update.subscription == grouped));
    assert_eq!(engine.pending_read_count(), 0);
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
