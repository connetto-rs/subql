//! The debounce window, per subscription and per group.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;

/// T6.1: a second displacing event within the debounce window is
/// dropped: connector is not called and no ScalarUpdate is emitted.
/// T6.2 in the same test: after the clock ticks past the window the
/// next trigger fires normally.
#[test]
// The `.clone()` below needs the Arc<ManualClock> -> Arc<dyn Clock>
// unsize coercion at the assignment site. `Arc::clone(&clock)` would
// need an already-coerced source. Allow the clippy lint here.
#[allow(clippy::clone_on_ref_ptr)]
fn debounce_skips_within_window_and_fires_after() {
    let clock = std::sync::Arc::new(crate::ManualClock::new(0));
    let engine_clock: crate::ClockHandle = clock.clone();
    // Two values in the connector queue: one for the first re-exec,
    // one for the post-window re-exec. The "within window" re-exec
    // is debounced and never reaches the connector.
    let (e0, tid) = engine_with_values(vec![Value::Float(20.0), Value::Float(7.0)]);
    let mut e = e0
        .with_clock(engine_clock)
        .with_debounce_per_query(core::time::Duration::from_millis(100));

    let qid = crate::reexec::test_fixtures::bootstrap_scalar_query(
        &mut e,
        1u64,
        "SELECT MIN(price) FROM orders",
        5.0,
    );

    // First displacing event: re-exec proceeds (no prior stamp).
    let settled = e
        .apply(&delete_event(tid, 1, 5.0))
        .unwrap()
        .resolve_collect();
    let n = settled.reads.expect("first drain runs");
    assert_eq!(n.scalar_updates.len(), 1);
    assert_eq!(n.scalar_updates[0].value, Value::Float(7.0));
    assert_eq!(e.connector().call_count(), 1);

    // Second displacing event within 50ms (window is 100ms): skipped.
    clock.advance(core::time::Duration::from_millis(50));
    // The engine's MIN is currently 7.0 from the prior re-exec. To
    // force a second trigger we delete a row matching 7.0.
    let dispatched = e
        .apply_leaving_reads_queued(&delete_event(tid, 2, 7.0))
        .unwrap();
    // The queue is empty because the trigger was discarded.
    assert_eq!(
        dispatched.debounced, 1,
        "the window dropped this event's read and the report says so"
    );
    assert_eq!(
        dispatched.outstanding, 0,
        "and nothing is queued, which on its own would look answered"
    );
    let n = e.resolve_collect().unwrap();
    assert!(
        n.scalar_updates.is_empty(),
        "debounced trigger must not emit a ScalarUpdate"
    );
    assert_eq!(
        e.connector().call_count(),
        1,
        "debounced trigger must not call the connector"
    );

    clock.advance(std::time::Duration::from_millis(50));
    // Reinstall the value the engine thinks is current so the next
    // displacement is well-defined. The test exercises debounce,
    // not the state machine.
    assert!(crate::Install::install(
        &mut e,
        qid,
        crate::ScalarInstall {
            value: Value::Float(7.0),
            checkpoint: None::<crate::NoCheckpoint>,
            fence: None,
        }
    )
    .is_ok());
    let settled = e
        .apply(&delete_event(tid, 3, 7.0))
        .unwrap()
        .resolve_collect();
    let n = settled.reads.expect("post-window drain runs");
    assert_eq!(n.scalar_updates.len(), 1, "post-window trigger must fire");
    assert_eq!(n.scalar_updates[0].value, Value::Float(20.0));
    assert_eq!(e.connector().call_count(), 2);
    assert_absent_clock_preserves_reads();
    assert_missing_cell_reads_debounce();
    assert_group_keys_debounce_independently();
}

fn assert_absent_clock_preserves_reads() {
    let (mut unclocked, table) = engine_with_values(vec![Value::Float(9.0), Value::Float(7.0)]);
    unclocked = unclocked.with_debounce_per_query(std::time::Duration::from_mins(1));
    let subscription = crate::reexec::test_fixtures::bootstrap_scalar_query(
        &mut unclocked,
        1,
        "SELECT MIN(price) FROM orders",
        5.0,
    );
    for price in [5.0, 7.0] {
        let delivered = unclocked
            .apply(&delete_event(table, 1, price))
            .unwrap()
            .resolve_collect();
        assert_eq!(delivered.dispatched.debounced, 0);
        let updates = delivered.reads.unwrap().scalar_updates;
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].subscription_id, subscription);
    }
}

fn assert_missing_cell_reads_debounce() {
    let (mut fallback, table) = engine_with_values(vec![]);
    let fallback_clock: crate::ClockHandle = std::sync::Arc::new(crate::ManualClock::new(0));
    fallback = fallback
        .with_clock(fallback_clock)
        .with_debounce_per_query(std::time::Duration::from_millis(100));
    fallback
        .register(
            SubscriptionRequest::new(1u64, "SELECT * FROM orders WHERE status = 'paid'"),
            (),
        )
        .unwrap();
    let mut missing = row(1, 5.0);
    missing[3] = Value::Missing;
    let event = TestEvent::insert(table, missing).with_pk_columns([0u16]);
    fallback
        .connector()
        .cursor_pages
        .borrow_mut()
        .push(crate::reexec::RowPage {
            columns: vec!["id".into()],
            rows: vec![vec![Value::Int(1)]],
            more: false,
        });
    let first = fallback.apply(&event).unwrap().resolve_collect();
    assert_eq!(first.dispatched.debounced, 0);
    assert_eq!(first.reads.unwrap().rows_updates.len(), 1);
    let second = fallback.apply_leaving_reads_queued(&event).unwrap();
    assert_eq!(second.debounced, 1);
    assert_eq!(second.outstanding, 0);
}

fn assert_group_keys_debounce_independently() {
    let (mut grouped, table) = engine_with_values(vec![]);
    let grouped_clock: crate::ClockHandle = std::sync::Arc::new(crate::ManualClock::new(0));
    grouped = grouped
        .with_clock(grouped_clock)
        .with_debounce_per_query(std::time::Duration::from_millis(100));
    let subscription = grouped
        .register(
            SubscriptionRequest::new(
                1u64,
                "SELECT status, MIN(price) FROM orders GROUP BY status",
            ),
            (),
        )
        .unwrap()
        .subscription_id;
    crate::Install::install(
        &mut grouped,
        subscription,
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
    for (identifier, status) in [(1, "paid"), (2, "open")] {
        grouped.connector().push_page(crate::reexec::RowPage {
            columns: vec!["v".into(), "c1".into()],
            rows: vec![vec![Value::Float(9.0), Value::Int(1)]],
            more: false,
        });
        let mut cells = row(identifier, 5.0);
        cells[3] = Value::String(status.into());
        let event = TestEvent::delete(table, cells).with_pk_columns([0u16]);
        let outcome = grouped.apply(&event).unwrap().resolve_collect();
        assert_eq!(outcome.dispatched.debounced, 0);
        assert_eq!(outcome.reads.unwrap().aggregate_updates.len(), 1);
    }
}
