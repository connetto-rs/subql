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

    // Past the window now: 50ms + 100ms = 150ms total since first.
    clock.advance(core::time::Duration::from_millis(100));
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
}
