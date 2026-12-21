//! What unregistering drops.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;

/// A queued read must not outlive its subscription: unregistering purges
/// it, so the next resolve is a clean no-op rather than a panic on the
/// missing resolve context.
#[test]
fn unregister_subscription_drops_the_queued_read() {
    let (mut e, tid) = engine_with_values(vec![Value::Float(5.0)]);
    let captured = crate::reexec::test_fixtures::register_scalar_query(
        &mut e,
        1u64,
        "SELECT MIN(price) FROM orders",
    );
    crate::Install::install(
        &mut e,
        captured,
        crate::ScalarInstall {
            value: Value::Float(5.0),
            checkpoint: None::<crate::NoCheckpoint>,
            fence: None,
        },
    )
    .unwrap();
    e.apply_leaving_reads_queued(&delete_event(tid, 1, 5.0))
        .unwrap();
    assert_eq!(
        e.pending_read_count(),
        1,
        "the displacement queues one read"
    );
    assert!(e.unregister_subscription(captured));
    assert_eq!(
        e.pending_read_count(),
        0,
        "the queued read left with its subscription"
    );
    e.resolve_collect().unwrap();
    assert_eq!(
        e.connector().call_count(),
        0,
        "no read runs for a dead subscription"
    );
}
