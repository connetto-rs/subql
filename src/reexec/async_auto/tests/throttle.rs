//! The concurrency cap: accessors, occupancy and call counts.
//!
//! The `MockAsyncConnector` futures complete in one poll, so nothing here can
//! observe peak occupancy during a batch, which needs a real multi-tasking
//! runtime and lives in `tests/it/proptest_throttle.rs`. What holds under
//! `block_on` is what these assert: the accessors, `inflight == 0` after a
//! batch, the zero-cap normalisation, and that a cap changes no result.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;

/// `with_max_concurrent_reexecutions` does not change the result of
/// one resolve of a burst. Correctness is preserved. The cap is a
/// throughput / fairness knob, not a semantic one.
#[test]
#[allow(clippy::similar_names)]
fn async_applied_burst_respects_max_concurrent_cap() {
    // Two distinct captured queries, each displaced once in the
    // batch. Both must resolve regardless of the cap.
    let (e0, tid) = engine_with_values(vec![Value::Float(22.0), Value::Float(11.0)]);
    let mut e = e0.with_max_concurrent_reexecutions(1);
    let qid1 = crate::reexec::test_fixtures::register_scalar_query(
        &mut e,
        1u64,
        "SELECT MIN(price) FROM orders",
    );
    let qid2 = crate::reexec::test_fixtures::register_scalar_query(
        &mut e,
        2u64,
        "SELECT MAX(price) FROM orders",
    );
    assert!(crate::Install::install(
        &mut e,
        qid1,
        crate::ScalarInstall {
            value: Value::Float(7.0),
            checkpoint: None::<crate::NoCheckpoint>,
            fence: None,
        }
    )
    .is_ok());
    assert!(crate::Install::install(
        &mut e,
        qid2,
        crate::ScalarInstall {
            value: Value::Float(7.0),
            checkpoint: None::<crate::NoCheckpoint>,
            fence: None,
        }
    )
    .is_ok());

    let events = vec![delete_event(tid, 1, 7.0)];
    for event in &events {
        e.apply_leaving_reads_queued(event).unwrap();
    }
    let outcome = block_on(e.resolve_collect()).unwrap();
    assert_eq!(e.connector().call_count(), 2);
    assert_eq!(outcome.scalar_updates.len(), 2);
    let qids: std::collections::BTreeSet<_> = outcome
        .scalar_updates
        .iter()
        .map(|u| u.subscription_id)
        .collect();
    assert!(qids.contains(&qid1));
    assert!(qids.contains(&qid2));
}
