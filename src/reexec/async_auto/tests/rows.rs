//! The row tiers: cursors, replay, pages and generations.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;

/// A resolve dropped between pages leaves the read queued, and the retry
/// streams a complete answer under a higher generation, which is the
/// consumer's signal to discard the partial one.
#[test]
fn dropped_stream_is_superseded_by_a_higher_generation() {
    let (mut e, tid) = engine_with_values(vec![]);
    e.register(
        SubscriptionRequest::new(1u64, "SELECT DISTINCT status FROM orders"),
        (),
    )
    .expect("whole read registers");
    e.connector().cursor_pages.lock().extend([
        crate::reexec::RowPage {
            columns: vec![String::from("status")],
            rows: vec![vec![Value::String("paid".into())]],
            more: true,
        },
        crate::reexec::RowPage {
            columns: vec![String::from("status")],
            rows: vec![vec![Value::String("void".into())]],
            more: false,
        },
    ]);
    e.apply_leaving_reads_queued(&insert_event(tid, 1, 5.0))
        .unwrap();

    // The second fetch suspends, and the future is dropped there: one
    // partial page was already delivered.
    *e.connector().pend_fetch_at.lock() = Some(1);
    let partial = Arc::new(Mutex::new(Vec::new()));
    {
        let partial = Arc::clone(&partial);
        let mut ctx = Context::from_waker(core::task::Waker::noop());
        let fut = e.resolve(move |delivery| {
            if let crate::reexec::ReadDelivery::Rows(page) = delivery {
                partial.lock().push(page.generation);
            }
        });
        let mut pinned = pin!(fut);
        assert!(
            pinned.as_mut().poll(&mut ctx).is_pending(),
            "the resolve suspends between pages"
        );
    }
    assert_eq!(partial.lock().len(), 1, "one partial page was delivered");
    assert_eq!(e.pending_read_count(), 1, "the dropped read stayed queued");

    // The retry streams a complete answer under a higher generation.
    e.connector()
        .cursor_pages
        .lock()
        .push(crate::reexec::RowPage {
            columns: vec![String::from("status")],
            rows: vec![vec![Value::String("paid".into())]],
            more: false,
        });
    let retried = block_on(e.resolve_collect()).unwrap();
    assert_eq!(e.pending_read_count(), 0);
    assert!(!retried.rows_updates.is_empty());
    let partial_generation = partial.lock()[0];
    assert!(
        retried
            .rows_updates
            .iter()
            .all(|page| page.generation > partial_generation),
        "the complete answer supersedes the partial generation"
    );
    assert!(
        !retried.rows_updates.last().unwrap().more,
        "the retry ends its generation"
    );
}
