//! The queue of pending reads: coalescing, displacement and reclamation.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;
use crate::backend::Pg18;

/// A drain reached through the trait is `Send` while the connector is still
/// generic, which is where a spawned downstream `async fn` needs it.
#[test]
fn the_drain_is_send_before_the_connector_is_chosen() {
    use crate::AsyncSubscriptionDispatch;

    async fn dispatch<X>(
        engine: &mut AutoResolvingEngine<TestEvent<Pg18>, DefaultIds, ParserDB, AsyncMode<X>>,
        event: &TestEvent<Pg18>,
    ) -> crate::reexec::Settled<DefaultIds, Pg18, NoCheckpoint, X::Error>
    where
        X: AsyncConnector<Version = Pg18>,
    {
        engine
            .consumers(event)
            .await
            .expect("the event dispatches")
            .resolve_collect()
            .await
    }

    async fn deliver<X>(
        engine: &mut AutoResolvingEngine<TestEvent<Pg18>, DefaultIds, ParserDB, AsyncMode<X>>,
        event: &TestEvent<Pg18>,
    ) -> crate::reexec::Settled<DefaultIds, Pg18, NoCheckpoint, X::Error, ()>
    where
        X: AsyncConnector<Version = Pg18>,
    {
        engine
            .consumers(event)
            .await
            .expect("the event dispatches")
            .resolve(|_| {})
            .await
    }

    fn assert_send<T: Send>(_: &T) {}

    fn probe<X>(
        engine: &mut AutoResolvingEngine<TestEvent<Pg18>, DefaultIds, ParserDB, AsyncMode<X>>,
        event: &TestEvent<Pg18>,
    ) where
        X: AsyncConnector<Version = Pg18>,
    {
        assert_send(&dispatch(engine, event));
        assert_send(&deliver(engine, event));
    }

    let (mut e, tid) = engine_with_values(vec![Value::Float(7.0)]);
    crate::reexec::test_fixtures::bootstrap_scalar_query(
        &mut e,
        1u64,
        "SELECT MIN(price) FROM orders",
        5.0,
    );
    let event = delete_event(tid, 1, 5.0);
    probe(&mut e, &event);
    let settled = block_on(dispatch(&mut e, &event));
    let reads = settled.reads.expect("the queued read runs");
    assert_eq!(reads.scalar_updates[0].value, Value::Float(7.0));
}

/// A drain abandoned mid-read keeps its in-process notifications reachable.
///
/// The event folded exactly once before the read started and nothing offers
/// those notifications again, so a dropped future may not be allowed to take
/// them with it. The engine parks them instead, refuses the next event until
/// they are claimed, and hands them over on request.
#[test]
fn a_dropped_drain_parks_the_notifications_it_could_not_deliver() {
    let (mut e, tid) = engine_with_values(vec![Value::Float(7.0)]);
    let qid = crate::reexec::test_fixtures::register_scalar_query(
        &mut e,
        1u64,
        "SELECT MIN(price) FROM orders",
    );
    crate::Install::install(
        &mut e,
        qid,
        crate::ScalarInstall {
            value: Value::Float(5.0),
            checkpoint: None::<NoCheckpoint>,
            fence: None,
        },
    )
    .unwrap();
    e.register(
        SubscriptionRequest::new(2u64, "SELECT * FROM orders WHERE price < 100"),
        (),
    )
    .expect("an in-process row subscription registers");

    // A future dropped before its first poll is the harder case, since an
    // `async fn` body would not have run at all by then.
    drop(
        e.apply(&delete_event(tid, 1, 5.0))
            .expect("the event applies")
            .resolve_collect(),
    );
    assert_eq!(
        e.take_undelivered()
            .expect("an unpolled drain parked them too")
            .engine
            .deleted(),
        &[2],
        "the fold survived a future that never ran"
    );

    *e.connector().pend_next_read.lock() = true;
    {
        let mut ctx = Context::from_waker(core::task::Waker::noop());
        let fut = e
            .apply(&delete_event(tid, 1, 5.0))
            .expect("the event applies")
            .resolve_collect();
        let mut pinned = pin!(fut);
        assert!(
            pinned.as_mut().poll(&mut ctx).is_pending(),
            "the drain suspends inside the connector read"
        );
        // Dropped here, mid-read, as a timeout or a losing select arm drops it.
    }

    assert_eq!(e.pending_read_count(), 1, "the dropped read stayed queued");
    assert!(
        matches!(
            e.apply(&delete_event(tid, 2, 6.0)),
            Err(crate::DispatchError::UndeliveredNotifications)
        ),
        "a second event is refused while undelivered notifications are held"
    );

    let parked = e
        .take_undelivered()
        .expect("the abandoned drain parked what it had folded");
    assert_eq!(
        parked.engine.deleted(),
        &[2],
        "the in-process verdict survived the dropped future"
    );
    assert!(
        e.take_undelivered().is_none(),
        "claiming them clears the park"
    );

    let settled = block_on(
        e.apply(&delete_event(tid, 3, 7.0))
            .expect("the engine accepts events again")
            .resolve_collect(),
    );
    assert!(
        settled.reads.is_ok(),
        "and the queued read still resolves afterwards"
    );
}
