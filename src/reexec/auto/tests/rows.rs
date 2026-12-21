//! The row tiers: cursors, replay, pages and generations.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;

#[test]
fn cursor_state_is_reachable_through_the_wrapper() {
    let (mut e, _tid) = engine_with_values(vec![]);
    let session = 1u64;
    let sub = 7u64;
    let cp = crate::OpaqueCheckpoint(vec![1, 2, 3]);
    assert_eq!(e.advance_cursor(session, sub, cp.clone()), Ok(None));
    assert_eq!(e.cursor_for(session, sub), Some(&cp));
    // force_set bypasses the monotonic rule and returns the previous value.
    let older = crate::OpaqueCheckpoint(vec![0]);
    assert_eq!(e.force_set_cursor(session, sub, older.clone()), Some(cp));
    assert_eq!(e.cursor_for(session, sub), Some(&older));
    let listed: Vec<_> = e
        .cursors_for_session(session)
        .map(|(s, c)| (s, c.clone()))
        .collect();
    assert_eq!(listed, vec![(sub, older.clone())]);
    assert_eq!(e.drop_cursor(session, sub), Some(older));
    assert_eq!(e.cursor_for(session, sub), None);
}

#[test]
fn matches_consumer_replays_one_consumer_without_reading_or_folding() {
    let (mut e, tid) = engine_with_values(vec![Value::Float(7.0)]);
    let min_id = crate::reexec::test_fixtures::register_scalar_query(
        &mut e,
        1u64,
        "SELECT MIN(price) FROM orders",
    );
    crate::Install::install(
        &mut e,
        min_id,
        crate::ScalarInstall {
            value: Value::Float(5.0),
            checkpoint: None::<crate::NoCheckpoint>,
            fence: None,
        },
    )
    .unwrap();
    e.register(
        SubscriptionRequest::new(2u64, "SELECT * FROM orders WHERE price < 100"),
        (),
    )
    .unwrap();

    let ev = delete_event(tid, 1, 5.0);
    let replay = e.matches_consumer(&ev, 2).unwrap();
    assert!(replay.deleted() && !replay.inserted() && !replay.updated());
    assert!(
        replay.evaluation_failures().is_empty() && replay.unanswered().is_empty(),
        "the replay reports no failure or gap"
    );
    assert_eq!(
        e.connector().call_count(),
        0,
        "the replay read nothing from the connector"
    );

    let absent = e.matches_consumer(&ev, 9).unwrap();
    assert!(
        !absent.inserted() && !absent.deleted() && !absent.updated(),
        "the unbound consumer gets no verdict"
    );

    let settled = e.apply(&ev).unwrap().resolve_collect();
    assert_eq!(
        e.connector().call_count(),
        1,
        "the re-execution model was untouched, so the live read is the first"
    );
    assert_eq!(
        settled
            .reads
            .expect("the re-execution resolves")
            .scalar_updates[0]
            .value,
        Value::Float(7.0),
        "the replay moved no folded state"
    );
    assert!(
        settled.dispatched.engine.deleted().contains(&2),
        "the live dispatch still reports the row subscriber"
    );
}

#[test]
fn ordered_row_query_folds_in_process() {
    let (mut e, tid) = engine_with_values(vec![]);
    match e
        .register(
            SubscriptionRequest::new(1u64, "SELECT * FROM orders ORDER BY price"),
            (),
        )
        .unwrap()
    {
        Registered {
            tier: Tier::InProcess(_),
            ..
        } => {}
        other => panic!("expected InProcess for an ordered row query, got {other:?}"),
    }
    let n = e
        .apply_leaving_reads_queued(&insert_event(tid, 1, 5.0))
        .unwrap();
    assert!(
        n.engine.inserted().contains(&1),
        "the ordered row list is notified of the insert"
    );
    assert_eq!(
        e.connector().call_count(),
        0,
        "an ordered row list reads nothing"
    );
    for suffix in ["LIMIT 1", "OFFSET 1"] {
        let registered = e
            .register(
                SubscriptionRequest::new(
                    2u64,
                    format!("SELECT * FROM orders ORDER BY price {suffix}"),
                ),
                (),
            )
            .unwrap();
        assert!(matches!(registered.tier, Tier::WholeRows { .. }));
        e.connector()
            .cursor_pages
            .borrow_mut()
            .push(crate::reexec::RowPage {
                columns: vec![
                    "id".into(),
                    "price".into(),
                    "quantity".into(),
                    "status".into(),
                ],
                rows: vec![row(2, 6.0)],
                more: false,
            });
        let reads = e
            .apply(&insert_event(tid, 2, 6.0))
            .unwrap()
            .resolve_collect()
            .reads
            .unwrap();
        assert_eq!(reads.rows_updates.len(), 1);
        assert_eq!(
            reads.rows_updates[0].subscription_id,
            registered.subscription_id
        );
        assert_eq!(reads.rows_updates[0].rows, vec![row(2, 6.0)]);
        assert!(e.unregister_subscription(registered.subscription_id));
    }
}

/// Each page reaches the sink before the next page is fetched, so
/// retained memory tracks one page rather than the whole answer.
#[test]
fn pages_reach_the_sink_before_the_next_fetch() {
    let (mut e, tid) = engine_with_values(vec![]);
    e.register(
        SubscriptionRequest::new(1u64, "SELECT DISTINCT status FROM orders"),
        (),
    )
    .expect("whole read registers");
    e.connector().cursor_pages.borrow_mut().extend([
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
    assert_eq!(e.pending_read_count(), 1);

    let log = std::rc::Rc::clone(&e.connector().log);
    e.resolve(|delivery| {
        if matches!(delivery, crate::reexec::ReadDelivery::Rows(_)) {
            log.borrow_mut().push("deliver");
        }
    })
    .unwrap();
    assert_eq!(
        *e.connector().log.borrow(),
        ["open", "fetch", "deliver", "fetch", "deliver", "close"],
        "a page is delivered before the next one is fetched"
    );
}
