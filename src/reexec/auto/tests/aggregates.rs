//! Aggregate folding, seeding and demotion through the wrapper.

#![allow(clippy::unwrap_used)]

use super::fixtures::*;
use super::*;
use crate::backend::Pg18;

#[test]
fn ungrouped_aggregate_folds_across_an_applied_burst() {
    let (mut e, tid) = engine_with_values(vec![]);
    let count_id = match e
        .register(
            SubscriptionRequest::new(1u64, "SELECT COUNT(*) FROM orders"),
            (),
        )
        .unwrap()
    {
        Registered {
            subscription_id,
            tier: Tier::InProcess(_),
            ..
        } => subscription_id,
        other => panic!("expected InProcess, got {other:?}"),
    };
    crate::Install::install(
        &mut e,
        count_id,
        crate::AggregateSeedInstall {
            rows: vec![vec![Value::Int(5)]],
            fence: None,
        },
    )
    .unwrap();
    let events = &[insert_event(tid, 1, 5.0), insert_event(tid, 2, 6.0)];
    let folds: Vec<_> = events
        .iter()
        .flat_map(|ev| e.apply_leaving_reads_queued(ev).unwrap().aggregate_updates)
        .collect();
    let last_fold = folds.last();
    assert_eq!(
        last_fold.unwrap().folded_value(),
        Some(crate::AggValue::CountStar(7)),
        "the running total after both inserts"
    );
}

#[test]
fn ungrouped_aggregate_demotion_resolves_through_the_wrapper() {
    let (mut e, tid) = engine_with_values(vec![]);
    let count_id = match e
        .register(
            SubscriptionRequest::new(1u64, "SELECT COUNT(*) FROM orders WHERE status = 'paid'"),
            (),
        )
        .unwrap()
    {
        Registered {
            subscription_id,
            tier: Tier::InProcess(_),
            ..
        } => subscription_id,
        other => panic!("expected InProcess, got {other:?}"),
    };
    crate::Install::install(
        &mut e,
        count_id,
        crate::AggregateSeedInstall {
            rows: vec![vec![Value::Int(1)]],
            fence: None,
        },
    )
    .unwrap();
    let missing_old = TestEvent::<Pg18>::update(tid, vec![], row(1, 5.0))
        .with_pk_columns([0u16])
        .with_changed_columns([3u16]);
    e.connector()
        .cursor_pages
        .borrow_mut()
        .push(crate::reexec::RowPage {
            columns: vec!["count".into()],
            rows: vec![vec![Value::Int(2)]],
            more: false,
        });
    let reads = e
        .apply(&missing_old)
        .unwrap()
        .resolve_collect()
        .reads
        .expect("the whole read resolves");
    assert!(reads.stopped.is_empty());
    assert_eq!(reads.rows_updates.len(), 1);
    assert_eq!(reads.rows_updates[0].subscription_id, count_id);
    assert_eq!(reads.rows_updates[0].rows, vec![vec![Value::Int(2)]]);
}

#[test]
fn a_seed_that_demotes_at_install_serves_the_whole_read() {
    let inner = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(catalog())
        .with_max_groups_per_aggregate(1);
    let mut e = AutoResolvingEngine::new(inner, SyncMode(MockConnector::new(vec![])));
    let grouped = match e
        .register(
            SubscriptionRequest::new(1u64, "SELECT status, COUNT(*) FROM orders GROUP BY status"),
            (),
        )
        .unwrap()
    {
        Registered {
            subscription_id,
            tier: Tier::InProcess(_),
            ..
        } => subscription_id,
        other => panic!("expected InProcess, got {other:?}"),
    };
    // Two groups against a budget of one: the install demotes.
    let seeded = crate::Install::install(
        &mut e,
        grouped,
        crate::AggregateSeedInstall {
            rows: vec![
                vec![Value::String("open".into()), Value::Int(2), Value::Int(2)],
                vec![Value::String("done".into()), Value::Int(1), Value::Int(1)],
            ],
            fence: None,
        },
    )
    .unwrap();
    assert!(
        !seeded.transitions.is_empty(),
        "the install-time demotion carries a transition"
    );
    let expected = vec![
        vec![Value::String("open".into()), Value::Int(2)],
        vec![Value::String("done".into()), Value::Int(1)],
    ];
    e.connector()
        .cursor_pages
        .borrow_mut()
        .push(crate::reexec::RowPage {
            columns: vec!["status".into(), "count".into()],
            rows: expected.clone(),
            more: false,
        });
    let answer = e
        .snapshot(grouped)
        .unwrap()
        .expect("the whole read answers");
    let SnapshotResult::Rows { rows, .. } = answer else {
        panic!("expected rows");
    };
    assert_eq!(rows, expected);
}
