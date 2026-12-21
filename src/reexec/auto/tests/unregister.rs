use super::fixtures::*;
use super::*;

#[test]
fn unregister_subscription_drops_the_queued_read() {
    let (mut engine, table) = engine_with_values(vec![Value::Float(5.0)]);
    let captured = crate::reexec::test_fixtures::register_scalar_query(
        &mut engine,
        1u64,
        "SELECT MIN(price) FROM orders",
    );
    crate::Install::install(
        &mut engine,
        captured,
        crate::ScalarInstall {
            value: Value::Float(5.0),
            checkpoint: None::<crate::NoCheckpoint>,
            fence: None,
        },
    )
    .expect("seed");
    engine
        .apply_leaving_reads_queued(&delete_event(table, 1, 5.0))
        .expect("dispatch");
    assert_eq!(
        engine.pending_read_count(),
        1,
        "the displacement queues one read"
    );
    assert!(engine.unregister_subscription(captured));
    assert_eq!(
        engine.pending_read_count(),
        0,
        "the queued read left with its subscription"
    );
    engine.resolve_collect().expect("drain");
    assert_eq!(
        engine.connector().call_count(),
        0,
        "no read runs for a dead subscription"
    );
}
