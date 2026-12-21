use super::fixtures::*;
use super::*;
use crate::backend::{Pg18, Postgres};

#[test]
fn async_applied_burst_respects_max_concurrent_cap() {
    for cap in [0, 1, 2] {
        let database = catalog();
        let table =
            crate::catalog_helpers::table_id::<Postgres>(&database, "orders").expect("orders");
        let mut connector = MockAsyncConnector::new(vec![Value::Float(22.0), Value::Float(11.0)]);
        connector.suspend_scalar = true;
        let inner = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(database);
        let mut engine = AutoResolvingEngine::new(inner, AsyncMode::new(connector))
            .with_max_concurrent_reexecutions(cap);
        let mut subscriptions = Vec::new();
        for (consumer, sql) in [
            (1, "SELECT MIN(price) FROM orders"),
            (2, "SELECT MAX(price) FROM orders"),
        ] {
            subscriptions.push(crate::reexec::test_fixtures::bootstrap_scalar_query(
                &mut engine,
                consumer,
                sql,
                7.0,
            ));
        }
        engine
            .apply_leaving_reads_queued(&delete_event(table, 1, 7.0))
            .expect("dispatch");
        let delivered = block_on(engine.resolve_collect()).expect("reads resolve");
        assert_eq!(delivered.scalar_updates.len(), 2);
        for subscription in subscriptions {
            assert!(delivered
                .scalar_updates
                .iter()
                .any(|update| update.subscription_id == subscription));
        }
        assert_eq!(
            engine
                .connector()
                .peak_reads
                .load(std::sync::atomic::Ordering::Relaxed),
            cap.max(1)
        );
        assert_eq!(
            engine
                .connector()
                .active_reads
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        engine
            .connector()
            .scalar_failures
            .lock()
            .push(Some(MockError::Unstaged("retry")));
        engine
            .apply_leaving_reads_queued(&delete_event(table, 2, 11.0))
            .expect("dispatch");
        engine
            .apply_leaving_reads_queued(&delete_event(table, 3, 22.0))
            .expect("dispatch");
        assert!(block_on(engine.resolve_collect()).is_err());
        assert_eq!(
            engine
                .connector()
                .active_reads
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        engine
            .connector()
            .values
            .lock()
            .extend([Value::Float(30.0), Value::Float(10.0)]);
        assert!(!block_on(engine.resolve_collect())
            .expect("retry resolves")
            .scalar_updates
            .is_empty());
        assert_eq!(engine.pending_read_count(), 0);
    }
}
