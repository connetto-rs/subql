use super::fixtures::*;
use super::*;
use crate::backend::Pg18;

#[test]
fn a_refused_row_arriving_reads_its_group() {
    for grouped in [false, true] {
        for arriving in [false, true] {
            let (mut engine, table) = engine_with_values(vec![Value::Float(9.0)]);
            let query = if grouped {
                "SELECT status, MIN(price) FROM orders WHERE (id / quantity) > 0 GROUP BY status"
            } else {
                "SELECT MIN(price) FROM orders WHERE (id / quantity) > 0"
            };
            let subscription = engine
                .register(SubscriptionRequest::new(1u64, query), ())
                .expect("the operation succeeds")
                .subscription_id;
            if grouped {
                crate::Install::install(
                    &mut engine,
                    subscription,
                    crate::GroupedScalarSeedInstall {
                        rows: vec![vec![
                            Value::String("paid".into()),
                            Value::Float(5.0),
                            Value::Int(2),
                        ]],
                        fence: None,
                    },
                )
                .expect("the operation succeeds");
                engine.connector().push_page(crate::reexec::RowPage {
                    columns: vec!["v".into(), "c1".into()],
                    rows: vec![vec![Value::Float(9.0), Value::Int(1)]],
                    more: false,
                });
            } else {
                crate::Install::install(
                    &mut engine,
                    subscription,
                    crate::ScalarInstall {
                        value: Value::Float(5.0),
                        checkpoint: None::<crate::NoCheckpoint>,
                        fence: None,
                    },
                )
                .expect("the operation succeeds");
            }
            let event = |quantity| {
                let mut cells = super::row(3, 5.0);
                cells[2] = Value::Int(quantity);
                if arriving {
                    TestEvent::<Pg18>::insert(table, cells)
                } else {
                    TestEvent::<Pg18>::delete(table, cells)
                }
                .with_pk_columns([0u16])
            };
            engine
                .apply_leaving_reads_queued(&event(-1))
                .expect("the operation succeeds");
            assert_eq!(engine.pending_read_count(), 0);
            let dispatched = engine
                .apply_leaving_reads_queued(&event(0))
                .expect("the operation succeeds");
            assert_eq!(dispatched.outstanding, 1);
            let reads = engine.resolve_collect().expect("the operation succeeds");
            if grouped {
                assert_eq!(reads.aggregate_updates.len(), 1);
                assert_eq!(reads.aggregate_updates[0].subscription, subscription);
            } else {
                assert_eq!(reads.scalar_updates.len(), 1);
                assert_eq!(reads.scalar_updates[0].subscription_id, subscription);
                assert_eq!(reads.scalar_updates[0].value, Value::Float(9.0));
            }
            assert_eq!(engine.pending_read_count(), 0);
        }
    }
}
