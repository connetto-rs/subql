//! A grouped fold with a fast-path `HAVING` announces only passing groups,
//! keeps every group's numbers either way, and emits exactly the entering
//! and leaving deltas when a group crosses the threshold.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::testing::TestEvent;
use subql::{
    AggValue, AggregateSeedInstall, AggregateValueChange, DefaultIds, Install, NumericValue, PgLsn,
    SubscriptionEngine, SubscriptionRequest, TableId, Tier,
};

use crate::common::postgres_engine;

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT, status TEXT);";

type Event = TestEvent<Pg18, PgLsn>;
type Engine = SubscriptionEngine<Event, DefaultIds>;

/// Register `sql` expecting the in-process fold tier, returning the seed
/// bundle so a test can pin what the caller is told to run.
fn register_fold(engine: &mut Engine, sql: &str) -> (u64, subql::AggregateBootstrap) {
    let registered = engine
        .register(SubscriptionRequest::new(7u64, sql))
        .unwrap_or_else(|e| panic!("`{sql}` should register as a fold, got {e:?}"));
    let Tier::InProcess(served) = registered.tier else {
        panic!(
            "`{sql}` should be an in-process fold, got {:?}",
            registered.tier
        )
    };
    (
        registered.subscription_id,
        served
            .aggregate_bootstrap
            .expect("a fold reports the query that seeds it"),
    )
}

fn row(id: i64, region: &str, amount: Value<Postgres>) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(id),
        Value::String(region.into()),
        amount,
        Value::String("paid".into()),
    ]
}

fn insert(table: TableId, id: i64, region: &str, amount: i64, lsn: u64) -> Event {
    TestEvent::insert(table, row(id, region, Value::Int(amount)))
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(lsn))
}

fn delete(table: TableId, id: i64, region: &str, amount: i64, lsn: u64) -> Event {
    TestEvent::delete(table, row(id, region, Value::Int(amount)))
        .with_pk_columns([0u16])
        .with_checkpoint(PgLsn(lsn))
}

fn seed(
    engine: &mut Engine,
    subscription: u64,
    rows: Vec<Vec<Value<Postgres>>>,
) -> Vec<subql::AggregateValueUpdate<DefaultIds>> {
    Install::install(
        engine,
        subscription,
        AggregateSeedInstall {
            rows,
            fence: Some(PgLsn(5)),
        },
    )
    .expect("grouped seed rows install together")
    .updates
}

const fn folded(value: AggValue) -> AggregateValueChange<Pg18> {
    AggregateValueChange::Set(subql::AggregateResultValue::Folded(value))
}

mod registration {
    use super::*;
    /// Shapes outside the fast path keep today's behaviour: the fold refuses
    /// them and the whole re-read capture answers instead.
    #[test]
    fn a_having_outside_the_fast_path_rides_the_capture() {
        {
            let refused = [
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(id) > 1",
                "SELECT SUM(amount) FROM orders HAVING SUM(amount) > 1",
                "SELECT region FROM orders GROUP BY region HAVING COUNT(*) > 1",
                "SELECT region, SUM(amount) FROM orders GROUP BY region \
             HAVING SUM(amount) > 1 AND COUNT(*) > 2",
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) > id",
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) > NULL",
                "SELECT region, COUNT(*) FROM orders GROUP BY region HAVING SUM(amount) > 1",
                "SELECT region, COUNT(status) FROM orders GROUP BY region HAVING SUM(status) > 1",
            ];
            for sql in refused {
                let (mut engine, _) = postgres_engine::<Event>(DDL);
                let registered = engine
                    .register(SubscriptionRequest::new(7u64, sql))
                    .unwrap_or_else(|e| {
                        panic!("`{sql}` should still register somewhere, got {e:?}")
                    });
                assert!(
                    matches!(registered.tier, Tier::WholeRows { .. }),
                    "`{sql}` should ride the whole re-read, got {:?}",
                    registered.tier
                );
            }
        }

        {
            let (mut engine, _) = postgres_engine::<Event>(DDL);
            let registered = engine
                .register(SubscriptionRequest::new(
                    7u64,
                    "SELECT * FROM orders WHERE lower(status) = 'paid' HAVING COUNT(*) > 1",
                ))
                .expect("the capture answers");
            assert!(
                matches!(registered.tier, Tier::WholeRows { .. }),
                "a keyed read asks about single rows and cannot honour HAVING, got {:?}",
                registered.tier
            );
        }
    }
}

mod crossing {
    use super::*;
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one contract checked across its cases"
    )]
    fn a_group_crossing_the_threshold_emits_entering_and_leaving() {
        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) > 10",
            );
            let opening = seed(
                &mut engine,
                subscription,
                vec![
                    vec![
                        Value::String("north".into()),
                        Value::Int(8),
                        Value::Float(64.0),
                        Value::Int(1),
                        Value::Int(1),
                    ],
                    vec![
                        Value::String("south".into()),
                        Value::Int(20),
                        Value::Float(400.0),
                        Value::Int(1),
                        Value::Int(1),
                    ],
                ],
            );
            assert_eq!(opening.len(), 1, "only the passing group is announced");
            assert_eq!(
                opening[0].change,
                folded(AggValue::Sum(Some(NumericValue::Integer(20))))
            );
            let south = opening[0].group.clone().expect("south key");

            let entering = engine
                .aggregate_updates(&insert(orders, 3, "north", 5, 10))
                .expect("insert folds");
            assert_eq!(entering.updates.len(), 1, "south stays silent");
            assert_ne!(entering.updates[0].group.as_ref(), Some(&south));
            assert_eq!(
                entering.updates[0].change,
                folded(AggValue::Sum(Some(NumericValue::Integer(13))))
            );

            let leaving = engine
                .aggregate_updates(&delete(orders, 3, "north", 5, 20))
                .expect("delete folds");
            assert_eq!(leaving.updates.len(), 1);
            assert_eq!(leaving.updates[0].change, AggregateValueChange::Remove);
        }

        {
            let (mut engine, _) = postgres_engine(DDL);
            let (_, bootstrap) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) > 10",
            );
            assert!(
                !bootstrap.query.sql().to_uppercase().contains("HAVING"),
                "the seed must fetch every group, hidden ones included: {}",
                bootstrap.query.sql()
            );
            assert!(
                bootstrap.query.sql().contains("AS c3"),
                "a SUM subject widens: its running value alone cannot express the \
             NULL an all-null group sums to: {}",
                bootstrap.query.sql()
            );
        }

        {
            let (mut engine, _) = postgres_engine(DDL);
            let (subscription, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING 10 < SUM(amount)",
            );
            let opening = seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(20),
                    Value::Float(400.0),
                    Value::Int(1),
                    Value::Int(1),
                ]],
            );
            assert_eq!(opening.len(), 1, "sum 20 is greater than 10");
            assert_eq!(
                opening[0].change,
                folded(AggValue::Sum(Some(NumericValue::Integer(20))))
            );
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) > 10",
            );
            let opening = seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(2),
                    Value::Float(4.0),
                    Value::Int(1),
                    Value::Int(1),
                ]],
            );
            assert!(opening.is_empty(), "a failing group is installed silently");

            let silent = engine
                .aggregate_updates(&insert(orders, 2, "north", 3, 10))
                .expect("insert folds");
            assert!(silent.updates.is_empty(), "still below the threshold");

            let entering = engine
                .aggregate_updates(&insert(orders, 3, "north", 6, 20))
                .expect("insert folds");
            assert_eq!(
                entering.updates[0].change,
                folded(AggValue::Sum(Some(NumericValue::Integer(11)))),
                "the entering value carries every silently folded row"
            );
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) > 10",
            );
            seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(2),
                    Value::Float(4.0),
                    Value::Int(1),
                    Value::Int(1),
                ]],
            );
            let emptied = engine
                .aggregate_updates(&delete(orders, 1, "north", 2, 10))
                .expect("delete folds");
            assert!(
                emptied.updates.is_empty(),
                "a group never announced must not announce its removal"
            );
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING COUNT(*) > 2",
            );
            seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(7),
                    Value::Int(2),
                    Value::Int(2),
                ]],
            );
            let entering = engine
                .aggregate_updates(&insert(orders, 3, "north", 0, 10))
                .expect("insert folds");
            assert_eq!(
                entering.updates[0].change,
                folded(AggValue::Sum(Some(NumericValue::Integer(7)))),
                "the third row crosses the row-count threshold without moving the sum"
            );
        }

        {
            let (mut engine, _) = postgres_engine(DDL);
            let (unfiltered, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region",
            );
            let (filtered, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) > 10",
            );
            assert_ne!(
                unfiltered, filtered,
                "the same consumer registering the filtered twin must get its own subscription"
            );
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) > 10",
            );
            let opening = seed(
                &mut engine,
                subscription,
                vec![
                    vec![
                        Value::String("north".into()),
                        Value::Int(2),
                        Value::Float(4.0),
                        Value::Int(1),
                        Value::Int(1),
                    ],
                    vec![
                        Value::String("south".into()),
                        Value::Int(20),
                        Value::Float(400.0),
                        Value::Int(1),
                        Value::Int(1),
                    ],
                ],
            );
            assert_eq!(opening.len(), 1);
            let south = opening[0].group.clone().expect("south key");

            let truncated = TestEvent::truncate(orders).with_checkpoint(PgLsn(10));
            let output = engine
                .aggregate_updates(&truncated)
                .expect("truncate empties");
            assert_eq!(output.updates.len(), 1, "north was never announced");
            assert_eq!(output.updates[0].group.as_ref(), Some(&south));
            assert_eq!(output.updates[0].change, AggregateValueChange::Remove);
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let registered = engine
                .register(SubscriptionRequest::new(
                    7u64,
                    "SELECT region, status, SUM(amount) FROM orders \
                 GROUP BY region, status HAVING SUM(amount) > 10",
                ))
                .expect("two group columns register");
            let Tier::InProcess(served) = registered.tier else {
                panic!("expected a fold, got {:?}", registered.tier)
            };
            let bootstrap = served.aggregate_bootstrap.expect("a fold seeds");
            assert_eq!(bootstrap.group_columns, 2);
            let opening = seed(
                &mut engine,
                registered.subscription_id,
                vec![vec![
                    Value::String("north".into()),
                    Value::String("paid".into()),
                    Value::Int(8),
                    Value::Float(64.0),
                    Value::Int(1),
                    Value::Int(1),
                ]],
            );
            assert!(opening.is_empty(), "sum 8 stays hidden");
            let entering = engine
                .aggregate_updates(&insert(orders, 3, "north", 5, 10))
                .expect("insert folds");
            assert_eq!(
                entering.updates[0]
                    .group
                    .as_ref()
                    .expect("grouped update carries identity")
                    .values,
                vec![Value::String("north".into()), Value::String("paid".into())]
            );
            assert_eq!(
                entering.updates[0].change,
                folded(AggValue::Sum(Some(NumericValue::Integer(13)))),
                "the north-paid group crosses on the fifth added unit"
            );
        }
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one contract checked across its cases"
    )]
    fn a_sibling_having_evaluates_from_widened_components() {
        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING AVG(amount) > 3",
            );
            let opening = seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(8),
                    Value::Float(34.0),
                    Value::Int(2),
                    Value::Int(2),
                ]],
            );
            assert_eq!(opening.len(), 1, "average 4 passes");
            assert_eq!(
                opening[0].change,
                folded(AggValue::Sum(Some(NumericValue::Integer(8))))
            );

            let leaving = engine
                .aggregate_updates(&delete(orders, 1, "north", 5, 10))
                .expect("delete folds");
            assert_eq!(
                leaving.updates[0].change,
                AggregateValueChange::Remove,
                "sum 3 over one row is average 3, which no longer passes"
            );
        }

        {
            let (mut engine, _) = postgres_engine(DDL);
            let (_, bootstrap) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING AVG(amount) > 3",
            );
            assert!(!bootstrap.query.sql().to_uppercase().contains("HAVING"));
            assert!(
                bootstrap.query.sql().contains("AS c3"),
                "a sibling HAVING seeds sum, sum of squares, count and the row count: {}",
                bootstrap.query.sql()
            );
        }

        {
            let (mut engine, _) = postgres_engine(DDL);
            let (_, bootstrap) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING COUNT(*) > 2",
            );
            assert!(!bootstrap.query.sql().to_uppercase().contains("HAVING"));
            assert_eq!(
                bootstrap.kinds,
                vec![
                    ScalarFamily::String,
                    ScalarFamily::Int,
                    ScalarFamily::Int,
                    ScalarFamily::Int
                ],
                "COUNT(*) uses the grouped row count without widening the component set"
            );
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_fold(
                &mut engine,
                "SELECT region, AVG(amount) FROM orders GROUP BY region HAVING AVG(amount) > 3",
            );
            seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(0),
                    Value::Int(0),
                    Value::Int(1),
                ]],
            );
            let event = TestEvent::insert(orders, row(2, "north", Value::Null))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(10));
            let output = engine.aggregate_updates(&event).expect("insert folds");
            assert!(
                output.updates.is_empty(),
                "an all-null average is unknown, and unknown never passes"
            );
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING AVG(amount) > 3",
            );
            seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Int(8),
                    Value::Float(34.0),
                    Value::Int(2),
                    Value::Int(2),
                ]],
            );
            let output = engine
                .aggregate_updates(&delete(orders, 1, "north", 3, 10))
                .expect("delete folds");
            assert_eq!(output.updates.len(), 1);
            assert_eq!(
                output.updates[0].change,
                folded(AggValue::Sum(Some(NumericValue::Integer(5))))
            );
        }

        {
            let (mut engine, orders) = postgres_engine(DDL);
            let (subscription, _) = register_fold(
                &mut engine,
                "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) < 10",
            );
            let opening = seed(
                &mut engine,
                subscription,
                vec![vec![
                    Value::String("north".into()),
                    Value::Null,
                    Value::Null,
                    Value::Int(0),
                    Value::Int(2),
                ]],
            );
            assert!(
                opening.is_empty(),
                "an unknown sum never passes, got {opening:?}"
            );

            let another_null = TestEvent::insert(orders, row(3, "north", Value::Null))
                .with_pk_columns([0u16])
                .with_checkpoint(PgLsn(10));
            let output = engine
                .aggregate_updates(&another_null)
                .expect("insert folds");
            assert!(
                output.updates.is_empty(),
                "the sum is still unknown, got {:?}",
                output.updates
            );
        }
    }
}
