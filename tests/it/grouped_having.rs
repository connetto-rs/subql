//! A grouped fold with a fast-path `HAVING` announces only passing groups,
//! keeps every group's numbers either way, and emits exactly the entering
//! and leaving deltas when a group crosses the threshold.
#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    AggValue, AggregateSeedInstall, AggregateValueChange, DefaultIds, Install, NumericValue, PgLsn,
    SubscriptionEngine, SubscriptionRequest, TableId, Tier,
};

use crate::common::postgres_engine;

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT, status TEXT);";

type Event = TestEvent<Pg18, PgLsn>;
type Engine = SubscriptionEngine<Event, DefaultIds, ParserDB>;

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
        let refused = [
            // A different column than the projection aggregates.
            "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(id) > 1",
            // No grouping: the ungrouped shape stays on the capture.
            "SELECT SUM(amount) FROM orders HAVING SUM(amount) > 1",
            // A grouped row subscription stays refused with or without HAVING.
            "SELECT region FROM orders GROUP BY region HAVING COUNT(*) > 1",
            // Combinations are not a single comparison.
            "SELECT region, SUM(amount) FROM orders GROUP BY region \
             HAVING SUM(amount) > 1 AND COUNT(*) > 2",
            // The compared value must be a constant.
            "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) > id",
            // A NULL threshold can never be crossed.
            "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING SUM(amount) > NULL",
            // COUNT(*) aggregates no column, so it has no siblings.
            "SELECT region, COUNT(*) FROM orders GROUP BY region HAVING SUM(amount) > 1",
            // Siblings exist only over a numeric column.
            "SELECT region, COUNT(status) FROM orders GROUP BY region HAVING SUM(status) > 1",
        ];
        for sql in refused {
            let (mut engine, _) = postgres_engine::<Event>(DDL);
            let registered = engine
                .register(SubscriptionRequest::new(7u64, sql))
                .unwrap_or_else(|e| panic!("`{sql}` should still register somewhere, got {e:?}"));
            assert!(
                matches!(registered.tier, Tier::WholeRows { .. }),
                "`{sql}` should ride the whole re-read, got {:?}",
                registered.tier
            );
        }
    }
}

mod crossing {
    use super::*;
    #[test]
    fn a_group_crossing_the_threshold_emits_entering_and_leaving() {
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

    #[test]
    fn a_sibling_having_evaluates_from_widened_components() {
        let (mut engine, orders) = postgres_engine(DDL);
        let (subscription, _) = register_fold(
            &mut engine,
            "SELECT region, SUM(amount) FROM orders GROUP BY region HAVING AVG(amount) > 3",
        );
        // Widened layout: sum, sum of squares, non-null count, then the row count.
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
}
