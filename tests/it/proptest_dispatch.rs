#![allow(clippy::unwrap_used, clippy::option_if_let_else)]
//! Property-based tests for dispatch correctness
//!
//! Verifies the fundamental invariant: for any subscriptions and events,
//! `engine.consumers()` returns exactly the set of consumers whose SQL WHERE
//! clause matches the dispatched row.

use proptest::prelude::*;

use std::collections::{HashMap, HashSet};
use subql::backend::{Pg18, Value};
use subql::testing::TestEvent;

use subql::{DefaultIds, SubscriptionEngine, SubscriptionRequest};

mod test_schema {
    use subql::PgDieselDatabase;
    use subql::{backend::Postgres, catalog_helpers, TableId};

    /// Build the proptest fixture: a single 3-column `items` table.
    pub(super) fn proptest_catalog() -> PgDieselDatabase {
        crate::common::catalog(
            "CREATE TABLE _items_pad (id INT);\n\
         CREATE TABLE items (id INT PRIMARY KEY, amount INT, status TEXT);",
        )
    }

    pub(super) fn items_id(database: &PgDieselDatabase) -> TableId {
        catalog_helpers::table_id::<Postgres>(database, "items").expect("items table exists")
    }
}

mod strategies {
    use proptest::prelude::*;
    use subql::backend::{Pg18, Postgres, Value};
    use subql::testing::TestEvent;
    use subql::TableId;

    /// A predicate we can generate SQL for and also evaluate directly in Rust.
    #[derive(Debug, Clone)]
    pub(super) enum TestPredicate {
        AmountGt(i64),
        AmountLt(i64),
        AmountEq(i64),
        AmountBetween(i64, i64),
        StatusEq(String),
        IdEq(i64),
        IsNull,
        And(Box<Self>, Box<Self>),
        Or(Box<Self>, Box<Self>),
    }

    impl TestPredicate {
        /// Convert to SQL WHERE clause.
        pub(super) fn to_sql(&self) -> String {
            match self {
                Self::AmountGt(v) => format!("amount > {v}"),
                Self::AmountLt(v) => format!("amount < {v}"),
                Self::AmountEq(v) => format!("amount = {v}"),
                Self::AmountBetween(lo, hi) => format!("amount BETWEEN {lo} AND {hi}"),
                Self::StatusEq(s) => format!("status = '{s}'"),
                Self::IdEq(v) => format!("id = {v}"),
                Self::IsNull => "amount IS NULL".to_string(),
                Self::And(a, b) => format!("({}) AND ({})", a.to_sql(), b.to_sql()),
                Self::Or(a, b) => format!("({}) OR ({})", a.to_sql(), b.to_sql()),
            }
        }

        /// Evaluate predicate against a row (ground truth).
        pub(super) fn eval(
            &self,
            id: &Value<Postgres>,
            amount: &Value<Postgres>,
            status: &Value<Postgres>,
        ) -> Option<bool> {
            match self {
                Self::AmountGt(v) => match amount {
                    Value::Int(a) => Some(*a > *v),
                    _ => None,
                },
                Self::AmountLt(v) => match amount {
                    Value::Int(a) => Some(*a < *v),
                    _ => None,
                },
                Self::AmountEq(v) => match amount {
                    Value::Int(a) => Some(*a == *v),
                    _ => None,
                },
                Self::AmountBetween(lo, hi) => match amount {
                    Value::Int(a) => Some(*a >= *lo && *a <= *hi),
                    _ => None,
                },
                Self::StatusEq(s) => match status {
                    Value::String(st) => Some(st.as_str() == s.as_str()),
                    _ => None,
                },
                Self::IdEq(v) => match id {
                    Value::Int(i) => Some(*i == *v),
                    _ => None,
                },
                Self::IsNull => match amount {
                    Value::Null => Some(true),
                    _ => Some(false),
                },
                Self::And(a, b) => {
                    let ra = a.eval(id, amount, status);
                    let rb = b.eval(id, amount, status);
                    match (ra, rb) {
                        (Some(false), _) | (_, Some(false)) => Some(false),
                        (Some(true), Some(true)) => Some(true),
                        _ => None,
                    }
                }
                Self::Or(a, b) => {
                    let ra = a.eval(id, amount, status);
                    let rb = b.eval(id, amount, status);
                    match (ra, rb) {
                        (Some(true), _) | (_, Some(true)) => Some(true),
                        (Some(false), Some(false)) => Some(false),
                        _ => None,
                    }
                }
            }
        }
    }

    /// Strategy for generating test predicates (limited depth).
    pub(super) fn predicate_strategy() -> impl Strategy<Value = TestPredicate> {
        let leaf = prop_oneof![
            (-500i64..500).prop_map(TestPredicate::AmountGt),
            (-500i64..500).prop_map(TestPredicate::AmountLt),
            (-500i64..500).prop_map(TestPredicate::AmountEq),
            (-500i64..500i64)
                .prop_flat_map(|lo| (Just(lo), lo..lo + 1000))
                .prop_map(|(lo, hi)| TestPredicate::AmountBetween(lo, hi)),
            prop_oneof![
                Just("active".to_string()),
                Just("pending".to_string()),
                Just("closed".to_string()),
            ]
            .prop_map(TestPredicate::StatusEq),
            (0i64..100).prop_map(TestPredicate::IdEq),
            Just(TestPredicate::IsNull),
        ];

        leaf.prop_recursive(2, 16, 4, |inner| {
            prop_oneof![
                (inner.clone(), inner.clone())
                    .prop_map(|(a, b)| TestPredicate::And(Box::new(a), Box::new(b))),
                (inner.clone(), inner)
                    .prop_map(|(a, b)| TestPredicate::Or(Box::new(a), Box::new(b))),
            ]
        })
    }

    /// Strategy for generating row cells.
    pub(super) fn row_strategy(
    ) -> impl Strategy<Value = (Value<Postgres>, Value<Postgres>, Value<Postgres>)> {
        let id_cell = (0i64..100).prop_map(Value::Int);
        let amount_cell = prop_oneof![
            9 => (-1000i64..1000).prop_map(Value::Int),
            1 => Just(Value::Null),
        ];
        let status_cell = prop_oneof![
            Just(Value::String("active".into())),
            Just(Value::String("pending".into())),
            Just(Value::String("closed".into())),
            Just(Value::String("unknown".into())),
            Just(Value::Null),
        ];
        (id_cell, amount_cell, status_cell)
    }

    pub(super) fn update_event(
        tid: TableId,
        id: &Value<Postgres>,
        old_amount: Value<Postgres>,
        new_amount: &Value<Postgres>,
        status: &Value<Postgres>,
        changed: impl IntoIterator<Item = u16>,
    ) -> TestEvent<Pg18> {
        TestEvent::<Pg18>::update(
            tid,
            vec![id.clone(), old_amount, status.clone()],
            vec![id.clone(), new_amount.clone(), status.clone()],
        )
        .with_pk_columns([0u16])
        .with_changed_columns(changed)
    }
}

use strategies::{predicate_strategy, row_strategy, update_event, TestPredicate};
use test_schema::{items_id, proptest_catalog};

// Property Tests

proptest! {
    /// UPDATE dispatch splits consumers by the verdict on both row images:
    /// matching only afterwards is a view entry, only beforehand an exit, and
    /// matching both an update. A `SELECT *` subscription holds every column,
    /// so it hears about the change whichever column moved, including one its
    /// WHERE clause never reads.
    #[test]
    fn update_matches_both_row_images(
        predicates in proptest::collection::vec(predicate_strategy(), 1..15),
        rows in proptest::collection::vec(row_strategy(), 1..8),
    ) {
        let catalog = proptest_catalog();
        let tid = items_id(&catalog);
        let unsubscribed = subql::catalog_helpers::table_id::<subql::backend::Postgres>(
            &catalog,
            "_items_pad",
        )
        .unwrap();

        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(catalog);

        let mut consumer_predicates: HashMap<u64, TestPredicate> = HashMap::new();
        for (i, pred) in predicates.iter().enumerate() {
            let sql = format!("SELECT * FROM items WHERE {}", pred.to_sql());
            let consumer_id = (i as u64) + 1;
            let spec = SubscriptionRequest::<DefaultIds, Pg18>::new(consumer_id, sql);
            if engine.register(spec).is_ok() {
                consumer_predicates.insert(consumer_id, pred.clone());
            }
        }

        // Update events where only `amount` (col 1) changed.
        let old_amount = Value::Int(0);
        for (id_cell, amount_cell, status_cell) in &rows {
            let row = vec![id_cell.clone(), amount_cell.clone(), status_cell.clone()];
            let expected: HashSet<_> = consumer_predicates
                .iter()
                .filter_map(|(&consumer, predicate)| {
                    (predicate.eval(id_cell, amount_cell, status_cell) == Some(true))
                        .then_some(consumer)
                })
                .collect();
            let inserted = engine.consumers(
                &TestEvent::insert(tid, row.clone()).with_pk_columns([0u16]),
            ).unwrap();
            prop_assert_eq!(
                inserted.inserted().iter().copied().collect::<HashSet<_>>(),
                expected.clone(),
            );
            prop_assert!(inserted.deleted().is_empty());
            prop_assert!(inserted.updated().is_empty());
            let deleted = engine.consumers(
                &TestEvent::delete(tid, row).with_pk_columns([0u16]),
            ).unwrap();
            prop_assert_eq!(
                deleted.deleted().iter().copied().collect::<HashSet<_>>(),
                expected,
            );
            prop_assert!(deleted.inserted().is_empty());
            prop_assert!(deleted.updated().is_empty());
            let unrelated = engine.consumers(
                &TestEvent::insert(unsubscribed, vec![id_cell.clone()]),
            ).unwrap();
            prop_assert!(unrelated.inserted().is_empty());
            prop_assert!(unrelated.deleted().is_empty());
            prop_assert!(unrelated.updated().is_empty());

            let event = update_event(
                tid,
                id_cell,
                old_amount.clone(),
                amount_cell,
                status_cell,
                [1u16],
            );

            let notifs = engine.consumers(&event).unwrap();

            let mut expected_inserted: HashSet<u64> = HashSet::new();
            let mut expected_deleted: HashSet<u64> = HashSet::new();
            let mut expected_updated: HashSet<u64> = HashSet::new();
            for (&consumer_id, pred) in &consumer_predicates {
                let before = pred.eval(id_cell, &old_amount, status_cell) == Some(true);
                let after = pred.eval(id_cell, amount_cell, status_cell) == Some(true);
                let target = match (before, after) {
                    (false, true) => &mut expected_inserted,
                    (true, false) => &mut expected_deleted,
                    (true, true) => &mut expected_updated,
                    (false, false) => continue,
                };
                target.insert(consumer_id);
            }

            let notified = |ids: &[u64]| -> HashSet<u64> { ids.iter().copied().collect() };
            prop_assert_eq!(
                notified(notifs.inserted()),
                expected_inserted,
                "view entry mismatch for {:?}",
                event
            );
            prop_assert_eq!(
                notified(notifs.deleted()),
                expected_deleted,
                "view exit mismatch for {:?}",
                event
            );
            prop_assert_eq!(
                notified(notifs.updated()),
                expected_updated,
                "in-view update mismatch for {:?}",
                event
            );
        }
    }

}
