//! `follow_row` renders PostgreSQL predicates and identifier delimiters.

#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};

use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine};

const CONSUMER: u64 = 1;

/// A key column whose name carries the dialect's own delimiter is followed, and
/// only its row matches.
///
/// A delimited identifier escapes its delimiter by doubling it, so a name that
/// carries one has to be rendered as `"a""b"` rather than `"a"b"`. Getting that
/// wrong here does not fail registration on Postgres, it produces a predicate
/// over a different thing entirely, which is the quiet-mismatch failure this
/// file exists to catch.
///
/// This passes today. It is here as the behavioural guard on the `follow_row`
/// rendering, so the private quoting helper it currently uses can be replaced by
/// a shared one without the site losing its only coverage.
#[test]
fn follow_row_survives_a_quoted_key_column() {
    for key in ["id", "MixedKey", "\"a\"\"b\""] {
        let db = crate::common::catalog(&format!(
            "CREATE TABLE users ({key} INT PRIMARY KEY, name TEXT);"
        ));
        let users = catalog_helpers::table_id::<Postgres>(&db, "users").unwrap();
        let mut engine = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(db);

        engine
            .follow_row(CONSUMER, "users", vec![Value::Int(7)])
            .expect("follow row keyed on a delimiter-carrying column");

        let followed =
            TestEvent::<Pg18>::insert(users, vec![Value::Int(7), Value::String("ann".into())])
                .with_pk_columns([0u16]);
        assert_eq!(
            engine.consumers(&followed).unwrap().inserted(),
            vec![CONSUMER]
        );

        let other =
            TestEvent::<Pg18>::insert(users, vec![Value::Int(8), Value::String("bob".into())])
                .with_pk_columns([0u16]);
        assert!(
            engine.consumers(&other).unwrap().inserted().is_empty(),
            "row 8 was not followed, only row 7"
        );
    }
}
