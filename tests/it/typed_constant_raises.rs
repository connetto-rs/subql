//! A typed constant PostgreSQL raises on before reading a row.
//!
//! Measured on PostgreSQL 18:
//!
//! ```text
//! SELECT * FROM t WHERE n = CAST('abc' AS bigint)     ERROR 22P02
//! SELECT * FROM t WHERE s = CAST(40000 AS smallint)   ERROR 22003
//! ```

#![allow(clippy::unwrap_used)]

use subql::backend::Pg18;
use subql::testing::TestEvent;
use subql::{DefaultIds, RegisterError, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT, s SMALLINT)";

/// Registration refuses the filter with PostgreSQL's message and SQLSTATE,
/// since every read of it would raise.
#[test]
fn postgres_refuses_a_constant_it_raises_on_with_its_sqlstate() {
    for (predicate, expected) in [
        (
            "n = CAST('abc' AS bigint)",
            "invalid input syntax for type bigint: \"abc\" (SQLSTATE 22P02)",
        ),
        (
            "s = CAST(40000 AS smallint)",
            "smallint out of range (SQLSTATE 22003)",
        ),
    ] {
        let db = crate::common::catalog(DDL);
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(db);
        match engine.register(SubscriptionRequest::new(
            1u64,
            format!("SELECT * FROM t WHERE {predicate}"),
        )) {
            Err(RegisterError::RefusedByEngine { engine, reason }) => {
                assert_eq!(engine, "PostgreSQL", "{predicate}");
                assert_eq!(reason, expected, "{predicate}");
            }
            other => panic!("{predicate}: expected PostgreSQL's refusal, got {other:?}"),
        }
    }
}
