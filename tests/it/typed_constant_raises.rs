//! A typed constant PostgreSQL raises on before reading a row.
//!
//! Measured on PostgreSQL 18:
//!
//! ```text
//! SELECT * FROM t WHERE n = CAST('abc' AS bigint)     ERROR 22P02
//! SELECT * FROM t WHERE s = CAST(40000 AS smallint)   ERROR 22003
//! ```

#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use subql::backend::Postgres;
use subql::testing::TestEvent;
use subql::{DefaultIds, RegisterError, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT, s SMALLINT)";

/// Registration refuses the filter with PostgreSQL's SQLSTATE, since every
/// read of it would raise.
#[test]
fn postgres_refuses_a_constant_it_raises_on_with_its_sqlstate() {
    for (predicate, sqlstate, constant) in [
        (
            "n = CAST('abc' AS bigint)",
            "22P02",
            "CAST('abc' AS BIGINT)",
        ),
        (
            "s = CAST(40000 AS smallint)",
            "22003",
            "CAST(40000 AS SMALLINT)",
        ),
    ] {
        let db = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, DDL).unwrap();
        let mut engine: SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB> =
            SubscriptionEngine::new(db, sqlparser::dialect::PostgreSqlDialect {});
        match engine.register(SubscriptionRequest::new(
            1u64,
            format!("SELECT * FROM t WHERE {predicate}"),
        )) {
            Err(RegisterError::RefusedByEngine { engine, reason }) => {
                assert_eq!(engine, "PostgreSQL", "{predicate}");
                assert_eq!(
                    reason,
                    format!("SQLSTATE {sqlstate} folding {constant}"),
                    "{predicate}"
                );
            }
            other => panic!("{predicate}: expected PostgreSQL's refusal, got {other:?}"),
        }
    }
}
