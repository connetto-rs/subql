#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;

use subql::backend::{Postgres, Value};
use subql::testing::TestEvent;
use subql::RegisterError;
use subql::{DefaultIds, SubscriptionEngine, SubscriptionRequest};

/// Register `predicate` against `ddl` and answer what registration said.
macro_rules! registers {
    ($backend:ty, $ddl:expr, $predicate:expr) => {{
        type D = <$backend as subql::backend::Backend>::Dialect;
        let db = ParserDB::parse(crate::common::parser_dialect::<D>(), $ddl).expect("DDL parses");
        let mut engine: SubscriptionEngine<TestEvent<$backend>, DefaultIds, ParserDB> =
            SubscriptionEngine::new(db, <D as Default>::default());
        engine.register(SubscriptionRequest::new(1u64, $predicate))
    }};
}

/// PostgreSQL will not run a comparison between two differing named
/// collations, so registration says so rather than promising a read.
#[test]
fn pg_refuses_two_different_named_collations() {
    let ddl = "CREATE TABLE t (id INT PRIMARY KEY, c TEXT COLLATE \"C\", \
               p TEXT COLLATE \"POSIX\")";
    let refused = registers!(Postgres, ddl, "SELECT * FROM t WHERE c = p");
    match refused {
        Err(RegisterError::RefusedByEngine { reason, .. }) => assert!(
            reason.contains("could not determine which collation"),
            "the engine's own account travels with the refusal: {reason}"
        ),
        other => panic!("expected a refusal by the engine, got {other:?}"),
    }
}

/// And it runs one against the database default, which yields to the
/// named side.
#[test]
fn pg_resolves_a_named_collation_against_the_default() {
    let ddl = "CREATE TABLE t (id INT PRIMARY KEY, c TEXT COLLATE \"C\", d TEXT)";
    let cells = vec![
        Value::<Postgres>::Int(1),
        Value::String("ab".to_string()),
        Value::String("ab".to_string()),
    ];
    assert!(
        crate::common::semantics::notifies::<Postgres>(
            ddl,
            "t",
            "SELECT * FROM t WHERE c = d",
            cells
        ),
        "measured: PostgreSQL answers t, so this is served rather than refused"
    );
}
