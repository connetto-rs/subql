//! A parenthesis, bracket or operator character inside a string literal, a
//! quoted name or a comment is text, not structure. The nesting bounds subql
//! applies before parsing count only the structure, so a filter whose text
//! holds an unmatched `(` is served like any other.

use subql::backend::Pg18;
use subql::testing::TestEvent;
use subql::{DefaultIds, Registered, SubscriptionEngine, SubscriptionRequest, Tier};

const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, status TEXT, \"a(b\" TEXT);";

fn served_on_postgres(sql: &str) {
    let db = crate::common::catalog(DDL);
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> = SubscriptionEngine::new(db);
    match engine.register(SubscriptionRequest::new(1u64, sql)) {
        Ok(Registered {
            tier: Tier::InProcess(_),
            ..
        }) => {}
        other => panic!("{sql} should be served in process, got {other:?}"),
    }
}

#[test]
fn an_unmatched_parenthesis_inside_a_quoted_name_or_a_comment_is_served() {
    for sql in [
        "SELECT * FROM t WHERE \"a(b\" = 'x'",
        "SELECT * FROM t WHERE status = 'x' -- (",
        "SELECT * FROM t WHERE /* ( */ status = 'x'",
        "SELECT * FROM t WHERE status = '('",
        "SELECT * FROM t WHERE status = '))))((((----++++'",
    ] {
        served_on_postgres(sql);
    }
    for sql in [
        "SELECT * FROM t WHERE (status = 'x' -- )",
        "SELECT * FROM t WHERE (status = 'x' /* ) */",
        "SELECT * FROM t WHERE status = 'x')",
    ] {
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(crate::common::catalog(DDL));
        assert!(engine
            .register(SubscriptionRequest::new(1u64, sql))
            .is_err());
    }
}
