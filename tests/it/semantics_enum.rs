//! Enumerated types, measured on PostgreSQL 16.15.
//!
//! A value of a `CREATE TYPE ... AS ENUM` compares by its label and orders
//! by the type's declared label order, so `'admin' > 'member'` holds for
//! `ENUM ('member', 'admin')` where byte order answers the opposite. A
//! literal that is not a label, spelling and trailing spaces included, is
//! `invalid input value for enum`. `LIKE`, `ILIKE` and a comparison with a
//! `text` column or with another enumerated type are `operator does not
//! exist`.
#![allow(clippy::unwrap_used)]

use subql::backend::{Postgres, Value};

use crate::common::semantics::{notifies, served};

const DDL: &str = "CREATE TYPE team_role AS ENUM ('member', 'admin');
    CREATE TYPE other_role AS ENUM ('member', 'admin');
    CREATE TABLE team_members (id INT PRIMARY KEY, role team_role, previous team_role, other other_role, note TEXT)";

fn member(role: &str, previous: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(1),
        Value::String(role.to_string()),
        Value::String(previous.to_string()),
        Value::String(role.to_string()),
        Value::String(role.to_string()),
    ]
}

fn matches(predicate: &str, role: &str) -> bool {
    notifies::<Postgres>(
        DDL,
        "team_members",
        &format!("SELECT * FROM team_members WHERE {predicate}"),
        member(role, "member"),
    )
}

#[test]
fn equality_compares_labels() {
    assert!(matches("role = 'admin'", "admin"));
    assert!(!matches("role = 'admin'", "member"));
    assert!(matches("role IN ('member', 'admin')", "member"));
    assert!(matches("role <> 'member'", "admin"));
}

#[test]
fn ordering_follows_the_declared_label_order() {
    assert!(matches("role > 'member'", "admin"));
    assert!(!matches("role > 'member'", "member"));
    assert!(matches("role < 'admin'", "member"));
    assert!(matches("role BETWEEN 'member' AND 'admin'", "admin"));
    assert!(notifies::<Postgres>(
        DDL,
        "team_members",
        "SELECT * FROM team_members WHERE role > previous",
        member("admin", "member"),
    ));
    assert!(!notifies::<Postgres>(
        DDL,
        "team_members",
        "SELECT * FROM team_members WHERE role < previous",
        member("admin", "member"),
    ));
}

#[test]
fn statements_the_engine_refuses_are_not_served() {
    for predicate in [
        "role = 'boss'",
        "role = 'Admin'",
        "role = 'admin '",
        "role IN ('admin', 'boss')",
        "role > 'boss'",
        "role LIKE 'a%'",
        "role ILIKE 'a%'",
        "role = note",
        "role = other",
    ] {
        assert!(
            !served::<Postgres>(
                DDL,
                &format!("SELECT * FROM team_members WHERE {predicate}")
            ),
            "{predicate} is refused by the engine, so it is not answered in process"
        );
    }
}
