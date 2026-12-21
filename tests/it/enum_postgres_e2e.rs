//! Docker-backed reads of a PostgreSQL enumerated column through the
//! re-execution connectors: a label reads back as its text, through every
//! read path, and a user-declared type that is not enumerated stays refused.

#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::connection::SimpleConnection;
use subql::backend::{Postgres, ScalarFamily, Value};
use subql::reexec::{Connector, PgDieselConnector, ReadQuery};

const SETUP: &str = "CREATE TYPE team_role AS ENUM ('member', 'admin'); \
                     CREATE TYPE pair AS (left_side INT, right_side INT); \
                     CREATE TABLE team_members (id INT PRIMARY KEY, role team_role, note TEXT); \
                     INSERT INTO team_members VALUES (1, 'admin', 'a'), (2, 'member', 'b'), \
                     (3, NULL, 'c');";

const ROLES: &str = "SELECT id, role FROM team_members ORDER BY id";

fn role(label: &str) -> Value<Postgres> {
    Value::String(label.into())
}

fn expected_roles() -> Vec<Vec<Value<Postgres>>> {
    vec![
        vec![Value::Int(1), role("admin")],
        vec![Value::Int(2), role("member")],
        vec![Value::Int(3), Value::Null],
    ]
}

/// A page, a scalar, and a cursor of the PostgreSQL connector each read a
/// label as its text, and a NULL as a NULL.
#[test]
#[ignore = "requires Docker; run with --ignored"]
fn labels_read_back_through_the_postgres_connector() {
    common::assert_docker_available();
    let db = common::pg_database();
    db.connect().batch_execute(SETUP).unwrap();
    let connector = PgDieselConnector::new(db.connect());

    let page = connector
        .read_page(&ReadQuery::without_binds(ROLES), 4096, &())
        .unwrap();
    assert_eq!(page.value.rows, expected_roles());

    let (value, _) = connector
        .execute_scalar(
            &ReadQuery::without_binds("SELECT role FROM team_members WHERE id = 2"),
            ScalarFamily::String,
            &(),
        )
        .unwrap();
    assert_eq!(value, role("member"));

    let cursor = connector
        .open_cursor(&ReadQuery::without_binds(ROLES), &())
        .unwrap();
    let page = connector.fetch_cursor(cursor, 4096).unwrap();
    assert_eq!(page.value.rows, expected_roles());
    connector.close_cursor(cursor).unwrap();
}

/// A composite has no `Value` to become, so a read of one fails rather than
/// passing its binary form off as a label.
#[test]
#[ignore = "requires Docker; run with --ignored"]
fn a_composite_cell_stays_refused() {
    common::assert_docker_available();
    let db = common::pg_database();
    db.connect().batch_execute(SETUP).unwrap();
    let connector = PgDieselConnector::new(db.connect());

    let read = connector.read_page(
        &ReadQuery::without_binds("SELECT ROW(1, 2)::pair AS joined"),
        4096,
        &(),
    );
    assert!(read.is_err(), "a composite read must fail: {read:?}");
}
