//! Docker-backed reads of a PostgreSQL enumerated column through the
//! re-execution connectors: a label reads back as its text, through every
//! read path, and a user-declared type that is not enumerated stays refused.

#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::connection::SimpleConnection;
use diesel::PgConnection;
use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::reexec::{Connector, DieselConnector, PgDieselConnector, ReadQuery};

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

/// The connector generic over any diesel connection reads a label as its
/// text over a PostgreSQL connection.
#[test]
#[ignore = "requires Docker; run with --ignored"]
fn labels_read_back_through_the_generic_connector() {
    common::assert_docker_available();
    let db = common::pg_database();
    db.connect().batch_execute(SETUP).unwrap();
    let connector: DieselConnector<PgConnection, Pg18> = DieselConnector::new(db.connect());

    let page = connector
        .read_page(&ReadQuery::without_binds(ROLES), 4096, &())
        .unwrap();
    assert_eq!(page.value.rows, expected_roles());

    let (values, _) = connector
        .execute_scalar_row(
            &ReadQuery::without_binds("SELECT role, note FROM team_members WHERE id = 1"),
            &[ScalarFamily::String, ScalarFamily::String],
            &(),
        )
        .unwrap();
    assert_eq!(values, vec![role("admin"), Value::String("a".into())]);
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

/// The async connector reads a label as its text through a page and a
/// cursor.
#[cfg(feature = "executor-diesel-async-postgres")]
#[test]
#[ignore = "requires Docker; run with --ignored"]
fn labels_read_back_through_the_async_connector() {
    use diesel_async::pooled_connection::bb8::Pool;
    use diesel_async::pooled_connection::AsyncDieselConnectionManager;
    use diesel_async::AsyncPgConnection;
    use subql::reexec::{AsyncConnector, PgAsyncDieselConnector};

    common::assert_docker_available();
    let db = common::pg_database();
    db.connect().batch_execute(SETUP).unwrap();
    let url = db.url();
    common::multi_thread_rt().block_on(async move {
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
        let pool = Pool::builder().build(manager).await.unwrap();
        let connector = PgAsyncDieselConnector::new(pool);

        let page = connector
            .read_page(&ReadQuery::without_binds(ROLES), 4096, &())
            .await
            .unwrap();
        assert_eq!(page.value.rows, expected_roles());

        let (value, _) = connector
            .execute_scalar(
                &ReadQuery::without_binds("SELECT role FROM team_members WHERE id = 1"),
                ScalarFamily::String,
                &(),
            )
            .await
            .unwrap();
        assert_eq!(value, role("admin"));

        let cursor = connector
            .open_cursor(&ReadQuery::without_binds(ROLES), &())
            .await
            .unwrap();
        let page = connector.fetch_cursor(cursor, 4096).await.unwrap();
        assert_eq!(page.value.rows, expected_roles());
        connector.close_cursor(cursor).await.unwrap();
    });
}
