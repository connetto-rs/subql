//! Docker-backed E2E test for [`subql::SubscriptionEngine::apply_patchset`].
//!
//! Spins up a real Postgres, creates a `things (id INT PK, active BOOL)`
//! table, builds an SQLite session patchset with INSERT / UPDATE / DELETE
//! ops that touch the `active` column, applies the patchset through
//! `apply_patchset` with the [`PgAdapter`](subql::patchset::PgAdapter),
//! and asserts the rows land in PG with the correct `bool` values (no
//! `CAST` wrapper, no wire-format bind-type mismatch).
//!
//! Tests are `#[ignore]`d so default `cargo test` does not require
//! Docker. Run with:
//!
//! ```sh
//! cargo test --test it apply_patchset_pg_e2e:: --features apply-patchset-postgres -- --ignored --nocapture
//! ```

#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::{sql_query, RunQueryDsl};
use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::drift::NoRefusals;
use subql::patchset::PgAdapter;
use subql::{DefaultIds, PgChangeEvent, SubscriptionEngine};

const DDL: &str = "CREATE TABLE things (id INT PRIMARY KEY, active BOOLEAN);";
const PG_DDL: &str = "CREATE TABLE things (id INT PRIMARY KEY, active BOOLEAN)";

#[test]
#[ignore = "requires Docker; run with --ignored"]
fn apply_patchset_bool_roundtrip_insert_update_delete() {
    common::assert_docker_available();
    let db = common::pg_database();
    let mut conn = db.connect();
    sql_query(PG_DDL).execute(&mut conn).expect("create table");

    // subql catalog mirrors the PG DDL so the adapter can resolve
    // "things.active -> BOOLEAN" for dispatch.
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("parse subql DDL");
    let engine: SubscriptionEngine<PgChangeEvent, DefaultIds, ParserDB> =
        SubscriptionEngine::new(catalog, PostgreSqlDialect {});
    let adapter = PgAdapter::new(engine.database()).expect("the catalog indexes");

    let (inserts, updates, deletes) = common::patchset::bool_roundtrip_ops();

    assert_eq!(
        engine
            .apply_patchset(&inserts, &NoRefusals, &mut conn, &adapter)
            .expect("apply inserts"),
        2,
        "two rows inserted"
    );
    assert_eq!(
        common::patchset::load_all(&mut conn),
        common::patchset::expected_after_inserts()
    );

    assert_eq!(
        engine
            .apply_patchset(&updates, &NoRefusals, &mut conn, &adapter)
            .expect("apply updates"),
        1,
        "one row updated"
    );
    assert_eq!(
        common::patchset::load_all(&mut conn),
        common::patchset::expected_after_update()
    );

    assert_eq!(
        engine
            .apply_patchset(&deletes, &NoRefusals, &mut conn, &adapter)
            .expect("apply deletes"),
        1,
        "one row deleted"
    );
    assert_eq!(
        common::patchset::load_all(&mut conn),
        common::patchset::expected_after_delete()
    );
}

/// A patchset names `things` and `active` as PostgreSQL stores a table and
/// column the DDL wrote unquoted in mixed case, and the adapter renders them
/// the same way.
#[test]
#[ignore = "requires Docker; run with --ignored"]
fn apply_patchset_names_unquoted_mixed_case_identifiers_as_postgres_stores_them() {
    const MIXED: &str = "CREATE TABLE Things (Id INT PRIMARY KEY, Active BOOLEAN)";
    common::assert_docker_available();
    let db = common::pg_database();
    let mut conn = db.connect();
    sql_query(MIXED).execute(&mut conn).expect("create table");
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, MIXED).expect("parse subql DDL");
    let engine: SubscriptionEngine<PgChangeEvent, DefaultIds, ParserDB> =
        SubscriptionEngine::new(catalog, PostgreSqlDialect {});
    let adapter = PgAdapter::new(engine.database()).expect("the catalog indexes");
    let (inserts, _, _) = common::patchset::bool_roundtrip_ops();

    assert_eq!(
        engine
            .apply_patchset(&inserts, &NoRefusals, &mut conn, &adapter)
            .expect("apply inserts"),
        2
    );
    assert_eq!(
        common::patchset::load_all(&mut conn),
        common::patchset::expected_after_inserts()
    );
}
