//! The PostgreSQL live catalog against stock PostgreSQL servers, 18 for the
//! judgments and each other major version for the catalog it is read under.
//!
//! Every test creates tables on a fresh database, reads them through an
//! `InlineLiveReader` over a `PgLiveCatalog`, and judges each live shape
//! against the shape of the same DDL parsed as the consumer's catalog.
#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres};

use diesel::connection::SimpleConnection;
use sql_traits::prelude::DatabaseLike;
use sql_traits::structs::{ParserDB, TargetName};
use sqlparser::dialect::PostgreSqlDialect;

use subql::drift::{
    judge, Incompatibility, InlineLiveReader, LiveCatalog, LiveShapeReader, PgLiveCatalog,
    PgShapeError, PublishedChange, TableRules, TableShape, Verdict,
};
use subql::testing::block_on;

use crate::common::{assert_docker_available, stock_pg_database, PgDatabase};

/// The publication every reader is built with.
const PUBLICATION: &str = "subql";

/// Run `statements` on a fresh connection to `database`.
fn run(database: &PgDatabase, statements: &str) {
    // Fixture DDL, which the query DSL does not express.
    database.connect().batch_execute(statements).unwrap();
}

/// A reader over a fresh connection to `database` that has run `setup`.
fn reader(database: &PgDatabase, setup: &str) -> InlineLiveReader<PgLiveCatalog> {
    let mut connection = database.connect();
    // Fixture DDL and session settings, which the query DSL does not express.
    connection.batch_execute(setup).unwrap();
    InlineLiveReader::new(PgLiveCatalog::new(connection, PUBLICATION))
}

/// The catalog shape of the one table `ddl` declares.
fn catalog_shape(ddl: &str) -> TableShape {
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, ddl).unwrap();
    let table = catalog.tables().next().unwrap();
    TableShape::from_table::<Pg18, _>(table, &catalog).unwrap()
}

/// The live shape of the table `name` names.
fn live_shape(reader: &mut InlineLiveReader<PgLiveCatalog>, name: &str) -> Option<TableShape> {
    block_on(reader.shape(TargetName::parse(name).unwrap())).unwrap()
}

/// End every session on `database` but the one this call opens, waiting
/// until each has ended.
fn terminate_other_sessions(database: &PgDatabase) {
    run(
        database,
        "SELECT pg_terminate_backend(pid, 10000) FROM pg_stat_activity
         WHERE datname = current_database() AND pid <> pg_backend_pid()",
    );
}

#[test]
#[ignore = "requires Docker"]
fn column_collation_reads_and_changes_are_judged() {
    assert_docker_available();
    let database = stock_pg_database(18);
    let ddl = "CREATE TABLE collated (value TEXT COLLATE \"C\")";
    let catalog = catalog_shape(ddl);
    let mut reader = reader(
        &database,
        &format!("{ddl}; ALTER TABLE collated REPLICA IDENTITY FULL; CREATE PUBLICATION {PUBLICATION} FOR ALL TABLES;"),
    );
    assert_eq!(
        judge(&catalog, live_shape(&mut reader, "collated").as_ref()),
        Verdict::Unchanged
    );
    run(
        &database,
        "ALTER TABLE collated ALTER COLUMN value TYPE text COLLATE \"POSIX\"",
    );
    let verdict = judge(&catalog, live_shape(&mut reader, "collated").as_ref());
    assert!(matches!(
        verdict,
        Verdict::Incompatible { reasons }
            if matches!(&reasons[..], [Incompatibility::ColumnCollationChanged {
                column, field, ..
            }] if column == "value" && field.is_empty())
    ));
}

/// Judge a table whose publication streams only its inserts, read from a
/// stock PostgreSQL `major` server. Column lists and row filters start in
/// PostgreSQL 15, so from that version on the publication also leaves out
/// a column and filters rows.
fn assert_publication_read_from(major: u32) {
    assert_docker_available();
    let database = stock_pg_database(major);
    let ddl = "CREATE TABLE t1 (id INT PRIMARY KEY, v INT, note TEXT)";
    let lists = major >= 15;
    let member = if lists {
        "t1 (id, v) WHERE (v > 0)"
    } else {
        "t1"
    };
    let mut reader = reader(
        &database,
        &format!(
            "{ddl}; ALTER TABLE t1 REPLICA IDENTITY FULL;
             CREATE PUBLICATION {PUBLICATION} FOR TABLE {member} WITH (publish = 'insert');"
        ),
    );
    let skipped = Incompatibility::OperationsUnpublished {
        operations: vec![
            PublishedChange::Update,
            PublishedChange::Delete,
            PublishedChange::Truncate,
        ],
    };
    let reasons = if lists {
        vec![
            Incompatibility::ColumnUnpublished {
                column: "note".into(),
            },
            skipped,
            Incompatibility::RowFiltered {
                filter: "(v > 0)".into(),
            },
        ]
    } else {
        vec![skipped]
    };
    assert_eq!(
        judge(&catalog_shape(ddl), live_shape(&mut reader, "t1").as_ref()),
        Verdict::Incompatible { reasons },
        "PostgreSQL {major}"
    );
}

#[test]
fn a_postgres_18_publication_reports_its_skipped_changes_column_list_and_row_filter() {
    assert_publication_read_from(18);
}

/// Judge a table with a stored generated column against its own DDL under
/// each publication `members` names, read from a stock PostgreSQL `major`
/// server, none of which streams the generated column before PostgreSQL 18.
fn assert_stored_generated_column_keeps_the_table(major: u32, members: &[&str]) {
    assert_docker_available();
    let database = stock_pg_database(major);
    let ddl = "CREATE TABLE r (a INT PRIMARY KEY, \
               archived BOOLEAN GENERATED ALWAYS AS (a IS NOT NULL) STORED)";
    let mut reader = reader(
        &database,
        &format!("{ddl}; ALTER TABLE r REPLICA IDENTITY FULL;"),
    );
    for member in members {
        run(
            &database,
            &format!("DROP PUBLICATION IF EXISTS {PUBLICATION}; CREATE PUBLICATION {PUBLICATION} {member};"),
        );
        assert_eq!(
            judge(&catalog_shape(ddl), live_shape(&mut reader, "r").as_ref()),
            Verdict::Unchanged,
            "PostgreSQL {major}, {member}"
        );
    }
}

#[test]
fn a_postgres_18_publication_keeps_a_table_with_a_stored_generated_column() {
    assert_stored_generated_column_keeps_the_table(
        18,
        &[
            "FOR TABLE r",
            "FOR TABLE r (a)",
            "FOR TABLE r WITH (publish_generated_columns = stored)",
        ],
    );
}

#[test]
fn an_unqualified_name_resolves_through_the_search_path() {
    assert_docker_available();
    let database = stock_pg_database(18);
    let mut default_path = reader(
        &database,
        "CREATE SCHEMA app;
         CREATE TABLE app.t1 (id INT PRIMARY KEY, v INT);
         CREATE TABLE public.t1 (id INT PRIMARY KEY);",
    );
    let width = |shape: Option<TableShape>| shape.map(|shape| shape.columns().len());
    assert_eq!(width(live_shape(&mut default_path, "t1")), Some(1));
    let mut app_first = reader(&database, "SET search_path TO app, public");
    assert_eq!(width(live_shape(&mut app_first, "t1")), Some(2));
    let mut no_path = reader(&database, "SET search_path TO ''");
    assert_eq!(live_shape(&mut no_path, "t1"), None);
    assert_eq!(width(live_shape(&mut no_path, "public.t1")), Some(1));
}

#[test]
fn a_read_over_an_ended_session_reports_the_database_error() {
    assert_docker_available();
    let database = stock_pg_database(18);
    for name in ["t1", "public.t1"] {
        let mut reader = reader(
            &database,
            "CREATE TABLE IF NOT EXISTS t1 (id INT PRIMARY KEY)",
        );
        terminate_other_sessions(&database);
        let error = block_on(reader.shape(TargetName::parse(name).unwrap())).unwrap_err();
        assert!(
            matches!(error, PgShapeError::Diesel(_)),
            "{name}: {error:?}"
        );
    }
    // The session ends between the load and the read of the table's facts.
    let mut catalog = PgLiveCatalog::new(database.connect(), PUBLICATION);
    let loaded = catalog
        .load_tables(&[TargetName::parse("t1").unwrap()])
        .unwrap();
    let table = PgLiveCatalog::find_table(&loaded, TargetName::parse("t1").unwrap())
        .unwrap()
        .unwrap();
    terminate_other_sessions(&database);
    let error = catalog.table_shape(&loaded, table).unwrap_err();
    assert!(matches!(error, PgShapeError::Diesel(_)), "{error:?}");
}

/// A table under row security whose policy reaches `members` through two
/// helpers, with table and column grants, and a function no policy reaches.
const RULES: &str = "
    CREATE TABLE members (doc_id INT, user_id TEXT);
    CREATE TABLE docs (id INT PRIMARY KEY, title TEXT);
    CREATE FUNCTION is_member(d INT) RETURNS BOOLEAN LANGUAGE sql STABLE
        AS $$ SELECT EXISTS (SELECT 1 FROM members WHERE doc_id = d) $$;
    CREATE FUNCTION can_read(d INT) RETURNS BOOLEAN LANGUAGE sql STABLE
        AS $$ SELECT is_member(d) $$;
    CREATE FUNCTION unrelated() RETURNS INT LANGUAGE sql AS $$ SELECT 1 $$;
    ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
    CREATE POLICY docs_read ON docs FOR SELECT USING (can_read(id));
    GRANT SELECT ON docs TO PUBLIC;
    GRANT UPDATE (title) ON docs TO PUBLIC;
";

/// The live rules of `docs`, asserting a load of `docs` alone and a load
/// of every table answer the same shape and rules.
fn docs_rules(reader: &mut InlineLiveReader<PgLiveCatalog>) -> TableRules {
    let docs = TargetName::parse("docs").unwrap();
    let alone = block_on(reader.shape_and_rules(docs.clone()))
        .unwrap()
        .unwrap();
    let tables = vec![
        docs.into_owned(),
        TargetName::parse("members").unwrap().into_owned(),
    ];
    let (_, every) = block_on(reader.load(tables)).unwrap();
    assert_eq!(every[0].as_ref(), Some(&alone));
    alone.1
}

#[test]
fn every_rule_change_changes_the_live_rules_of_the_table() {
    assert_docker_available();
    let database = stock_pg_database(18);
    let mut reader = reader(&database, RULES);
    let mut rules = docs_rules(&mut reader);
    run(
        &database,
        "CREATE OR REPLACE FUNCTION unrelated() RETURNS INT LANGUAGE sql AS $$ SELECT 2 $$",
    );
    assert_eq!(
        docs_rules(&mut reader),
        rules,
        "no policy reaches unrelated"
    );
    for change in [
        "ALTER POLICY docs_read ON docs USING (can_read(id) AND id > 0)",
        "CREATE OR REPLACE FUNCTION is_member(d INT) RETURNS BOOLEAN LANGUAGE sql STABLE
             AS $$ SELECT EXISTS (SELECT 1 FROM members WHERE doc_id = d AND user_id IS NOT NULL) $$",
        "ALTER FUNCTION can_read(INT) SECURITY DEFINER",
        "CREATE OR REPLACE FUNCTION can_read(d INT) RETURNS BOOLEAN LANGUAGE sql STABLE
             RETURN is_member(d)",
        "CREATE OR REPLACE FUNCTION can_read(d INT) RETURNS BOOLEAN LANGUAGE sql STABLE
             RETURN is_member(d) AND d > 0",
        "ALTER FUNCTION is_member(INT) SET search_path = public",
        "CREATE POLICY docs_write ON docs FOR INSERT WITH CHECK (id > 0)",
        "GRANT INSERT ON docs TO PUBLIC",
        "GRANT SELECT (title) ON docs TO PUBLIC",
        "REVOKE UPDATE (title) ON docs FROM PUBLIC",
        "ALTER TABLE docs FORCE ROW LEVEL SECURITY",
        "ALTER TABLE docs DISABLE ROW LEVEL SECURITY",
        // Roles are cluster-wide, so the owner is named after this database.
        "DO $$ BEGIN
             EXECUTE format('CREATE ROLE %I', current_database() || '_owner');
             EXECUTE format('ALTER TABLE docs OWNER TO %I', current_database() || '_owner');
         END $$",
    ] {
        run(&database, change);
        let changed = docs_rules(&mut reader);
        assert_ne!(changed, rules, "{change}");
        rules = changed;
    }
}

const SERVED_SECURED: &str = "
    CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT);
    ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
    CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);
";

#[test]
fn an_engine_following_a_live_database_reads_its_row_security_and_tables() {
    use std::sync::Arc;

    use subql::backend::Value;
    use subql::testing::TestEvent;
    use subql::{
        catalog_helpers, CatalogError, DefaultIds, RegisterError, SubscriptionEngine,
        SubscriptionRequest,
    };

    assert_docker_available();
    let database = stock_pg_database(18);
    run(
        &database,
        &format!("{SERVED_SECURED} ALTER TABLE docs DISABLE ROW LEVEL SECURITY;"),
    );
    let live = PgLiveCatalog::new(database.connect(), PUBLICATION)
        .load_tables(&[TargetName::parse("docs").unwrap()])
        .unwrap();

    let served = ParserDB::parse(&PostgreSqlDialect {}, SERVED_SECURED).unwrap();
    let docs = catalog_helpers::table_id::<Postgres, _>(&served, "docs").unwrap();
    let notes = catalog_helpers::table_id::<Postgres, _>(&served, "notes").unwrap();
    let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(served);

    let count = || SubscriptionRequest::new(1u64, "SELECT COUNT(*) FROM docs");
    assert!(
        matches!(
            engine.register(count()),
            Err(RegisterError::AggregatorOnRlsTable { .. })
        ),
        "the served catalog secures docs"
    );

    engine.follow_access_rules(Arc::new(live));

    engine
        .register(count())
        .expect("the live database no longer secures docs");
    engine
        .register(SubscriptionRequest::new(
            2u64,
            "SELECT * FROM docs WHERE id > 0",
        ))
        .unwrap();
    let inserted = engine
        .consumers(&TestEvent::insert(
            docs,
            vec![Value::Int(1), Value::String("title".into())],
        ))
        .unwrap();
    assert_eq!(inserted.inserted(), &[2], "the row subscription answers");
    let refused = engine.register(SubscriptionRequest::new(3u64, "SELECT * FROM notes"));
    assert!(
        matches!(
            refused,
            Err(RegisterError::Catalog(CatalogError::UnknownTable(table))) if table == notes
        ),
        "the live database read holds no notes, got {refused:?}"
    );
}
