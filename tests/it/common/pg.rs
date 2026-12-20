//! The shared Postgres and one database per test on it.

use std::time::{Duration, Instant};

use diesel::prelude::*;
use testcontainers::core::{IntoContainerPort, Mount, WaitFor};
use testcontainers::{ContainerRequest, GenericImage, ImageExt};

use super::{ensure_image, fresh_db_name, shared_server, PASSWORD, PG_IMAGE, PG_TAG};

/// The shared server's command, which a recovering clone must repeat because
/// recovery refuses settings lower than the primary's.
pub const PG_COMMAND: [&str; 11] = [
    "postgres",
    "-c",
    "wal_level=logical",
    "-c",
    "max_wal_senders=128",
    "-c",
    "max_replication_slots=128",
    "-c",
    "max_connections=400",
    "-c",
    "output_plugin_libraries=pgoutput,test_decoding",
];

fn pg_request() -> ContainerRequest<GenericImage> {
    ensure_image();
    GenericImage::new(PG_IMAGE, PG_TAG)
        .with_wait_for(WaitFor::message_on_stderr("ready to accept connections"))
        .with_exposed_port(5432.tcp())
        // The data directory lives in container memory: initdb and every
        // fsync hit RAM, which is what a throwaway test server wants.
        .with_mount(Mount::tmpfs_mount("/var/lib/postgresql/data"))
        .with_env_var("POSTGRES_USER", "subql_test")
        .with_env_var("POSTGRES_PASSWORD", PASSWORD)
        .with_env_var("POSTGRES_DB", "postgres")
        .with_cmd(PG_COMMAND)
}

fn pg_url_for(port: u16, database: &str) -> String {
    format!("postgres://subql_test:{PASSWORD}@127.0.0.1:{port}/{database}")
}

fn pg_admin(port: u16) -> ConnectionResult<PgConnection> {
    PgConnection::establish(&pg_url_for(port, "postgres"))
}

/// One database on this run's shared Postgres, dropped with its slots when
/// the handle drops. Declare it before anything that connects to it.
pub struct PgDatabase {
    port: u16,
    pub(super) name: String,
    #[cfg_attr(
        not(feature = "pg-streaming"),
        expect(
            dead_code,
            reason = "only the point-in-time restore test clones the server"
        )
    )]
    container: String,
}

/// Acquire the shared Postgres and create a fresh database on it.
pub fn pg_database() -> PgDatabase {
    database_on("pg", pg_request)
}

/// The stock image of PostgreSQL `major`, which the drift reader's live
/// catalog is judged against.
#[cfg(feature = "postgres-18")]
fn stock_pg_request(major: u32) -> ContainerRequest<GenericImage> {
    GenericImage::new("postgres", major.to_string().as_str())
        .with_wait_for(WaitFor::message_on_stderr("ready to accept connections"))
        .with_exposed_port(5432.tcp())
        .with_mount(Mount::tmpfs_mount("/var/lib/postgresql"))
        .with_env_var("POSTGRES_USER", "subql_test")
        .with_env_var("POSTGRES_PASSWORD", PASSWORD)
        .with_env_var("POSTGRES_DB", "postgres")
}

/// Acquire the shared stock PostgreSQL `major` server and create a fresh
/// database on it.
#[cfg(feature = "postgres-18")]
pub fn stock_pg_database(major: u32) -> PgDatabase {
    database_on(&format!("pg{major}"), || stock_pg_request(major))
}

/// Acquire this run's shared `engine` server and create a fresh database on it.
fn database_on(engine: &str, request: impl Fn() -> ContainerRequest<GenericImage>) -> PgDatabase {
    let (port, container) = shared_server(
        engine,
        request,
        5432,
        |port| pg_admin(port).is_ok(),
        Duration::from_mins(3),
    );
    let name = fresh_db_name();
    let mut admin = pg_admin(port).expect("PG admin connection");
    // DDL, which the query DSL does not express.
    diesel::sql_query(format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .expect("create test database");
    PgDatabase {
        port,
        name,
        container,
    }
}

impl PgDatabase {
    /// libpq URL of this database.
    pub fn url(&self) -> String {
        pg_url_for(self.port, &self.name)
    }

    /// Establish a diesel [`PgConnection`] to this database.
    pub fn connect(&self) -> PgConnection {
        PgConnection::establish(&self.url()).expect("PG connection")
    }

    /// Name of this database inside the shared cluster.
    #[cfg(any(
        feature = "pg-streaming",
        all(feature = "visibility-postgres", feature = "postgres-18")
    ))]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Docker id of the shared server holding this database.
    #[cfg(feature = "pg-streaming")]
    pub fn container(&self) -> &str {
        &self.container
    }

    /// libpq URL at an arbitrary port of the fixture server.
    #[cfg(feature = "pg-streaming")]
    pub fn url_at(port: u16, database: &str) -> String {
        pg_url_for(port, database)
    }

    /// A replication slot name for this database. Slot names are cluster
    /// wide, so `base` is prefixed with the database name.
    #[cfg(any(feature = "pg-streaming", feature = "pgoutput-emit"))]
    pub fn slot(&self, base: &str) -> String {
        format!("{}_{base}", self.name)
    }

    /// Set a configuration parameter for new sessions on this database.
    #[cfg(feature = "pg-streaming")]
    pub fn set(&self, parameter: &str, value: &str) {
        let mut admin = pg_admin(self.port).expect("PG admin connection");
        // DDL, which the query DSL does not express.
        diesel::sql_query(format!(
            "ALTER DATABASE {} SET {parameter} = '{value}'",
            self.name
        ))
        .execute(&mut admin)
        .expect("alter database");
    }
}

diesel::table! {
    pg_catalog.pg_replication_slots (slot_name) {
        slot_name -> Text,
        database -> Nullable<Text>,
    }
}

impl Drop for PgDatabase {
    fn drop(&mut self) {
        let Ok(mut admin) = pg_admin(self.port) else {
            return;
        };
        // A database cannot be dropped while a logical slot is bound to it.
        let slots: Vec<String> = pg_replication_slots::table
            .filter(pg_replication_slots::database.eq(&self.name))
            .select(pg_replication_slots::slot_name)
            .load(&mut admin)
            .unwrap_or_default();
        for slot in slots {
            let _ = try_drop_slot(&mut admin, &slot);
        }
        // DDL, which the query DSL does not express.
        let _ = diesel::sql_query(format!("DROP DATABASE {} WITH (FORCE)", self.name))
            .execute(&mut admin);
    }
}

/// Whether PostgreSQL runs `sql` as `role`, refusing only for a privilege.
#[cfg(feature = "membership-term")]
pub fn postgres_allows(pg: &mut PgConnection, role: &str, sql: &str) -> bool {
    use diesel::connection::SimpleConnection;
    pg.batch_execute(&format!("SET ROLE {role}"))
        .expect("set the acting role");
    let ran = pg.batch_execute(sql);
    pg.batch_execute("RESET ROLE").expect("reset the role");
    match ran {
        Ok(()) => true,
        Err(diesel::result::Error::DatabaseError(_, info))
            if info.message().starts_with("permission denied") =>
        {
            false
        }
        Err(error) => panic!("{sql} as {role} failed for another reason: {error}"),
    }
}

/// Drop a replication slot, waiting out a walsender that still holds it.
///
/// A streaming source releases its slot when its replication connection
/// closes, and the server notices that shortly after the client task ends, so
/// an immediate drop races the release and fails with `is active for PID`.
fn try_drop_slot(conn: &mut PgConnection, name: &str) -> QueryResult<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        // Replication administration, which the query DSL does not express.
        match diesel::sql_query("SELECT pg_drop_replication_slot($1)")
            .bind::<diesel::sql_types::Text, _>(name)
            .execute(conn)
        {
            Ok(_) => return Ok(()),
            Err(err) if err.to_string().contains("is active") && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(err) => return Err(err),
        }
    }
}

/// Drop a replication slot, waiting out a walsender that still holds it.
#[cfg(feature = "pg-streaming")]
pub fn drop_slot(conn: &mut PgConnection, name: &str) {
    try_drop_slot(conn, name).unwrap_or_else(|err| panic!("drop replication slot {name}: {err}"));
}

/// Create a Postgres `PUBLICATION` over a single table. Required before
/// a pgoutput logical replication slot can stream from that table.
#[cfg(any(feature = "pg-streaming", feature = "pgoutput-emit"))]
pub fn create_publication(conn: &mut PgConnection, publication: &str, table: &str) {
    // DDL, which the query DSL does not express.
    diesel::sql_query(format!(
        "CREATE PUBLICATION {publication} FOR TABLE {table}"
    ))
    .execute(conn)
    .expect("create publication");
}

/// Create a logical replication slot driven by the built-in `pgoutput`
/// plugin. Pair with [`create_publication`] before draining.
#[cfg(any(feature = "pg-streaming", feature = "pgoutput-emit"))]
pub fn create_pgoutput_slot(conn: &mut PgConnection, name: &str) {
    // Replication administration, which the query DSL does not express.
    diesel::sql_query(format!(
        "SELECT pg_create_logical_replication_slot('{name}', 'pgoutput')"
    ))
    .execute(conn)
    .expect("create pgoutput slot");
}

/// The server-side DDL. `DOUBLE PRECISION` is the canonical 8-byte float, so
/// the `Nullable<Double>` row type in `DieselConnector` decodes cleanly.
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
))]
pub const ORDERS_PG_DDL: &str = "CREATE TABLE orders (
    id INT PRIMARY KEY,
    price DOUBLE PRECISION,
    quantity INT,
    status TEXT
)";

/// Create and seed the `orders` table.
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
))]
pub fn setup_orders(conn: &mut diesel::PgConnection, seed: &[(i64, f64)]) {
    diesel::sql_query(ORDERS_PG_DDL)
        .execute(conn)
        .expect("CREATE TABLE");
    diesel::sql_query("ALTER TABLE orders REPLICA IDENTITY FULL")
        .execute(conn)
        .expect("REPLICA IDENTITY FULL");
    for (id, price) in seed {
        diesel::sql_query(format!(
            "INSERT INTO orders (id, price, quantity, status) \
             VALUES ({id}, {price}, 1, 'paid')"
        ))
        .execute(conn)
        .expect("seed insert");
    }
}

/// One more row, for a commit that lands while a read is parked.
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
))]
pub fn orders_insert(id: i64) -> String {
    format!("INSERT INTO orders (id, price, quantity, status) VALUES ({id}, 7.0, 1, 'paid')")
}

/// Two rows holding one column of every scalar family a re-read answers in.
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
))]
pub const FAMILY_CELLS: &str = r#"
    CREATE TABLE family_cells (
        id INT PRIMARY KEY, whole BIGINT, narrow SMALLINT, ratio DOUBLE PRECISION,
        single REAL, flag BOOLEAN, label TEXT, payload BYTEA, token UUID, local TIMESTAMP,
        observed TIMESTAMPTZ, day DATE, moment TIME, amount NUMERIC(10, 2), document JSON,
        binary_document JSONB
    );
    INSERT INTO family_cells VALUES
        (1, -3, 2, 0.5, 0.1, FALSE, 'apple', '\x00ff', '00000000-0000-0000-0000-000000000001',
         '2026-11-19 08:00:00', '2026-11-19 08:00:00+02', '2026-11-19', '08:00:00.25', 3.10,
         '{"a": 1}', '{"a": 1}'),
        (2, 40, 7, 2.25, 0.7, TRUE, 'pear', '\xfe01', 'ffffffff-0000-0000-0000-000000000002',
         '2026-11-20 09:30:00.123456', '2026-11-20 09:30:00.123456+00', '2026-11-20',
         '23:59:59.999999', 12.50, '{"b": [true, null]}', '{"b": [true, null]}');
"#;

/// A scalar read over [`FAMILY_CELLS`] for each family, an extreme where
/// PostgreSQL defines `MAX` for the type and the greatest cell otherwise,
/// projected as `v` as the re-read planner names it.
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
))]
pub const FAMILY_SCALARS: [(&str, subql::backend::ScalarFamily); 15] =
    {
        use subql::backend::ScalarFamily;
        [
        ("SELECT MAX(whole) AS v FROM family_cells", ScalarFamily::Int),
        ("SELECT MAX(narrow) AS v FROM family_cells", ScalarFamily::Int),
        ("SELECT MAX(ratio) AS v FROM family_cells", ScalarFamily::Float),
        ("SELECT MAX(single) AS v FROM family_cells", ScalarFamily::Float),
        (
            "SELECT flag AS v FROM family_cells ORDER BY flag DESC LIMIT 1",
            ScalarFamily::Bool,
        ),
        ("SELECT MAX(label) AS v FROM family_cells", ScalarFamily::String),
        (
            "SELECT payload AS v FROM family_cells ORDER BY payload DESC LIMIT 1",
            ScalarFamily::Bytes,
        ),
        (
            "SELECT token AS v FROM family_cells ORDER BY token DESC LIMIT 1",
            ScalarFamily::Uuid,
        ),
        (
            "SELECT MAX(local) AS v FROM family_cells",
            ScalarFamily::Timestamp,
        ),
        (
            "SELECT MAX(observed) AS v FROM family_cells",
            ScalarFamily::TimestampTz,
        ),
        ("SELECT MAX(day) AS v FROM family_cells", ScalarFamily::Date),
        ("SELECT MAX(moment) AS v FROM family_cells", ScalarFamily::Time),
        (
            "SELECT MAX(amount) AS v FROM family_cells",
            ScalarFamily::Decimal,
        ),
        (
            "SELECT document AS v FROM family_cells WHERE id = 2",
            ScalarFamily::Json,
        ),
        (
            "SELECT binary_document AS v FROM family_cells ORDER BY binary_document DESC LIMIT 1",
            ScalarFamily::Jsonb,
        ),
    ]
    };
