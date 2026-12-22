//! One database per test on a PostgreSQL 18 cluster leased for that test.

use std::cell::Cell;
use std::sync::LazyLock;
#[cfg(feature = "pg-streaming")]
use std::time::{Duration, Instant};

use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use pg_diesel::database::PgDieselDatabaseBuilder;
use pg_diesel::test_support::{Lease, Pool};
use pg_diesel::PgDieselDatabase;

static POOL: LazyLock<Pool> = LazyLock::new(|| {
    Pool::from_env(env!("CARGO_TARGET_TMPDIR")).expect("the test pool configures")
});

thread_local! {
    static HELD: Cell<usize> = const { Cell::new(0) };
}

/// One database on a cluster this test holds alone, reset with its roles,
/// slots and publications when the handle drops.
pub struct PgDatabase {
    lease: Lease,
    name: String,
}

impl Drop for PgDatabase {
    fn drop(&mut self) {
        let _ = HELD.try_with(|held| held.set(held.get().saturating_sub(1)));
    }
}

/// Lease a cluster and create a fresh database on it.
///
/// # Panics
///
/// When this thread already holds a cluster, since tests each waiting for
/// a second cluster while holding one can take the whole pool.
pub fn pg_database() -> PgDatabase {
    HELD.with(|held| {
        assert_eq!(held.get(), 0, "a test holds one leased cluster at a time");
        held.set(1);
    });
    let lease = POOL.lease().expect("a cluster comes free");
    let name = lease
        .create_database()
        .expect("the database is created")
        .name()
        .to_owned();
    PgDatabase { lease, name }
}

/// The `public` schema of a fresh database `ddl` was applied to.
pub fn catalog(ddl: &str) -> PgDieselDatabase {
    catalog_in(ddl, &["public"])
}

/// Why `predicate` over `t` of `ddl` is not served in process, `None` when it is.
pub fn not_served<V>(ddl: &str, predicate: &str) -> Option<subql::NotServed<V>>
where
    V: subql::backend::PgVersion + 'static,
{
    let mut engine: subql::SubscriptionEngine<subql::testing::TestEvent<V>, subql::DefaultIds> =
        subql::SubscriptionEngine::new(catalog(ddl));
    engine
        .register(subql::SubscriptionRequest::new(
            7u64,
            format!("SELECT * FROM t WHERE {predicate}"),
        ))
        .unwrap_or_else(|error| panic!("{predicate} registers on some tier, got {error:?}"))
        .not_served_because
}

/// PostgreSQL's reason for refusing the subscription `statement` over `ddl`,
/// failing loudly when registration accepts it or refuses it otherwise.
pub fn refused_by_postgres<V>(ddl: &str, statement: &str) -> String
where
    V: subql::backend::PgVersion + 'static,
{
    let mut engine: subql::SubscriptionEngine<subql::testing::TestEvent<V>, subql::DefaultIds> =
        subql::SubscriptionEngine::new(catalog(ddl));
    match engine.register(subql::SubscriptionRequest::new(7u64, statement)) {
        Err(subql::RegisterError::RefusedByEngine { reason, .. }) => reason,
        other => panic!("PostgreSQL refuses {statement}, got {other:?}"),
    }
}

/// `schemas` of a fresh database `ddl` was applied to.
pub fn catalog_in(ddl: &str, schemas: &[&str]) -> PgDieselDatabase {
    let database = pg_database();
    database.apply(ddl);
    database.read_in(schemas)
}

/// The `public` schema of a fresh database `ddl` was applied to after the
/// row-security fixtures' roles.
#[cfg(any(feature = "membership-term", feature = "executor-diesel-postgres"))]
pub fn deployment_catalog(ddl: &str) -> PgDieselDatabase {
    catalog(&format!("{}\n{ddl}", subql::testing::deployment::ROLES))
}

/// The `public` schema of the database `connection` reaches, read in one
/// `REPEATABLE READ READ ONLY` transaction.
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    all(feature = "apply-patchset-postgres", feature = "apply-patchset-sqlite"),
))]
pub fn read_catalog(connection: &mut PgConnection) -> PgDieselDatabase {
    let name: String = diesel::select(diesel::dsl::sql::<diesel::sql_types::Text>(
        "current_database()",
    ))
    .get_result(connection)
    .expect("the database names itself");
    read_catalog_of(connection, &name, &["public"])
}

fn read_catalog_of(
    connection: &mut PgConnection,
    name: &str,
    schemas: &[&str],
) -> PgDieselDatabase {
    connection
        .build_transaction()
        .repeatable_read()
        .read_only()
        .run(|connection| {
            PgDieselDatabase::try_from(
                PgDieselDatabaseBuilder::default()
                    .connection(connection)
                    .catalog(name)
                    .schemas(schemas.iter().copied()),
            )
        })
        .unwrap_or_else(|error| panic!("reading {name}: {error}"))
}

impl PgDatabase {
    /// libpq URL of this database, as the bootstrap superuser.
    pub fn url(&self) -> String {
        self.lease.url(&self.name)
    }

    /// Establish a diesel [`PgConnection`] to this database.
    pub fn connect(&self) -> PgConnection {
        PgConnection::establish(&self.url()).expect("PG connection")
    }

    /// Name of this database inside the leased cluster.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Run `sql` on a connection of its own.
    pub fn apply(&self, sql: &str) {
        self.connect()
            .batch_execute(sql)
            .unwrap_or_else(|error| panic!("applying {sql}: {error}"));
    }

    /// The `public` schema of this database.
    pub fn read(&self) -> PgDieselDatabase {
        self.read_in(&["public"])
    }

    /// `schemas` of this database, read in one `REPEATABLE READ READ ONLY`
    /// transaction.
    pub fn read_in(&self, schemas: &[&str]) -> PgDieselDatabase {
        read_catalog_of(&mut self.connect(), &self.name, schemas)
    }

    /// A replication slot name for this database.
    #[cfg(any(feature = "pg-streaming", feature = "pgoutput-emit"))]
    pub fn slot(&self, base: &str) -> String {
        format!("{}_{base}", self.name)
    }

    /// This database on a promoted point-in-time clone of its cluster, which
    /// shares the cluster's system identifier on timeline 2 and holds none of
    /// its replication slots.
    #[cfg(feature = "pg-streaming")]
    pub fn promoted_clone(&self) -> Self {
        HELD.with(|held| held.set(held.get() + 1));
        Self {
            lease: self.lease.promoted_clone().expect("the cluster is cloned"),
            name: self.name.clone(),
        }
    }

    /// Set a configuration parameter for new sessions on this database.
    #[cfg(feature = "pg-streaming")]
    pub fn set(&self, parameter: &str, value: &str) {
        self.lease
            .admin()
            .expect("PG admin connection")
            .batch_execute(&format!(
                "ALTER DATABASE {} SET {parameter} = '{value}'",
                self.name
            ))
            .expect("alter database");
    }
}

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
#[cfg(feature = "pg-streaming")]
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
