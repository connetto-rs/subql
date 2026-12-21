//! Catalogs and databases on PostgreSQL 18 clusters leased for one test each.

use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use pg_diesel::database::PgDieselDatabaseBuilder;
use pg_diesel::test_support::{Lease, Pool};
use pg_diesel::PgDieselDatabase;
use std::sync::LazyLock;

static POOL: LazyLock<Pool> =
    LazyLock::new(|| Pool::from_env(std::env::temp_dir()).expect("the test pool configures"));

/// The `public` schema of a fresh database `ddl` was applied to.
pub fn database(ddl: &str) -> PgDieselDatabase {
    database_in(ddl, &["public"])
}

/// `schemas` of a fresh database `ddl` was applied to.
pub fn database_in(ddl: &str, schemas: &[&str]) -> PgDieselDatabase {
    let database = live_database(ddl);
    database.read_in(schemas)
}

/// The `public` schema of a fresh database `ddl` was applied to after the
/// row-security fixtures' roles.
#[cfg(feature = "membership-term")]
pub fn deployment_database(ddl: &str) -> PgDieselDatabase {
    database(&format!("{}\n{ddl}", crate::testing::deployment::ROLES))
}

/// A fresh database `ddl` was applied to, on a cluster held until it drops.
pub fn live_database(ddl: &str) -> LiveDatabase {
    let lease = POOL.lease().expect("a cluster comes free");
    let name = lease
        .create_database()
        .expect("the database is created")
        .name()
        .to_owned();
    let database = LiveDatabase { lease, name };
    database.apply(ddl);
    database
}

/// One database on a cluster this test holds alone, reset with its roles,
/// slots and publications when it drops.
pub struct LiveDatabase {
    lease: Lease,
    name: String,
}

impl LiveDatabase {
    /// libpq URL of this database, as the bootstrap superuser.
    pub fn url(&self) -> String {
        self.lease.url(&self.name)
    }

    /// A diesel connection to this database.
    pub fn connect(&self) -> PgConnection {
        PgConnection::establish(&self.url()).expect("PG connection")
    }

    /// Run `sql` on a connection of its own, if it holds any.
    pub fn apply(&self, sql: &str) {
        if sql.trim().is_empty() {
            return;
        }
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
        self.connect()
            .build_transaction()
            .repeatable_read()
            .read_only()
            .run(|connection| {
                PgDieselDatabase::try_from(
                    PgDieselDatabaseBuilder::default()
                        .connection(connection)
                        .catalog(&self.name)
                        .schemas(schemas.iter().copied()),
                )
            })
            .unwrap_or_else(|error| panic!("reading {}: {error}", self.name))
    }

    /// A replication slot name for this database.
    #[cfg(feature = "pg-streaming")]
    pub fn slot(&self, base: &str) -> String {
        format!("{}_{base}", self.name)
    }

    /// Set a configuration parameter for new sessions on this database.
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
