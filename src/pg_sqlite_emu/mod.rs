//! Fake Postgres CDC source layered on SQLite (`pg-sqlite-emu` feature).
//!
//! [`PgSqliteEmuSource`] owns a diesel `SqliteConnection` plus a
//! session-extension [`diesel_sqlite_session::Session`], translates the
//! caller's Postgres DDL to SQLite DDL via [`pg2sqlite`], applies it to
//! the local database, and each poll drains a fresh session changeset,
//! re-encodes it as one `pgoutput` transaction with
//! [`pg_walstream::encode_message`], decodes it with `pg_walstream`'s
//! `PgOutputDecoder`, and surfaces each row as a [`crate::PgChangeEvent`].
//! The emitted events look identical to what a real Postgres logical
//! replication stream would produce (`Backend = Postgres`).
//!
//! # When to use
//!
//! Doctests and fuzz harnesses that need to exercise the pgoutput
//! decode + engine dispatch path end-to-end without spinning up a
//! Docker Postgres.
//!
//! # What it does NOT do
//!
//! It is not a compatibility shim for talking to real Postgres from
//! SQLite. It is a testing surface. Types outside the small set the
//! encoder understands (INT, FLOAT, BOOL, TEXT, BYTEA) fall back to
//! text-mode pass-through, which is fine for the fuzz corpus but may
//! not round-trip exotic types byte-perfectly.
//!
//! # Quickstart
//!
//! Build a source, register a subscription on the shared catalog,
//! run one INSERT, and observe the notification end to end. This is
//! the pipeline every doctest and integration test in this module
//! walks through.
//!
//! ```
//! use sqlparser::dialect::PostgreSqlDialect;
//! use subql::{
//!     DefaultIds, PgChangeEvent, PgSqliteEmuSource, SourceItem, SubscriptionEngine,
//!     SubscriptionRequest,
//! };
//! const PG_DDL: &str =
//!     "CREATE TABLE orders (id INT PRIMARY KEY, amount INT, status TEXT);";
//!
//! let mut source = PgSqliteEmuSource::open_in_memory(PG_DDL)?;
//!
//! let mut engine: SubscriptionEngine<PgChangeEvent, DefaultIds, _> =
//!     SubscriptionEngine::new(source.pg_catalog().clone(), PostgreSqlDialect {});
//! engine.register(SubscriptionRequest::new(
//!     1,
//!     "SELECT * FROM orders WHERE amount > 100",
//! ))?;
//!
//! source.execute_sql("INSERT INTO orders (id, amount, status) VALUES (1, 250, 'paid')")?;
//!
//! let relation = source.poll_next_item()?.and_then(SourceItem::into_relation).expect("the table's relation leads the stream");
//! assert_eq!(relation.table(), "orders");
//!
//! let event = source.poll_next_item()?.and_then(SourceItem::into_event).expect("insert reaches the queue");
//! let notifs = engine.consumers(&event)?;
//! assert_eq!(notifs.inserted(), &[1]);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod error;
mod source;

pub use error::PgSqliteEmuError;
pub use source::PgSqliteEmuSource;
