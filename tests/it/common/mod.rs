//! Shared helpers for the integration tests.
//!
//! Some need no server: [`semantics`] holds the register-and-dispatch
//! scaffold the `semantics_*` suites share, and [`throttle`] holds the
//! in-memory concurrency probe. [`pg`] leases a PostgreSQL 18 cluster per
//! test from the `pg_diesel` test pool.

use subql::backend::{CdcEvent, Pg18, Postgres};

use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, TableId};

// Shared round-trip dispatch machinery, only for test crates that enable
// the full apply stack. Empty (undeclared) for every other test.
pub mod altered_cell;
#[cfg(all(feature = "apply-patchset-postgres", feature = "apply-patchset-sqlite",))]
pub mod dispatch;
#[cfg(any(
    feature = "apply-patchset-postgres",
    feature = "apply-patchset-postgres-async",
))]
pub mod patchset;
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
))]
pub mod postgres_read_failures;
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
))]
pub mod reexec;
pub mod semantics;
pub mod store;
pub mod throttle;

/// `text` as a decimal on carrier `D`, for a literal every carrier holds.
pub fn decimal<D: subql::backend::ScalarDecimal>(text: &str) -> D {
    D::parse_decimal(text).expect("a fixed decimal")
}

/// One `orders` engine over a table read from a leased PostgreSQL database,
/// for whatever event type a test wraps `TestEvent` into.
pub fn postgres_engine<E: CdcEvent<Version = Pg18>>(
    ddl: &str,
) -> (SubscriptionEngine<E, DefaultIds>, TableId) {
    let catalog = pg::catalog(ddl);
    let table = catalog_helpers::table_id::<Postgres>(&catalog, "orders").expect("orders resolves");
    (SubscriptionEngine::new(catalog), table)
}

/// Multi-thread tokio runtime for the async e2e tests, so the connectors'
/// `Send` futures are exercised across worker threads.
#[cfg(any(
    feature = "apply-patchset-postgres-async",
    feature = "executor-diesel-async-postgres",
    feature = "pg-streaming",
))]
pub fn multi_thread_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build multi-thread tokio runtime")
}

#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
))]
mod parked_reads;
pub mod pg;

#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
))]
pub use parked_reads::{park_a_read, PARK};
#[cfg(any(feature = "membership-term", feature = "executor-diesel-postgres"))]
pub use pg::deployment_catalog;
#[cfg(feature = "pg-streaming")]
pub use pg::drop_slot;
#[cfg(any(
    feature = "executor-diesel-postgres",
    feature = "executor-diesel-async-postgres",
    all(feature = "apply-patchset-postgres", feature = "apply-patchset-sqlite"),
))]
pub use pg::read_catalog;
#[cfg(any(
    feature = "postgres-18",
    feature = "membership-term",
    feature = "pg-streaming"
))]
pub use pg::PgDatabase;
pub use pg::{catalog, catalog_in, not_served, pg_database, refused_by_postgres};
#[cfg(any(feature = "pg-streaming", feature = "pgoutput-emit"))]
pub use pg::{create_pgoutput_slot, create_publication};

/// Everything a dispatch decided about one pgoutput event, as text two
/// streams' engines can be compared by.
#[cfg(feature = "pg-streaming")]
pub fn decisions(
    engine: &mut SubscriptionEngine<subql::PgChangeEvent, DefaultIds>,
    event: &subql::PgChangeEvent,
) -> String {
    match engine.consumers(event) {
        Ok(notified) => format!(
            "inserted {:?} deleted {:?} updated {:?} unanswered {:?} stopped {:?} failures {:?}",
            notified.inserted(),
            notified.deleted(),
            notified.updated(),
            notified
                .unanswered()
                .iter()
                .map(|cell| (cell.subscription_id, cell.consumer_id, cell.column))
                .collect::<Vec<_>>(),
            notified.stopped().len(),
            notified.evaluation_failures().len(),
        ),
        Err(error) => format!("error {error}"),
    }
}
