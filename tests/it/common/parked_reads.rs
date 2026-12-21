//! Parked reads, for the re-execution connector tests.

use super::pg::PgDatabase;
use diesel::prelude::*;
use std::time::{Duration, Instant};

/// Advisory-lock key the parked-read helper gates on. Advisory locks are
/// scoped to the database, so the constant is safe on a shared server.
const PARK_KEY: i64 = 4242;

/// Cross join that parks a read until [`park_a_read`] releases its gate.
///
/// Postgres fixes a statement's snapshot before it executes, so a read that
/// blocks here is already holding the snapshot it will answer from, and a
/// commit landing while it waits is invisible to it. Append it to the read's
/// SQL, after any `FROM`.
pub const PARK: &str = "CROSS JOIN pg_advisory_xact_lock(4242)";

/// The current WAL position, read from an ordinary connection.
fn current_wal_lsn(conn: &mut PgConnection) -> subql::PgLsn {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        v: String,
    }
    // Administrative function, which the query DSL does not express.
    let rows: Vec<Row> = diesel::sql_query("SELECT pg_current_wal_lsn()::text AS v")
        .load(conn)
        .expect("read the current WAL position");
    subql::PgLsn::parse(&rows[0].v).expect("parse the current WAL position")
}

diesel::table! {
    pg_catalog.pg_locks (pid) {
        pid -> Nullable<Integer>,
        locktype -> Text,
        database -> Nullable<Oid>,
        granted -> Bool,
    }
}

diesel::table! {
    pg_catalog.pg_database (oid) {
        oid -> Oid,
        datname -> Text,
    }
}

/// Backends of `database` blocked on an advisory lock, which is what a
/// parked read looks like from another connection.
fn parked_count(conn: &mut PgConnection, database: &str) -> i64 {
    let oid: u32 = pg_database::table
        .filter(pg_database::datname.eq(database))
        .select(pg_database::oid)
        .first(conn)
        .expect("resolve the database oid");
    pg_locks::table
        .filter(pg_locks::locktype.eq("advisory"))
        .filter(pg_locks::granted.eq(false))
        .filter(pg_locks::database.eq(oid))
        .count()
        .get_result(conn)
        .expect("read pg_locks")
}

/// Run `read` on another thread, commit `dml` while it is parked, and report
/// what it returned together with the position that commit landed at.
///
/// The read's SQL must carry [`PARK`], which holds it inside its own snapshot
/// until the commit is done. A position taken before the snapshot therefore
/// sits behind the returned one, and a position taken after sits at or ahead
/// of it, so the two orderings are told apart from outside the call.
pub fn park_a_read<T, F>(db: &PgDatabase, dml: &str, read: F) -> (T, subql::PgLsn)
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let mut gate = db.connect();
    let mut observer = db.connect();
    // Advisory lock function, which the query DSL does not express.
    diesel::sql_query(format!("SELECT pg_advisory_lock({PARK_KEY})"))
        .execute(&mut gate)
        .expect("take the gate");

    let reader = std::thread::spawn(read);
    let deadline = Instant::now() + Duration::from_secs(30);
    while parked_count(&mut observer, db.name()) == 0 {
        assert!(
            Instant::now() < deadline,
            "the read never parked on the gate, so its snapshot was never pinned"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    diesel::sql_query(dml)
        .execute(&mut observer)
        .expect("commit while the read is parked");
    let after_commit = current_wal_lsn(&mut observer);
    diesel::sql_query(format!("SELECT pg_advisory_unlock({PARK_KEY})"))
        .execute(&mut gate)
        .expect("release the gate");

    (reader.join().expect("parked read"), after_commit)
}
