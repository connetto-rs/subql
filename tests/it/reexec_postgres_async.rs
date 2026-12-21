//! PostgreSQL asynchronous re-execution and cursor reads.
#![allow(clippy::unwrap_used)]

use crate::common;
use std::future::Future;

use diesel::{sql_query, PgConnection, RunQueryDsl};
use diesel_async::pooled_connection::bb8::Pool;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::AsyncPgConnection;
#[cfg(feature = "executor-diesel-postgres")]
use std::sync::Arc;
use subql::backend::{ScalarFamily, Value};
use subql::reexec::{AsyncConnector, AsyncMode, AutoResolvingEngine, PgAsyncDieselConnector};
#[cfg(feature = "executor-diesel-postgres")]
use subql::reexec::{SessionSetup, SnapshotResult};
use subql::PgDieselDatabase;
#[cfg(feature = "executor-diesel-postgres")]
use subql::{
    backend::{Pg18, Postgres},
    Registered, SubscriptionRequest, Tier,
};
use subql::{DefaultIds, PgChangeEvent, SubscriptionEngine};

/// One `BigInt` column, for the `count(*)` and `pg_backend_pid()` probes the
/// cursor tests make against `pg_stat_activity`.
#[derive(diesel::QueryableByName)]
struct Counted {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    n: i64,
}

/// Count of whatever `sql` counts, read from an observing sync connection.
fn count(observer: &mut PgConnection, sql: &str) -> i64 {
    let rows: Vec<Counted> = RunQueryDsl::load(sql_query(sql), observer).expect("observe");
    rows[0].n
}

/// Backends parked inside a transaction, which is what a cancelled read leaves
/// behind when its transaction is invisible to the pool.
const IDLE_IN_ANY_TXN: &str = "SELECT count(*) AS n FROM pg_stat_activity WHERE datname = current_database() AND state LIKE 'idle in transaction%'";
const IDLE_IN_TXN: &str =
    "SELECT count(*) AS n FROM pg_stat_activity WHERE datname = current_database() \
     AND state = 'idle in transaction' AND xact_start IS NOT NULL";

/// Poll a future exactly once with a waker that does nothing.
fn poll_once<F: Future>(fut: &mut std::pin::Pin<Box<F>>) -> bool {
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    fut.as_mut().poll(&mut cx).is_pending()
}

/// A cursor over `orders` whose first `FETCH` waits until [`Gate::open`].
const GATED_ORDERS: &str =
    "SELECT id, price, pg_advisory_xact_lock_shared(1)::text AS gate FROM orders ORDER BY id";

/// Holds the advisory lock a [`GATED_ORDERS`] fetch waits on, so a read stays in
/// flight until the test lets it finish, however fast the round trip is.
struct Gate(PgConnection);

impl Gate {
    fn closed(mut conn: PgConnection) -> Self {
        // A void-returning function, which the query DSL cannot load.
        sql_query("SELECT pg_advisory_lock(1)")
            .execute(&mut conn)
            .expect("close the gate");
        Self(conn)
    }

    fn open(mut self) {
        sql_query("SELECT pg_advisory_unlock(1)")
            .execute(&mut self.0)
            .expect("open the gate");
    }
}

type Engine = AutoResolvingEngine<PgChangeEvent, DefaultIds, AsyncMode<PgAsyncDieselConnector>>;

/// Build a `bb8` pool over `AsyncPgConnection` for the database at `url`.
async fn pg_async_pool(url: &str) -> Pool<AsyncPgConnection> {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    Pool::builder()
        .build(manager)
        .await
        .expect("build async pg pool")
}

fn build_engine(catalog: PgDieselDatabase, pool: Pool<AsyncPgConnection>) -> Engine {
    let inner = SubscriptionEngine::<PgChangeEvent, DefaultIds>::new(catalog);
    AutoResolvingEngine::new(inner, AsyncMode::new(PgAsyncDieselConnector::new(pool)))
}

#[test]
fn exhausted_pool_keeps_reads_queued_until_connection_returns() {
    let database = common::pg_database();
    let catalog = common::postgres_read_failures::prepare(&mut database.connect());
    common::multi_thread_rt().block_on(async {
        let pool = Pool::builder()
            .max_size(1)
            .connection_timeout(std::time::Duration::from_millis(100))
            .build(AsyncDieselConnectionManager::<AsyncPgConnection>::new(
                database.url(),
            ))
            .await
            .expect("build pool");
        let mut engine = build_engine(catalog, pool.clone());
        let (first_subscription, healthy_subscription) =
            common::postgres_read_failures::register_and_queue(&mut engine);
        let held_connection = pool.get().await.expect("hold connection");
        let mut reads = subql::reexec::ResolvedReads::default();
        let error = engine
            .resolve(&mut |delivery| reads.push(delivery))
            .await
            .expect_err("pool exhausted");
        assert!(error.is_retryable());
        assert!(matches!(
            error,
            subql::reexec::ReExecError::Cursor {
                error: subql::reexec::CursorError::Connector(
                    subql::reexec::DieselAsyncError::Pool(_)
                ),
                ..
            }
        ));
        assert_eq!(engine.pending_read_count(), 2);
        assert!(reads.stopped.is_empty());
        assert!(reads.rows_updates.is_empty());
        drop(held_connection);
        let reads = engine.resolve_collect().await.expect("retry after release");
        assert!(reads.stopped.is_empty());
        assert_eq!(reads.rows_updates.len(), 2);
        let healthy = reads
            .rows_updates
            .iter()
            .find(|update| update.subscription_id == healthy_subscription)
            .expect("healthy rows");
        assert_eq!(healthy.rows, vec![vec![Value::Int(1)]]);
        assert_eq!(engine.pending_read_count(), 0);
        assert!(engine
            .snapshot(first_subscription)
            .await
            .expect("first subscription retained")
            .is_some());
        assert!(engine
            .snapshot(healthy_subscription)
            .await
            .expect("healthy subscription retained")
            .is_some());
    });
}

/// A cancelled row-returning read must not poison the pool.
///
/// This is the case a destructor cannot cover: ending a transaction needs I/O,
/// and dropping a future runs no I/O. What makes it safe is opening the
/// cursor's transaction through diesel's transaction manager, so the pool sees
/// the released connection is still in a transaction and discards it. With a
/// raw `BEGIN` diesel's depth stays zero, the pool believes the connection is
/// clean, and the next caller silently inherits an open transaction.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn a_cancelled_read_does_not_hand_its_transaction_to_the_next_caller() {
    {
        let db = common::pg_database();
        let url = db.url();
        let mut setup = db.connect();
        common::pg::setup_orders(&mut setup, &[(1, 10.0), (2, 20.0), (3, 30.0)]);

        let mut observer = db.connect();

        common::multi_thread_rt().block_on(async move {
            // the next caller must reuse whatever the cancelled read left behind
            let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&url);
            let pool: Pool<AsyncPgConnection> = Pool::builder()
                .max_size(1)
                .build(manager)
                .await
                .expect("build pool");
            let connector = PgAsyncDieselConnector::new(pool.clone());

            // Cancel the read between opening the cursor and closing it, which is
            // what an elapsed deadline or a lost `select!` race does.
            let cancelled = async {
                let cursor = connector
                    .open_cursor(
                        &subql::reexec::ReadQuery::without_binds(
                            "SELECT id, price FROM orders ORDER BY id",
                        ),
                        &(),
                    )
                    .await
                    .expect("open cursor");
                let page = connector
                    .fetch_cursor(cursor, 1)
                    .await
                    .expect("fetch one bounded page");
                assert!(page.value.more, "the read must be left unfinished");
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                connector.close_cursor(cursor).await.expect("close");
            };
            tokio::select! {
                () = cancelled => panic!("the read was supposed to be cancelled"),
                () = tokio::time::sleep(std::time::Duration::from_millis(400)) => {}
            }

            // The cursor is still registered, holding its connection: nothing ran.
            // Dropping the connector is what releases it, exactly as dropping the
            // engine would.
            drop(connector);
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;

            assert_eq!(
                count(&mut observer, IDLE_IN_TXN),
                0,
                "a cancelled read must leave no transaction open"
            );

            // And the pool is still usable, with a session that carries nothing.
            let mut next = pool.get().await.expect("pool still serves");
            diesel_async::RunQueryDsl::execute(
                sql_query(
                    "INSERT INTO orders (id, price, quantity, status) VALUES (99, 1.0, 1, 'x')",
                ),
                &mut next,
            )
            .await
            .expect("insert on the next checkout");
            drop(next);
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert_eq!(
                count(
                    &mut observer,
                    "SELECT count(*) AS n FROM orders WHERE id = 99"
                ),
                1,
                "the next caller's write must survive, not be eaten by an inherited transaction"
            );
        });
    }

    {
        let db = common::pg_database();
        let url = db.url();

        let mut setup = db.connect();
        common::pg::setup_orders(&mut setup, &[(1, 10.0), (2, 20.0), (3, 30.0)]);
        let mut observer = db.connect();
        let gate = Gate::closed(db.connect());

        common::multi_thread_rt().block_on(async move {
            let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&url);
            let pool: Pool<AsyncPgConnection> = Pool::builder()
                .max_size(4)
                .build(manager)
                .await
                .expect("build pool");
            let connector = PgAsyncDieselConnector::new(pool);

            let cursor = connector
                .open_cursor(&subql::reexec::ReadQuery::without_binds(GATED_ORDERS), &())
                .await
                .expect("open cursor");

            let mut reading = Box::pin(connector.fetch_cursor(cursor, 1));
            assert!(
                poll_once(&mut reading),
                "the gated read must still be in flight, else nothing is being raced"
            );

            connector
                .close_cursor(cursor)
                .await
                .expect("closing a cursor being read is not an error");

            gate.open();
            let _ = reading.await;
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            assert_eq!(
                count(&mut observer, IDLE_IN_TXN),
                0,
                "a cursor closed during a read must not be put back holding a transaction"
            );
            let after = connector.fetch_cursor(cursor, 1).await;
            assert!(
                matches!(after, Err(subql::reexec::CursorError::Unknown(_))),
                "a closed cursor must stay closed, got {after:?}"
            );
        });
    }

    {
        use subql::reexec::CursorError;

        let db = common::pg_database();
        let url = db.url();

        let mut setup = db.connect();
        common::pg::setup_orders(&mut setup, &[(1, 10.0), (2, 20.0), (3, 30.0)]);
        let gate = Gate::closed(db.connect());

        common::multi_thread_rt().block_on(async move {
            let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&url);
            let pool: Pool<AsyncPgConnection> = Pool::builder()
                .max_size(4)
                .build(manager)
                .await
                .expect("build pool");
            let connector = PgAsyncDieselConnector::new(pool);

            let cursor = connector
                .open_cursor(&subql::reexec::ReadQuery::without_binds(GATED_ORDERS), &())
                .await
                .expect("open cursor");

            {
                let mut reading = Box::pin(connector.fetch_cursor(cursor, 1));
                assert!(
                    poll_once(&mut reading),
                    "the gated read must still be in flight, else nothing is cancelled"
                );
            }

            let after = connector.fetch_cursor(cursor, 1).await;
            assert!(
                matches!(after, Err(CursorError::Unknown(_))),
                "a cancelled read must leave the cursor unknown, not busy forever, got {after:?}"
            );
            connector
                .close_cursor(cursor)
                .await
                .expect("closing a cancelled cursor is idempotent");
            gate.open();
        });
    }

    {
        let db = common::pg_database();
        let url = db.url();

        let mut conn = db.connect();
        common::pg::setup_orders(&mut conn, &[(1, 1.0)]);
        let mut observer = db.connect();

        common::multi_thread_rt().block_on(async {
            let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&url);
            let pool: Pool<AsyncPgConnection> = Pool::builder()
                .max_size(1)
                .build(manager)
                .await
                .expect("build a single-connection pool");
            let connector = PgAsyncDieselConnector::new(pool);
            let pid =
                subql::reexec::ReadQuery::without_binds("SELECT pg_backend_pid()::bigint AS n");
            let (before, _) = connector
                .execute_scalar(&pid, ScalarFamily::Int, &())
                .await
                .expect("read the backend pid");

            let failed = connector
                .open_cursor(
                    &subql::reexec::ReadQuery::without_binds("SELECT id FROM no_such_table"),
                    &(),
                )
                .await
                .expect_err("a cursor over a missing table cannot open");
            assert!(
                failed.to_string().contains("no_such_table"),
                "the failure names what the database refused, got {failed}"
            );

            assert_eq!(
                count(&mut observer, IDLE_IN_ANY_TXN),
                0,
                "a failed open leaves no backend parked in a transaction"
            );
            let (after, _) = connector
                .execute_scalar(&pid, ScalarFamily::Int, &())
                .await
                .expect("the pool still serves reads");
            assert_eq!(
                after, before,
                "the connection is rolled back and reused rather than discarded"
            );
        });
    }
}

/// A cursor is serial, and the two ways a fetch can find it unavailable are
/// different things the caller needs told apart.
///
/// A concurrent fetch must say the cursor is busy, not that it does not exist,
/// or a caller goes looking for a close it never made. A fetch that fails
/// leaves the cursor's server-side state unknown, so it is dropped rather than
/// re-registered, and the next fetch must say it is gone.
#[test]
fn a_busy_cursor_and_a_broken_one_report_differently() {
    use subql::reexec::CursorError;

    let db = common::pg_database();
    let url = db.url();
    let mut setup = db.connect();
    common::pg::setup_orders(&mut setup, &[(1, 10.0), (2, 20.0), (3, 30.0)]);
    let mut observer = db.connect();
    let gate = Gate::closed(db.connect());

    common::multi_thread_rt().block_on(async move {
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&url);
        let pool: Pool<AsyncPgConnection> = Pool::builder()
            .max_size(2)
            .build(manager)
            .await
            .expect("build pool");
        let connector = std::sync::Arc::new(PgAsyncDieselConnector::new(pool));

        let cursor = connector
            .open_cursor(
                &subql::reexec::ReadQuery::without_binds(GATED_ORDERS),
                &(),
            )
            .await
            .expect("open cursor");

        // The gate holds the first read on the server, so the second call
        // meets a cursor that is genuinely in use.
        let mut holding = Box::pin(connector.fetch_cursor(cursor, 1));
        assert!(
            poll_once(&mut holding),
            "the gated read must still be in flight, else nothing contends"
        );
        let contended = connector.fetch_cursor(cursor, 1).await;
        assert!(
            matches!(contended, Err(CursorError::Busy(_))),
            "a second reader must be told the cursor is busy, not that it is \
             unknown, got {contended:?}"
        );
        gate.open();
        holding.await.expect("the first read finishes");

        // Drain the buffered rows first. A fetch served from the leftover
        // buffer never touches the server, so terminating the backend before
        // the buffer is empty would prove nothing.
        loop {
            let page = connector
                .fetch_cursor(cursor, 1)
                .await
                .expect("drain the buffer");
            if !page.value.more {
                break;
            }
        }

        // Now break the cursor's connection underneath it, so its next fetch
        // fails for real, and check the cursor is not left registered.
        {
            use diesel::RunQueryDsl as S;
            S::execute(
                sql_query(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() \
                     AND state = 'idle in transaction' AND xact_start IS NOT NULL",
                ),
                &mut observer,
            )
            .expect("terminate the cursor's backend");
        }
        let failed = connector.fetch_cursor(cursor, 1).await;
        assert!(
            failed.is_err(),
            "a fetch on a terminated backend must fail rather than answer"
        );
        let after = connector.fetch_cursor(cursor, 1).await;
        assert!(
            matches!(after, Err(CursorError::Unknown(_))),
            "a cursor whose fetch failed must be gone, not busy or alive, got {after:?}"
        );
        // Closing what is already gone is not an error, so an abandoned read
        // cannot fail through a double close.
        connector
            .close_cursor(cursor)
            .await
            .expect("closing a gone cursor is idempotent");
    });
}

#[test]
fn async_page_reads_apply_typed_binds() {
    let db = common::pg_database();
    let url = db.url();
    let mut connection = db.connect();
    common::pg::setup_orders(&mut connection, &[(7, 1.0)]);
    let runtime = common::multi_thread_rt();
    runtime.block_on(async {
        let connector = PgAsyncDieselConnector::new(pg_async_pool(&url).await);
        let query = subql::reexec::ReadQuery::owned(
            "SELECT id, status FROM orders WHERE id = $1".to_string(),
            vec![Value::Int(7)],
        );
        let page = connector.read_page(&query, 4096, &()).await.unwrap();
        assert_eq!(page.value.rows.len(), 1);
        assert_eq!(page.value.rows[0][0], Value::Int(7));
    });
}

/// One page of an async cursor as its integer first column, with the flag
/// saying whether more rows are waiting. A tight budget, so a result of any
/// size arrives over several pages.
async fn page_of_ids(
    connector: &PgAsyncDieselConnector,
    cursor: subql::reexec::CursorId,
) -> (Vec<i64>, bool) {
    let page = connector
        .fetch_cursor(cursor, 32)
        .await
        .expect("fetch a page");
    assert_eq!(page.value.columns, ["id"]);
    let ids = page
        .value
        .rows
        .iter()
        .map(|row| match &row[0] {
            Value::Int(id) => *id,
            other => panic!("id should decode as an integer, got {other:?}"),
        })
        .collect();
    (ids, page.value.more)
}

/// Two async cursors open at once are two cursors: distinct ids and pages
/// that do not bleed into each other.
#[test]
fn two_async_cursors_open_at_once_page_independently() {
    let db = common::pg_database();
    let url = db.url();
    let mut conn = db.connect();
    // Enough rows that each cursor is paged many times, so every page but the
    // first has to resume a cursor the other one read from in between.
    let seed: Vec<(i64, f64)> = (1..=40_u32)
        .map(|id| (i64::from(id), f64::from(id)))
        .collect();
    common::pg::setup_orders(&mut conn, &seed);

    common::multi_thread_rt().block_on(async {
        let connector = PgAsyncDieselConnector::new(pg_async_pool(&url).await);
        let (ascending, descending) = open_ordered_cursors(&connector).await;
        assert_ne!(
            ascending, descending,
            "each open must hand back its own cursor id"
        );

        let (up, down, rounds) = drain_interleaved(&connector, ascending, descending).await;
        assert!(
            rounds > 1,
            "the budget must split both results, else nothing resumes, got {rounds} round(s)"
        );
        assert_eq!(
            up,
            (1..=40).collect::<Vec<_>>(),
            "the ascending cursor's rows"
        );
        assert_eq!(
            down,
            (1..=40).rev().collect::<Vec<_>>(),
            "the descending cursor's rows, unmixed with the other's"
        );
        connector
            .close_cursor(ascending)
            .await
            .expect("close ascending");
        connector
            .close_cursor(descending)
            .await
            .expect("close descending");
    });
}

/// One cursor over the ids ascending and one over them descending, so a page
/// from either says plainly which cursor answered.
async fn open_ordered_cursors(
    connector: &PgAsyncDieselConnector,
) -> (subql::reexec::CursorId, subql::reexec::CursorId) {
    let ascending = connector
        .open_cursor(
            &subql::reexec::ReadQuery::without_binds("SELECT id FROM orders ORDER BY id"),
            &(),
        )
        .await
        .expect("open the ascending cursor");
    let descending = connector
        .open_cursor(
            &subql::reexec::ReadQuery::without_binds("SELECT id FROM orders ORDER BY id DESC"),
            &(),
        )
        .await
        .expect("open the descending cursor");
    (ascending, descending)
}

/// Page both cursors to exhaustion, one page each in turn, so a shared
/// registration would show up as one cursor answering both readers. Returns
/// each cursor's ids and how many rounds it took.
async fn drain_interleaved(
    connector: &PgAsyncDieselConnector,
    ascending: subql::reexec::CursorId,
    descending: subql::reexec::CursorId,
) -> (Vec<i64>, Vec<i64>, usize) {
    let mut up = Vec::new();
    let mut down = Vec::new();
    for round in 1..=100 {
        let (ascending_page, ascending_more) = page_of_ids(connector, ascending).await;
        let (descending_page, descending_more) = page_of_ids(connector, descending).await;
        up.extend(ascending_page);
        down.extend(descending_page);
        if !ascending_more && !descending_more {
            return (up, down, round);
        }
    }
    panic!("both cursors should finish inside a hundred rounds");
}

/// A seed read declares one column kind per component, so a result of another
/// width is refused rather than zipped short. A truncated seed would hand an
/// aggregate a count without its sum.
#[test]
fn a_seed_row_of_the_wrong_width_is_refused_async_pg() {
    use subql::reexec::ScalarRowError;

    let db = common::pg_database();
    let url = db.url();

    common::multi_thread_rt().block_on(async {
        let connector = PgAsyncDieselConnector::new(pg_async_pool(&url).await);
        let refused = connector
            .execute_scalar_row(
                &subql::reexec::ReadQuery::without_binds("SELECT 1, 2"),
                &[ScalarFamily::Int],
                &(),
            )
            .await
            .expect_err("a two-column seed against one kind is refused");
        let ScalarRowError::Connector(error) = refused else {
            panic!("the refusal comes from the connector");
        };
        assert!(
            error.to_string().contains("expected 1"),
            "the refusal names the shape, got {error}"
        );

        let values = connector
            .execute_scalar_row(
                &subql::reexec::ReadQuery::without_binds("SELECT 1, 2"),
                &[ScalarFamily::Int, ScalarFamily::Int],
                &(),
            )
            .await
            .expect("a seed of the declared width reads")
            .0;
        assert_eq!(
            values,
            vec![Value::Int(1), Value::Int(2)],
            "so the check refuses a shape rather than the path"
        );
    });
}

/// An interval scalar answers `Missing`, so its re-execution escalates.
#[test]
fn an_interval_scalar_escalates_async() {
    let db = common::pg_database();
    let rt = common::multi_thread_rt();
    let connector = PgAsyncDieselConnector::new(rt.block_on(pg_async_pool(&db.url())));
    let (value, _) = rt
        .block_on(connector.execute_scalar(
            &subql::reexec::ReadQuery::without_binds("SELECT MAX(INTERVAL '1 day') AS v"),
            ScalarFamily::Interval,
            &(),
        ))
        .expect("an interval read escalates without failing");
    assert_eq!(value, Value::Missing);
}

#[cfg(feature = "executor-diesel-postgres")]
pub fn dropped_table_stops_only_its_subscription_in_one_resolve() {
    use diesel::connection::SimpleConnection;

    let database = common::pg_database();
    let mut connection = database.connect();
    let catalog = common::postgres_read_failures::prepare(&mut connection);
    common::multi_thread_rt().block_on(async {
        let mut engine = build_engine(catalog, pg_async_pool(&database.url()).await);
        let (stopped_subscription, healthy_subscription) =
            common::postgres_read_failures::register_and_queue(&mut engine);
        assert_eq!(engine.pending_read_count(), 2);
        connection
            .batch_execute("DROP TABLE dropped")
            .expect("drop table");
        let reads = engine
            .resolve_collect()
            .await
            .expect("resolve independent reads");
        common::postgres_read_failures::assert_stopped(
            &reads,
            stopped_subscription,
            healthy_subscription,
            |error| match error {
                subql::reexec::DieselAsyncError::Diesel(error) => {
                    common::postgres_read_failures::assert_undefined_table(error);
                }
                other => panic!("unexpected connector error {other:?}"),
            },
        );
        assert_eq!(engine.pending_read_count(), 0);
        assert!(engine
            .snapshot(stopped_subscription)
            .await
            .expect("stopped subscription is absent")
            .is_none());
        assert!(engine
            .snapshot(healthy_subscription)
            .await
            .expect("healthy subscription still reads")
            .is_some());
        common::postgres_read_failures::queue_reads(&mut engine);
        assert_eq!(engine.pending_read_count(), 1);
        assert!(engine
            .resolve_collect()
            .await
            .expect("resolve healthy trigger")
            .stopped
            .is_empty());
    });
}

#[cfg(feature = "executor-diesel-postgres")]
pub fn every_read_reports_the_fence_of_its_own_snapshot() {
    let db = common::pg_database();
    let url = db.url();

    let mut conn = db.connect();
    common::pg::setup_orders(&mut conn, &[(1, 5.0)]);

    let rt = common::multi_thread_rt();
    let connector = Arc::new(PgAsyncDieselConnector::new(
        rt.block_on(pg_async_pool(&url)),
    ));

    let held = Arc::clone(&connector);
    let on = rt.handle().clone();
    let sql = format!("SELECT count(*)::bigint AS v FROM orders {}", common::PARK);
    let ((value, fence), after_commit) =
        common::park_a_read(&db, &common::pg::orders_insert(2), move || {
            on.block_on(async move {
                held.execute_scalar(
                    &subql::reexec::ReadQuery::without_binds(&sql),
                    ScalarFamily::Int,
                    &(),
                )
                .await
            })
            .expect("scalar read")
        });
    assert_eq!(
        value,
        Value::Int(1),
        "the scalar read's snapshot holds one row"
    );
    assert!(
        fence.expect("a PG connector reports a fence").insert_lsn() < after_commit,
        "the scalar read's fence must sit behind the commit at {after_commit:?}"
    );

    let held = Arc::clone(&connector);
    let on = rt.handle().clone();
    let sql = format!("SELECT id FROM orders {} ORDER BY id", common::PARK);
    let (page, after_commit) = common::park_a_read(&db, &common::pg::orders_insert(3), move || {
        on.block_on(async move {
            held.read_page(&subql::reexec::ReadQuery::without_binds(&sql), 1 << 20, &())
                .await
        })
        .expect("page read")
    });
    assert_eq!(
        page.value.rows.len(),
        2,
        "the page's snapshot holds two rows"
    );
    assert!(
        page.fence
            .expect("a PG connector reports a fence")
            .insert_lsn()
            < after_commit,
        "the page read's fence must sit behind the commit at {after_commit:?}"
    );

    let held = Arc::clone(&connector);
    let on = rt.handle().clone();
    let sql = format!("SELECT count(*)::bigint AS c0 FROM orders {}", common::PARK);
    let ((values, fence), after_commit) =
        common::park_a_read(&db, &common::pg::orders_insert(4), move || {
            on.block_on(async move {
                held.execute_scalar_row(
                    &subql::reexec::ReadQuery::without_binds(&sql),
                    &[ScalarFamily::Int],
                    &(),
                )
                .await
            })
            .expect("seed read")
        });
    assert_eq!(
        values,
        vec![Value::Int(3)],
        "the seed read's snapshot holds three rows"
    );
    assert!(
        fence.expect("a PG connector reports a fence").insert_lsn() < after_commit,
        "the seed read's fence must sit behind the commit at {after_commit:?}"
    );

    let fence = rt
        .block_on(connector.read_fence(&()))
        .expect("fence read")
        .expect("a PG connector reports a fence");
    assert!(
        fence.insert_lsn() >= after_commit,
        "a fence read now sits past every commit so far"
    );
}

#[cfg(feature = "executor-diesel-postgres")]
pub fn session_setup_runs_inside_each_read_transaction_async_pg() {
    let db = common::pg_database();
    let url = db.url();

    common::multi_thread_rt().block_on(async move {
        let read_marker = "SELECT current_setting('app.marker', true) AS v";
        let setup = MarkerSetup(vec!["SET LOCAL app.marker = 'seen'".to_string()]);
        let connector: PgAsyncDieselConnector<MarkerSetup> =
            PgAsyncDieselConnector::with_session_setup(pg_async_pool(&url).await);

        let (value, _) = connector
            .execute_scalar(
                &subql::reexec::ReadQuery::without_binds(read_marker),
                ScalarFamily::String,
                &setup,
            )
            .await
            .expect("scalar read");
        assert_eq!(
            value,
            Value::String("seen".into()),
            "execute_scalar setup takes hold"
        );

        let page = connector
            .read_page(
                &subql::reexec::ReadQuery::without_binds(read_marker),
                4096,
                &setup,
            )
            .await
            .expect("page read");
        assert_eq!(
            page.value.rows[0][0],
            Value::String("seen".into()),
            "read_page setup takes hold"
        );

        let cursor = connector
            .open_cursor(
                &subql::reexec::ReadQuery::without_binds(read_marker),
                &setup,
            )
            .await
            .expect("open cursor");
        let page = connector.fetch_cursor(cursor, 4096).await.expect("fetch");
        assert_eq!(
            page.value.rows[0][0],
            Value::String("seen".into()),
            "the cursor's held transaction ran the setup before the DECLARE"
        );
        connector.close_cursor(cursor).await.expect("close");

        let plain = PgAsyncDieselConnector::new(pg_async_pool(&url).await);
        let (value, _) = plain
            .execute_scalar(
                &subql::reexec::ReadQuery::without_binds(read_marker),
                ScalarFamily::String,
                &(),
            )
            .await
            .expect("scalar read");
        assert_eq!(value, Value::Null, "an empty setup leaves the marker unset");
    });
}

#[cfg(feature = "executor-diesel-postgres")]
pub fn each_async_read_runs_read_only_at_repeatable_read() {
    let db = common::pg_database();
    let url = db.url();

    let mut conn = db.connect();
    common::pg::setup_orders(&mut conn, &[(1, 5.0)]);
    sql_query("CREATE SEQUENCE probe_seq")
        .execute(&mut conn)
        .expect("create the sequence");

    common::multi_thread_rt().block_on(async {
        let connector = PgAsyncDieselConnector::new(pg_async_pool(&url).await);
        assert_eq!(
            setting(&connector, "transaction_isolation").await,
            Value::String("repeatable read".into())
        );
        assert_eq!(
            setting(&connector, "transaction_read_only").await,
            Value::String("on".into())
        );

        assert_eq!(
            cursor_settings(&connector).await,
            vec![
                Value::String("repeatable read".into()),
                Value::String("on".into())
            ],
            "the cursor pages one repeatable-read snapshot that refuses writes"
        );

        let cursor = connector
            .open_cursor(
                &subql::reexec::ReadQuery::without_binds("SELECT nextval('probe_seq') AS n"),
                &(),
            )
            .await
            .expect("the declaration itself is accepted");
        let refused = connector
            .fetch_cursor(cursor, 4096)
            .await
            .expect_err("advancing a sequence inside the read snapshot is refused");
        assert!(
            refused.to_string().contains("read-only transaction"),
            "refused for being read-only rather than for any other reason, got {refused}"
        );
    });
}

#[cfg(feature = "executor-diesel-postgres")]
pub fn a_captured_query_snapshots_its_rows_on_either_tier_async() {
    let db = common::pg_database();
    let url = db.url();

    let mut conn_setup = db.connect();
    let seed: Vec<(i64, f64)> = (1..=12_u32)
        .map(|id| (i64::from(id), f64::from(id)))
        .collect();
    common::pg::setup_orders(&mut conn_setup, &seed);

    sql_query("UPDATE orders SET status = 'void' WHERE id = 7")
        .execute(&mut conn_setup)
        .expect("take one row out of the answer");

    common::multi_thread_rt().block_on(async move {
        let pool = pg_async_pool(&url).await;

        let mut engine = build_engine(db.read(), pool).with_max_page_bytes(1);

        let keyed = register_captured(
            &mut engine,
            1u64,
            "SELECT * FROM orders WHERE lower(status) = 'paid'",
            true,
        );

        let whole = register_captured(
            &mut engine,
            2u64,
            "SELECT DISTINCT * FROM orders WHERE lower(status) = 'paid'",
            false,
        );

        let expected: Vec<i64> = (1..=12_i64).filter(|id| *id != 7).collect();
        for (subscription_id, tier) in [(keyed, "keyed"), (whole, "whole re-read")] {
            let snapshot = engine
                .snapshot(subscription_id)
                .await
                .expect("snapshot reads")
                .expect("the query exists");
            match snapshot {
                SnapshotResult::Rows {
                    columns,
                    rows,
                    fence,
                } => {
                    assert_eq!(columns, vec!["id", "price", "quantity", "status"]);
                    let mut ids: Vec<i64> = rows
                        .iter()
                        .map(|row| match row[0] {
                            Value::Int(id) => id,
                            ref other => panic!("id should decode as an integer, got {other:?}"),
                        })
                        .collect();
                    ids.sort_unstable();
                    assert_eq!(
                        ids, expected,
                        "the {tier} tier must snapshot every matching row and only those"
                    );
                    assert!(
                        fence.is_some(),
                        "the {tier} tier's starting rows are anchored to a fence, \
                         which is what lets a consumer judge changes against the read"
                    );
                }
                other => panic!("the {tier} tier must snapshot as rows, got {other:?}"),
            }
        }
    });
}

#[cfg(feature = "executor-diesel-postgres")]
pub fn every_scalar_family_reads_as_its_row_cell_async() {
    use diesel::connection::SimpleConnection as _;

    let db = common::pg_database();
    db.connect()
        .batch_execute(common::pg::FAMILY_CELLS)
        .expect("family cells");
    let rt = common::multi_thread_rt();
    let connector = PgAsyncDieselConnector::new(rt.block_on(pg_async_pool(&db.url())));
    common::reexec::assert_scalars_match_rows(
        &common::pg::FAMILY_SCALARS,
        |query, family| {
            rt.block_on(connector.execute_scalar(query, family, &()))
                .map(|(value, _)| value)
        },
        |query| {
            rt.block_on(connector.read_page(query, 1 << 20, &()))
                .map(|page| page.value.rows)
        },
    );
    execute_scalar_row_decodes_integer_aggregate_seed_async();
}

#[cfg(feature = "executor-diesel-postgres")]
fn execute_scalar_row_decodes_integer_aggregate_seed_async() {
    let pg_db = common::pg_database();
    let url = pg_db.url();

    let mut setup = pg_db.connect();
    sql_query("CREATE TABLE nums (id INT PRIMARY KEY, amount INT)")
        .execute(&mut setup)
        .expect("CREATE TABLE nums");
    for (id, amount) in [(1, 2), (2, 4), (3, 6)] {
        sql_query(format!(
            "INSERT INTO nums (id, amount) VALUES ({id}, {amount})"
        ))
        .execute(&mut setup)
        .expect("seed insert");
    }

    let db = pg_db.read();
    let mut engine = SubscriptionEngine::<PgChangeEvent, DefaultIds>::new(db);
    let bundle = engine
        .register(SubscriptionRequest::<DefaultIds, Pg18>::new(
            1u64,
            "SELECT VAR_POP(amount) FROM nums",
        ))
        .expect("register aggregate")
        .served()
        .expect("the engine maintains this one in process")
        .aggregate_bootstrap
        .clone()
        .expect("aggregate carries a bootstrap");

    common::multi_thread_rt().block_on(async move {
        let pool = pg_async_pool(&url).await;
        let connector = PgAsyncDieselConnector::new(pool);
        let (row, checkpoint) = connector
            .execute_scalar_row(&bundle.query.as_read_query(), &bundle.kinds, &())
            .await
            .expect("execute_scalar_row");

        assert_eq!(row, vec![Value::Int(12), Value::Float(8.0), Value::Int(3)]);
        assert!(checkpoint.is_some());
    });
}

#[cfg(feature = "executor-diesel-postgres")]
fn register_captured(engine: &mut Engine, consumer: u64, sql: &str, keyed: bool) -> u64 {
    match engine
        .register(
            SubscriptionRequest::<DefaultIds, Pg18>::new(consumer, sql),
            (),
        )
        .expect("captured registration")
    {
        Registered {
            subscription_id,
            tier: Tier::KeyedRows { .. },
            ..
        } if keyed => subscription_id,
        Registered {
            subscription_id,
            tier: Tier::WholeRows { .. },
            ..
        } if !keyed => subscription_id,
        other => panic!("expected a capture on the other tier, got {other:?}"),
    }
}

#[cfg(feature = "executor-diesel-postgres")]
async fn setting(connector: &PgAsyncDieselConnector, name: &str) -> Value<Postgres> {
    let (value, _) = connector
        .execute_scalar(
            &subql::reexec::ReadQuery::owned(
                format!("SELECT current_setting('{name}') AS v"),
                Vec::new(),
            ),
            ScalarFamily::String,
            &(),
        )
        .await
        .expect("scalar read");
    value
}

#[cfg(feature = "executor-diesel-postgres")]
async fn cursor_settings(connector: &PgAsyncDieselConnector) -> Vec<Value<Postgres>> {
    let cursor = connector
        .open_cursor(
            &subql::reexec::ReadQuery::without_binds(
                "SELECT current_setting('transaction_isolation') AS iso, \
                 current_setting('transaction_read_only') AS ro",
            ),
            &(),
        )
        .await
        .expect("open the observing cursor");
    let page = connector
        .fetch_cursor(cursor, 4096)
        .await
        .expect("fetch the settings");
    connector.close_cursor(cursor).await.expect("close");
    page.value.rows[0].clone()
}

#[cfg(feature = "executor-diesel-postgres")]
struct MarkerSetup(Vec<String>);

#[cfg(feature = "executor-diesel-postgres")]
impl SessionSetup for MarkerSetup {
    fn setup_statements(&self) -> &[String] {
        &self.0
    }
}
