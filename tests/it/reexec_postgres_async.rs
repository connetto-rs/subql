//! PostgreSQL asynchronous re-execution and cursor reads.
#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::{sql_query, PgConnection, RunQueryDsl};
use diesel_async::pooled_connection::bb8::Pool;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::AsyncPgConnection;
use sql_traits::structs::ParserDB;
use subql::backend::{ScalarFamily, Value};
use subql::reexec::{AsyncConnector, AsyncMode, AutoResolvingEngine, PgAsyncDieselConnector};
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
const IDLE_IN_TXN: &str =
    "SELECT count(*) AS n FROM pg_stat_activity WHERE datname = current_database() \
     AND state = 'idle in transaction' AND xact_start IS NOT NULL";

/// Poll a future exactly once with a waker that does nothing.
fn poll_once<F: core::future::Future>(fut: &mut core::pin::Pin<Box<F>>) -> bool {
    let waker = std::task::Waker::noop();
    let mut cx = core::task::Context::from_waker(waker);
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

type Engine =
    AutoResolvingEngine<PgChangeEvent, DefaultIds, ParserDB, AsyncMode<PgAsyncDieselConnector>>;

/// Build a `bb8` pool over `AsyncPgConnection` for the database at `url`.
async fn pg_async_pool(url: &str) -> Pool<AsyncPgConnection> {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    Pool::builder()
        .build(manager)
        .await
        .expect("build async pg pool")
}

fn build_engine(catalog: ParserDB, pool: Pool<AsyncPgConnection>) -> Engine {
    let inner = SubscriptionEngine::<PgChangeEvent, DefaultIds, ParserDB>::new(catalog);
    AutoResolvingEngine::new(inner, AsyncMode::new(PgAsyncDieselConnector::new(pool)))
}

#[test]
#[ignore = "requires Docker; run with --ignored"]
fn exhausted_pool_keeps_reads_queued_until_connection_returns() {
    common::assert_docker_available();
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
#[ignore = "requires docker"]
fn a_cancelled_read_does_not_hand_its_transaction_to_the_next_caller() {
    common::assert_docker_available();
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
            tokio::time::sleep(core::time::Duration::from_secs(30)).await;
            connector.close_cursor(cursor).await.expect("close");
        };
        tokio::select! {
            () = cancelled => panic!("the read was supposed to be cancelled"),
            () = tokio::time::sleep(core::time::Duration::from_millis(400)) => {}
        }

        // The cursor is still registered, holding its connection: nothing ran.
        // Dropping the connector is what releases it, exactly as dropping the
        // engine would.
        drop(connector);
        tokio::time::sleep(core::time::Duration::from_millis(500)).await;

        assert_eq!(
            count(&mut observer, IDLE_IN_TXN),
            0,
            "a cancelled read must leave no transaction open"
        );

        // And the pool is still usable, with a session that carries nothing.
        let mut next = pool.get().await.expect("pool still serves");
        diesel_async::RunQueryDsl::execute(
            sql_query("INSERT INTO orders (id, price, quantity, status) VALUES (99, 1.0, 1, 'x')"),
            &mut next,
        )
        .await
        .expect("insert on the next checkout");
        drop(next);
        tokio::time::sleep(core::time::Duration::from_millis(300)).await;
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

/// A cursor is serial, and the two ways a fetch can find it unavailable are
/// different things the caller needs told apart.
///
/// A concurrent fetch must say the cursor is busy, not that it does not exist,
/// or a caller goes looking for a close it never made. A fetch that fails
/// leaves the cursor's server-side state unknown, so it is dropped rather than
/// re-registered, and the next fetch must say it is gone.
#[test]
#[ignore = "requires docker"]
fn a_busy_cursor_and_a_broken_one_report_differently() {
    use subql::reexec::CursorError;

    common::assert_docker_available();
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
#[ignore = "requires Docker"]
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
#[ignore = "requires Docker"]
fn two_async_cursors_open_at_once_page_independently() {
    common::assert_docker_available();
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
#[ignore = "requires Docker"]
fn a_seed_row_of_the_wrong_width_is_refused_async_pg() {
    use subql::reexec::ScalarRowError;

    common::assert_docker_available();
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
#[ignore = "requires Docker; run with --ignored"]
fn an_interval_scalar_escalates_async() {
    common::assert_docker_available();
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
