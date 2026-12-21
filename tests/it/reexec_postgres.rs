//! PostgreSQL re-execution and snapshot fences.
#![allow(clippy::unwrap_used)]

use crate::common;

use diesel::{sql_query, Connection, PgConnection, RunQueryDsl};
use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::reexec::{AutoResolvingEngine, Connector, PgDieselConnector, SessionSetup, SyncMode};
use subql::{DefaultIds, SubscriptionEngine, SubscriptionRequest};

#[test]
fn dropped_table_stops_only_its_subscription_in_one_resolve() {
    let database = common::pg_database();
    common::postgres_read_failures::dropped_table(
        PgDieselConnector::new(database.connect()),
        database.connect(),
        common::postgres_read_failures::assert_undefined_table,
    );
    #[cfg(feature = "executor-diesel-async-postgres")]
    super::reexec_postgres_async::dropped_table_stops_only_its_subscription_in_one_resolve();
}

/// A re-read names the catalog's columns, so a column the server adds under
/// it cannot widen the rows the re-read delivers.
#[test]
fn a_reread_names_the_catalogs_columns_not_a_wildcard() {
    use subql::testing::TestEvent;

    let db = common::pg_database();
    let mut setup = db.connect();
    sql_query(r#"CREATE TABLE quoted ("OrderId" INT PRIMARY KEY, status TEXT)"#)
        .execute(&mut setup)
        .expect("create");
    sql_query("INSERT INTO quoted VALUES (1, 'paid'), (2, 'void')")
        .execute(&mut setup)
        .expect("seed");

    let cat = db.read();
    let table = subql::catalog_helpers::table_id::<Postgres>(&cat, "quoted").expect("quoted");
    let inner = SubscriptionEngine::<TestEvent<Pg18>, DefaultIds>::new(cat);
    let mut engine =
        AutoResolvingEngine::new(inner, SyncMode(PgDieselConnector::new(db.connect())));
    engine
        .register(
            SubscriptionRequest::<DefaultIds, Pg18>::new(
                1u64,
                "SELECT * FROM quoted WHERE lower(status) = 'paid'",
            ),
            (),
        )
        .expect("captured");

    // A schema change under the server, after the catalog was built.
    sql_query("ALTER TABLE quoted ADD COLUMN extra TEXT")
        .execute(&mut setup)
        .expect("add a column the catalog lacks");

    let event = TestEvent::<Pg18>::update(
        table,
        vec![Value::Int(1), Value::String("paid".into())],
        vec![Value::Int(1), Value::String("paid".into())],
    )
    .with_pk_columns([0u16]);
    let settled = engine
        .apply(&event)
        .expect("apply dispatch")
        .resolve_collect();
    let notifications = settled.reads.expect("the re-read resolves");

    assert_eq!(notifications.row_deltas.len(), 1);
    assert_eq!(notifications.row_deltas[0].key, vec![Value::Int(1)]);
    assert!(
        notifications.row_deltas[0].row.is_some(),
        "the row still matches, so it arrives as itself"
    );
    assert_eq!(
        notifications.row_deltas[0].row.as_ref().map(Vec::len),
        Some(2),
        "the re-read returns the catalog's width, not the server's: {:?}",
        notifications.row_deltas[0].row
    );
    assert_eq!(
        notifications.row_deltas[0].columns.as_ref(),
        std::sync::Arc::from_iter(["OrderId".to_string(), "status".to_string()]).as_ref(),
        "the re-read names the catalog's columns"
    );
}

/// Every read reports the fence of its own snapshot.
///
/// The contract a caller judges changes against: a change the snapshot
/// holds is dropped, one it missed is applied. An advisory lock parks each
/// read inside its own snapshot, a commit lands while it waits, and the
/// fence read inside that parked transaction has to sit behind that
/// commit. The row count is asserted too, because a read that somehow saw
/// the commit would make the LSN comparison meaningless.
///
/// A connector each, because this one owns its connection outright and a
/// parked read holds it for the length of the park.
#[test]
fn every_read_reports_the_fence_of_its_own_snapshot() {
    let db = common::pg_database();
    let mut conn = db.connect();
    common::pg::setup_orders(&mut conn, &[(1, 5.0)]);

    let sql = format!("SELECT count(*)::bigint AS v FROM orders {}", common::PARK);
    let url = db.url();
    let ((value, fence), after_commit) =
        common::park_a_read(&db, &common::pg::orders_insert(2), move || {
            PgDieselConnector::new(PgConnection::establish(&url).expect("pg connection"))
                .execute_scalar(
                    &subql::reexec::ReadQuery::without_binds(&sql),
                    ScalarFamily::Int,
                    &(),
                )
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

    let sql = format!("SELECT id FROM orders {} ORDER BY id", common::PARK);
    let url = db.url();
    let (page, after_commit) = common::park_a_read(&db, &common::pg::orders_insert(3), move || {
        PgDieselConnector::new(PgConnection::establish(&url).expect("pg connection"))
            .read_page(&subql::reexec::ReadQuery::without_binds(&sql), 1 << 20, &())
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

    let sql = format!("SELECT count(*)::bigint AS c0 FROM orders {}", common::PARK);
    let url = db.url();
    let ((values, fence), after_commit) =
        common::park_a_read(&db, &common::pg::orders_insert(4), move || {
            PgDieselConnector::new(PgConnection::establish(&url).expect("pg connection"))
                .execute_scalar_row(
                    &subql::reexec::ReadQuery::without_binds(&sql),
                    &[ScalarFamily::Int],
                    &(),
                )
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

    let fence = PgDieselConnector::new(PgConnection::establish(&db.url()).expect("pg connection"))
        .read_fence(&())
        .expect("fence read")
        .expect("a PG connector reports a fence");
    assert!(
        fence.insert_lsn() >= after_commit,
        "a fence read now sits past every commit so far"
    );
    #[cfg(feature = "executor-diesel-async-postgres")]
    super::reexec_postgres_async::every_read_reports_the_fence_of_its_own_snapshot();
}

/// A borrowed-list session setup, mirroring what a caller builds per read.
struct MarkerSetup(Vec<String>);

impl SessionSetup for MarkerSetup {
    fn setup_statements(&self) -> &[String] {
        &self.0
    }
}

/// The session-setup seam runs its statements inside each read's transaction on
/// the single-connection `PgDieselConnector`. `SET LOCAL` takes hold only for
/// the transaction that runs it, so a read that sees the value proves the setup
/// ran in that read's own transaction.
#[test]
fn session_setup_runs_inside_each_read_transaction_sync_pg() {
    let db = common::pg_database();

    let read_marker = "SELECT current_setting('app.marker', true) AS v";
    let setup = MarkerSetup(vec!["SET LOCAL app.marker = 'seen'".to_string()]);
    let connector: PgDieselConnector<MarkerSetup> =
        PgDieselConnector::with_session_setup(db.connect());

    let (value, _) = connector
        .execute_scalar(
            &subql::reexec::ReadQuery::without_binds(read_marker),
            ScalarFamily::String,
            &setup,
        )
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
        .expect("page read");
    assert_eq!(
        page.value.rows[0][0],
        Value::String("seen".into()),
        "read_page setup takes hold"
    );

    let plain = PgDieselConnector::new(db.connect());
    let (value, _) = plain
        .execute_scalar(
            &subql::reexec::ReadQuery::without_binds(read_marker),
            ScalarFamily::String,
            &(),
        )
        .expect("scalar read");
    assert_eq!(value, Value::Null, "an empty setup leaves the marker unset");
    #[cfg(feature = "executor-diesel-async-postgres")]
    super::reexec_postgres_async::session_setup_runs_inside_each_read_transaction_async_pg();
}

/// Every connector read runs under the mode `PG_READ_SNAPSHOT` names, which
/// the read's own SQL can observe: a repeatable-read snapshot that refuses
/// writes.
#[test]
fn each_read_runs_read_only_at_repeatable_read() {
    let db = common::pg_database();
    let mut conn = db.connect();
    common::pg::setup_orders(&mut conn, &[(1, 5.0)]);

    let connector = PgDieselConnector::new(db.connect());
    let (isolation, _) = connector
        .execute_scalar(
            &subql::reexec::ReadQuery::without_binds(
                "SELECT current_setting('transaction_isolation') AS v",
            ),
            ScalarFamily::String,
            &(),
        )
        .expect("scalar read");
    assert_eq!(isolation, Value::String("repeatable read".into()));

    let (read_only, _) = connector
        .execute_scalar(
            &subql::reexec::ReadQuery::without_binds(
                "SELECT current_setting('transaction_read_only') AS v",
            ),
            ScalarFamily::String,
            &(),
        )
        .expect("scalar read");
    assert_eq!(read_only, Value::String("on".into()));

    let refused = connector
        .execute_scalar(
            &subql::reexec::ReadQuery::without_binds(
                "WITH wrote AS (INSERT INTO orders (id, price, quantity, status) \
                 VALUES (99, 1.0, 1, 'paid') RETURNING id) \
                 SELECT 'wrote' AS v FROM wrote LIMIT 1",
            ),
            ScalarFamily::String,
            &(),
        )
        .expect_err("a write inside the read snapshot is refused");
    assert!(
        refused.to_string().contains("read-only transaction"),
        "refused for being read-only rather than for any other reason, got {refused}"
    );
    #[cfg(feature = "executor-diesel-async-postgres")]
    super::reexec_postgres_async::each_async_read_runs_read_only_at_repeatable_read();
}

/// The sync connector's cursor streams one snapshot. Every row comes once
/// across pages under the byte budget, the last page says so, and a row
/// committed after the cursor opened is not in it. Closing ends the
/// transaction, so the connector reads again afterwards, and a closed
/// cursor is unknown.
#[test]
fn a_sync_cursor_pages_one_snapshot_of_a_keyless_result() {
    use subql::reexec::{CursorError, ReadQuery};

    let db = common::pg_database();
    let mut conn_setup = db.connect();
    let seed: Vec<(i64, f64)> = (1..=40_u32)
        .map(|id| (i64::from(id), f64::from(id)))
        .collect();
    common::pg::setup_orders(&mut conn_setup, &seed);

    let connector = PgDieselConnector::new(db.connect());
    let cursor = connector
        .open_cursor(
            &ReadQuery::owned(
                "SELECT DISTINCT id, status FROM orders WHERE id > $1 ORDER BY id".to_string(),
                vec![Value::Int(0)],
            ),
            &(),
        )
        .expect("open cursor");
    sql_query("INSERT INTO orders (id, price, quantity, status) VALUES (999, 1.0, 1, 'late')")
        .execute(&mut conn_setup)
        .expect("concurrent insert");

    let mut ids = Vec::new();
    let mut pages = 0;
    let mut first_fence = None;
    loop {
        let page = connector.fetch_cursor(cursor, 96).expect("fetch page");
        pages += 1;
        let fence = page
            .fence
            .clone()
            .expect("a cursor's pages carry its fence");
        assert_eq!(
            *first_fence.get_or_insert_with(|| fence.clone()),
            fence,
            "every page reports the one snapshot's fence"
        );
        assert_eq!(page.value.columns, vec!["id", "status"]);
        for row in &page.value.rows {
            let Value::Int(id) = row[0] else {
                panic!("id decodes as an integer, got {:?}", row[0]);
            };
            ids.push(id);
        }
        if !page.value.more {
            break;
        }
        assert!(pages < 100, "the cursor finishes");
    }
    assert!(pages > 1, "a 96-byte budget splits forty rows");
    assert_eq!(ids, (1..=40).collect::<Vec<i64>>());
    connector.close_cursor(cursor).expect("close");
    assert!(matches!(
        connector.fetch_cursor(cursor, 96),
        Err(CursorError::Unknown(id)) if id == cursor
    ));
    let (value, _) = connector
        .execute_scalar(
            &ReadQuery::without_binds("SELECT COUNT(*) AS v FROM orders"),
            ScalarFamily::Int,
            &(),
        )
        .expect("a read after the cursor closed");
    assert_eq!(
        value,
        Value::Int(41),
        "the closed cursor's snapshot is gone"
    );
    #[cfg(feature = "executor-diesel-async-postgres")]
    super::reexec_postgres_async::a_captured_query_snapshots_its_rows_on_either_tier_async();
}

/// A scalar re-read answers each family in that family, as the row path
/// decodes the same cell, whatever its binary send form is.
#[test]
fn every_scalar_family_reads_as_its_row_cell() {
    use diesel::connection::SimpleConnection as _;
    let db = common::pg_database();
    db.connect()
        .batch_execute(common::pg::FAMILY_CELLS)
        .expect("family cells");
    let connector = PgDieselConnector::new(db.connect());
    common::reexec::assert_scalars_match_rows(
        &common::pg::FAMILY_SCALARS,
        |query, family| {
            connector
                .execute_scalar(query, family, &())
                .map(|(value, _)| value)
        },
        |query| {
            connector
                .read_page(query, 1 << 20, &())
                .map(|page| page.value.rows)
        },
    );
    #[cfg(feature = "executor-diesel-async-postgres")]
    super::reexec_postgres_async::every_scalar_family_reads_as_its_row_cell_async();
}
