//! Missing CDC cells report an unanswered predicate.

#![allow(clippy::unwrap_used)]

// Only the streaming test reads a live slot, so only it needs the
// container helpers and the event trait in scope.
#[cfg(feature = "pg-streaming")]
use crate::common;
use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
#[cfg(feature = "pg-streaming")]
use subql::backend::CdcEvent;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{catalog_helpers, DefaultIds, SubscriptionEngine, SubscriptionRequest};

const DDL: &str = "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, tag TEXT)";

type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

fn engine() -> (Engine, subql::TableId) {
    let db = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("DDL parses");
    let table =
        catalog_helpers::table_id::<Postgres, _>(&db, "docs").expect("docs is in the catalog");
    (SubscriptionEngine::new(db), table)
}

/// Arithmetic over an absent cell is absent too, since the cell may hold
/// any value, so a null test over it is unanswered as over the bare cell.
/// Arithmetic with a `NULL` operand is `NULL` whatever the cell holds, and
/// answers.
#[test]
fn arithmetic_over_a_missing_cell_leaves_a_null_test_unanswered() {
    for (predicate, answered) in [
        ("(n + 0) IS NULL", None),
        ("(- n) IS NOT NULL", None),
        ("(n * 2) IS DISTINCT FROM NULL", None),
        ("(n / 0) IS NULL", None),
        ("(n % 3) IS NOT NULL", None),
        ("(NULL + n) IS NULL", Some(true)),
        ("(- (n - NULL)) IS NOT NULL", Some(false)),
    ] {
        let db = ParserDB::parse(
            &PostgreSqlDialect {},
            "CREATE TABLE nums (id INT PRIMARY KEY, n INT)",
        )
        .expect("DDL parses");
        let table =
            catalog_helpers::table_id::<Postgres, _>(&db, "nums").expect("nums is in the catalog");
        let mut engine: Engine = SubscriptionEngine::new(db);
        let registered = engine
            .register(SubscriptionRequest::new(
                1u64,
                format!("SELECT * FROM nums WHERE {predicate}"),
            ))
            .expect("the predicate registers");
        assert_eq!(registered.not_served_because, None, "{predicate} is served");
        let notifications = engine
            .consumers(&TestEvent::insert(
                table,
                vec![Value::Int(1), Value::Missing],
            ))
            .expect("dispatch succeeds");
        let unanswered = notifications
            .unanswered()
            .iter()
            .map(|entry| entry.column)
            .collect::<Vec<_>>();
        match answered {
            None => {
                assert_eq!(unanswered, vec![1], "{predicate} names the absent cell");
                assert!(notifications.inserted().is_empty(), "{predicate}");
            }
            Some(selected) => {
                assert!(unanswered.is_empty(), "{predicate} answers");
                assert_eq!(
                    !notifications.inserted().is_empty(),
                    selected,
                    "{predicate}"
                );
            }
        }
    }
}

/// Only a subscription whose predicate actually reads the absent cell is
/// reported. One reading another column is answered as usual, which is the
/// same per-subscription precision the arithmetic failures have.
#[test]
fn only_the_subscription_that_reads_the_absent_cell_is_reported() {
    let (mut engine, table) = engine();
    let reads_body = engine
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT * FROM docs WHERE body = 'keep'",
        ))
        .expect("registers")
        .subscription_id;
    engine
        .register(SubscriptionRequest::new(
            2u64,
            "SELECT * FROM docs WHERE tag = 't'",
        ))
        .expect("registers");

    let notifications = engine
        .consumers(&TestEvent::insert(
            table,
            vec![Value::Int(1), Value::Missing, Value::String("t".into())],
        ))
        .expect("dispatch succeeds");

    assert_eq!(
        notifications.inserted(),
        &[2],
        "the subscription reading a present cell is answered"
    );
    assert_eq!(
        notifications
            .unanswered()
            .iter()
            .map(|entry| entry.subscription_id)
            .collect::<Vec<_>>(),
        vec![reads_body],
        "and only the one reading the absent cell is reported"
    );
}

/// A membership term's columns are read outside the VM, so an absent one is
/// invisible to the VM's own record of it and has to be carried separately.
/// The term cannot say who the row admits, the predicate is unknown, and
/// the subscription is reported rather than silently dropped.
#[cfg(feature = "membership-term")]
#[test]
fn an_absent_membership_term_column_is_reported() {
    use subql::testing::deployment;

    const DDL_TERM: &str = "CREATE TABLE projects(id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE project_members(project_id INTEGER REFERENCES projects(id), \
         user_id TEXT, PRIMARY KEY(project_id, user_id));
         CREATE TABLE notes(id INTEGER PRIMARY KEY, project_id INTEGER, title TEXT);";
    const TERM: &str = "SELECT * FROM notes WHERE project_id IN \
         (SELECT project_id FROM project_members \
          WHERE user_id = current_setting('app.user_id', true))";

    let db = deployment::db(DDL_TERM);
    let notes =
        catalog_helpers::table_id::<Postgres, _>(&db, "notes").expect("notes is in the catalog");
    let project_id = catalog_helpers::column_id::<Postgres, _>(&db, notes, "project_id")
        .expect("project_id resolves");
    let mut engine: Engine = SubscriptionEngine::new(db).with_deployment(deployment::callers());
    let subscription = engine
        .register(
            SubscriptionRequest::new(1u64, TERM)
                .subscriber(Value::String("alice".into()))
                .term_values(
                    vec!["project_id"],
                    vec![(Value::String("alice".into()), vec![Value::Int(7)])],
                ),
        )
        .expect("the term registers")
        .subscription_id;

    // The event does not carry `project_id`, which is the term's own column.
    let notifications = engine
        .consumers(&TestEvent::insert(
            notes,
            vec![Value::Int(1), Value::Missing, Value::String("t".into())],
        ))
        .expect("dispatch succeeds");

    assert_eq!(
        notifications
            .unanswered()
            .iter()
            .map(|entry| (entry.subscription_id, entry.column))
            .collect::<Vec<_>>(),
        vec![(subscription, project_id)],
        "the term cannot say who the row admits, so the answer is missing"
    );
    assert_eq!(notifications.inserted(), &[] as &[u64]);
}

/// The production case, end to end on a real server: PostgreSQL omits an
/// unchanged TOASTed column from a logical replication message, so a
/// subscription whose predicate reads that column must be reported rather
/// than silently not notified.
///
/// `REPLICA IDENTITY FULL` is set deliberately. It is the strongest
/// identity available and still does not restore the column, which is why
/// the replica-identity audit cannot cover this case.
// The only test here that reads off a replication slot, so it is the only
// one that needs the streaming source compiled in.
#[cfg(feature = "pg-streaming")]
#[test]
#[ignore = "requires Docker; run with --ignored"]
fn unchanged_toast_does_not_drop_a_subscription() {
    use diesel::{sql_query, RunQueryDsl};
    use subql::{CdcSource, PgStreamingCdcSource, PgStreamingConfig};

    common::assert_docker_available();
    let db = common::pg_database();
    let mut setup = db.connect();
    let mut dml = db.connect();
    sql_query("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, tag TEXT)")
        .execute(&mut setup)
        .expect("create table");
    // REPLICA IDENTITY FULL is the strongest setting; omission below is not an identity gap.
    sql_query("ALTER TABLE docs REPLICA IDENTITY FULL")
        .execute(&mut setup)
        .expect("REPLICA IDENTITY FULL");
    // EXTERNAL storage bypasses compression so the value goes to TOAST rather than inline.
    sql_query("ALTER TABLE docs ALTER COLUMN body SET STORAGE EXTERNAL")
        .execute(&mut setup)
        .expect("external storage");

    let publication = "subql_toast_pub";
    common::create_publication(&mut setup, publication, "docs");
    let slot = db.slot("subql_toast_slot");
    common::create_pgoutput_slot(&mut setup, &slot);

    // Past the ~2 KiB TOAST threshold so the value is stored out of line.
    let body = "x".repeat(3_000);
    sql_query("INSERT INTO docs VALUES (1, repeat('x', 3000), 'before')")
        .execute(&mut dml)
        .expect("insert the toasted row");

    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("DDL parses");
    let table =
        catalog_helpers::table_id::<Postgres, _>(&catalog, "docs").expect("docs is cataloged");
    let column = catalog_helpers::column_id::<Postgres, _>(&catalog, table, "body")
        .expect("body is cataloged");
    let config = PgStreamingConfig::new(db.url(), &slot, publication);

    let mut engine: SubscriptionEngine<_, DefaultIds, ParserDB> =
        SubscriptionEngine::new(ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap());
    let registered = engine
        .register(SubscriptionRequest::new(
            1u64,
            // Matches the stored row, so before this fix the omission was a silent no-match.
            format!("SELECT * FROM docs WHERE body = '{body}'"),
        ))
        .expect("the predicate registers in process");
    assert!(
        registered.served().is_some(),
        "the predicate is served in process, which is what makes the omission observable"
    );

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build runtime")
        .block_on(async move {
            let mut source = PgStreamingCdcSource::connect(config, catalog)
                .await
                .expect("connect to the slot");

            // UPDATE touches tag only so body is unchanged and PostgreSQL omits it.
            sql_query("UPDATE docs SET tag = 'after' WHERE id = 1")
                .execute(&mut dml)
                .expect("update the unrelated column");

            let mut update = None;
            while update.is_none() {
                let item =
                    tokio::time::timeout(core::time::Duration::from_secs(30), source.next_item())
                        .await
                        .expect("next_item timed out")
                        .expect("next_item failed")
                        .expect("the slot closed before the update arrived");
                if let Some(event) = item.into_event() {
                    if event.kind() == subql::EventKind::Update {
                        update = Some(event);
                    }
                }
            }
            let update = update.expect("the update arrived");

            let notifications = engine.consumers(&update).expect("dispatch succeeds");
            assert!(
                notifications.updated().is_empty() && notifications.inserted().is_empty(),
                "the predicate cannot be answered, so nothing is notified"
            );
            let unanswered = notifications.unanswered();
            assert_eq!(
                unanswered.len(),
                1,
                "the one subscription reading the omitted column is reported, got {unanswered:?}"
            );
            assert_eq!(unanswered[0].subscription_id, registered.subscription_id);
            assert_eq!(
                unanswered[0].column, column,
                "the report names the column the stream did not carry"
            );
        });
}
