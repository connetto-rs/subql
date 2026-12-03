//! `LocalPolicy` and `PostgresPolicy` judged against what PostgreSQL itself
//! returns for the same role, settings and rows.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use diesel::connection::SimpleConnection;
use diesel::sql_types::Text;
use diesel::{Connection, PgConnection, QueryDsl, QueryResult, RunQueryDsl};
use diesel_async::pooled_connection::bb8::Pool;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::AsyncPgConnection;
use sql_traits::structs::{Deployment, ParserDB, SessionSetting, SettingValue};
use sqlparser::ast::DataType;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, Value};
use subql::rlsish::Request;
use subql::testing::TestEvent;
use subql::visibility::{EventRow, LocalPolicy, PostgresPolicy, Verdict, VisibilityPolicy};
use subql::{catalog_helpers, TableId};

use crate::common;

diesel::table! {
    docs (id) {
        id -> Integer,
        owner -> Text,
        team_id -> Integer,
        title -> Text,
    }
}

diesel::table! {
    notes (id) {
        id -> Integer,
        owner -> Text,
        body -> Text,
    }
}

const USERS: [&str; 3] = ["alice", "bob", "carol"];

/// `docs_team` reads another table, which only the loop-back answers, and
/// `notes_even` takes `%`, which no visibility shape models.
fn schema(role: &str) -> String {
    format!(
        "CREATE ROLE {role};
         CREATE TABLE team_members(team_id INT, user_id TEXT, PRIMARY KEY (team_id, user_id));
         CREATE TABLE docs(id INT PRIMARY KEY, owner TEXT NOT NULL, team_id INT NOT NULL, title TEXT NOT NULL);
         CREATE TABLE notes(id INT PRIMARY KEY, owner TEXT NOT NULL, body TEXT NOT NULL);
         GRANT SELECT ON team_members, docs, notes TO {role};
         ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
         ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
         CREATE POLICY docs_own ON docs FOR SELECT
           USING (owner = current_setting('app.user_id', true));
         CREATE POLICY docs_team ON docs FOR SELECT
           USING (team_id IN (SELECT team_id FROM team_members
                              WHERE user_id = current_setting('app.user_id', true)));
         CREATE POLICY docs_unredacted ON docs AS RESTRICTIVE FOR SELECT
           USING (title <> 'redacted');
         CREATE POLICY notes_even ON notes FOR SELECT
           USING (owner = current_setting('app.user_id', true) OR id % 2 = 0);"
    )
}

const ROWS: &str = "INSERT INTO team_members VALUES (1, 'alice'), (2, 'bob');
     INSERT INTO docs VALUES
       (1, 'alice', 9, 'plan'), (2, 'bob', 1, 'notes'), (3, 'carol', 2, 'draft'),
       (4, 'carol', 9, 'memo'), (5, 'alice', 1, 'redacted'), (6, 'dave', 1, 'brief');
     INSERT INTO notes VALUES
       (1, 'alice', 'a'), (2, 'bob', 'b'), (3, 'carol', 'c'), (4, 'dave', 'd'), (5, 'bob', 'e');";

type Rows = Vec<(i32, Vec<Value<Postgres>>)>;

fn deployment(role: &str) -> Deployment {
    let caller = SessionSetting::value("app.user_id", SettingValue::Caller(DataType::Text))
        .expect("a caller setting");
    Deployment::new(role, [role], vec![caller]).expect("a deployment")
}

fn reading(role: &str, user: &str) -> Request {
    Request {
        role: role.into(),
        settings: BTreeMap::from([("app.user_id".into(), user.into())]),
    }
}

/// The ids `read` returns to `role` reading as `user`.
fn visible(
    pg: &mut PgConnection,
    role: &str,
    user: &str,
    read: impl FnOnce(&mut PgConnection) -> QueryResult<Vec<i32>>,
) -> BTreeSet<i32> {
    pg.transaction(|connection| {
        // Session control, which the query DSL does not express.
        diesel::sql_query(format!("SET LOCAL ROLE {role}")).execute(connection)?;
        diesel::sql_query("SELECT set_config('app.user_id', $1, true)")
            .bind::<Text, _>(user)
            .execute(connection)?;
        read(connection)
    })
    .expect("PostgreSQL answers the read")
    .into_iter()
    .collect()
}

/// The ids of each user's granted rows under `policy`.
async fn granted<P>(
    policy: &P,
    database: &ParserDB,
    table: TableId,
    rows: &Rows,
    watchers: &[Request],
) -> BTreeMap<&'static str, BTreeSet<i32>>
where
    P: VisibilityPolicy<Watcher = Request, Backend = Postgres>,
    P::Error: core::fmt::Debug,
{
    let mut seen: BTreeMap<&'static str, BTreeSet<i32>> =
        USERS.iter().map(|&user| (user, BTreeSet::new())).collect();
    for (id, values) in rows {
        let event = TestEvent::<Postgres>::insert(table, values.clone()).with_pk_columns([0u16]);
        let row = EventRow::current(&event, database).expect("an insert carries a post-image");
        let mut verdicts = Vec::new();
        Verdict::reset(&mut verdicts, watchers.len());
        policy
            .may_see(&row, watchers, &mut verdicts)
            .await
            .expect("the row is judged");
        for (user, verdict) in USERS.iter().zip(&verdicts) {
            if *verdict == Verdict::Allow {
                seen.get_mut(user).expect("every user").insert(*id);
            }
        }
    }
    seen
}

#[test]
#[ignore = "requires Docker; run with --ignored"]
fn both_policies_answer_as_postgres_reads() {
    common::assert_docker_available();
    let server = common::stock_pg_database(18);
    let role = format!("reader_{}", server.name());
    let ddl = schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!("{ddl} {ROWS}"))
        .expect("the schema and rows load");
    let database = Arc::new(ParserDB::parse::<PostgreSqlDialect>(&ddl).expect("the schema parses"));
    let table =
        |name: &str| catalog_helpers::table_id::<Postgres, _>(&*database, name).expect(name);

    let doc_rows: Rows = docs::table
        .load::<(i32, String, i32, String)>(&mut pg)
        .expect("the docs load")
        .into_iter()
        .map(|(id, owner, team, title)| {
            let values = vec![
                Value::Int(id.into()),
                Value::String(owner),
                Value::Int(team.into()),
                Value::String(title),
            ];
            (id, values)
        })
        .collect();
    let note_rows: Rows = notes::table
        .load::<(i32, String, String)>(&mut pg)
        .expect("the notes load")
        .into_iter()
        .map(|(id, owner, body)| {
            let values = vec![
                Value::Int(id.into()),
                Value::String(owner),
                Value::String(body),
            ];
            (id, values)
        })
        .collect();
    let docs_read: BTreeMap<&str, BTreeSet<i32>> = USERS
        .iter()
        .map(|&user| {
            let ids = visible(&mut pg, &role, user, |connection| {
                docs::table.select(docs::id).load(connection)
            });
            (user, ids)
        })
        .collect();
    let notes_read: BTreeMap<&str, BTreeSet<i32>> = USERS
        .iter()
        .map(|&user| {
            let ids = visible(&mut pg, &role, user, |connection| {
                notes::table.select(notes::id).load(connection)
            });
            (user, ids)
        })
        .collect();
    let watchers: Vec<Request> = USERS.iter().map(|user| reading(&role, user)).collect();

    common::multi_thread_rt().block_on(async {
        let pool = Pool::builder()
            .build(AsyncDieselConnectionManager::<AsyncPgConnection>::new(
                server.url(),
            ))
            .await
            .expect("the pool builds");
        let looped: PostgresPolicy<ParserDB, Request> =
            PostgresPolicy::new(Arc::clone(&database), deployment(&role), pool);
        let local: LocalPolicy<ParserDB, Request> =
            LocalPolicy::new(Arc::clone(&database), deployment(&role));

        assert_eq!(
            granted(&looped, &database, table("docs"), &doc_rows, &watchers).await,
            docs_read,
            "the loop-back answers the team policy as PostgreSQL does"
        );
        assert_eq!(
            granted(&looped, &database, table("notes"), &note_rows, &watchers).await,
            notes_read
        );
        assert_eq!(
            granted(&local, &database, table("notes"), &note_rows, &watchers).await,
            notes_read,
            "the row and the request settle every notes policy"
        );
        let local_docs = granted(&local, &database, table("docs"), &doc_rows, &watchers).await;
        for user in USERS {
            assert!(
                local_docs[user].is_subset(&docs_read[user]),
                "{user}: the local policy grants only what PostgreSQL returns"
            );
        }
        assert!(
            local_docs["alice"].contains(&1) && !local_docs["alice"].contains(&2),
            "alice's own row settles locally, and her team's row is denied for want of a database"
        );
    });
}

/// `cards_squad` casts `app.squad` to an integer, so a watcher stating a
/// non-number fails the statement its whole group shares.
fn squad_schema(role: &str) -> String {
    format!(
        "CREATE ROLE {role};
         CREATE TABLE squads(squad_id INT, user_id TEXT, PRIMARY KEY (squad_id, user_id));
         CREATE TABLE cards(id INT PRIMARY KEY, squad_id INT NOT NULL);
         GRANT SELECT ON squads, cards TO {role};
         ALTER TABLE cards ENABLE ROW LEVEL SECURITY;
         CREATE POLICY cards_squad ON cards FOR SELECT
           USING (EXISTS (SELECT 1 FROM squads s
                          WHERE s.squad_id = cards.squad_id
                            AND s.squad_id = current_setting('app.squad', true)::int
                            AND s.user_id = current_setting('app.user_id', true)));"
    )
}

#[test]
#[ignore = "requires Docker; run with --ignored"]
fn a_watcher_failing_the_shared_statement_leaves_the_others_answered() {
    common::assert_docker_available();
    let server = common::stock_pg_database(18);
    let role = format!("squad_{}", server.name());
    let ddl = squad_schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!(
        "{ddl} INSERT INTO squads VALUES (1, 'alice'), (2, 'carol');
         INSERT INTO cards VALUES (1, 1), (2, 2);"
    ))
    .expect("the schema and rows load");
    let database = Arc::new(ParserDB::parse::<PostgreSqlDialect>(&ddl).expect("the schema parses"));
    let cards = catalog_helpers::table_id::<Postgres, _>(&*database, "cards").expect("cards");
    let squad = SessionSetting::value("app.squad", SettingValue::Scalar(DataType::Text))
        .expect("a scalar setting");
    let caller = SessionSetting::value("app.user_id", SettingValue::Caller(DataType::Text))
        .expect("a caller setting");
    let deployment = Deployment::new(&role, [&role], vec![caller, squad]).expect("a deployment");
    let watchers: Vec<Request> = [("alice", "1"), ("bob", "x"), ("carol", "2")]
        .into_iter()
        .map(|(user, squad)| Request {
            role: role.clone(),
            settings: BTreeMap::from([
                ("app.user_id".into(), user.into()),
                ("app.squad".into(), squad.into()),
            ]),
        })
        .collect();
    let rows: Rows = [(1, 1), (2, 2)]
        .into_iter()
        .map(|(id, squad)| (id, vec![Value::Int(id.into()), Value::Int(squad.into())]))
        .collect();

    common::multi_thread_rt().block_on(async {
        let pool = Pool::builder()
            .build(AsyncDieselConnectionManager::<AsyncPgConnection>::new(
                server.url(),
            ))
            .await
            .expect("the pool builds");
        let looped: PostgresPolicy<ParserDB, Request> =
            PostgresPolicy::new(Arc::clone(&database), deployment, pool);
        assert_eq!(
            granted(&looped, &database, cards, &rows, &watchers).await,
            BTreeMap::from([
                ("alice", BTreeSet::from([1])),
                ("bob", BTreeSet::new()),
                ("carol", BTreeSet::from([2])),
            ]),
            "bob's cast fails his own read only, as PostgreSQL raises it for him alone"
        );
    });
}
