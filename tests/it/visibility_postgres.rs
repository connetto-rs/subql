//! `LocalPolicy` and `PostgresPolicy` judged against what PostgreSQL itself
//! returns for the same role, settings and rows.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use diesel::connection::SimpleConnection;
use diesel::sql_types::{Array, Bool, Nullable, Text};
use diesel::{
    Connection, ExpressionMethods, PgConnection, QueryDsl, QueryResult, QueryableByName,
    RunQueryDsl,
};
use diesel_async::pooled_connection::bb8::Pool;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::AsyncPgConnection;
use pg_walstream::{ChangeEvent, ColumnValue, Lsn, RowData};
use sql_traits::structs::{Deployment, SessionSetting, SettingValue};
use sql_values::postgres::parse_timestamp_tz;
use sqlparser::ast::DataType;
use subql::backend::{Pg18, Postgres, Value};
use subql::reexec::DieselAsyncError;
use subql::rlsish::Request;
use subql::testing::TestEvent;
use subql::visibility::{
    EventRow, JudgeError, LocalPolicy, PolicyReach, PostgresPolicy, PostgresPolicyError, Reader,
    RowWrite, Verdict, VisibilityPolicy,
};
use subql::{
    catalog_helpers, CatalogError, ColumnId, PgChangeEvent, PgCommitPosition, PgLsn, PgXid, TableId,
};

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

diesel::table! {
    resources (id) {
        id -> Integer,
        kind -> Text,
        owner -> Text,
        parent_id -> Nullable<Integer>,
        parent_kind -> Nullable<Text>,
        archived_at -> Nullable<Timestamptz>,
    }
}

diesel::define_sql_function! {
    /// PostgreSQL's `set_config`, which sets `role` as `SET ROLE` does.
    fn set_config(name: Text, value: Text, local: Bool) -> Text;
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
    database: &subql::PgDieselDatabase,
    table: TableId,
    rows: &Rows,
    watchers: &[Request],
) -> BTreeMap<&'static str, BTreeSet<i32>>
where
    P: VisibilityPolicy<Watcher = Request, Version = Pg18>,
    P::Error: std::fmt::Debug,
{
    let mut seen: BTreeMap<&'static str, BTreeSet<i32>> =
        USERS.iter().map(|&user| (user, BTreeSet::new())).collect();
    for (id, values) in rows {
        let event = TestEvent::<Pg18>::insert(table, values.clone()).with_pk_columns([0u16]);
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
fn both_policies_answer_as_postgres_reads() {
    let server = common::pg_database();
    let role = format!("reader_{}", server.name());
    let ddl = schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!("{ddl} {ROWS}"))
        .expect("the schema and rows load");
    let database = Arc::new(server.read());
    let table = |name: &str| catalog_helpers::table_id::<Postgres>(&database, name).expect(name);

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
        let pool = pool(&server.url()).await;
        let looped: PostgresPolicy<Request> =
            PostgresPolicy::new(Arc::clone(&database), deployment(&role), pool)
                .expect("the policies walk");
        let local: LocalPolicy<Request> =
            LocalPolicy::new(Arc::clone(&database), deployment(&role)).expect("the policies walk");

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
fn a_watcher_failing_the_shared_statement_leaves_the_others_answered() {
    let server = common::pg_database();
    let role = format!("squad_{}", server.name());
    let ddl = squad_schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!(
        "{ddl} INSERT INTO squads VALUES (1, 'alice'), (2, 'carol');
         INSERT INTO cards VALUES (1, 1), (2, 2);"
    ))
    .expect("the schema and rows load");
    let database = Arc::new(server.read());
    let cards = catalog_helpers::table_id::<Postgres>(&database, "cards").expect("cards");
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
        let pool = pool(&server.url()).await;
        let looped: PostgresPolicy<Request> =
            PostgresPolicy::new(Arc::clone(&database), deployment, pool)
                .expect("the policies walk");
        assert_eq!(
            granted(&looped, &database, cards, &rows, &watchers).await,
            BTreeMap::from([
                ("alice", BTreeSet::from([1])),
                ("bob", BTreeSet::new()),
                ("carol", BTreeSet::from([2])),
            ]),
            "bob's cast fails his own read only, as PostgreSQL raises it for him alone"
        );
        let twice: Vec<Request> = [0, 1, 0, 1]
            .into_iter()
            .map(|position| watchers[position].clone())
            .collect();
        let card = TestEvent::<Pg18>::insert(cards, rows[0].1.clone()).with_pk_columns([0u16]);
        let row = EventRow::current(&card, &database).expect("an insert carries a post-image");
        let mut verdicts = Vec::new();
        Verdict::reset(&mut verdicts, twice.len());
        looped
            .may_see(&row, &twice, &mut verdicts)
            .await
            .expect("the row is judged");
        assert_eq!(
            verdicts,
            [Verdict::Allow, Verdict::Deny, Verdict::Allow, Verdict::Deny],
            "a watcher repeated in one group is answered as its first copy"
        );
    });
}

/// A pool of connections to `url`.
async fn pool(url: &str) -> Pool<AsyncPgConnection> {
    Pool::builder()
        .build(AsyncDieselConnectionManager::<AsyncPgConnection>::new(url))
        .await
        .expect("the pool builds")
}

/// Every column type subql spells into a row image, with its SQL type.
const KINDS: [(&str, &str); 13] = [
    ("b", "BOOL"),
    ("f", "FLOAT8"),
    ("raw", "BYTEA"),
    ("u", "UUID"),
    ("at", "TIMESTAMP"),
    ("atz", "TIMESTAMPTZ"),
    ("d", "DATE"),
    ("t", "TIME"),
    ("n", "NUMERIC"),
    ("j", "JSONB"),
    ("span", "INTERVAL"),
    ("ints", "INT[]"),
    ("words", "TEXT[]"),
];

/// `kinds_copied` admits a row only where every column of the row the gate
/// binds equals its stored copy, so a cell spelled wrong denies it.
fn kinds_schema(role: &str) -> String {
    let columns = KINDS
        .iter()
        .map(|(name, kind)| format!("{name} {kind}"))
        .collect::<Vec<_>>()
        .join(", ");
    let copied = |alias: &str| {
        KINDS
            .iter()
            .map(|(name, _)| format!("{alias}.{name}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    format!(
        "CREATE ROLE {role};
         CREATE TABLE kinds(id INT PRIMARY KEY, {columns});
         CREATE TABLE kinds_copy(id INT PRIMARY KEY, {columns});
         GRANT SELECT ON kinds, kinds_copy TO {role};
         ALTER TABLE kinds ENABLE ROW LEVEL SECURITY;
         CREATE POLICY kinds_copied ON kinds FOR SELECT
           USING (EXISTS (SELECT 1 FROM kinds_copy c WHERE c.id = kinds.id
                          AND ({}) IS NOT DISTINCT FROM ({})));",
        copied("c"),
        copied("kinds")
    )
}

const KIND_ROWS: &str = r#"INSERT INTO kinds VALUES
  (1, true, 1.5, '\x00ff10', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '2024-02-29 13:45:01.5',
   '2024-02-29 13:45:01.5+02', '2024-02-29', '13:45:01.5', 12.340, '{"a": [1, "x"], "b": null}',
   '1 day 02:03:04.5', '{1,NULL,3}', ARRAY['a"b', 'c\d', NULL, 'plain', '']),
  (2, false, 'NaN', '\x', '00000000-0000-0000-0000-000000000000', '1999-12-31 23:59:59',
   '1999-12-31 23:59:59-08', '0001-01-01', '00:00:00', -0.5, '[]', '-3 mons', '{}', '{}'),
  (3, NULL, 'Infinity', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
  (4, NULL, '-Infinity', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
  (5, NULL, 1e300, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
INSERT INTO kinds_copy SELECT * FROM kinds;"#;

#[derive(QueryableByName)]
struct Cells {
    #[diesel(sql_type = Array<Nullable<Text>>)]
    cells: Vec<Option<String>>,
}

#[test]
fn every_column_type_reaches_the_loop_back_as_postgres_stores_it() {
    let server = common::pg_database();
    let role = format!("kinds_{}", server.name());
    let ddl = kinds_schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!("{ddl} {KIND_ROWS}"))
        .expect("the schema and rows load");
    let database = Arc::new(server.read());
    let texts = KINDS
        .iter()
        // `concat` spells a value with its type's output function, as the
        // replication stream does, where a cast to text may not (`true` for
        // `t`).
        .map(|(name, _)| format!("CASE WHEN {name} IS NULL THEN NULL ELSE concat({name}) END"))
        .collect::<Vec<_>>()
        .join(", ");
    let rows = diesel::sql_query(format!(
        "SELECT ARRAY[id::text, {texts}] AS cells FROM kinds ORDER BY id"
    ))
    .load::<Cells>(&mut pg)
    .expect("PostgreSQL spells every row");
    let events: Vec<PgChangeEvent> = rows
        .iter()
        .map(|row| {
            let mut data = RowData::with_capacity(row.cells.len());
            for (name, cell) in std::iter::once("id")
                .chain(KINDS.iter().map(|(name, _)| *name))
                .zip(&row.cells)
            {
                let value = cell.as_deref().map_or(ColumnValue::Null, ColumnValue::text);
                data.push(name.into(), value);
            }
            PgChangeEvent::new(
                ChangeEvent::insert("public", "kinds", 1, data, Lsn::new(0x100)),
                PgCommitPosition::new(PgLsn(0x100), PgXid(1), 1),
            )
        })
        .collect();
    let reader = Request {
        role: role.clone(),
        settings: BTreeMap::new(),
    };
    let read = visible(&mut pg, &role, "alice", |connection| {
        diesel::sql_query("SELECT id FROM kinds")
            .load::<Id>(connection)
            .map(|ids| ids.into_iter().map(|row| row.id).collect())
    });
    assert_eq!(read, BTreeSet::from([1, 2, 3, 4, 5]));

    common::multi_thread_rt().block_on(async {
        let looped: PostgresPolicy<Request> = PostgresPolicy::new(
            Arc::clone(&database),
            deployment(&role),
            pool(&server.url()).await,
        )
        .expect("the policies walk");
        for (event, id) in events.iter().zip(1..) {
            let row = EventRow::current(event, &database).expect("an insert carries a post-image");
            let mut verdicts = Vec::new();
            Verdict::reset(&mut verdicts, 1);
            looped
                .may_see(&row, std::slice::from_ref(&reader), &mut verdicts)
                .await
                .expect("the row is judged");
            assert_eq!(
                verdicts,
                [Verdict::Allow],
                "row {id} reaches PostgreSQL unchanged"
            );
        }
    });
}

#[derive(QueryableByName)]
struct Id {
    #[diesel(sql_type = diesel::sql_types::Integer)]
    id: i32,
}

/// Inserts settle on the row alone, while updating and deleting read
/// `crew`, which only the loop-back answers.
fn tasks_schema(role: &str) -> String {
    format!(
        "CREATE ROLE {role};
         CREATE TABLE crew(team_id INT, user_id TEXT, PRIMARY KEY (team_id, user_id));
         CREATE TABLE tasks(id INT PRIMARY KEY, owner TEXT NOT NULL, team_id INT NOT NULL);
         GRANT SELECT ON crew TO {role};
         GRANT SELECT, INSERT, UPDATE, DELETE ON tasks TO {role};
         ALTER TABLE tasks ENABLE ROW LEVEL SECURITY;
         CREATE POLICY tasks_read ON tasks FOR SELECT USING (true);
         CREATE POLICY tasks_insert ON tasks FOR INSERT
           WITH CHECK (owner = current_setting('app.user_id', true) AND 10 / team_id > 0);
         CREATE POLICY tasks_update ON tasks FOR UPDATE
           USING (team_id IN (SELECT team_id FROM crew
                              WHERE user_id = current_setting('app.user_id', true)))
           WITH CHECK (owner = current_setting('app.user_id', true));
         CREATE POLICY tasks_delete ON tasks FOR DELETE
           USING (team_id IN (SELECT team_id FROM crew
                              WHERE user_id = current_setting('app.user_id', true)));"
    )
}

/// Whether PostgreSQL applies `statement` for `role` writing as `user`,
/// rolled back either way.
fn applied(pg: &mut PgConnection, role: &str, user: &str, statement: &str) -> bool {
    applied_by(pg, role, user, |connection| {
        diesel::sql_query(statement).execute(connection)
    })
}

/// Whether PostgreSQL applies `write` for `role` writing as `user`, rolled
/// back either way.
fn applied_by(
    pg: &mut PgConnection,
    role: &str,
    user: &str,
    write: impl FnOnce(&mut PgConnection) -> QueryResult<usize>,
) -> bool {
    let mut outcome = None;
    let _ = pg.transaction::<(), diesel::result::Error, _>(|connection| {
        diesel::select(set_config("role", role, true)).execute(connection)?;
        diesel::select(set_config("app.user_id", user, true)).execute(connection)?;
        outcome = Some(match write(connection) {
            Ok(rows) => rows > 0,
            Err(diesel::result::Error::DatabaseError(..)) => false,
            Err(error) => panic!("the write runs: {error}"),
        });
        Err(diesel::result::Error::RollbackTransaction)
    });
    outcome.expect("the statement ran")
}

#[test]
fn both_policies_judge_writes_as_postgres_applies_them() {
    let server = common::pg_database();
    let role = format!("writer_{}", server.name());
    let ddl = tasks_schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!(
        "{ddl} INSERT INTO crew VALUES (1, 'alice'), (2, 'bob');
         INSERT INTO tasks VALUES (1, 'alice', 1), (2, 'bob', 2), (3, 'carol', 1);"
    ))
    .expect("the schema and rows load");
    let database = Arc::new(server.read());
    let tasks = catalog_helpers::table_id::<Postgres>(&database, "tasks").expect("tasks");

    common::multi_thread_rt().block_on(async {
        let looped: PostgresPolicy<Request> = PostgresPolicy::new(
            Arc::clone(&database),
            deployment(&role),
            pool(&server.url()).await,
        )
        .expect("the policies walk");
        let local: LocalPolicy<Request> =
            LocalPolicy::new(Arc::clone(&database), deployment(&role)).expect("the policies walk");
        let mut local_grants = 0;
        for user in USERS {
            let watcher = reading(&role, user);
            let cases = write_cases(tasks, user);
            for (statement, first, second) in &cases {
                let first = EventRow::current(first, &database).expect("a post-image");
                let second = second
                    .as_ref()
                    .map(|second| EventRow::current(second, &database).expect("a post-image"));
                let write = match (statement.split_whitespace().next(), &second) {
                    (Some("INSERT"), _) => RowWrite::Insert {
                        new: &first,
                        assigned: &[0, 1, 2],
                    },
                    (Some("UPDATE"), Some(second)) => RowWrite::Update {
                        old: &first,
                        new: second,
                        assigned: &[1, 2],
                        read: &[0],
                    },
                    (Some("DELETE"), _) => RowWrite::Delete {
                        old: &first,
                        read: &[0],
                    },
                    _ => RowWrite::UpdateUsing {
                        old: &first,
                        read: &[0],
                    },
                };
                let expected = if applied(&mut pg, &role, user, statement) {
                    Verdict::Allow
                } else {
                    Verdict::Deny
                };
                let looped_verdict = looped.may_write(write, &watcher).await.expect("judged");
                assert_eq!(looped_verdict, expected, "{user}: {statement}");
                let local_verdict = local.may_write(write, &watcher).await.expect("judged");
                if local_verdict == Verdict::Allow {
                    assert_eq!(expected, Verdict::Allow, "{user}: {statement} locally");
                    local_grants += 1;
                }
            }
        }
        assert!(local_grants > 0, "inserts settle on the row alone");
    });
}

/// Each write `user` tries on `tasks`, with the row versions the write
/// carries: an insert of the new row, and an update, a delete and a locking
/// read of each stored row.
fn write_cases(
    tasks: TableId,
    user: &str,
) -> Vec<(String, TestEvent<Pg18>, Option<TestEvent<Pg18>>)> {
    let event = |id: i32, owner: &str, team: i32| {
        TestEvent::<Pg18>::insert(
            tasks,
            vec![
                Value::Int(id.into()),
                Value::String(owner.into()),
                Value::Int(team.into()),
            ],
        )
        .with_pk_columns([0u16])
    };
    let mut cases = Vec::new();
    for (owner, team) in [
        ("alice", 1),
        ("bob", 1),
        ("carol", 9),
        (user, 0),
        (user, -1),
    ] {
        cases.push((
            format!("INSERT INTO tasks VALUES (10, '{owner}', {team})"),
            event(10, owner, team),
            None,
        ));
    }
    for (id, owner, team) in [(1, "alice", 1), (2, "bob", 2), (3, "carol", 1)] {
        for (to_owner, to_team) in [(owner, team), ("alice", team), (user, 2)] {
            cases.push((
                format!(
                    "UPDATE tasks SET owner = '{to_owner}', team_id = {to_team} WHERE id = {id}"
                ),
                event(id, owner, team),
                Some(event(id, to_owner, to_team)),
            ));
        }
        cases.push((
            format!("DELETE FROM tasks WHERE id = {id}"),
            event(id, owner, team),
            None,
        ));
        cases.push((
            format!("SELECT id FROM tasks WHERE id = {id} FOR UPDATE"),
            event(id, owner, team),
            None,
        ));
    }
    cases
}

/// A watcher naming the columns its subscription reads, as a consumer's
/// own type would.
struct Narrow {
    request: Request,
    columns: Vec<ColumnId>,
}

impl Reader for Narrow {
    fn request(&self) -> &Request {
        &self.request
    }

    fn columns_read(&self, _table: TableId) -> Option<&[ColumnId]> {
        Some(&self.columns)
    }
}

/// A watcher behind a shared or borrowed handle is granted on the columns it
/// names, as PostgreSQL grants a read of only the columns it holds.
#[test]
fn a_handle_reads_the_columns_its_watcher_names() {
    let role = "narrow";
    let ddl = format!(
        "CREATE ROLE {role};
         CREATE TABLE notes(id INT PRIMARY KEY, body TEXT NOT NULL);
         GRANT SELECT (id) ON notes TO {role};"
    );
    let database = Arc::new(crate::common::catalog(&ddl));
    let notes = catalog_helpers::table_id::<Postgres>(&database, "notes").expect("notes");
    let event =
        TestEvent::<Pg18>::insert(notes, vec![Value::Int(1), Value::String("hello".into())])
            .with_pk_columns([0u16]);
    let row = EventRow::current(&event, &database).expect("a post-image");
    let narrow = |columns: Vec<ColumnId>| Narrow {
        request: reading(role, "alice"),
        columns,
    };
    let watchers = [narrow(vec![0]), narrow(vec![0, 1])];
    let expected = [Verdict::Allow, Verdict::Deny];

    let shared: Vec<Arc<Narrow>> = watchers
        .iter()
        .map(|watcher| Arc::new(narrow(watcher.columns.clone())))
        .collect();
    let policy: LocalPolicy<Arc<Narrow>> =
        LocalPolicy::new(Arc::clone(&database), deployment(role)).expect("the policies walk");
    let mut verdicts = Vec::new();
    Verdict::reset(&mut verdicts, shared.len());
    subql::testing::block_on(policy.may_see(&row, &shared, &mut verdicts)).expect("judged");
    assert_eq!(verdicts, expected, "through Arc");

    let borrowed: Vec<&Narrow> = watchers.iter().collect();
    let policy: LocalPolicy<&Narrow> =
        LocalPolicy::new(Arc::clone(&database), deployment(role)).expect("the policies walk");
    Verdict::reset(&mut verdicts, borrowed.len());
    subql::testing::block_on(policy.may_see(&row, &borrowed, &mut verdicts)).expect("judged");
    assert_eq!(verdicts, expected, "through a reference");
}

/// A pool reaching no server, giving up on a connection after 200
/// milliseconds.
fn unreachable_pool() -> Pool<AsyncPgConnection> {
    Pool::builder()
        .connection_timeout(Duration::from_millis(200))
        .build_unchecked(AsyncDieselConnectionManager::<AsyncPgConnection>::new(
            "postgres://nobody@127.0.0.1:1/nowhere",
        ))
}

/// A loop-back over [`unreachable_pool`].
fn unreachable_policy(
    ddl: &str,
    role: &str,
) -> (Arc<subql::PgDieselDatabase>, PostgresPolicy<Request>) {
    let database = Arc::new(crate::common::catalog(ddl));
    let policy = PostgresPolicy::new(Arc::clone(&database), deployment(role), unreachable_pool())
        .expect("the policies walk");
    (database, policy)
}

/// `carol`'s read of a `docs` row as `values` hold it, which the team policy
/// decides unless the row is hers.
async fn carol_reads(
    policy: &PostgresPolicy<Request>,
    database: &subql::PgDieselDatabase,
    role: &str,
    values: Vec<Value<Postgres>>,
) -> (Result<(), PostgresPolicyError>, Vec<Verdict>) {
    let docs = catalog_helpers::table_id::<Postgres>(database, "docs").expect("docs");
    let event = TestEvent::<Pg18>::insert(docs, values).with_pk_columns([0u16]);
    let row = EventRow::current(&event, database).expect("an insert carries a post-image");
    let mut verdicts = Vec::new();
    Verdict::reset(&mut verdicts, 1);
    let judged = policy
        .may_see(&row, &[reading(role, "carol")], &mut verdicts)
        .await;
    (judged, verdicts)
}

/// `notes_shout` reads `shout`, which PostgreSQL generates from `title`, and
/// `body`, which an insert may leave to its default.
fn shouts_schema(role: &str) -> String {
    format!(
        "CREATE ROLE {role};
         CREATE TABLE notes(
           id INT PRIMARY KEY,
           title TEXT NOT NULL,
           shout TEXT GENERATED ALWAYS AS (upper(title)) STORED,
           body TEXT NOT NULL DEFAULT 'body'
         );
         GRANT SELECT, INSERT, UPDATE ON notes TO {role};
         ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
         CREATE POLICY notes_shout ON notes USING (shout = 'X' AND body = 'body');"
    )
}

/// The `notes` row `id` titled `title` as a write carries it, with `shout`
/// in its generated column and `body` in its last.
fn shout_event(
    notes: TableId,
    id: i32,
    title: &str,
    shout: Value<Postgres>,
    body: Value<Postgres>,
) -> TestEvent<Pg18> {
    TestEvent::<Pg18>::insert(
        notes,
        vec![
            Value::Int(id.into()),
            Value::String(title.into()),
            shout,
            body,
        ],
    )
    .with_pk_columns([0u16])
}

/// A write's resulting row carries neither its generated columns nor the
/// columns an insert leaves to their defaults, which the gate fills as
/// PostgreSQL does on write.
#[test]
fn a_write_is_checked_on_the_columns_postgres_fills_in() {
    let server = common::pg_database();
    let role = format!("shouter_{}", server.name());
    let ddl = shouts_schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!(
        "{ddl} INSERT INTO notes VALUES (1, 'x', DEFAULT, 'body');"
    ))
    .expect("the schema and row load");
    let database = Arc::new(server.read());
    let notes = catalog_helpers::table_id::<Postgres>(&database, "notes").expect("notes");
    let titles = ["x", "y"];
    let statements = titles.iter().flat_map(|title| {
        [
            format!("UPDATE notes SET title = '{title}' WHERE id = 1"),
            format!("INSERT INTO notes (id, title) VALUES (2, '{title}')"),
        ]
    });
    let postgres: Vec<bool> = statements
        .map(|statement| applied(&mut pg, &role, "alice", &statement))
        .collect();
    assert_eq!(postgres, [true, true, false, false]);

    common::multi_thread_rt().block_on(async {
        let looped: PostgresPolicy<Request> = PostgresPolicy::new(
            Arc::clone(&database),
            deployment(&role),
            pool(&server.url()).await,
        )
        .expect("the policies walk");
        let watcher = reading(&role, "alice");
        let body = || Value::String("body".into());
        let existing = shout_event(notes, 1, "x", Value::String("X".into()), body());
        let old = EventRow::current(&existing, &database).expect("a post-image");
        let mut verdicts = Vec::new();
        for title in titles {
            let updated = shout_event(notes, 1, title, Value::Missing, body());
            let new = EventRow::current(&updated, &database).expect("a post-image");
            let write = RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[1],
                read: &[0],
            };
            verdicts
                .push(looped.may_write(write, &watcher).await.expect("judged") == Verdict::Allow);
            let inserted = shout_event(notes, 2, title, Value::Missing, Value::Missing);
            let new = EventRow::current(&inserted, &database).expect("a post-image");
            let write = RowWrite::Insert {
                new: &new,
                assigned: &[0, 1],
            };
            verdicts
                .push(looped.may_write(write, &watcher).await.expect("judged") == Verdict::Allow);
        }
        assert_eq!(verdicts, postgres, "alice writes as PostgreSQL checks her");
    });
}

/// `resources_insert` and `resources_update` read `parent_kind`, which the
/// `SECURITY DEFINER` trigger `resources_copy_archive` copies from a parent
/// the writer may not read, and `archived_at`, which
/// `resources_stamp_archived_at` stamps, as connetto-schema's triggers do.
fn resources_schema(role: &str) -> String {
    format!(
        "CREATE ROLE {role};
         CREATE ROLE {role}_copier BYPASSRLS;
         CREATE TABLE resources(
           id INT PRIMARY KEY,
           kind TEXT NOT NULL,
           owner TEXT NOT NULL,
           parent_id INT,
           parent_kind TEXT,
           archived_at TIMESTAMPTZ,
           UNIQUE (id, kind),
           CHECK ((parent_id IS NULL) = (parent_kind IS NULL)),
           CONSTRAINT resources_parent_fkey
             FOREIGN KEY (parent_id, parent_kind) REFERENCES resources (id, kind)
         );
         CREATE FUNCTION stamp_archived_at() RETURNS TRIGGER
         LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
         BEGIN
           IF NEW.archived_at IS NOT NULL THEN
             IF TG_OP = 'UPDATE' AND OLD.archived_at IS NOT NULL THEN
               NEW.archived_at := OLD.archived_at;
             ELSE
               NEW.archived_at := now();
             END IF;
           END IF;
           RETURN NEW;
         END
         $$;
         CREATE FUNCTION copy_resource_archive() RETURNS TRIGGER
         LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
         BEGIN
           SELECT parent.kind INTO NEW.parent_kind
             FROM public.resources parent WHERE parent.id = NEW.parent_id;
           RETURN NEW;
         END
         $$;
         ALTER FUNCTION copy_resource_archive() OWNER TO {role}_copier;
         CREATE TRIGGER resources_stamp_archived_at BEFORE INSERT OR UPDATE OF archived_at
           ON resources FOR EACH ROW EXECUTE FUNCTION stamp_archived_at();
         CREATE TRIGGER resources_copy_archive BEFORE INSERT
           ON resources FOR EACH ROW EXECUTE FUNCTION copy_resource_archive();
         GRANT SELECT ON resources TO {role}_copier;
         GRANT SELECT, INSERT, UPDATE (archived_at) ON resources TO {role};
         ALTER TABLE resources ENABLE ROW LEVEL SECURITY;
         ALTER TABLE resources FORCE ROW LEVEL SECURITY;
         CREATE POLICY resources_select ON resources FOR SELECT
           USING (owner = current_setting('app.user_id', true));
         CREATE POLICY resources_insert ON resources FOR INSERT
           WITH CHECK (owner = current_setting('app.user_id', true)
             AND archived_at IS NULL AND parent_kind = 'folder');
         CREATE POLICY resources_update ON resources FOR UPDATE
           USING (owner = current_setting('app.user_id', true))
           WITH CHECK (archived_at IS NULL OR archived_at > '2020-01-01 00:00:00+00');"
    )
}

const RESOURCES: &str = "SET session_replication_role = replica;
     INSERT INTO resources VALUES
       (1, 'folder', 'alice', NULL, NULL, NULL),
       (2, 'folder', 'bob', NULL, NULL, NULL),
       (3, 'project', 'alice', NULL, NULL, NULL),
       (4, 'folder', 'alice', NULL, NULL, '2010-01-01 00:00:00+00');
     SET session_replication_role = DEFAULT;";

/// A `resources` row `alice` owns, as she hands it to a write.
#[derive(Clone, Copy)]
struct Resource {
    id: i32,
    kind: &'static str,
    parent_id: Option<i32>,
    parent_kind: Option<&'static str>,
    archived_at: Option<&'static str>,
}

impl Resource {
    /// The row as a write carries it.
    fn event(self, table: TableId) -> TestEvent<Pg18> {
        let text =
            |value: Option<&str>| value.map_or(Value::Null, |value| Value::String(value.into()));
        TestEvent::<Pg18>::insert(
            table,
            vec![
                Value::Int(self.id.into()),
                Value::String(self.kind.into()),
                Value::String("alice".into()),
                self.parent_id
                    .map_or(Value::Null, |id| Value::Int(id.into())),
                text(self.parent_kind),
                self.archived_at.map_or(Value::Null, |at| {
                    Value::TimestampTz(parse_timestamp_tz(at).expect("an instant"))
                }),
            ],
        )
        .with_pk_columns([0u16])
    }

    /// `archived_at` as diesel binds it.
    fn archived_at(self) -> Option<DateTime<Utc>> {
        self.archived_at.map(|at| {
            DateTime::parse_from_str(at, "%Y-%m-%d %H:%M:%S%#z")
                .expect("an instant")
                .with_timezone(&Utc)
        })
    }

    /// Inserts the row.
    fn insert(self, connection: &mut PgConnection) -> QueryResult<usize> {
        diesel::insert_into(resources::table)
            .values((
                resources::id.eq(self.id),
                resources::kind.eq(self.kind),
                resources::owner.eq("alice"),
                resources::parent_id.eq(self.parent_id),
                resources::parent_kind.eq(self.parent_kind),
                resources::archived_at.eq(self.archived_at()),
            ))
            .execute(connection)
    }

    /// Sets the stored row's `archived_at` to this row's.
    fn archive(self, connection: &mut PgConnection) -> QueryResult<usize> {
        diesel::update(resources::table.find(self.id))
            .set(resources::archived_at.eq(self.archived_at()))
            .execute(connection)
    }

    /// The row archived at `at`.
    const fn archiving(self, at: &'static str) -> Self {
        Self {
            archived_at: Some(at),
            ..self
        }
    }

    /// Whether `policy` lets `watcher` insert the row.
    async fn may_insert(
        self,
        policy: &PostgresPolicy<Request>,
        database: &subql::PgDieselDatabase,
        table: TableId,
        watcher: &Request,
    ) -> Result<Verdict, PostgresPolicyError> {
        let event = self.event(table);
        let new = EventRow::current(&event, database).expect("a post-image");
        let write = RowWrite::Insert {
            new: &new,
            assigned: &[0, 1, 2, 3, 4, 5],
        };
        policy.may_write(write, watcher).await
    }

    /// Whether `policy` lets `watcher` set the stored row's `archived_at` to
    /// `at`.
    async fn may_archive(
        self,
        at: &'static str,
        policy: &PostgresPolicy<Request>,
        database: &subql::PgDieselDatabase,
        table: TableId,
        watcher: &Request,
    ) -> Result<Verdict, PostgresPolicyError> {
        let existing = self.event(table);
        let archiving = self.archiving(at).event(table);
        let old = EventRow::current(&existing, database).expect("a post-image");
        let new = EventRow::current(&archiving, database).expect("a post-image");
        let write = RowWrite::Update {
            old: &old,
            new: &new,
            assigned: &[5],
            read: &[0],
        };
        policy.may_write(write, watcher).await
    }
}

/// A write whose policy reads a column a `BEFORE` row trigger assigns is
/// answered by running it as the watcher and rolling it back, so it is
/// judged on the row the triggers leave, a parent the writer cannot read
/// included. A refusal other than the policy's is an error.
#[test]
fn a_write_is_checked_on_the_row_its_before_triggers_leave() {
    let server = common::pg_database();
    let role = format!("archiver_{}", server.name());
    let ddl = resources_schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!("{ddl} {RESOURCES}"))
        .expect("the schema and rows load");
    let database = Arc::new(server.read());
    let table = catalog_helpers::table_id::<Postgres>(&database, "resources").expect("resources");
    let project = |parent_id, parent_kind, archived_at| Resource {
        id: 10,
        kind: "project",
        parent_id,
        parent_kind,
        archived_at,
    };
    let inserts = [
        project(Some(1), Some("folder"), None),
        project(Some(2), None, None),
        project(Some(3), Some("folder"), None),
        project(Some(1), Some("folder"), Some("2000-01-01 00:00:00+00")),
        project(None, None, None),
    ];
    let unarchived = Resource {
        id: 1,
        kind: "folder",
        parent_id: None,
        parent_kind: None,
        archived_at: None,
    };
    let archived = Resource {
        id: 4,
        archived_at: Some("2010-01-01 00:00:00+00"),
        ..unarchived
    };
    let updates = [
        (unarchived, "2000-01-01 00:00:00+00"),
        (archived, "2030-01-01 00:00:00+00"),
    ];
    let mut postgres: Vec<bool> = inserts
        .iter()
        .map(|row| applied_by(&mut pg, &role, "alice", |connection| row.insert(connection)))
        .collect();
    for (row, at) in updates {
        postgres.push(applied_by(&mut pg, &role, "alice", |connection| {
            row.archiving(at).archive(connection)
        }));
    }
    assert_eq!(postgres, [true, true, false, false, false, true, false]);

    common::multi_thread_rt().block_on(async {
        let looped: PostgresPolicy<Request> = PostgresPolicy::new(
            Arc::clone(&database),
            deployment(&role),
            pool(&server.url()).await,
        )
        .expect("the policies walk");
        let watcher = reading(&role, "alice");
        let mut verdicts = Vec::new();
        for row in inserts {
            let verdict = row.may_insert(&looped, &database, table, &watcher).await;
            verdicts.push(verdict.expect("judged") == Verdict::Allow);
        }
        for (row, at) in updates {
            let verdict = row
                .may_archive(at, &looped, &database, table, &watcher)
                .await;
            verdicts.push(verdict.expect("judged") == Verdict::Allow);
        }
        assert_eq!(verdicts, postgres, "alice writes as PostgreSQL checks her");

        let duplicate = Resource {
            id: 1,
            ..inserts[0]
        };
        let judged = duplicate
            .may_insert(&looped, &database, table, &watcher)
            .await;
        assert!(
            matches!(
                &judged,
                Err(PostgresPolicyError::WriteRaised { sqlstate, .. }) if sqlstate == "23505"
            ),
            "got {judged:?}"
        );
    });
    let stored: i64 = resources::table
        .count()
        .get_result(&mut pg)
        .expect("the rows count");
    assert_eq!(stored, 4, "every check is rolled back");
}

/// A watcher PostgreSQL cannot act as, under a role dropped since the
/// catalog was read or with a setting PostgreSQL does not know, gets an
/// error for a write answered by running it, never a denial, while a read
/// the loop-back answers is denied it.
#[test]
fn a_watcher_postgres_cannot_act_as_raises_for_a_run_write() {
    let server = common::pg_database();
    let role = format!("archiver_{}", server.name());
    let gone = format!("{role}_gone");
    let ddl = resources_schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!(
        "{ddl} {RESOURCES} CREATE ROLE {gone};
         GRANT SELECT, INSERT, UPDATE (archived_at) ON resources TO {gone};
         CREATE TABLE notices(id INT PRIMARY KEY, owner TEXT NOT NULL);
         GRANT SELECT ON notices TO {gone};
         ALTER TABLE notices ENABLE ROW LEVEL SECURITY;
         CREATE POLICY notices_read ON notices FOR SELECT
           USING (owner IN (SELECT owner FROM resources));"
    ))
    .expect("the schema and rows load");
    let database = Arc::new(server.read());
    pg.batch_execute(&format!("DROP OWNED BY {gone}; DROP ROLE {gone};"))
        .expect("the role is dropped");
    let table = catalog_helpers::table_id::<Postgres>(&database, "resources").expect("resources");
    let caller = SessionSetting::value("app.user_id", SettingValue::Caller(DataType::Text))
        .expect("a caller setting");
    let deployment =
        Deployment::new(&role, [role.as_str(), gone.as_str()], vec![caller]).expect("a deployment");
    let mut unknown = reading(&role, "alice");
    unknown.settings.insert("nodot".into(), "x".into());
    let row = Resource {
        id: 10,
        kind: "project",
        parent_id: Some(1),
        parent_kind: Some("folder"),
        archived_at: None,
    };

    common::multi_thread_rt().block_on(async {
        let looped: PostgresPolicy<Request> =
            PostgresPolicy::new(Arc::clone(&database), deployment, pool(&server.url()).await)
                .expect("the policies walk");
        for (watcher, expected) in [(reading(&gone, "alice"), "22023"), (unknown, "42704")] {
            let judged = row.may_insert(&looped, &database, table, &watcher).await;
            assert!(
                matches!(
                    &judged,
                    Err(PostgresPolicyError::WriteRaised { sqlstate, .. }) if sqlstate == expected
                ),
                "{}: got {judged:?}",
                watcher.role
            );
        }
        let notices = catalog_helpers::table_id::<Postgres>(&database, "notices").expect("notices");
        let event = TestEvent::<Pg18>::insert(
            notices,
            vec![Value::Int(1.into()), Value::String("alice".into())],
        )
        .with_pk_columns([0u16]);
        let row = EventRow::current(&event, &database).expect("a post-image");
        let mut verdicts = Vec::new();
        Verdict::reset(&mut verdicts, 1);
        looped
            .may_see(&row, &[reading(&gone, "alice")], &mut verdicts)
            .await
            .expect("a refused statement denies the read");
        assert_eq!(verdicts, [Verdict::Deny]);
    });
}

/// A connection PostgreSQL closes while it runs a write is a database
/// error, never an answer.
#[test]
fn a_connection_closed_under_a_run_write_is_a_database_error() {
    let server = common::pg_database();
    let role = format!("fuser_{}", server.name());
    let mut pg = server.connect();
    pg.batch_execute(&format!(
        "CREATE ROLE {role};
         CREATE TABLE fuses(id INT PRIMARY KEY, blown BOOLEAN);
         CREATE FUNCTION blow() RETURNS TRIGGER LANGUAGE plpgsql SECURITY DEFINER AS $$
         BEGIN
           PERFORM pg_terminate_backend(pg_backend_pid());
           NEW.blown := true;
           RETURN NEW;
         END
         $$;
         CREATE TRIGGER fuses_blow BEFORE INSERT ON fuses FOR EACH ROW EXECUTE FUNCTION blow();
         GRANT INSERT ON fuses TO {role};
         ALTER TABLE fuses ENABLE ROW LEVEL SECURITY;
         CREATE POLICY fuses_insert ON fuses FOR INSERT WITH CHECK (blown);"
    ))
    .expect("the schema loads");
    let database = Arc::new(server.read());
    let fuses = catalog_helpers::table_id::<Postgres>(&database, "fuses").expect("fuses");

    common::multi_thread_rt().block_on(async {
        let looped: PostgresPolicy<Request> = PostgresPolicy::new(
            Arc::clone(&database),
            deployment(&role),
            pool(&server.url()).await,
        )
        .expect("the policies walk");
        let event = TestEvent::<Pg18>::insert(fuses, vec![Value::Int(1.into()), Value::Null])
            .with_pk_columns([0u16]);
        let row = EventRow::current(&event, &database).expect("a post-image");
        let write = RowWrite::Insert {
            new: &row,
            assigned: &[0],
        };
        let judged = looped.may_write(write, &reading(&role, "alice")).await;
        assert!(
            matches!(judged, Err(PostgresPolicyError::Database(_))),
            "got {judged:?}"
        );
    });
}

/// An insert leaving `id` to its sequence has no value for it until
/// PostgreSQL draws one, so a check reading it is an error before any
/// connection is taken.
#[test]
fn an_insert_leaving_a_checked_column_to_its_sequence_is_refused() {
    let role = "filer";
    let ddl = format!(
        "CREATE ROLE {role};
         CREATE TABLE tickets(
           id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
           owner TEXT DEFAULT current_user,
           body TEXT
         );
         GRANT INSERT ON tickets TO {role};
         ALTER TABLE tickets ENABLE ROW LEVEL SECURITY;
         CREATE POLICY tickets_numbered ON tickets FOR INSERT WITH CHECK (id > 0);"
    );
    common::multi_thread_rt().block_on(async {
        let (database, policy) = unreachable_policy(&ddl, role);
        let tickets = catalog_helpers::table_id::<Postgres>(&database, "tickets").expect("tickets");
        let event = TestEvent::<Pg18>::insert(
            tickets,
            vec![Value::Missing, Value::Missing, Value::String("help".into())],
        )
        .with_pk_columns([0u16]);
        let row = EventRow::current(&event, &database).expect("a post-image");
        let write = RowWrite::Insert {
            new: &row,
            assigned: &[2],
        };
        let judged = policy.may_write(write, &reading(role, "alice")).await;
        assert!(
            matches!(
                &judged,
                Err(PostgresPolicyError::Judge(JudgeError::Judge(
                    subql::rlsish::Error::SequenceDrawn(column)
                ))) if column == "id"
            ),
            "got {judged:?}"
        );
    });
}

/// `boards_team` reads `crews`, whose own policy reads `app.user_id`, so
/// PostgreSQL reads the setting on its own and the watchers of one statement
/// share its value.
fn crews_schema(role: &str) -> String {
    format!(
        "CREATE ROLE {role};
         CREATE TABLE crews(team_id INT, user_id TEXT, PRIMARY KEY (team_id, user_id));
         CREATE TABLE boards(id INT PRIMARY KEY, team_id INT NOT NULL);
         GRANT SELECT ON crews, boards TO {role};
         ALTER TABLE crews ENABLE ROW LEVEL SECURITY;
         ALTER TABLE boards ENABLE ROW LEVEL SECURITY;
         CREATE POLICY crews_own ON crews FOR SELECT
           USING (user_id = current_setting('app.user_id', true));
         CREATE POLICY boards_team ON boards FOR SELECT
           USING (team_id IN (SELECT team_id FROM crews));"
    )
}

#[test]
fn a_setting_postgres_reads_on_its_own_is_set_per_watcher() {
    let server = common::pg_database();
    let role = format!("crew_{}", server.name());
    let ddl = crews_schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!(
        "{ddl} INSERT INTO crews VALUES (1, 'alice'), (2, 'bob'), (2, 'carol');
         INSERT INTO boards VALUES (1, 1), (2, 2), (3, 9);"
    ))
    .expect("the schema and rows load");
    let database = Arc::new(server.read());
    let boards = catalog_helpers::table_id::<Postgres>(&database, "boards").expect("boards");
    let rows: Rows = [(1, 1), (2, 2), (3, 9)]
        .into_iter()
        .map(|(id, team)| (id, vec![Value::Int(id.into()), Value::Int(team.into())]))
        .collect();
    let read: BTreeMap<&str, BTreeSet<i32>> = USERS
        .iter()
        .map(|&user| {
            let ids = visible(&mut pg, &role, user, |connection| {
                diesel::sql_query("SELECT id FROM boards")
                    .load::<Id>(connection)
                    .map(|ids| ids.into_iter().map(|row| row.id).collect())
            });
            (user, ids)
        })
        .collect();
    assert_eq!(
        read,
        BTreeMap::from([
            ("alice", BTreeSet::from([1])),
            ("bob", BTreeSet::from([2])),
            ("carol", BTreeSet::from([2])),
        ])
    );
    let watchers: Vec<Request> = USERS.iter().map(|user| reading(&role, user)).collect();

    common::multi_thread_rt().block_on(async {
        let looped: PostgresPolicy<Request> = PostgresPolicy::new(
            Arc::clone(&database),
            deployment(&role),
            pool(&server.url()).await,
        )
        .expect("the policies walk");
        assert_eq!(
            granted(&looped, &database, boards, &rows, &watchers).await,
            read
        );
    });
}

/// A connection PostgreSQL closed between two rows is a database error for
/// the second, which leaves its undecided watchers denied.
#[test]
fn a_connection_closed_under_the_loop_back_leaves_the_undecided_watchers_denied() {
    let server = common::pg_database();
    let role = format!("closed_{}", server.name());
    let ddl = schema(&role);
    let mut pg = server.connect();
    pg.batch_execute(&format!(
        "{ddl} {ROWS} INSERT INTO team_members VALUES (2, 'carol');"
    ))
    .expect("the schema and rows load");
    let database = Arc::new(server.read());
    let team_two_draft = || {
        vec![
            Value::Int(3),
            Value::String("dave".into()),
            Value::Int(2),
            Value::String("draft".into()),
        ]
    };

    common::multi_thread_rt().block_on(async {
        let pool = Pool::builder()
            .max_size(1)
            .test_on_check_out(false)
            .build(AsyncDieselConnectionManager::<AsyncPgConnection>::new(
                server.url(),
            ))
            .await
            .expect("the pool builds");
        let backend_pid: i32 = {
            let mut connection = pool.get().await.expect("the test connection");
            diesel_async::RunQueryDsl::get_result(
                diesel::select(diesel::dsl::sql::<diesel::sql_types::Integer>(
                    "pg_backend_pid()",
                )),
                &mut *connection,
            )
            .await
            .expect("the test connection identifier")
        };
        let looped: PostgresPolicy<Request> =
            PostgresPolicy::new(Arc::clone(&database), deployment(&role), pool)
                .expect("the policies walk");
        let (judged, verdicts) = carol_reads(&looped, &database, &role, team_two_draft()).await;
        judged.expect("the open connection answers");
        assert_eq!(verdicts, [Verdict::Allow], "carol is on team 2");

        diesel::sql_query("SELECT pg_terminate_backend($1)")
            .bind::<diesel::sql_types::Integer, _>(backend_pid)
            .execute(&mut pg)
            .expect("the pool's connection is closed");
        let (judged, verdicts) = carol_reads(&looped, &database, &role, team_two_draft()).await;
        assert!(
            matches!(
                judged,
                Err(PostgresPolicyError::Database(DieselAsyncError::Diesel(_)))
            ),
            "got {judged:?}"
        );
        assert_eq!(verdicts, [Verdict::Deny]);
    });
}

/// A served catalog and the live database a policy follows, which holds a
/// table the server does not serve, so it numbers the tables differently,
/// declares the served tables' columns in another order, and gives `items`
/// a column the server does not serve, which its policy reads beside a
/// read of the unserved `accounts`.
fn followed_catalogs() -> (subql::PgDieselDatabase, Arc<subql::PgDieselDatabase>) {
    let served = crate::common::catalog(
        "CREATE ROLE app;
         CREATE TABLE items(id INT PRIMARY KEY, team INT, owner TEXT);
         CREATE TABLE members(team INT, person TEXT);
         CREATE TABLE drafts(id INT PRIMARY KEY);",
    );
    let live = crate::common::catalog(
        "CREATE ROLE app;
         CREATE TABLE accounts(id INT PRIMARY KEY, team INT);
         CREATE TABLE members(person TEXT, team INT);
         CREATE TABLE items(owner TEXT, archived BOOLEAN, id INT PRIMARY KEY, team INT);
         GRANT SELECT ON items, members, accounts TO app;
         ALTER TABLE items ENABLE ROW LEVEL SECURITY;
         CREATE POLICY items_read ON items FOR SELECT
           USING (owner = current_setting('app.user_id', true)
                  OR team IN (SELECT team FROM members
                              WHERE person = current_setting('app.user_id', true))
                  OR (archived AND team IN (SELECT team FROM accounts)));",
    );
    (served, Arc::new(live))
}

/// A served table's id.
fn served_id(served: &subql::PgDieselDatabase, name: &str) -> TableId {
    catalog_helpers::table_id::<Postgres>(served, name).expect(name)
}

/// `alice` and `bob` reading as `app`.
fn followed_watchers() -> [Request; 2] {
    [reading("app", "alice"), reading("app", "bob")]
}

/// Asserts `policy`, following [`followed_catalogs`], answers what the
/// policies depend on under the served ids, leaving out the unserved
/// `accounts` and `archived`, and reads a changed `members` row by its
/// served cells wherever the live table declares their columns.
fn answers_under_the_served_ids<P>(policy: &P, served: &subql::PgDieselDatabase)
where
    P: PolicyReach<Watcher = Request, Version = Pg18>,
    P::Error: std::fmt::Debug,
{
    let (items, members) = (served_id(served, "items"), served_id(served, "members"));
    let watchers = followed_watchers();
    assert_eq!(*policy.reaching(members), [items]);
    assert_eq!(*policy.read_by(items), [members]);
    assert_eq!(
        policy.policy_columns(items, &watchers[0]).as_deref(),
        Some(&[1, 2][..]),
        "team and owner, as the served catalog numbers them"
    );
    assert_eq!(*policy.depending("app.user_id", &watchers[0]), [items]);

    let membership =
        TestEvent::<Pg18>::insert(members, vec![Value::Int(7), Value::String("alice".into())]);
    let row = EventRow::current(&membership, served).expect("a post-image");
    let mut concerned = [false; 2];
    policy
        .concerned(None, Some(&row), items, &watchers, &mut concerned)
        .expect("the membership is read");
    assert_eq!(concerned, [true, false], "the membership names alice");
}

/// A row of `drafts`, which the live database lacks.
fn draft_event(served: &subql::PgDieselDatabase) -> TestEvent<Pg18> {
    TestEvent::<Pg18>::insert(served_id(served, "drafts"), vec![Value::Int(1)])
        .with_pk_columns([0u16])
}

/// An `items` row alice owns, its cells in the served catalog's order.
fn alices_item(served: &subql::PgDieselDatabase) -> TestEvent<Pg18> {
    TestEvent::<Pg18>::insert(
        served_id(served, "items"),
        vec![Value::Int(1), Value::Int(7), Value::String("alice".into())],
    )
    .with_pk_columns([0u16])
}

/// A loop-back following a live database answers under the served ids as
/// the local policy does and decides alice's own row by its served cells.
/// Bob's read would bind `archived`, which no served row carries, so it is
/// refused before any connection is taken, as is a row of a served table the
/// live database lacks.
#[test]
fn a_followed_loop_back_answers_under_the_served_ids() {
    let (served, live) = followed_catalogs();
    let watchers = followed_watchers();
    let local: LocalPolicy<Request> =
        LocalPolicy::following(&served, Arc::clone(&live), deployment("app"))
            .expect("the local policies walk");
    answers_under_the_served_ids(&local, &served);
    let event = alices_item(&served);
    let row = EventRow::current(&event, &served).expect("a post-image");
    let mut local_verdicts = Vec::new();
    Verdict::reset(&mut local_verdicts, watchers.len());
    subql::testing::block_on(local.may_see(&row, &watchers, &mut local_verdicts))
        .expect("the local row is judged");
    assert_eq!(local_verdicts, [Verdict::Allow, Verdict::Deny]);
    common::multi_thread_rt().block_on(async {
        let policy: PostgresPolicy<Request> =
            PostgresPolicy::following(&served, live, deployment("app"), unreachable_pool())
                .expect("the policies walk");
        answers_under_the_served_ids(&policy, &served);

        let event = alices_item(&served);
        let row = EventRow::current(&event, &served).expect("a post-image");
        let mut verdicts = Vec::new();
        Verdict::reset(&mut verdicts, watchers.len());
        let judged = policy.may_see(&row, &watchers, &mut verdicts).await;
        assert!(
            matches!(
                &judged,
                Err(PostgresPolicyError::Judge(JudgeError::Judge(
                    subql::rlsish::Error::MissingColumn(column)
                ))) if column == "archived"
            ),
            "bob's read binds archived, got {judged:?}"
        );
        assert_eq!(verdicts, [Verdict::Allow, Verdict::Deny]);

        let draft = draft_event(&served);
        let row = EventRow::current(&draft, &served).expect("a post-image");
        Verdict::reset(&mut verdicts, watchers.len());
        let refused = policy.may_see(&row, &watchers, &mut verdicts).await;
        assert!(
            matches!(
                refused,
                Err(PostgresPolicyError::Judge(JudgeError::Catalog(
                    CatalogError::UnknownTable(table)
                ))) if table == served_id(&served, "drafts")
            ),
            "the live database lacks drafts, got {refused:?}"
        );
        assert_eq!(verdicts, [Verdict::Deny, Verdict::Deny]);
    });
}
