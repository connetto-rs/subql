//! Membership terms whose member policies read other tables or the clock.
#![allow(clippy::unwrap_used)]

use core::convert::Infallible;
use std::sync::Arc;

use sql_traits::structs::{Deployment, ParserDB};
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, ScalarFamily, Value};
use subql::reexec::{
    AsyncConnector, AsyncMode, AutoResolvingEngine, Connector, CursorError, CursorId,
    ReExecutionRead, ReExecutionTrigger, RowPage, Snapshot, SyncMode,
};
use subql::term::TermDescription;
use subql::testing::{deployment, TestEvent};
use subql::{
    catalog_helpers, Checkpoint, DefaultIds, Install, InstallError, NoCheckpoint, PgLsn,
    RegisterError, SubscriptionEngine, SubscriptionId, SubscriptionRequest, SubscriptionScope,
    TableId, TermSeedInstall,
};

use crate::common::store::TempStore;

const DEPENDENT_DDL: &str = "CREATE TABLE teams(id INTEGER PRIMARY KEY, active BOOLEAN);
     CREATE TABLE team_members(team_id INTEGER, user_id TEXT, role TEXT, PRIMARY KEY(team_id, user_id));
     ALTER TABLE team_members ENABLE ROW LEVEL SECURITY;
     CREATE POLICY members_p ON team_members FOR SELECT USING (
       EXISTS (SELECT 1 FROM teams WHERE teams.id = team_members.team_id AND teams.active));
     CREATE TABLE docs(id INTEGER PRIMARY KEY, team_id INTEGER, title TEXT);
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
     CREATE POLICY docs_p ON docs FOR ALL USING (
       EXISTS (SELECT 1 FROM team_members
               WHERE team_members.team_id = docs.team_id
                 AND team_members.user_id = current_setting('app.user_id', true)));";

const CLOCK_DDL: &str = "CREATE TABLE team_members(team_id INTEGER, user_id TEXT, expires_at TIMESTAMPTZ, PRIMARY KEY(team_id, user_id));
     ALTER TABLE team_members ENABLE ROW LEVEL SECURITY;
     CREATE POLICY members_p ON team_members FOR SELECT USING (expires_at > now());
     CREATE TABLE docs(id INTEGER PRIMARY KEY, team_id INTEGER, title TEXT);
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
     CREATE POLICY docs_p ON docs FOR ALL USING (
       EXISTS (SELECT 1 FROM team_members
               WHERE team_members.team_id = docs.team_id
                 AND team_members.user_id = current_setting('app.user_id', true)));";

const QUERY: &str = "SELECT * FROM docs";

type Engine<C = NoCheckpoint> = SubscriptionEngine<TestEvent<Postgres, C>, DefaultIds, ParserDB>;

fn deployment() -> Deployment {
    deployment::with_settings([deployment::set("app.subjects")])
}

fn table_id(database: &ParserDB, name: &str) -> TableId {
    catalog_helpers::table_id::<Postgres, _>(database, name).unwrap()
}

struct Tables {
    teams: TableId,
    members: TableId,
    docs: TableId,
}

fn tables() -> Tables {
    let database = deployment::db(DEPENDENT_DDL);
    let database = &database;
    Tables {
        teams: table_id(database, "teams"),
        members: table_id(database, "team_members"),
        docs: table_id(database, "docs"),
    }
}

fn alice(teams: &[i64]) -> SubscriptionRequest<DefaultIds, Postgres> {
    reader(1, "alice", teams)
}

fn reader(consumer: u64, user: &str, teams: &[i64]) -> SubscriptionRequest<DefaultIds, Postgres> {
    SubscriptionRequest::new(consumer, QUERY)
        .subscriber(Value::String(user.into()))
        .request(deployment::reading(user, &[]))
        .term_values(
            vec!["team_id"],
            teams
                .iter()
                .map(|team| (Value::String(user.into()), vec![Value::Int(*team)]))
                .collect(),
        )
}

fn served<C: Checkpoint>(ddl: &str) -> Engine<C> {
    SubscriptionEngine::new(deployment::db(ddl), PostgreSqlDialect {}).with_deployment(deployment())
}

fn doc<C: Checkpoint>(docs: TableId, id: i64, team: i64) -> TestEvent<Postgres, C> {
    TestEvent::insert(
        docs,
        vec![
            Value::Int(id),
            Value::Int(team),
            Value::String("title".into()),
        ],
    )
}

fn team<C: Checkpoint>(
    teams: TableId,
    id: i64,
    before: bool,
    after: bool,
) -> TestEvent<Postgres, C> {
    TestEvent::update(
        teams,
        vec![Value::Int(id), Value::Bool(before)],
        vec![Value::Int(id), Value::Bool(after)],
    )
}

fn membership(team: i64) -> Vec<Value<Postgres>> {
    membership_as(team, "reader")
}

fn membership_as(team: i64, role: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(team),
        Value::String("alice".into()),
        Value::String(role.into()),
    ]
}

fn unanswered<C: Checkpoint>(engine: &mut Engine<C>, event: &TestEvent<Postgres, C>) -> Vec<u64> {
    let output = engine.dispatch(event).unwrap();
    assert_eq!(output.notifications().inserted(), &[] as &[u64]);
    output
        .notifications()
        .unanswered()
        .iter()
        .map(|cell| cell.subscription_id)
        .collect()
}

fn seed_row(team: i64) -> Vec<Value<Postgres>> {
    vec![Value::String("alice".into()), Value::Int(team)]
}

fn seed_rereads<C: Checkpoint>(
    triggers: &[ReExecutionTrigger<DefaultIds, C, Postgres>],
) -> Vec<(SubscriptionId, u16, String)> {
    triggers
        .iter()
        .filter_map(|trigger| match &trigger.read {
            ReExecutionRead::TermSeed { slot, query } => {
                Some((trigger.subscription_id, *slot, query.sql().to_string()))
            }
            _ => None,
        })
        .collect()
}

fn seed_sql<C: Checkpoint>(engine: &Engine<C>) -> String {
    described_term(engine).seed_sql
}

fn described_term<C: Checkpoint>(engine: &Engine<C>) -> subql::term::MembershipTermDescription {
    match <[TermDescription; 1]>::try_from(engine.describe_terms(&alice(&[])).unwrap()) {
        Ok([TermDescription::Membership(membership)]) => membership,
        other => panic!("one membership seed read, got {other:?}"),
    }
}

#[test]
fn a_described_term_names_what_its_member_policies_read() {
    let catalog = deployment::db(DEPENDENT_DDL);
    let described = described_term(&served::<NoCheckpoint>(DEPENDENT_DDL));
    assert_eq!(
        described
            .dependencies
            .iter()
            .map(|table| catalog_helpers::stored_table_id::<Postgres, _>(&catalog, table))
            .collect::<Vec<_>>(),
        [Some(table_id(&catalog, "teams"))],
        "{:?}",
        described.dependencies
    );
    assert!(!described.reads_clock);

    let described = described_term(&served::<NoCheckpoint>(CLOCK_DDL));
    assert!(described.dependencies.is_empty(), "{described:?}");
    assert!(described.reads_clock);
}

#[test]
fn a_dependency_change_holds_the_subscriber_until_the_reread_lands() {
    let (mut engine, tables) = (served::<NoCheckpoint>(DEPENDENT_DDL), tables());
    let seed_sql = seed_sql(&engine);
    let subscription = engine.register(alice(&[7])).unwrap().subscription_id;

    let output = engine.dispatch(&doc(tables.docs, 1, 7)).unwrap();
    assert_eq!(output.notifications().inserted(), &[1]);

    let output = engine
        .dispatch(&team(tables.teams, 7, true, false))
        .unwrap();
    assert_eq!(output.notifications().narrowings(), []);
    assert_eq!(
        seed_rereads(output.triggers()),
        [(subscription, 0, seed_sql)]
    );

    for (id, team) in [(2, 7), (3, 9)] {
        let output = engine.dispatch(&doc(tables.docs, id, team)).unwrap();
        assert_eq!(output.notifications().inserted(), &[] as &[u64]);
        let unanswered: Vec<_> = output
            .notifications()
            .unanswered()
            .iter()
            .map(|cell| cell.subscription_id)
            .collect();
        assert_eq!(unanswered, [subscription], "team {team}");
    }

    let installed = engine
        .install(
            subscription,
            TermSeedInstall {
                slot: 0,
                rows: Vec::new(),
                fence: None,
            },
        )
        .unwrap();
    assert!(installed.read_again.is_none());
    let [narrowing] = installed.narrowings.as_slice() else {
        panic!("team 7 leaves, got {:?}", installed.narrowings)
    };
    assert_eq!(narrowing.subscription, subscription);
    assert_eq!(narrowing.values, [Value::Int(7)]);
    assert!(!narrowing.entered);

    let output = engine.dispatch(&doc(tables.docs, 4, 7)).unwrap();
    assert_eq!(output.notifications().inserted(), &[] as &[u64]);
    assert_eq!(output.notifications().unanswered(), []);
    assert_eq!(seed_rereads(output.triggers()), []);
}

#[test]
fn a_new_member_row_waits_for_the_reread_and_a_deleted_one_narrows_at_once() {
    let (mut engine, tables) = (served::<NoCheckpoint>(DEPENDENT_DDL), tables());
    let subscription = engine.register(alice(&[7])).unwrap().subscription_id;

    let output = engine
        .dispatch(&TestEvent::insert(
            tables.members,
            vec![
                Value::Int(7),
                Value::String("bob".into()),
                Value::String("reader".into()),
            ],
        ))
        .unwrap();
    assert_eq!(seed_rereads(output.triggers()), []);
    let output = engine.dispatch(&doc(tables.docs, 3, 7)).unwrap();
    assert_eq!(output.notifications().inserted(), &[1]);

    let output = engine
        .dispatch(&TestEvent::insert(tables.members, membership(9)))
        .unwrap();
    assert_eq!(output.notifications().narrowings(), []);
    assert_eq!(seed_rereads(output.triggers()).len(), 1);

    let installed = engine
        .install(
            subscription,
            TermSeedInstall {
                slot: 0,
                rows: vec![seed_row(7), seed_row(9)],
                fence: None,
            },
        )
        .unwrap();
    let [narrowing] = installed.narrowings.as_slice() else {
        panic!("team 9 enters, got {:?}", installed.narrowings)
    };
    assert_eq!(narrowing.values, [Value::Int(9)]);
    assert!(narrowing.entered);
    let output = engine.dispatch(&doc(tables.docs, 1, 9)).unwrap();
    assert_eq!(output.notifications().inserted(), &[1]);

    let output = engine
        .dispatch(&TestEvent::delete(tables.members, membership(9)))
        .unwrap();
    let [narrowing] = output.notifications().narrowings() else {
        panic!("team 9 leaves, got {:?}", output.notifications())
    };
    assert!(!narrowing.entered);
    assert_eq!(seed_rereads(output.triggers()), []);
    let output = engine.dispatch(&doc(tables.docs, 2, 9)).unwrap();
    assert_eq!(output.notifications().inserted(), &[] as &[u64]);
    assert_eq!(output.notifications().unanswered(), []);
}

#[test]
fn a_reread_missing_the_marking_change_asks_again() {
    let (mut engine, tables) = (served::<PgLsn>(DEPENDENT_DDL), tables());
    let subscription = engine.register(alice(&[7])).unwrap().subscription_id;
    engine
        .dispatch(&team(tables.teams, 7, true, false).with_checkpoint(PgLsn(10)))
        .unwrap();

    let installed = engine
        .install(
            subscription,
            TermSeedInstall {
                slot: 0,
                rows: vec![seed_row(7)],
                fence: Some(PgLsn(5)),
            },
        )
        .unwrap();
    assert_eq!(installed.narrowings, []);
    let again = installed.read_again.expect("the read predates the change");
    assert_eq!(again.subscription_id, subscription);
    assert_eq!(again.checkpoint, Some(PgLsn(10)));
    let output = engine.dispatch(&doc(tables.docs, 1, 7)).unwrap();
    assert_eq!(output.notifications().unanswered().len(), 1);

    let installed = engine
        .install(
            subscription,
            TermSeedInstall {
                slot: 0,
                rows: Vec::new(),
                fence: Some(PgLsn(10)),
            },
        )
        .unwrap();
    assert!(installed.read_again.is_none());
    assert_eq!(installed.narrowings.len(), 1);
    let output = engine.dispatch(&doc(tables.docs, 2, 7)).unwrap();
    assert_eq!(output.notifications().inserted(), &[] as &[u64]);
    assert_eq!(output.notifications().unanswered(), []);
}

#[test]
fn a_member_row_update_rereads_its_subject_and_a_moved_one_leaves_at_once() {
    let (mut engine, tables) = (served::<NoCheckpoint>(DEPENDENT_DDL), tables());
    let subscription = engine.register(alice(&[7])).unwrap().subscription_id;

    let output = engine
        .dispatch(&TestEvent::update(
            tables.members,
            membership_as(7, "reader"),
            membership_as(7, "owner"),
        ))
        .unwrap();
    assert_eq!(output.notifications().narrowings(), []);
    assert_eq!(seed_rereads(output.triggers()).len(), 1);
    assert_eq!(
        unanswered(&mut engine, &doc(tables.docs, 1, 7)),
        [subscription]
    );
    let installed = engine
        .install(
            subscription,
            TermSeedInstall {
                slot: 0,
                rows: vec![seed_row(7)],
                fence: None,
            },
        )
        .unwrap();
    assert_eq!(installed.narrowings, []);
    let output = engine.dispatch(&doc(tables.docs, 2, 7)).unwrap();
    assert_eq!(output.notifications().inserted(), &[1]);

    let output = engine
        .dispatch(&TestEvent::update(
            tables.members,
            membership_as(7, "owner"),
            membership_as(9, "owner"),
        ))
        .unwrap();
    let [narrowing] = output.notifications().narrowings() else {
        panic!("team 7 leaves, got {:?}", output.notifications())
    };
    assert_eq!(narrowing.values, [Value::Int(7)]);
    assert!(!narrowing.entered);
    assert_eq!(seed_rereads(output.triggers()).len(), 1);
    assert_eq!(
        unanswered(&mut engine, &doc(tables.docs, 3, 9)),
        [subscription]
    );
}

#[test]
fn each_subscriber_awaiting_a_dependency_change_settles_on_its_own_reread() {
    let (mut engine, tables) = (served::<NoCheckpoint>(DEPENDENT_DDL), tables());
    let alice = engine.register(alice(&[7])).unwrap().subscription_id;
    let bob = engine
        .register(reader(2, "bob", &[8]))
        .unwrap()
        .subscription_id;

    let output = engine
        .dispatch(&team(tables.teams, 7, true, false))
        .unwrap();
    let mut rereads: Vec<_> = seed_rereads(output.triggers())
        .into_iter()
        .map(|(id, _, _)| id)
        .collect();
    rereads.sort_unstable();
    assert_eq!(rereads, [alice, bob]);

    let installed = engine
        .install(
            alice,
            TermSeedInstall {
                slot: 0,
                rows: Vec::new(),
                fence: None,
            },
        )
        .unwrap();
    let [narrowing] = installed.narrowings.as_slice() else {
        panic!("alice leaves team 7, got {:?}", installed.narrowings)
    };
    assert_eq!(narrowing.subscription, alice);
    assert_eq!(unanswered(&mut engine, &doc(tables.docs, 1, 8)), [bob]);

    let installed = engine
        .install(
            bob,
            TermSeedInstall {
                slot: 0,
                rows: vec![vec![Value::String("bob".into()), Value::Int(8)]],
                fence: None,
            },
        )
        .unwrap();
    assert_eq!(installed.narrowings, []);
    let output = engine.dispatch(&doc(tables.docs, 2, 8)).unwrap();
    assert_eq!(output.notifications().inserted(), &[2]);
    assert_eq!(output.notifications().unanswered(), []);
}

#[test]
fn a_session_registered_while_its_consumer_awaits_rereads_its_own_seed() {
    for batch in [false, true] {
        session_joining_an_awaiting_consumer(batch);
    }
}

fn session_joining_an_awaiting_consumer(batch: bool) {
    let (mut engine, tables) = (served::<NoCheckpoint>(DEPENDENT_DDL), tables());
    let first = engine
        .register(alice(&[7]).scope(SubscriptionScope::Session(1)))
        .unwrap()
        .subscription_id;
    let output = engine
        .dispatch(&team(tables.teams, 7, true, false))
        .unwrap();
    assert_eq!(seed_rereads(output.triggers()).len(), 1);
    let joining = alice(&[7]).scope(SubscriptionScope::Session(2));
    let second = if batch {
        let [registered] = <[_; 1]>::try_from(engine.register_batch(vec![joining])).unwrap();
        registered.unwrap().subscription_id
    } else {
        engine.register(joining).unwrap().subscription_id
    };
    assert!(engine.unregister_subscription(first));

    let output = engine.dispatch(&doc(tables.docs, 1, 7)).unwrap();
    assert_eq!(
        seed_rereads(output.triggers())
            .into_iter()
            .map(|(id, slot, _)| (id, slot))
            .collect::<Vec<_>>(),
        [(second, 0)]
    );
    let installed = engine
        .install(
            second,
            TermSeedInstall {
                slot: 0,
                rows: Vec::new(),
                fence: None,
            },
        )
        .unwrap();
    assert!(installed.read_again.is_none());
    let output = engine.dispatch(&doc(tables.docs, 2, 7)).unwrap();
    assert_eq!(output.notifications().unanswered(), []);
}

#[test]
fn a_change_handed_through_consumers_keeps_its_reread_for_the_next_dispatch() {
    let (mut engine, tables) = (served::<NoCheckpoint>(DEPENDENT_DDL), tables());
    let subscription = engine.register(alice(&[7])).unwrap().subscription_id;
    for active in [false, true] {
        engine
            .consumers(&team(tables.teams, 7, !active, active))
            .unwrap();
    }

    let output = engine.dispatch(&doc(tables.docs, 1, 7)).unwrap();
    assert_eq!(
        seed_rereads(output.triggers())
            .into_iter()
            .map(|(id, slot, _)| (id, slot))
            .collect::<Vec<_>>(),
        [(subscription, 0)]
    );
}

#[test]
fn malformed_seed_answers_are_refused_and_a_null_value_admits_nobody() {
    let (mut engine, tables) = (served::<NoCheckpoint>(DEPENDENT_DDL), tables());
    let subscription = engine.register(alice(&[7])).unwrap().subscription_id;
    let install = |engine: &mut Engine, rows| {
        engine.install(
            subscription,
            TermSeedInstall {
                slot: 0,
                rows,
                fence: None,
            },
        )
    };
    for rows in [
        vec![vec![Value::String("bob".into()), Value::Int(7)]],
        vec![vec![Value::String("alice".into())]],
        vec![vec![Value::String("alice".into()), Value::Missing]],
    ] {
        let refused = install(&mut engine, rows.clone());
        assert!(
            matches!(refused, Err(InstallError::TermSeedRow { slot: 0, .. })),
            "{rows:?}: {refused:?}"
        );
    }
    let unknown = engine.install(
        99,
        TermSeedInstall {
            slot: 0,
            rows: Vec::new(),
            fence: None,
        },
    );
    assert!(
        matches!(unknown, Err(InstallError::UnknownSubscription(99))),
        "{unknown:?}"
    );

    let installed = install(
        &mut engine,
        vec![
            vec![Value::String("alice".into()), Value::Null],
            seed_row(7),
        ],
    )
    .unwrap();
    assert_eq!(installed.narrowings, []);
    let output = engine.dispatch(&doc(tables.docs, 1, 7)).unwrap();
    assert_eq!(output.notifications().inserted(), &[1]);
}

#[test]
fn followed_member_policies_reading_an_unserved_table_are_refused() {
    const MEMBERS: &str = "CREATE TABLE team_members(team_id INTEGER, user_id TEXT, role TEXT, \
                           PRIMARY KEY(team_id, user_id));";
    const DOCS: &str = "CREATE TABLE docs(id INTEGER PRIMARY KEY, team_id INTEGER, title TEXT);";
    let mut engine = served::<NoCheckpoint>(&format!("{MEMBERS} {DOCS}"));
    engine.follow_access_rules(Arc::new(deployment::db(&format!(
        "CREATE TABLE teams(id INTEGER PRIMARY KEY, active BOOLEAN); {MEMBERS} {DOCS}
         ALTER TABLE team_members ENABLE ROW LEVEL SECURITY;
         CREATE POLICY members_p ON team_members FOR SELECT USING (
           EXISTS (SELECT 1 FROM teams WHERE teams.id = team_members.team_id AND teams.active));"
    ))));
    let refused = engine.describe_terms(&SubscriptionRequest::new(
        1u64,
        "SELECT * FROM docs WHERE team_id IN (SELECT team_id FROM team_members \
         WHERE user_id = current_setting('app.user_id', true))",
    ));
    assert!(
        matches!(
            &refused,
            Err(RegisterError::MembershipTermRefused(reason))
                if reason.contains("served catalog does not hold")
        ),
        "{refused:?}"
    );
}

#[test]
fn a_restart_rereads_every_restated_term() {
    let store = TempStore::new();
    let database = deployment::db(DEPENDENT_DDL);
    let docs = table_id(&database, "docs");
    let mut engine = crate::common::store::StoredEngine::with_storage(
        database,
        PostgreSqlDialect {},
        store.path(),
    )
    .unwrap()
    .into_parts()
    .0
    .with_deployment(deployment());
    let subscription = engine.register(alice(&[7])).unwrap().subscription_id;
    engine.snapshot_table(docs).unwrap();
    drop(engine);

    let mut restored = store
        .open(deployment::db(DEPENDENT_DDL))
        .with_deployment(deployment());
    let output = restored.dispatch(&doc(docs, 1, 7)).unwrap();
    assert_eq!(output.notifications().inserted(), &[] as &[u64]);
    assert_eq!(output.notifications().unanswered().len(), 1);
    assert_eq!(
        seed_rereads(output.triggers())
            .into_iter()
            .map(|(id, slot, _)| (id, slot))
            .collect::<Vec<_>>(),
        [(subscription, 0)]
    );
}

#[test]
fn clock_reading_member_policies_are_served_and_reread_on_demand() {
    let mut engine = served::<NoCheckpoint>(CLOCK_DDL);
    let seed_sql = seed_sql(&engine);
    let subscription = engine.register(alice(&[7])).unwrap().subscription_id;
    assert_eq!(
        seed_rereads(&engine.clock_term_rereads()),
        [(subscription, 0, seed_sql)]
    );

    let mut engine = served::<NoCheckpoint>(DEPENDENT_DDL);
    engine.register(alice(&[7])).unwrap();
    assert_eq!(seed_rereads(&engine.clock_term_rereads()), []);
}

type Rows = Vec<Vec<Value<Postgres>>>;

struct Scripted(Arc<ScriptedReads>);

struct AsyncScripted(Arc<ScriptedReads>);

struct ScriptedReads {
    seed: parking_lot::Mutex<Rows>,
    fences: parking_lot::Mutex<Vec<PgLsn>>,
    reads: parking_lot::Mutex<Vec<(String, String)>>,
    cursors: parking_lot::Mutex<Vec<Option<Rows>>>,
}

impl ScriptedReads {
    fn new(seed: Rows) -> Self {
        Self::fenced(seed, Vec::new())
    }

    /// Reads answering `seed`, the first ones taken at `fences` in order and
    /// the rest at no fence.
    fn fenced(seed: Rows, mut fences: Vec<PgLsn>) -> Self {
        fences.reverse();
        Self {
            seed: parking_lot::Mutex::new(seed),
            fences: parking_lot::Mutex::new(fences),
            reads: parking_lot::Mutex::default(),
            cursors: parking_lot::Mutex::default(),
        }
    }

    fn open(&self, query: &subql::reexec::ReadQuery<'_, Postgres>, auth: &str) -> CursorId {
        self.reads
            .lock()
            .push((query.sql().to_string(), auth.to_string()));
        let rows = if query.sql().contains("team_members") {
            self.seed.lock().clone()
        } else {
            Vec::new()
        };
        let mut cursors = self.cursors.lock();
        cursors.push(Some(rows));
        CursorId(u64::try_from(cursors.len() - 1).unwrap())
    }

    fn fetch(&self, cursor: CursorId) -> Snapshot<RowPage<Postgres>, PgLsn> {
        let rows = self.cursors.lock()[usize::try_from(cursor.0).unwrap()]
            .take()
            .unwrap_or_default();
        Snapshot {
            value: RowPage {
                columns: vec!["user_id".into(), "team_id".into()],
                rows,
                more: false,
            },
            fence: self.fences.lock().pop(),
        }
    }
}

impl Connector for Scripted {
    type AuthContext = String;
    type Error = Infallible;
    type Checkpoint = PgLsn;
    type Backend = Postgres;

    fn failure_class(&self, _error: &Self::Error) -> subql::reexec::FailureClass {
        subql::reexec::FailureClass::Transient
    }

    fn execute_scalar(
        &self,
        _query: &subql::reexec::ReadQuery<'_, Postgres>,
        _kind: ScalarFamily,
        _auth: &Self::AuthContext,
    ) -> Result<(Value<Postgres>, Option<PgLsn>), Self::Error> {
        unreachable!("no scalar is registered")
    }

    fn read_page(
        &self,
        _query: &subql::reexec::ReadQuery<'_, Postgres>,
        _max_bytes: usize,
        _auth: &Self::AuthContext,
    ) -> Result<Snapshot<RowPage<Postgres>, PgLsn>, Self::Error> {
        unreachable!("whole reads go through cursors")
    }

    fn open_cursor(
        &self,
        query: &subql::reexec::ReadQuery<'_, Postgres>,
        auth: &Self::AuthContext,
    ) -> Result<CursorId, CursorError<Self::Error>> {
        Ok(self.0.open(query, auth))
    }

    fn fetch_cursor(
        &self,
        cursor: CursorId,
        _max_bytes: usize,
    ) -> Result<Snapshot<RowPage<Postgres>, PgLsn>, CursorError<Self::Error>> {
        Ok(self.0.fetch(cursor))
    }

    fn close_cursor(&self, _cursor: CursorId) -> Result<(), CursorError<Self::Error>> {
        Ok(())
    }
}

impl AsyncConnector for AsyncScripted {
    type AuthContext = String;
    type Error = Infallible;
    type Checkpoint = PgLsn;
    type Backend = Postgres;

    fn failure_class(&self, _error: &Self::Error) -> subql::reexec::FailureClass {
        subql::reexec::FailureClass::Transient
    }

    fn execute_scalar(
        &self,
        _query: &subql::reexec::ReadQuery<'_, Postgres>,
        _kind: ScalarFamily,
        _auth: &Self::AuthContext,
    ) -> impl core::future::Future<Output = Result<(Value<Postgres>, Option<PgLsn>), Self::Error>> + Send
    {
        core::future::poll_fn(|_| unreachable!("no scalar is registered"))
    }

    fn read_page(
        &self,
        _query: &subql::reexec::ReadQuery<'_, Postgres>,
        _max_bytes: usize,
        _auth: &Self::AuthContext,
    ) -> impl core::future::Future<Output = Result<Snapshot<RowPage<Postgres>, PgLsn>, Self::Error>> + Send
    {
        core::future::poll_fn(|_| unreachable!("whole reads go through cursors"))
    }

    fn open_cursor(
        &self,
        query: &subql::reexec::ReadQuery<'_, Postgres>,
        auth: &Self::AuthContext,
    ) -> impl core::future::Future<Output = Result<CursorId, CursorError<Self::Error>>> + Send {
        core::future::ready(Ok(self.0.open(query, auth)))
    }

    fn fetch_cursor(
        &self,
        cursor: CursorId,
        _max_bytes: usize,
    ) -> impl core::future::Future<
        Output = Result<Snapshot<RowPage<Postgres>, PgLsn>, CursorError<Self::Error>>,
    > + Send {
        core::future::ready(Ok(self.0.fetch(cursor)))
    }

    fn close_cursor(
        &self,
        _cursor: CursorId,
    ) -> impl core::future::Future<Output = Result<(), CursorError<Self::Error>>> + Send {
        core::future::ready(Ok(()))
    }
}

#[test]
fn the_wrapper_reads_the_seed_as_the_subscriber_and_delivers_its_narrowings() {
    let database = deployment::db(CLOCK_DDL);
    let docs = table_id(&database, "docs");
    let reads = Arc::new(ScriptedReads::new(vec![seed_row(7), seed_row(9)]));
    let mut engine = AutoResolvingEngine::new(
        SubscriptionEngine::<TestEvent<Postgres>, DefaultIds, ParserDB>::new(
            database,
            PostgreSqlDialect {},
        )
        .with_deployment(deployment()),
        SyncMode(Scripted(Arc::clone(&reads))),
    );
    let seed_sql = {
        let described = engine.describe_terms(&alice(&[])).unwrap();
        let [TermDescription::Membership(membership)] = described.as_slice() else {
            panic!("one membership seed read, got {described:?}")
        };
        membership.seed_sql.clone()
    };
    let subscription = engine
        .register(alice(&[7]), "alice".to_string())
        .unwrap()
        .subscription_id;

    assert_eq!(engine.requeue_clock_terms(), 1);
    let resolved = engine.resolve_collect().unwrap();
    assert_eq!(
        reads.reads.lock().as_slice(),
        [(seed_sql, "alice".to_string())]
    );
    let [narrowing] = resolved.narrowings.as_slice() else {
        panic!("team 9 enters, got {:?}", resolved.narrowings)
    };
    assert_eq!(narrowing.subscription, subscription);
    assert_eq!(narrowing.values, [Value::Int(9)]);
    assert!(narrowing.entered);

    let dispatched = engine.apply_leaving_reads_queued(&doc(docs, 1, 9)).unwrap();
    assert_eq!(dispatched.engine.inserted(), &[1]);
}

#[tokio::test(flavor = "current_thread")]
async fn the_async_wrapper_reads_a_twice_queued_seed_once() {
    let reads = Arc::new(ScriptedReads::new(vec![seed_row(7), seed_row(9)]));
    let mut engine = AutoResolvingEngine::new(
        served::<NoCheckpoint>(CLOCK_DDL),
        AsyncMode::new(AsyncScripted(Arc::clone(&reads))),
    );
    let subscription = engine
        .register(alice(&[7]), "alice".to_string())
        .unwrap()
        .subscription_id;

    assert_eq!(engine.requeue_clock_terms(), 1);
    assert_eq!(engine.requeue_clock_terms(), 1);
    let resolved = engine.resolve_collect().await.unwrap();
    assert_eq!(reads.reads.lock().len(), 1);
    assert_eq!(reads.reads.lock()[0].1, "alice");
    let [narrowing] = resolved.narrowings.as_slice() else {
        panic!("team 9 enters, got {:?}", resolved.narrowings)
    };
    assert_eq!(narrowing.subscription, subscription);
    assert_eq!(narrowing.values, [Value::Int(9)]);
    assert!(narrowing.entered);
}

/// A team change at 10 queues a reread whose first answer was taken at 5.
fn team_change_read_early() -> (
    Arc<ScriptedReads>,
    Engine<PgLsn>,
    TestEvent<Postgres, PgLsn>,
) {
    let reads = Arc::new(ScriptedReads::fenced(Vec::new(), vec![PgLsn(5), PgLsn(10)]));
    let change = team(tables().teams, 7, true, false).with_checkpoint(PgLsn(10));
    (reads, served::<PgLsn>(DEPENDENT_DDL), change)
}

fn assert_left_on_first_read(reads: &ScriptedReads, narrowings: &[subql::TermNarrowing<Postgres>]) {
    assert_eq!(reads.reads.lock().len(), 1);
    let [narrowing] = narrowings else {
        panic!("team 7 leaves, got {narrowings:?}")
    };
    assert_eq!(narrowing.values, [Value::Int(7)]);
    assert!(!narrowing.entered);
}

#[test]
fn the_wrapper_reads_again_when_its_answer_predates_the_change() {
    let (reads, engine, change) = team_change_read_early();
    let mut engine = AutoResolvingEngine::new(engine, SyncMode(Scripted(Arc::clone(&reads))));
    engine.register(alice(&[7]), "alice".to_string()).unwrap();
    engine.apply_leaving_reads_queued(&change).unwrap();
    let resolved = engine.resolve_collect().unwrap();
    assert_left_on_first_read(&reads, &resolved.narrowings);
    let resolved = engine.resolve_collect().unwrap();
    assert_eq!(reads.reads.lock().len(), 2);
    assert_eq!(resolved.narrowings, []);
    assert_eq!(engine.resolve_collect().unwrap().narrowings, []);
    assert_eq!(reads.reads.lock().len(), 2);
}

#[tokio::test(flavor = "current_thread")]
async fn the_async_wrapper_reads_again_when_its_answer_predates_the_change() {
    let (reads, engine, change) = team_change_read_early();
    let mut engine =
        AutoResolvingEngine::new(engine, AsyncMode::new(AsyncScripted(Arc::clone(&reads))));
    engine.register(alice(&[7]), "alice".to_string()).unwrap();
    engine.apply_leaving_reads_queued(&change).unwrap();
    let resolved = engine.resolve_collect().await.unwrap();
    assert_left_on_first_read(&reads, &resolved.narrowings);
    let resolved = engine.resolve_collect().await.unwrap();
    assert_eq!(reads.reads.lock().len(), 2);
    assert_eq!(resolved.narrowings, []);
    assert_eq!(engine.resolve_collect().await.unwrap().narrowings, []);
    assert_eq!(reads.reads.lock().len(), 2);
}

#[test]
fn the_wrapper_reads_the_seed_of_a_session_registered_while_its_consumer_awaits() {
    let (reads, engine, change) = team_change_read_early();
    let mut engine = AutoResolvingEngine::new(engine, SyncMode(Scripted(Arc::clone(&reads))));
    engine
        .register(
            alice(&[7]).scope(SubscriptionScope::Session(1)),
            "alice".to_string(),
        )
        .unwrap();
    engine.apply_leaving_reads_queued(&change).unwrap();
    let second = engine
        .register(
            alice(&[7]).scope(SubscriptionScope::Session(2)),
            "alice".to_string(),
        )
        .unwrap()
        .subscription_id;
    engine.unregister_session(1);

    let resolved = engine.resolve_collect().unwrap();
    let [narrowing] = resolved.narrowings.as_slice() else {
        panic!("team 7 leaves, got {:?}", resolved.narrowings)
    };
    assert_eq!(narrowing.subscription, second);
    assert!(!narrowing.entered);
}

#[test]
fn a_subscription_registered_before_wrapping_cannot_reread_its_seed() {
    let mut engine = served::<NoCheckpoint>(CLOCK_DDL);
    let subscription = engine.register(alice(&[7])).unwrap().subscription_id;
    let reads = Arc::new(ScriptedReads::new(Vec::new()));
    let mut engine = AutoResolvingEngine::new(engine, SyncMode(Scripted(Arc::clone(&reads))));
    assert_eq!(engine.requeue_clock_terms(), 1);
    let refused = engine.resolve_collect();
    assert!(
        matches!(
            refused,
            Err(subql::reexec::ReExecError::Unadopted { subscription: id }) if id == subscription
        ),
        "{refused:?}"
    );
    assert_eq!(reads.reads.lock().len(), 0);
}

#[test]
fn an_adopted_engine_rereads_every_restated_term() {
    let store = TempStore::new();
    let mut engine = crate::common::store::StoredEngine::with_storage(
        deployment::db(DEPENDENT_DDL),
        PostgreSqlDialect {},
        store.path(),
    )
    .unwrap()
    .into_parts()
    .0
    .with_deployment(deployment());
    let seed_sql = seed_sql(&engine);
    let subscription = engine.register(alice(&[7])).unwrap().subscription_id;
    engine.snapshot_table(tables().docs).unwrap();
    drop(engine);

    let reads = Arc::new(ScriptedReads::new(vec![seed_row(9)]));
    let restored = crate::common::store::StoredEngine::with_storage(
        deployment::db(DEPENDENT_DDL),
        PostgreSqlDialect {},
        store.path(),
    )
    .unwrap();
    let mut engine = AutoResolvingEngine::adopt(
        restored,
        SyncMode(Scripted(Arc::clone(&reads))),
        |_| "alice".to_string(),
        |_| "alice".to_string(),
    );
    let resolved = engine.resolve_collect().unwrap();
    assert_eq!(
        reads.reads.lock().as_slice(),
        [(seed_sql, "alice".to_string())]
    );
    let mut moved: Vec<_> = resolved
        .narrowings
        .iter()
        .map(|narrowing| {
            (
                narrowing.subscription,
                narrowing.values.clone(),
                narrowing.entered,
            )
        })
        .collect();
    moved.sort_by_key(|(_, _, entered)| *entered);
    assert_eq!(
        moved,
        [
            (subscription, vec![Value::Int(7)], false),
            (subscription, vec![Value::Int(9)], true)
        ]
    );
}
