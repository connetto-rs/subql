//! Row reads on an RLS table require the compile-time per-consumer request
//! type, and connector calls preserve one authorization value per subscription.
#![allow(clippy::unwrap_used)]

use core::convert::Infallible;
use hashbrown::HashMap;

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::reexec::{
    AsyncConnector, AsyncMode, AutoResolvingEngine, CursorError, CursorId, ReExecutionRead,
    RowPage, Snapshot,
};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggregateResultValue, AggregateValueChange, DefaultIds, GroupedScalarInstall,
    GroupedScalarSeedInstall, Install, NoCheckpoint, SubscriptionEngine, SubscriptionRequest,
    TableId,
};

const DDL: &str = "CREATE TABLE notes (id INT PRIMARY KEY, status TEXT); \
                   ALTER TABLE notes ENABLE ROW LEVEL SECURITY;";

type Registry = SubscriptionEngine<TestEvent<Pg18>, DefaultIds, ParserDB>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum RecordedOperation {
    Scalar,
    Page,
    Cursor,
}

#[derive(Default)]
struct AggregateRecordingState {
    bound_calls: Vec<(RecordedOperation, String, Vec<Value<Postgres>>)>,
    scalar_runs: HashMap<String, usize>,
    count_runs: HashMap<String, usize>,
    next_cursor: u64,
    cursors: HashMap<CursorId, RowPage<Pg18>>,
}

impl AggregateRecordingState {
    fn bound_calls(&self) -> Vec<(RecordedOperation, String, Vec<Value<Postgres>>)> {
        self.bound_calls.clone()
    }

    fn scalar_answer(
        &mut self,
        query: &subql::reexec::ReadQuery<'_, Pg18>,
        auth: &str,
    ) -> Value<Postgres> {
        let run = self.scalar_runs.entry(auth.to_string()).or_default();
        let value = match (auth, *run) {
            ("alice", 0) => 5,
            ("alice", _) => 3,
            ("bob", 0) => 8,
            ("bob", _) => 4,
            _ => 0,
        };
        *run += 1;
        self.bound_calls.push((
            RecordedOperation::Scalar,
            auth.to_string(),
            query.binds().to_vec(),
        ));
        Value::Int(value)
    }

    fn page_answer(
        &mut self,
        query: &subql::reexec::ReadQuery<'_, Pg18>,
        auth: &str,
    ) -> RowPage<Pg18> {
        self.bound_calls.push((
            RecordedOperation::Page,
            auth.to_string(),
            query.binds().to_vec(),
        ));
        let rows = if query.sql().contains("MIN") {
            let value = if auth == "alice" { 3 } else { 4 };
            vec![vec![Value::Int(value), Value::Int(1)]]
        } else {
            Vec::new()
        };
        RowPage {
            columns: Vec::new(),
            rows,
            more: false,
        }
    }

    fn open_cursor(&mut self, query: &subql::reexec::ReadQuery<'_, Pg18>, auth: &str) -> CursorId {
        self.bound_calls.push((
            RecordedOperation::Cursor,
            auth.to_string(),
            query.binds().to_vec(),
        ));
        let row = if query.sql().contains("GROUP BY") {
            let value = if auth == "alice" { 5 } else { 8 };
            vec![
                Value::String("paid".into()),
                Value::Int(value),
                Value::Int(1),
            ]
        } else {
            let run = self.count_runs.entry(auth.to_string()).or_default();
            let value = match (auth, *run) {
                ("alice", 0) => 1,
                ("alice", _) => 2,
                ("bob", 0) => 6,
                ("bob", _) => 7,
                _ => 0,
            };
            *run += 1;
            vec![Value::Int(value)]
        };
        self.next_cursor += 1;
        let cursor = CursorId(self.next_cursor);
        self.cursors.insert(
            cursor,
            RowPage {
                columns: Vec::new(),
                rows: vec![row],
                more: false,
            },
        );
        cursor
    }

    fn fetch_cursor(&mut self, cursor: CursorId) -> Result<RowPage<Pg18>, CursorError<Infallible>> {
        self.cursors
            .remove(&cursor)
            .ok_or(CursorError::Unknown(cursor))
    }

    fn close_cursor(&mut self, cursor: CursorId) {
        self.cursors.remove(&cursor);
    }
}

#[derive(Default)]
struct AsyncAggregateRecording {
    state: parking_lot::Mutex<AggregateRecordingState>,
}

impl AsyncAggregateRecording {
    fn bound_calls(&self) -> Vec<(RecordedOperation, String, Vec<Value<Postgres>>)> {
        self.state.lock().bound_calls()
    }
}

impl AsyncConnector for AsyncAggregateRecording {
    type AuthContext = String;
    type Error = Infallible;
    type Checkpoint = NoCheckpoint;
    type Version = Pg18;

    fn failure_class(&self, _error: &Self::Error) -> subql::reexec::FailureClass {
        subql::reexec::FailureClass::Transient
    }

    fn execute_scalar(
        &self,
        query: &subql::reexec::ReadQuery<'_, Pg18>,
        _kind: ScalarFamily,
        auth: &Self::AuthContext,
    ) -> impl core::future::Future<
        Output = Result<
            (
                Value<Postgres>,
                Option<<NoCheckpoint as subql::Checkpoint>::Fence>,
            ),
            Self::Error,
        >,
    > + Send {
        let answer = (self.state.lock().scalar_answer(query, auth), None);
        core::future::ready(Ok(answer))
    }

    fn read_page(
        &self,
        query: &subql::reexec::ReadQuery<'_, Pg18>,
        _max_bytes: usize,
        auth: &Self::AuthContext,
    ) -> impl core::future::Future<Output = Result<Snapshot<RowPage<Pg18>, NoCheckpoint>, Self::Error>>
           + Send {
        let answer = Snapshot {
            value: self.state.lock().page_answer(query, auth),
            fence: None,
        };
        core::future::ready(Ok(answer))
    }

    fn open_cursor(
        &self,
        query: &subql::reexec::ReadQuery<'_, Pg18>,
        auth: &Self::AuthContext,
    ) -> impl core::future::Future<Output = Result<CursorId, CursorError<Self::Error>>> + Send {
        let cursor = self.state.lock().open_cursor(query, auth);
        core::future::ready(Ok(cursor))
    }

    fn fetch_cursor(
        &self,
        cursor: CursorId,
        _max_bytes: usize,
    ) -> impl core::future::Future<
        Output = Result<Snapshot<RowPage<Pg18>, NoCheckpoint>, CursorError<Self::Error>>,
    > + Send {
        let answer = self
            .state
            .lock()
            .fetch_cursor(cursor)
            .map(|value| Snapshot { value, fence: None });
        core::future::ready(answer)
    }

    fn close_cursor(
        &self,
        cursor: CursorId,
    ) -> impl core::future::Future<Output = Result<(), CursorError<Self::Error>>> + Send {
        self.state.lock().close_cursor(cursor);
        core::future::ready(Ok(()))
    }
}

fn registry() -> (Registry, TableId) {
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("parse DDL");
    let table =
        catalog_helpers::table_id::<Postgres, _>(&catalog, "notes").expect("notes resolves");
    (SubscriptionEngine::new(catalog), table)
}

const KEYED_SQL: &str = "SELECT * FROM notes WHERE lower(status) = 'paid'";

type AsyncAggregateEngine =
    AutoResolvingEngine<TestEvent<Pg18>, DefaultIds, ParserDB, AsyncMode<AsyncAggregateRecording>>;

fn async_aggregate_engine() -> (AsyncAggregateEngine, TableId) {
    let (registry, table) = registry();
    (
        AutoResolvingEngine::new(registry, AsyncMode::new(AsyncAggregateRecording::default())),
        table,
    )
}

#[tokio::test(flavor = "current_thread")]
async fn per_consumer_async_read_forwards_auth_and_registration_binds() {
    let (mut engine, _) = async_aggregate_engine();
    let sql = "SELECT MIN(id) FROM notes WHERE id > $1";
    let alice = engine
        .register(
            SubscriptionRequest::new(1u64, sql)
                .binds(vec![Value::Int(0)])
                .database_reads_per_consumer(),
            String::from("alice"),
        )
        .expect("alice registers");
    let bob = engine
        .register(
            SubscriptionRequest::new(2u64, sql)
                .binds(vec![Value::Int(0)])
                .database_reads_per_consumer(),
            String::from("bob"),
        )
        .expect("bob registers");

    engine
        .snapshot(alice.subscription_id)
        .await
        .expect("alice snapshot");
    engine
        .snapshot(bob.subscription_id)
        .await
        .expect("bob snapshot");
    let mut calls = engine.connector().bound_calls();
    calls.sort_by(|left, right| left.1.cmp(&right.1));
    assert_eq!(
        calls,
        vec![
            (
                RecordedOperation::Scalar,
                String::from("alice"),
                vec![Value::Int(0)]
            ),
            (
                RecordedOperation::Scalar,
                String::from("bob"),
                vec![Value::Int(0)]
            )
        ]
    );
}

#[test]
fn per_consumer_grouped_extreme_insert_asks_before_opening_group() {
    let (mut registry, table) = registry();
    let registered = registry
        .register(
            SubscriptionRequest::new(1u64, "SELECT status, MIN(id) FROM notes GROUP BY status")
                .database_reads_per_consumer(),
        )
        .expect("grouped extreme registers");
    Install::install(
        &mut registry,
        registered.subscription_id,
        GroupedScalarSeedInstall {
            rows: vec![vec![
                Value::String("paid".into()),
                Value::Int(5),
                Value::Int(1),
            ]],
            fence: None,
        },
    )
    .expect("grouped seed installs");

    let event =
        TestEvent::<Pg18>::insert(table, vec![Value::Int(3), Value::String("secret".into())])
            .with_pk_columns([0u16]);
    let output = registry.dispatch(&event).expect("insert dispatches");
    assert!(output.aggregate_updates().is_empty());
    assert_eq!(output.triggers().len(), 1);
    let ReExecutionRead::GroupedScalar { group, query, .. } = &output.triggers()[0].read else {
        panic!("expected grouped scalar read")
    };
    assert!(
        query.sql().contains("\"status\" = $1"),
        "scoped query was {query:?}"
    );
    assert_eq!(query.binds(), &[Value::String("secret".into())]);

    let installed = Install::install(
        &mut registry,
        registered.subscription_id,
        GroupedScalarInstall {
            group: group.clone(),
            row: vec![Value::Int(3), Value::Int(1)],
            checkpoint: None::<NoCheckpoint>,
            fence: None,
        },
    )
    .expect("scoped grouped value installs");
    let identity = installed.updates[0]
        .group
        .as_ref()
        .expect("grouped update carries identity");
    assert_eq!(identity.key, *group);
    assert_eq!(identity.values, vec![Value::String("secret".into())]);
}

#[test]
fn delayed_group_read_recovers_identity_after_state_removal() {
    let (mut registry, table) = registry();
    let registered = registry
        .register(
            SubscriptionRequest::new(1u64, "SELECT status, MIN(id) FROM notes GROUP BY status")
                .database_reads_per_consumer(),
        )
        .expect("grouped extreme registers");
    Install::install(
        &mut registry,
        registered.subscription_id,
        GroupedScalarSeedInstall {
            rows: Vec::new(),
            fence: None,
        },
    )
    .expect("empty grouped seed installs");

    let first =
        TestEvent::<Pg18>::insert(table, vec![Value::Int(1), Value::String("secret".into())])
            .with_pk_columns([0u16]);
    let first = registry.dispatch(&first).expect("first insert dispatches");
    let ReExecutionRead::GroupedScalar { group, .. } = &first.triggers()[0].read else {
        panic!("expected grouped scalar read")
    };
    let group = group.clone();

    let second =
        TestEvent::<Pg18>::insert(table, vec![Value::Int(2), Value::String("secret".into())])
            .with_pk_columns([0u16]);
    let second = registry
        .dispatch(&second)
        .expect("second insert dispatches");
    assert!(matches!(
        &second.triggers()[0].read,
        ReExecutionRead::GroupedScalar {
            group: repeated,
            ..
        } if repeated == &group
    ));

    let deleted =
        TestEvent::<Pg18>::delete(table, vec![Value::Int(1), Value::String("secret".into())])
            .with_pk_columns([0u16]);
    let deleted = registry.dispatch(&deleted).expect("delete dispatches");
    assert!(deleted.aggregate_updates().is_empty());
    assert!(deleted.triggers().is_empty());

    let installed = Install::install(
        &mut registry,
        registered.subscription_id,
        GroupedScalarInstall {
            group: group.clone(),
            row: vec![Value::Int(2), Value::Int(1)],
            checkpoint: None::<NoCheckpoint>,
            fence: None,
        },
    )
    .expect("delayed grouped value installs");
    assert_eq!(installed.updates.len(), 1);
    let identity = installed.updates[0]
        .group
        .as_ref()
        .expect("grouped update carries identity");
    assert_eq!(identity.key, group);
    assert_eq!(identity.values, vec![Value::String("secret".into())]);
    assert_eq!(
        installed.updates[0].change,
        AggregateValueChange::Set(AggregateResultValue::Scalar(Value::Int(2)))
    );
}

#[test]
fn per_consumer_read_scope_survives_persistence() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().to_path_buf();
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("parse DDL");
    let (mut registry, first) = Registry::with_storage(catalog, path.clone())
        .expect("open store")
        .into_parts();
    assert_eq!(first.restored, [] as [subql::RestoredRead; 0]);
    let registered = registry
        .register(SubscriptionRequest::new(1u64, KEYED_SQL).database_reads_per_consumer())
        .expect("per-consumer read registers");
    drop(registry);

    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("parse DDL");
    let (restored, report) = Registry::with_storage(catalog, path)
        .expect("restore store")
        .into_parts();
    assert!(report.dropped.is_empty(), "{:?}", report.dropped);
    assert_eq!(restored.reread_count(), 1);
    assert_eq!(
        report.restored[0].subscription_id,
        registered.subscription_id
    );
}
