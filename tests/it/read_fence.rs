//! Every value the engine sets from a database read judges the stream's
//! changes against that read's snapshot, so a change the read holds is never
//! applied again and a change it missed is never lost.
//!
//! One Postgres read throughout, with snapshot `740:745:742` and WAL insert
//! position 2000 read after it. Against it, xid 741 committed at 1500 is seen
//! and arrives late. Xid 743 committed at 1800 is seen, though it committed
//! after any position read before the snapshot. Xid 742 committed at 1200 is
//! still running in the snapshot, as while it waits on a synchronous standby,
//! so the read missed it. Everything from 2000 on is beyond the read.

#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::reexec::{
    AsyncConnector, AsyncMode, AutoResolvingEngine, ReExecutionRead, ReadQuery, RowPage, Snapshot,
};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, AggregateResultValue, AggregateSeedInstall, AggregateValueChange,
    DefaultIds, GroupedScalarInstall, GroupedScalarSeedInstall, Install, PgCommitPosition, PgLsn,
    PgSnapshotFence, PgXid, ScalarInstall, SubscriptionEngine, SubscriptionRequest, TableId,
};

const DDL: &str = "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT, status TEXT);";

type Event = TestEvent<Pg18, PgCommitPosition>;
type Engine = SubscriptionEngine<Event, DefaultIds, ParserDB>;

fn engine() -> (Engine, TableId) {
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    let orders = catalog_helpers::table_id::<Postgres, _>(&catalog, "orders").unwrap();
    (SubscriptionEngine::new(catalog), orders)
}

fn read_fence() -> PgSnapshotFence {
    PgSnapshotFence::parse("740:745:742", PgLsn(2000)).unwrap()
}

/// A read taken long before, which every change below passes.
fn early_fence() -> PgSnapshotFence {
    PgSnapshotFence::parse("700:701:", PgLsn(1000)).unwrap()
}

fn row(id: i64, region: &str, amount: i64) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(id),
        Value::String(region.into()),
        Value::Int(amount),
        Value::String("paid".into()),
    ]
}

const fn at(commit_lsn: u64, xid: u32) -> PgCommitPosition {
    PgCommitPosition::new(PgLsn(commit_lsn), PgXid(xid), 1)
}

fn insert(
    orders: TableId,
    id: i64,
    region: &str,
    amount: i64,
    position: PgCommitPosition,
) -> Event {
    Event::insert(orders, row(id, region, amount))
        .with_pk_columns([0u16])
        .with_checkpoint(position)
}

fn delete(
    orders: TableId,
    id: i64,
    region: &str,
    amount: i64,
    position: PgCommitPosition,
) -> Event {
    Event::delete(orders, row(id, region, amount))
        .with_pk_columns([0u16])
        .with_checkpoint(position)
}

fn register(engine: &mut Engine, sql: &str) -> u64 {
    engine
        .register(SubscriptionRequest::new(7u64, sql))
        .unwrap()
        .subscription_id
}

fn folded(updates: &[subql::AggregateValueUpdate<DefaultIds>]) -> Vec<AggValue> {
    updates
        .iter()
        .map(|update| update.folded_value().expect("a folded value"))
        .collect()
}

#[test]
fn a_seeded_count_applies_exactly_the_changes_its_read_missed() {
    let (mut engine, orders) = engine();
    let sub = register(
        &mut engine,
        "SELECT COUNT(*) FROM orders WHERE status = 'paid'",
    );

    // Delivered while the read runs, invisible to its snapshot.
    engine
        .aggregate_updates(&insert(orders, 1, "north", 5, at(1200, 742)))
        .unwrap();

    // The read counted 741 and 743.
    let installed = Install::install(
        &mut engine,
        sub,
        AggregateSeedInstall {
            rows: vec![vec![Value::Int(2)]],
            fence: Some(read_fence()),
        },
    )
    .unwrap();
    assert_eq!(folded(&installed), vec![AggValue::CountStar(3)]);

    for held in [
        insert(orders, 2, "north", 5, at(1500, 741)),
        insert(orders, 3, "north", 5, at(1800, 743)),
    ] {
        let late = engine.aggregate_updates(&held).unwrap();
        assert!(
            late.is_empty(),
            "the read already counted it, got {:?}",
            folded(&late)
        );
    }

    let beyond = engine
        .aggregate_updates(&insert(orders, 4, "north", 5, at(2100, 746)))
        .unwrap();
    assert_eq!(folded(&beyond), vec![AggValue::CountStar(4)]);
}

const fn scalar(value: i64) -> AggregateValueChange<Pg18> {
    AggregateValueChange::Set(AggregateResultValue::Scalar(Value::Int(value)))
}

#[test]
fn a_scoped_group_read_keeps_what_it_missed_and_drops_what_it_holds() {
    let (mut engine, orders) = engine();
    let sub = register(
        &mut engine,
        "SELECT region, MIN(amount) FROM orders WHERE status = 'paid' GROUP BY region",
    );
    // North holds amounts 4 and 3.
    let opening = Install::install(
        &mut engine,
        sub,
        GroupedScalarSeedInstall {
            rows: vec![vec![
                Value::String("north".into()),
                Value::Int(3),
                Value::Int(2),
            ]],
            fence: Some(early_fence()),
        },
    )
    .unwrap();
    let north = opening.updates[0].group.clone().unwrap();

    // Removing the extreme asks for a read of north alone.
    let displaced = engine
        .dispatch(&delete(orders, 10, "north", 3, at(1100, 720)))
        .unwrap();
    assert!(matches!(
        displaced.triggers()[0].read,
        ReExecutionRead::GroupedScalar { .. }
    ));
    // Delivered before the read lands, invisible to its snapshot.
    engine
        .dispatch(&insert(orders, 11, "north", 9, at(1200, 742)))
        .unwrap();

    // The read saw 4 and the late 741 row worth 7.
    let installed = Install::install(
        &mut engine,
        sub,
        GroupedScalarInstall {
            group: north.key,
            row: vec![Value::Int(4), Value::Int(2)],
            checkpoint: Some(at(1100, 720)),
            fence: Some(read_fence()),
        },
    )
    .unwrap();
    assert_eq!(installed.updates[0].change, scalar(4));
    assert!(installed.triggers.is_empty());

    let late = engine
        .dispatch(&insert(orders, 12, "north", 7, at(1500, 741)))
        .unwrap();
    assert!(late.aggregate_updates().is_empty() && late.triggers().is_empty());

    // Three rows are left, 9, 7 and 4, so the third delete empties the group.
    for (id, amount, lsn) in [(11, 9, 2100), (12, 7, 2200)] {
        let output = engine
            .dispatch(&delete(orders, id, "north", amount, at(lsn, 750)))
            .unwrap();
        assert!(output.aggregate_updates().is_empty() && output.triggers().is_empty());
    }
    let emptied = engine
        .dispatch(&delete(orders, 13, "north", 4, at(2300, 751)))
        .unwrap();
    assert!(emptied.triggers().is_empty(), "no row is left to read");
    assert_eq!(
        emptied.aggregate_updates()[0].change,
        AggregateValueChange::Remove
    );
}

#[test]
fn a_scoped_group_read_whose_answer_a_missed_delete_removed_asks_again() {
    let (mut engine, orders) = engine();
    let sub = register(
        &mut engine,
        "SELECT region, MIN(amount) FROM orders WHERE status = 'paid' GROUP BY region",
    );
    let opening = Install::install(
        &mut engine,
        sub,
        GroupedScalarSeedInstall {
            rows: vec![vec![
                Value::String("north".into()),
                Value::Int(3),
                Value::Int(3),
            ]],
            fence: Some(early_fence()),
        },
    )
    .unwrap();
    let north = opening.updates[0].group.clone().unwrap();
    engine
        .dispatch(&delete(orders, 10, "north", 3, at(1100, 720)))
        .unwrap();
    engine
        .dispatch(&delete(orders, 11, "north", 5, at(1200, 742)))
        .unwrap();

    // The read still saw the 742 row worth 5 as the smallest.
    let installed = Install::install(
        &mut engine,
        sub,
        GroupedScalarInstall {
            group: north.key.clone(),
            row: vec![Value::Int(5), Value::Int(2)],
            checkpoint: Some(at(1100, 720)),
            fence: Some(read_fence()),
        },
    )
    .unwrap();
    assert!(installed.updates.is_empty(), "{:?}", installed.updates);
    assert!(matches!(
        &installed.triggers[..],
        [trigger] if matches!(&trigger.read, ReExecutionRead::GroupedScalar { group, .. } if *group == north.key)
    ));

    // The next read holds that delete, so its answer stands.
    let reread = Install::install(
        &mut engine,
        sub,
        GroupedScalarInstall {
            group: north.key,
            row: vec![Value::Int(6), Value::Int(1)],
            checkpoint: Some(at(1100, 720)),
            fence: Some(PgSnapshotFence::parse("760:760:", PgLsn(3000)).unwrap()),
        },
    )
    .unwrap();
    assert_eq!(reread.updates[0].change, scalar(6));
    assert!(reread.triggers.is_empty());
}

/// Serves queued answers, each with the fence of the read that produced it.
struct FencedReads {
    answers: std::sync::Mutex<Vec<(Value<Postgres>, PgSnapshotFence)>>,
    calls: std::sync::atomic::AtomicUsize,
    fence_reads: std::sync::atomic::AtomicUsize,
}

impl FencedReads {
    /// `answers` in the order the reads get them.
    fn new(answers: Vec<(Value<Postgres>, PgSnapshotFence)>) -> Self {
        Self {
            answers: std::sync::Mutex::new(answers.into_iter().rev().collect()),
            calls: std::sync::atomic::AtomicUsize::new(0),
            fence_reads: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn fence_reads(&self) -> usize {
        self.fence_reads.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The database now, after every transaction the tests commit.
    fn current_fence(&self) -> PgSnapshotFence {
        self.fence_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        PgSnapshotFence::parse("760:760:", PgLsn(3000)).unwrap()
    }

    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn answer(&self) -> Result<(Value<Postgres>, Option<PgSnapshotFence>), FencedReadError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let (value, fence) = self
            .answers
            .lock()
            .unwrap()
            .pop()
            .ok_or(FencedReadError::Unqueued)?;
        Ok((value, Some(fence)))
    }

    /// A scoped group read, answered as the queued extreme over two rows.
    fn group_page(&self) -> Result<Snapshot<RowPage<Pg18>, PgCommitPosition>, FencedReadError> {
        let (value, fence) = self.answer()?;
        Ok(Snapshot {
            value: RowPage {
                columns: vec!["v".into(), "c1".into()],
                rows: vec![vec![value, Value::Int(2)]],
                more: false,
            },
            fence,
        })
    }
}

#[derive(Debug, thiserror::Error)]
enum FencedReadError {
    #[error("no answer is queued")]
    Unqueued,
}

#[allow(clippy::manual_async_fn)]
impl AsyncConnector for FencedReads {
    type AuthContext = ();
    type Error = FencedReadError;
    type Checkpoint = PgCommitPosition;
    type Version = Pg18;

    fn failure_class(&self, _error: &Self::Error) -> subql::reexec::FailureClass {
        subql::reexec::FailureClass::Transient
    }

    fn execute_scalar(
        &self,
        _query: &ReadQuery<'_, Pg18>,
        _kind: ScalarFamily,
        _auth: &(),
    ) -> impl core::future::Future<
        Output = Result<(Value<Postgres>, Option<PgSnapshotFence>), FencedReadError>,
    > + Send {
        let answer = self.answer();
        async move { answer }
    }

    fn read_page(
        &self,
        _query: &ReadQuery<'_, Pg18>,
        _max_bytes: usize,
        _auth: &(),
    ) -> impl core::future::Future<
        Output = Result<Snapshot<RowPage<Pg18>, PgCommitPosition>, FencedReadError>,
    > + Send {
        let page = self.group_page();
        async move { page }
    }

    fn read_fence(
        &self,
        _auth: &(),
    ) -> impl core::future::Future<Output = Result<Option<PgSnapshotFence>, FencedReadError>> + Send
    {
        let fence = self.current_fence();
        async move { Ok(Some(fence)) }
    }
}

const MIN_PAID: &str = "SELECT MIN(amount) FROM orders WHERE status = 'paid'";

/// The read answers 5 though the 742 delete of the row worth 5 already
/// arrived, and the second read, which sees it, answers 6.
fn two_reads() -> FencedReads {
    FencedReads::new(vec![
        (Value::Int(5), read_fence()),
        (
            Value::Int(6),
            PgSnapshotFence::parse("760:760:", PgLsn(3000)).unwrap(),
        ),
    ])
}

fn fenced_engine<M: subql::reexec::ResolverMode<Pg18, AuthContext = ()>>(
    mode: M,
) -> (
    AutoResolvingEngine<Event, DefaultIds, ParserDB, M>,
    TableId,
    u64,
) {
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    let orders = catalog_helpers::table_id::<Postgres, _>(&catalog, "orders").unwrap();
    let mut engine = AutoResolvingEngine::new(
        SubscriptionEngine::<Event, DefaultIds, ParserDB>::new(catalog),
        mode,
    );
    let sub = engine
        .register(SubscriptionRequest::new(7u64, MIN_PAID), ())
        .unwrap()
        .subscription_id;
    Install::install(
        &mut engine,
        sub,
        ScalarInstall {
            value: Value::Int(4),
            checkpoint: None,
            fence: Some(early_fence()),
        },
    )
    .unwrap();
    (engine, orders, sub)
}

#[test]
fn the_async_engine_holds_a_second_read_until_the_next_drain() {
    let (mut engine, orders, _) = fenced_engine(AsyncMode::new(two_reads()));
    drop(
        engine
            .apply(&delete(orders, 10, "north", 4, at(1100, 720)))
            .unwrap(),
    );
    drop(
        engine
            .apply(&delete(orders, 11, "north", 5, at(1200, 742)))
            .unwrap(),
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let first = runtime.block_on(engine.resolve_collect()).unwrap();
    assert!(
        first.scalar_updates.is_empty(),
        "{:?}",
        first.scalar_updates
    );
    assert_eq!(engine.connector().calls(), 1);
    assert_eq!(engine.pending_read_count(), 1, "the second read waits");

    let second = runtime.block_on(engine.resolve_collect()).unwrap();
    assert_eq!(engine.connector().calls(), 2);
    assert_eq!(second.scalar_updates[0].value, Value::Int(6));
    assert_eq!(engine.pending_read_count(), 0);
}

#[test]
fn the_async_engine_serves_a_fence_read_through_its_connector() {
    let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).unwrap();
    let orders = catalog_helpers::table_id::<Postgres, _>(&catalog, "orders").unwrap();
    let mut engine = AutoResolvingEngine::new(
        SubscriptionEngine::<Event, DefaultIds, ParserDB>::new(catalog)
            .with_max_changes_during_aggregate_read(2),
        AsyncMode::new(FencedReads::new(Vec::new())),
    );
    let sub = engine
        .register(SubscriptionRequest::new(7u64, MIN_PAID), ())
        .unwrap()
        .subscription_id;
    Install::install(
        &mut engine,
        sub,
        ScalarInstall {
            value: Value::Int(4),
            checkpoint: None,
            fence: Some(early_fence()),
        },
    )
    .unwrap();
    drop(
        engine
            .apply(&insert(orders, 30, "north", 9, at(2100, 750)))
            .unwrap(),
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(engine.resolve_collect())
        .unwrap();

    assert_eq!(engine.connector().fence_reads(), 1);
    assert_eq!(engine.connector().calls(), 0, "no query ran");
    assert_eq!(engine.pending_read_count(), 0);
}
