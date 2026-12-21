//! Whether one changed row enters, leaves or stays outside each
//! watcher's reach.
//!
//! [`VisibilityPolicy`] answers about one version of a row. A change
//! stream carries two, and the difference between them is what a client
//! has to be told: a row that moved out of reach must be taken back, not
//! silently dropped, or the client keeps data it may no longer see.
//!
//! This is the same shape subql already computes for a subscription
//! predicate, one layer up.
//!
//! # The current version is asked first, and often alone
//!
//! A watcher who can see the row as it is now receives it, whatever was
//! true before, so the previous version is consulted only when the
//! current one is absent or invisible to somebody. An event every
//! watcher can see costs one call. An event nobody can see costs two.
//! Neither grows with the size of the audience.
//!
//! The second call asks about every watcher rather than only the denied
//! ones, because [`VisibilityPolicy::may_see`] takes a contiguous slice
//! and [`Watcher`](VisibilityPolicy::Watcher) carries no `Clone` bound to
//! build a subset with. That costs extra questions inside one call, never
//! extra calls.
//!
//! # Keeping a row and gaining it
//!
//! [`Transition::Deliver`] gives one answer to a watcher who saw the row
//! before and to one who did not, which is what lets the previous version
//! go unasked. A caller that sends each watcher only the columns it may
//! read needs the difference. An update to columns a watcher cannot read
//! changes nothing the watcher holds, unless that update brought the row
//! into its reach, which a row-level policy can do because it reads every
//! column. Such a caller builds its buffer as
//! `Transitions::<Entry>::default()` and receives [`Entry::Keep`] or
//! [`Entry::Enter`] where [`Transition`] says `Deliver`. The previous
//! version of an update is then always asked, so an update costs two
//! calls and an insert still one.
//!
//! # Withdrawing is the safe direction
//!
//! Every call pre-fills `Withdraw`, and the combination only ever upgrades
//! out of it. So a call that fails partway leaves every watcher it did not
//! reach withdrawing, and a caller that ignores the error cannot leak a
//! row. [`Entry`] answers nobody before both versions are judged, so a
//! failure on the previous version leaves every watcher withdrawing and
//! none keeping. A client that receives a removal for a row it never held
//! applies a no-op, while the opposite assumption leaves it holding a row
//! it may no longer see.
//!
//! # What this cannot see
//!
//! Under `publish_via_partition_root`, a partitioned root whose replica
//! identity is `FULL` marks every old image it sends as complete. A
//! partition whose own replica identity is not `FULL` still sends its key
//! with `NULL` in every other column, and nothing in the event distinguishes
//! that padding from values. Such a row is judged on cells the source never
//! sent. Only the source closes that, which is why
//! [`REPLICA_IDENTITY_AUDIT_SQL`](crate::REPLICA_IDENTITY_AUDIT_SQL) covers
//! partitions as well as tables.

use pg_diesel::PgDieselDatabase;

use crate::backend::{ArrayCell, CdcEvent, Value};
use crate::visibility::{EventRow, RowView, Verdict, VisibilityPolicy};
use crate::{ColumnId, EventKind};

/// What one watcher must be told about one changed row.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Transition {
    /// The watcher could not see the row before and cannot see it now.
    /// Telling it anything would disclose that the row exists.
    Nothing,
    /// The watcher may see the row as it is now.
    Deliver,
    /// The watcher could see the row and cannot any more, so its copy has
    /// to be taken back. The default, so an unanswered question never
    /// leaks.
    #[default]
    Withdraw,
}

/// What one watcher must be told about one changed row, telling a row it
/// keeps from one it gains.
///
/// [`Transition`] with [`Deliver`](Transition::Deliver) split by whether
/// the watcher could see the row before. A buffer built as
/// `Transitions::<Entry>::default()` answers in it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Entry {
    /// The watcher could not see the row before and cannot see it now.
    /// Telling it anything would disclose that the row exists.
    Nothing,
    /// The watcher could not see the row before, or the row did not
    /// exist, and may see it now. It holds nothing of the row.
    Enter,
    /// The watcher could see the row before and may see it now. It holds
    /// the row already, so only what changed of what it may read is news.
    Keep,
    /// The watcher could see the row and cannot any more, so its copy has
    /// to be taken back. The default, so an unanswered question never
    /// keeps a row.
    #[default]
    Withdraw,
}

/// The vocabulary [`transitions`] answers in, named by the buffer's type.
///
/// [`Transition`] answers a watcher who sees the current version without
/// asking about the previous one, and [`Entry`] asks about the previous
/// version of every update to tell [`Entry::Keep`] from [`Entry::Enter`].
/// Sealed, because the fail-closed default rests on what each vocabulary
/// pre-fills and when it answers.
pub trait Answer: sealed::Sealed {}

impl Answer for Transition {}
impl Answer for Entry {}

mod sealed {
    /// What [`transitions`](super::transitions) needs of a vocabulary.
    /// Its `Default` is the pre-filled answer, which has to withdraw.
    pub trait Sealed: Copy + Default {
        /// The answer for a watcher who may see the current version, when
        /// the vocabulary gives it without asking about the previous one.
        fn seen_now() -> Option<Self>;

        /// The answer once both versions are judged, a version the event
        /// does not carry counting as denied.
        fn judged(now: bool, before: bool) -> Self;
    }
}

impl sealed::Sealed for Transition {
    fn seen_now() -> Option<Self> {
        Some(Self::Deliver)
    }

    fn judged(now: bool, before: bool) -> Self {
        match (now, before) {
            (true, _) => Self::Deliver,
            (false, true) => Self::Withdraw,
            (false, false) => Self::Nothing,
        }
    }
}

impl sealed::Sealed for Entry {
    fn seen_now() -> Option<Self> {
        None
    }

    fn judged(now: bool, before: bool) -> Self {
        match (now, before) {
            (true, true) => Self::Keep,
            (true, false) => Self::Enter,
            (false, true) => Self::Withdraw,
            (false, false) => Self::Nothing,
        }
    }
}

/// Why a transition could not be computed.
///
/// Distinct from a policy that answered "denied": each of these means the
/// question was never put, so a caller must not read the buffer as an
/// answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransitionError<E> {
    /// The event names no row, which today means a truncate. Reporting
    /// [`Transition::Nothing`] for it would read as "no watcher is
    /// affected", the opposite of what a truncate does.
    NotARowEvent,
    /// The event's table is not in the catalog, so no version of the row
    /// can be read.
    UnknownTable,
    /// The previous version of the row carries its key and nothing else,
    /// so whether a watcher could see it before is not knowable from this
    /// event.
    ///
    /// Postgres produces that under `REPLICA IDENTITY DEFAULT`. Reading
    /// it as [`Transition::Nothing`] would drop the row from a watcher's
    /// copy without telling it, so the question is refused instead. See
    /// [`REPLICA_IDENTITY_AUDIT_SQL`](crate::REPLICA_IDENTITY_AUDIT_SQL)
    /// for catching a misconfigured table once at startup rather than
    /// per event.
    IncompletePreviousImage,
    /// The policy could not reach an answer.
    Policy(E),
}

/// Scratch for [`transitions`], kept across events so no event allocates.
///
/// `A` is the [`Answer`] vocabulary, [`Transition`] unless the caller
/// asks for [`Entry`].
#[derive(Clone, Debug, Default)]
pub struct Transitions<A = Transition> {
    current: Vec<Verdict>,
    previous: Vec<Verdict>,
    out: Vec<A>,
}

impl Transitions {
    /// An empty buffer answering in [`Transition`], ready to be handed to
    /// [`transitions`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            current: Vec::new(),
            previous: Vec::new(),
            out: Vec::new(),
        }
    }
}

impl<A: Answer> Transitions<A> {
    /// Prepare to answer `watchers` questions, fail-closed.
    ///
    /// Sizes every buffer to exactly `watchers` entries, pre-fills the
    /// verdicts with [`Verdict::Deny`] and the answers with `Withdraw`. A
    /// stale answer never survives.
    ///
    /// Private because [`transitions`] does this itself on every call. A
    /// caller who could skip it would read a previous event's answers,
    /// and in the allow direction that hands a row to a watcher whose
    /// access has gone.
    fn reset(&mut self, watchers: usize) {
        Verdict::reset(&mut self.current, watchers);
        Verdict::reset(&mut self.previous, watchers);
        self.out.clear();
        self.out.resize(watchers, A::default());
    }

    /// One answer per watcher, positionally.
    #[must_use]
    pub fn get(&self) -> &[A] {
        &self.out
    }
}

/// Decide, for each watcher, what `event` does to its copy of the row.
///
/// Writes one answer per watcher into `buffers`, positionally, in the
/// [`Answer`] vocabulary the buffer names, sizing and pre-filling it first
/// so a previous event's answers cannot survive into this one. `buffers`
/// is scratch kept across events purely so no event allocates, never
/// state the caller maintains.
///
/// # Errors
///
/// [`TransitionError::NotARowEvent`] for a truncate,
/// [`TransitionError::UnknownTable`] when the catalog does not know the
/// event's table, [`TransitionError::IncompletePreviousImage`] when the
/// previous version has to be asked about and carries only its key, and
/// [`TransitionError::Policy`] when the policy could not answer. In every
/// case the buffer keeps whatever it had reached, with the rest still
/// withdrawing.
pub async fn transitions<P, E, A>(
    policy: &P,
    event: &E,
    db: &PgDieselDatabase,
    watchers: &[P::Watcher],
    buffers: &mut Transitions<A>,
) -> Result<(), TransitionError<P::Error>>
where
    P: VisibilityPolicy,
    E: CdcEvent<Version = P::Version> + Sync,
    A: Answer,
{
    buffers.reset(watchers.len());
    if event.kind() == EventKind::Truncate {
        return Err(TransitionError::NotARowEvent);
    }
    let current = EventRow::current(event, db);
    let previous = EventRow::previous(event, db);
    if current.is_none() && previous.is_none() {
        return Err(TransitionError::UnknownTable);
    }

    // A delete carries no current version, so its pre-filled denials
    // already say nobody can see the row as it is now.
    if let Some(row) = &current {
        policy
            .may_see(row, watchers, &mut buffers.current)
            .await
            .map_err(TransitionError::Policy)?;
    }
    // A vocabulary that answers a watcher who sees the current version
    // from that version alone writes the answer now, and stops when
    // everybody has one.
    if let Some(seen) = A::seen_now() {
        for (verdict, out) in buffers.current.iter().zip(buffers.out.iter_mut()) {
            if verdict.allowed() {
                *out = seen;
            }
        }
        if buffers.current.iter().all(|v| v.allowed()) {
            return Ok(());
        }
    }

    // An insert has no previous version because the row did not
    // exist, which is not the same as an image the event failed to
    // carry: nobody can lose what they never had.
    if let Some(row) = &previous {
        if is_key_only(row, event, db) {
            return Err(TransitionError::IncompletePreviousImage);
        }
        policy
            .may_see(row, watchers, &mut buffers.previous)
            .await
            .map_err(TransitionError::Policy)?;
    }
    for ((current, previous), out) in buffers
        .current
        .iter()
        .zip(buffers.previous.iter())
        .zip(buffers.out.iter_mut())
    {
        *out = A::judged(current.allowed(), previous.allowed());
    }
    Ok(())
}

/// Whether `row` carries its key and nothing else.
///
/// Postgres under any replica identity but `FULL` sends an update's or a
/// delete's old image as its key with `NULL` padding in every other column,
/// and the Postgres adaptor reads that padding as [`Value::Missing`] and
/// [`ArrayCell::Missing`], which mean "the source did not carry this cell"
/// and are different variants from SQL NULL.
///
/// One absent column beside a present one is not key-only: a single
/// unchanged large value can go unsent under `FULL`, and refusing that
/// would refuse a correctly configured database. A table whose every
/// column is part of the key has nothing to be missing, so it is never
/// key-only.
///
/// Stops at the first non-key cell the row does carry, so a correctly
/// configured table pays one read.
pub(crate) fn is_key_only<R, E>(row: &R, event: &E, db: &PgDieselDatabase) -> bool
where
    R: RowView,
    E: CdcEvent,
{
    // Unreachable through `transitions`, which resolves the table before
    // building either view. Answering "complete" here would send the
    // caller on to judge an image it cannot measure, and a wrong answer
    // in that direction is a row dropped without notice.
    let Ok(arity) = crate::catalog_helpers::table_arity(db, row.table_id()) else {
        return true;
    };
    let keys = event.pk_columns(db);
    let mut non_key = (0..arity)
        .filter_map(|ordinal| ColumnId::try_from(ordinal).ok())
        .filter(|ordinal| !keys.contains(ordinal))
        .peekable();
    // An all-key table has nothing that could be missing, so it is
    // complete by construction. `all` on an empty iterator is `true`,
    // which would refuse it.
    if non_key.peek().is_none() {
        return false;
    }
    non_key.all(|ordinal| {
        matches!(row.value_at(ordinal), Ok(Value::Missing))
            && matches!(row.list_at(ordinal), Ok(ArrayCell::Missing))
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use core::future::Future;
    use core::sync::atomic::{AtomicUsize, Ordering};

    use crate::PgDieselDatabase;

    use super::{transitions, Answer, Entry, Transition, TransitionError, Transitions};
    use crate::backend::{Pg18, Postgres, Value};
    use crate::testing::{block_on, TestEvent, YieldOnce};
    use crate::visibility::{RowView, RowWrite, Verdict, VisibilityPolicy};
    use crate::{catalog_helpers, TableId};

    #[derive(Debug, PartialEq, Eq)]
    struct Unreachable;

    /// Grants the row to the watcher its `owner` column names, and counts
    /// how many times it was asked, which is how the tests prove the
    /// previous image is consulted only when it has to be. Every call from
    /// the zero-based `fails_from` on fails.
    #[derive(Default)]
    struct OwnerPolicy {
        calls: AtomicUsize,
        fails_from: Option<usize>,
    }

    impl OwnerPolicy {
        fn calls(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }
    }

    fn owner_of<R: RowView<Version = Pg18> + ?Sized>(row: &R) -> Option<i64> {
        match row.value_at(1) {
            Ok(Value::Int(id)) => Some(id),
            _ => None,
        }
    }

    impl VisibilityPolicy for OwnerPolicy {
        type Watcher = i64;
        type Error = Unreachable;
        type Version = Pg18;

        fn may_see<R>(
            &self,
            row: &R,
            watchers: &[i64],
            verdicts: &mut [Verdict],
        ) -> impl Future<Output = Result<(), Unreachable>> + Send
        where
            R: RowView<Version = Pg18> + Sync + ?Sized,
        {
            let call = self.calls.fetch_add(1, Ordering::Relaxed);
            let owner = owner_of(row);
            let fail = self.fails_from.is_some_and(|from| call >= from);
            async move {
                YieldOnce(false).await;
                if fail {
                    return Err(Unreachable);
                }
                for (watcher, verdict) in watchers.iter().zip(verdicts.iter_mut()) {
                    if owner == Some(*watcher) {
                        *verdict = Verdict::Allow;
                    }
                }
                Ok(())
            }
        }

        fn may_write<R>(
            &self,
            _write: RowWrite<'_, R>,
            _watcher: &i64,
        ) -> impl Future<Output = Result<Verdict, Unreachable>> + Send
        where
            R: RowView<Version = Pg18> + Sync + ?Sized,
        {
            // A statement before the block keeps this the same shape as
            // the read path: work happens eagerly, the await does not.
            let verdict = Verdict::Deny;
            async move {
                YieldOnce(false).await;
                Ok(verdict)
            }
        }
    }

    fn catalog() -> (PgDieselDatabase, TableId) {
        let db = crate::testdb::database("CREATE TABLE docs (id INT PRIMARY KEY, owner INT);");
        let docs = catalog_helpers::table_id::<Postgres>(&db, "docs").unwrap();
        (db, docs)
    }

    fn row(id: i64, owner: i64) -> Vec<Value<Postgres>> {
        vec![Value::Int(id), Value::Int(owner)]
    }

    /// Run one event past `watchers` and read the transitions back.
    fn run(
        policy: &OwnerPolicy,
        event: &TestEvent<Pg18>,
        db: &PgDieselDatabase,
        watchers: &[i64],
    ) -> Result<Vec<Transition>, TransitionError<Unreachable>> {
        answers(policy, event, db, watchers)
    }

    /// Run one event past `watchers` and read the answers back in the
    /// vocabulary `A`.
    fn answers<A: Answer>(
        policy: &OwnerPolicy,
        event: &TestEvent<Pg18>,
        db: &PgDieselDatabase,
        watchers: &[i64],
    ) -> Result<Vec<A>, TransitionError<Unreachable>> {
        let mut buffers = Transitions::<A>::default();
        block_on(transitions(policy, event, db, watchers, &mut buffers))?;
        Ok(buffers.get().to_vec())
    }

    // The four cases

    // Cost

    /// One client with two subscriptions over one table is two watchers,
    /// and they stay two answers.
    #[test]
    fn duplicate_watchers_keep_independent_transitions() {
        let (db, docs) = catalog();
        let event = TestEvent::update(docs, row(1, 7), row(1, 9)).with_pk_columns([0u16]);
        let policy = OwnerPolicy::default();
        assert_eq!(
            run(&policy, &event, &db, &[7, 9, 7, 42]).unwrap(),
            [
                Transition::Withdraw,
                Transition::Deliver,
                Transition::Withdraw,
                Transition::Nothing
            ]
        );
    }

    // Refusals and failure

    /// A truncate names no row, so there is nothing to judge. Answering
    /// `Nothing` would read as "no watcher is affected", which is the
    /// opposite of what a truncate does.
    #[test]
    fn a_truncate_is_refused_rather_than_answered() {
        let (db, docs) = catalog();
        let event = TestEvent::<Pg18>::truncate(docs);
        let policy = OwnerPolicy::default();
        assert_eq!(
            run(&policy, &event, &db, &[7]),
            Err(TransitionError::NotARowEvent)
        );
        assert_eq!(policy.calls(), 0);
        let unknown = TestEvent::insert(TableId::MAX, row(1, 7));
        assert_eq!(
            run(&policy, &unknown, &db, &[7]),
            Err(TransitionError::UnknownTable)
        );
    }

    /// A policy that cannot answer surfaces as an error, and the buffer
    /// it leaves behind withdraws rather than delivers, so a caller that
    /// ignores the error cannot leak a row.
    #[test]
    fn a_failing_policy_errors_and_leaves_the_buffer_fail_closed() {
        let (db, docs) = catalog();
        let event: TestEvent<_> =
            TestEvent::update(docs, row(1, 7), row(1, 7)).with_pk_columns([0u16]);
        let policy = OwnerPolicy {
            fails_from: Some(0),
            ..OwnerPolicy::default()
        };
        let watchers = [7i64, 9];
        let mut buffers = Transitions::new();
        let outcome = block_on(transitions(&policy, &event, &db, &watchers, &mut buffers));
        assert_eq!(outcome, Err(TransitionError::Policy(Unreachable)));
        assert_eq!(
            buffers.get(),
            [Transition::Withdraw, Transition::Withdraw],
            "an unanswered question must never deliver"
        );
        let event = TestEvent::<Pg18>::update(docs, row(1, 7), row(1, 9)).with_pk_columns([0u16]);
        let policy = OwnerPolicy {
            fails_from: Some(1),
            ..OwnerPolicy::default()
        };
        let outcome = block_on(transitions(&policy, &event, &db, &watchers, &mut buffers));
        assert_eq!(outcome, Err(TransitionError::Policy(Unreachable)));
        assert_eq!(buffers.get(), [Transition::Withdraw, Transition::Deliver]);

        let policy = OwnerPolicy {
            fails_from: Some(1),
            ..OwnerPolicy::default()
        };
        let mut entries = Transitions::<Entry>::default();
        let outcome = block_on(transitions(&policy, &event, &db, &watchers, &mut entries));
        assert_eq!(outcome, Err(TransitionError::Policy(Unreachable)));
        assert_eq!(entries.get(), [Entry::Withdraw, Entry::Withdraw]);
    }

    /// A different audience between events must not carry answers across,
    /// and must not panic.
    #[test]
    fn a_changed_audience_is_resized_by_the_call() {
        let (db, docs) = catalog();
        let policy = OwnerPolicy::default();
        let mut buffers = Transitions::new();

        let event: TestEvent<_> = TestEvent::insert(docs, row(1, 7)).with_pk_columns([0u16]);
        block_on(transitions(&policy, &event, &db, &[1, 7, 9], &mut buffers)).unwrap();
        assert_eq!(
            buffers.get(),
            [
                Transition::Nothing,
                Transition::Deliver,
                Transition::Nothing
            ]
        );

        block_on(transitions(&policy, &event, &db, &[9], &mut buffers)).unwrap();
        assert_eq!(buffers.get(), [Transition::Nothing]);

        block_on(transitions(&policy, &event, &db, &[], &mut buffers)).unwrap();
        assert!(
            buffers.get().is_empty(),
            "an empty audience produces an empty transition buffer"
        );
    }

    // An old image that cannot be judged

    /// Under Postgres `REPLICA IDENTITY DEFAULT` an update's old image
    /// carries the key and nothing else, so whether the watcher could see
    /// the row before is not knowable from the event. Reporting
    /// [`Transition::Nothing`] there loses the row from the watcher's copy
    /// without telling it, so the question is refused instead.
    #[test]
    fn a_key_only_old_image_is_refused_rather_than_read_as_invisible() {
        for (definition, previous, current, keys, incomplete) in [
            (
                "id INT PRIMARY KEY, owner INT",
                vec![Value::Int(1), Value::Missing],
                row(1, 9),
                vec![0u16],
                true,
            ),
            (
                "id INT PRIMARY KEY, owner INT",
                row(1, 7),
                row(1, 9),
                vec![0u16],
                false,
            ),
            (
                "id INT PRIMARY KEY, owner INT, body TEXT",
                vec![Value::Int(1), Value::Int(7), Value::Missing],
                vec![Value::Int(1), Value::Int(9), Value::Missing],
                vec![0u16],
                false,
            ),
            (
                "id INT, owner INT, PRIMARY KEY (id, owner)",
                row(1, 7),
                row(1, 9),
                vec![0u16, 1],
                false,
            ),
        ] {
            let database = crate::testdb::database(&format!("CREATE TABLE docs ({definition});"));
            let docs = catalog_helpers::table_id::<Postgres>(&database, "docs").unwrap();
            let update =
                TestEvent::update(docs, previous.clone(), current).with_pk_columns(keys.clone());
            let delete = TestEvent::delete(docs, previous).with_pk_columns(keys);
            let policy = OwnerPolicy::default();
            for event in [&update, &delete] {
                let transitions = run(&policy, event, &database, &[7]);
                let entries = answers::<Entry>(&policy, event, &database, &[7]);
                if incomplete {
                    assert_eq!(transitions, Err(TransitionError::IncompletePreviousImage));
                    assert_eq!(entries, Err(TransitionError::IncompletePreviousImage));
                } else {
                    assert_eq!(transitions.unwrap(), [Transition::Withdraw]);
                    assert_eq!(entries.unwrap(), [Entry::Withdraw]);
                }
            }
            if incomplete {
                assert_eq!(
                    answers::<Entry>(&policy, &update, &database, &[9]),
                    Err(TransitionError::IncompletePreviousImage)
                );
            }
        }
    }

    /// A row nobody has lost still costs nothing: the old image is never
    /// looked at, so its shape cannot refuse an event that needs no
    /// withdrawal.
    #[test]
    fn a_key_only_old_image_does_not_refuse_when_nobody_lost_access() {
        let (db, docs) = catalog();
        let key_only = vec![Value::Int(1), Value::Missing];
        let event = TestEvent::update(docs, key_only, row(1, 9)).with_pk_columns([0u16]);
        let policy = OwnerPolicy::default();
        assert_eq!(
            run(&policy, &event, &db, &[9]).unwrap(),
            [Transition::Deliver]
        );
        assert_eq!(policy.calls(), 1);
    }

    // Telling a kept row from a gained one

    /// A row that did not exist before is gained by whoever may see it,
    /// and there is no previous image to ask about.
    #[test]
    fn an_insert_enters_without_asking_about_before() {
        let (db, docs) = catalog();
        let event = TestEvent::insert(docs, row(1, 7)).with_pk_columns([0u16]);
        let policy = OwnerPolicy::default();
        assert_eq!(
            answers::<Entry>(&policy, &event, &db, &[7, 42]).unwrap(),
            [Entry::Enter, Entry::Nothing]
        );
        assert_eq!(policy.calls(), 1);
        assert_eq!(
            run(&policy, &event, &db, &[7, 42]).unwrap(),
            [Transition::Deliver, Transition::Nothing]
        );
    }

    /// One audience holding all four answers, each from the same two
    /// calls.
    #[test]
    fn every_entry_answer_from_one_update() {
        let (db, docs) = catalog();
        let event = TestEvent::update(docs, row(1, 7), row(1, 9)).with_pk_columns([0u16]);
        let policy = OwnerPolicy::default();
        assert_eq!(
            answers::<Entry>(&policy, &event, &db, &[7, 9, 42]).unwrap(),
            [Entry::Withdraw, Entry::Enter, Entry::Nothing]
        );
        let retained = TestEvent::update(docs, row(1, 7), row(1, 7)).with_pk_columns([0u16]);
        assert_eq!(
            answers::<Entry>(&policy, &retained, &db, &[7, 42]).unwrap(),
            [Entry::Keep, Entry::Nothing]
        );
        let delete = TestEvent::delete(docs, row(1, 7)).with_pk_columns([0u16]);
        assert_eq!(
            answers::<Entry>(&policy, &delete, &db, &[7, 42]).unwrap(),
            [Entry::Withdraw, Entry::Nothing]
        );
        assert_eq!(
            run(&policy, &delete, &db, &[7, 42]).unwrap(),
            [Transition::Withdraw, Transition::Nothing]
        );
    }
}
