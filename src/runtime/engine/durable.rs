#![doc = include_str!("../../../DURABLE_REPLAY.md")]

use super::replay::{
    captured_inputs, rewind_capture, CapturedTable, ReplayAnswer, ReplayDetector, ReplayError,
    ReplayTable,
};
use super::state_codec;
use super::{CdcEvent, DatabaseLike, IdTypes, SqlLiteralParse, SubscriptionEngine};
use crate::access_rules::FollowedRules;
use crate::backend::Backend;
use crate::{Checkpoint, SubscriptionRequest, SubscriptionScope, TableId};
use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::string::{String, ToString};
use alloc::sync::Arc;
use alloc::vec::Vec;
use rpds::RedBlackTreeMapSync;
use serde::{Deserialize, Serialize};

const VERSION: u32 = 2;

/// The source generation and authority revision required for recovery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableContext {
    pub source: Vec<u8>,
    pub authority: Vec<u8>,
}

/// A caller-owned authorization decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DurableAuthorizationError {
    #[error("authorization denied")]
    Denied,
    #[error("authorization service unavailable")]
    Unavailable,
}

/// A rejected durable operation leaves the published checkpoint unchanged.
#[derive(Debug, thiserror::Error)]
pub enum DurableError {
    #[error(transparent)]
    Replay(#[from] ReplayError),
    #[error(transparent)]
    Codec(#[from] postcard::Error),
    #[error("durable declaration codec failed: {0}")]
    Declaration(String),
    #[error(transparent)]
    Authorization(#[from] DurableAuthorizationError),
    #[error("durable recovery context is missing or incompatible")]
    Context,
    #[error("durable recovery state is missing or incompatible")]
    State,
    #[error("the durable compiler must have an empty registry")]
    Registry,
    #[error("instance {0} already exists")]
    AlreadyExists(u64),
    #[error("instance {0} does not exist")]
    UnknownInstance(u64),
    #[error("durable instances require durable scope")]
    Scope,
    #[error("bootstrap does not match the acknowledged source boundary")]
    BootstrapBoundary,
    #[error("source history does not continue the acknowledged boundary")]
    HistoryGap,
    #[error("source events do not belong to the declared commit")]
    EventBoundary,
    #[error("acknowledgement exceeds the acknowledged source boundary")]
    FutureAcknowledgement,
    #[error("instance state requires at least {required} bytes with a quota of {quota}")]
    Capacity { required: usize, quota: usize },
    #[error("durable storage revision exhausted")]
    RevisionExhausted,
}

/// A persistence failure retains the unchanged preparation for retry.
#[derive(Debug, thiserror::Error)]
pub enum DurablePersistError<T, P> {
    #[error("durable persistence callback failed with {error:?}")]
    Callback { error: P, preparation: T },
}

/// What a fresh authorization and then `verify` decide for one stored instance, the cause of
/// its refusal when either turns it down.
fn readmit<T>(
    authorized: Result<(), DurableAuthorizationError>,
    verify: impl FnOnce() -> Result<T, ReplayError>,
) -> Result<Result<T, DurableRefusalCause>, DurableError> {
    match authorized {
        Ok(()) => Ok(verify().map_err(DurableRefusalCause::Operator)),
        Err(DurableAuthorizationError::Denied) => Ok(Err(DurableRefusalCause::Denied)),
        Err(error @ DurableAuthorizationError::Unavailable) => Err(error.into()),
    }
}

fn admission_replay_error(error: ReplayError, quota: usize) -> DurableError {
    match error {
        ReplayError::Capacity(_) => DurableError::Capacity {
            required: quota.saturating_add(1),
            quota,
        },
        error => error.into(),
    }
}

/// A selected-result change at a committed source boundary.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct DurableChange<I: IdTypes, C: Checkpoint> {
    pub instance: u64,
    pub consumer: I::ConsumerId,
    pub at: C,
}

/// Why an instance's wake guarantee ended.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DurableFailureCause {
    /// The instance's retained state exceeds its byte quota.
    Capacity { quota: usize },
    /// The instance's operator refused the source transaction.
    Replay(ReplayError),
}

/// A terminal instance failure preserves the last valid boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct DurableFailure<C: Checkpoint> {
    pub instance: u64,
    pub at: C,
    pub last_valid: C,
    pub cause: DurableFailureCause,
}

/// The storage-side effect accompanying a checkpoint revision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound = "")]
pub enum DurableOperation<C: Checkpoint> {
    Source,
    Register { instance: u64 },
    Acknowledge { instance: u64, unread: Option<C> },
    Remove { instance: u64 },
    Follow,
}

/// Persist every field atomically with a compare-and-swap of the storage revision.
pub struct DurableCommit<I: IdTypes, C: Checkpoint> {
    pub expected_revision: u64,
    pub revision: u64,
    pub previous: C,
    pub at: C,
    pub checkpoint: Vec<u8>,
    pub changed: Vec<DurableChange<I, C>>,
    pub failures: Vec<DurableFailure<C>>,
    pub refused: Vec<DurableRefusal<I>>,
    pub operation: DurableOperation<C>,
}

/// Why a restore left one stored instance out.
#[derive(Debug, thiserror::Error)]
pub enum DurableRefusalCause {
    /// The caller denied the declaration's fresh authorization.
    #[error("the declaration is no longer authorized")]
    Denied,
    /// The operator no longer verifies against, or cannot be rebuilt under, the configured
    /// plan and catalog.
    #[error(transparent)]
    Operator(ReplayError),
}

/// A stored instance a restore left out.
#[derive(Debug)]
pub struct DurableRefusal<I: IdTypes> {
    pub instance: u64,
    pub consumer: I::ConsumerId,
    pub cause: DurableRefusalCause,
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct Instance<I: IdTypes, B: Backend, C: Checkpoint> {
    declaration: Arc<Vec<u8>>,
    operator: Arc<Vec<u8>>,
    quota: usize,
    unread: Option<C>,
    last_valid: C,
    failure: Option<DurableFailure<C>>,
    #[serde(skip)]
    detector: Option<Arc<ReplayDetector<B>>>,
    #[serde(skip)]
    request: Option<Arc<SubscriptionRequest<I, B>>>,
}

impl<I: IdTypes, B: Backend, C: Checkpoint> Clone for Instance<I, B, C> {
    fn clone(&self) -> Self {
        Self {
            declaration: Arc::clone(&self.declaration),
            operator: Arc::clone(&self.operator),
            quota: self.quota,
            unread: self.unread.clone(),
            last_valid: self.last_valid.clone(),
            failure: self.failure.clone(),
            detector: self.detector.as_ref().map(Arc::clone),
            request: self.request.as_ref().map(Arc::clone),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct Snapshot<I: IdTypes, B: Backend, C: Checkpoint> {
    version: u32,
    backend: Arc<str>,
    checkpoint_type: Arc<str>,
    context: Arc<DurableContext>,
    revision: u64,
    at: C,
    instances: RedBlackTreeMapSync<u64, Arc<Instance<I, B, C>>>,
}

impl<I: IdTypes, B: Backend, C: Checkpoint> Clone for Snapshot<I, B, C> {
    fn clone(&self) -> Self {
        Self {
            version: self.version,
            backend: Arc::clone(&self.backend),
            checkpoint_type: Arc::clone(&self.checkpoint_type),
            context: Arc::clone(&self.context),
            revision: self.revision,
            at: self.at.clone(),
            instances: self.instances.clone(),
        }
    }
}

/// An exact replay engine whose state publishes only after durable persistence.
pub struct DurableEngine<E: CdcEvent, I: IdTypes, DB: DatabaseLike>
where
    E::Backend: SqlLiteralParse,
{
    compiler: SubscriptionEngine<E, I, DB>,
    state: Snapshot<I, E::Backend, E::Checkpoint>,
}

/// An unpublished operation holds exclusive access until persisted or dropped.
#[must_use]
pub struct PreparedDurable<'a, E: CdcEvent, I: IdTypes, DB: DatabaseLike>
where
    E::Backend: SqlLiteralParse,
{
    engine: &'a mut DurableEngine<E, I, DB>,
    state: Snapshot<I, E::Backend, E::Checkpoint>,
    commit: DurableCommit<I, E::Checkpoint>,
    /// The access rules the compiler follows once the receipt persists, `None` to keep its own.
    rules: Option<Box<dyn FollowedRules>>,
}

/// A durable engine about to follow other access rules, which it judges by once the receipt
/// [`Self::prepare`] stages persists.
#[must_use = "the engine follows the rules only once the prepared receipt persists"]
pub struct DurableFollow<'a, E: CdcEvent, I: IdTypes, DB: DatabaseLike>
where
    E::Backend: SqlLiteralParse,
{
    engine: &'a mut DurableEngine<E, I, DB>,
    rules: Option<Box<dyn FollowedRules>>,
}

/// A compiler judging reads by the rules it was handed until dropped, when it takes its own
/// back, on an early return or a panic too.
struct Judging<'a, E: CdcEvent, I: IdTypes, DB: DatabaseLike>
where
    E::Backend: SqlLiteralParse,
{
    compiler: &'a mut SubscriptionEngine<E, I, DB>,
    rules: &'a mut Option<Box<dyn FollowedRules>>,
}

impl<'a, E: CdcEvent, I: IdTypes, DB: DatabaseLike> Judging<'a, E, I, DB>
where
    E::Backend: SqlLiteralParse,
{
    fn new(
        compiler: &'a mut SubscriptionEngine<E, I, DB>,
        rules: &'a mut Option<Box<dyn FollowedRules>>,
    ) -> Self {
        core::mem::swap(&mut compiler.followed_rules, rules);
        Self { compiler, rules }
    }
}

impl<E: CdcEvent, I: IdTypes, DB: DatabaseLike> Drop for Judging<'_, E, I, DB>
where
    E::Backend: SqlLiteralParse,
{
    fn drop(&mut self) {
        core::mem::swap(&mut self.compiler.followed_rules, self.rules);
    }
}

/// A restored engine and the stored instances it left out.
#[must_use = "refused instances are gone from the engine and need their own retirement"]
pub struct DurableRestore<E: CdcEvent, I: IdTypes, DB: DatabaseLike>
where
    E::Backend: SqlLiteralParse,
{
    pub engine: DurableEngine<E, I, DB>,
    pub refused: Vec<DurableRefusal<I>>,
}

impl<E: CdcEvent, I: IdTypes, DB: DatabaseLike> core::fmt::Debug for PreparedDurable<'_, E, I, DB>
where
    E::Backend: SqlLiteralParse,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("PreparedDurable")
            .field("revision", &self.commit.revision)
            .field("at", &self.commit.at)
            .finish_non_exhaustive()
    }
}

impl<E: CdcEvent, I: IdTypes, DB: DatabaseLike> core::fmt::Debug for DurableFollow<'_, E, I, DB>
where
    E::Backend: SqlLiteralParse,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DurableFollow")
            .field("revision", &self.engine.state.revision)
            .field("at", &self.engine.state.at)
            .finish_non_exhaustive()
    }
}

/// Every table a healthy instance's declaration reads under the rules `compiler` judges by
/// that its operator does not retain, in id order.
fn uncaptured<E: CdcEvent, I: IdTypes, DB: DatabaseLike + 'static>(
    compiler: &SubscriptionEngine<E, I, DB>,
    instances: &RedBlackTreeMapSync<u64, Arc<Instance<I, E::Backend, E::Checkpoint>>>,
) -> Result<Vec<TableId>, DurableError>
where
    E::Backend: SqlLiteralParse,
{
    let mut tables = BTreeSet::new();
    for instance in instances.values() {
        if instance.failure.is_some() {
            continue;
        }
        let request = instance.request.as_ref().ok_or(DurableError::State)?;
        let retained = instance
            .detector
            .as_ref()
            .ok_or(DurableError::State)?
            .dependencies();
        // A declaration the rules refuse reads nothing and is refused when the follow is prepared.
        if let Ok(dependencies) = compiler.replay_dependencies(request) {
            tables.extend(
                dependencies
                    .into_iter()
                    .filter(|table| !retained.contains(table)),
            );
        }
    }
    Ok(tables.into_iter().collect())
}

/// `instance` with its operator rebuilt under the rules `compiler` judges by, or [`None`] when
/// they leave its plan unchanged.
///
/// A failed instance retains its rows at its last valid boundary, so it takes no capture.
fn refolded<E: CdcEvent, I: IdTypes, DB: DatabaseLike + 'static>(
    compiler: &SubscriptionEngine<E, I, DB>,
    instance: &Instance<I, E::Backend, E::Checkpoint>,
    captured: &[CapturedTable<E::Backend>],
) -> Result<Option<Instance<I, E::Backend, E::Checkpoint>>, ReplayError>
where
    E::Backend: SqlLiteralParse,
{
    let (Some(request), Some(detector)) = (&instance.request, &instance.detector) else {
        return Err(ReplayError::InvalidState(
            "the instance holds no admitted operator".into(),
        ));
    };
    let captured: &[CapturedTable<E::Backend>] = if instance.failure.is_none() {
        captured
    } else {
        &[]
    };
    let Some(detector) =
        compiler.refold_replay_detector(request, detector, captured, instance.quota)?
    else {
        return Ok(None);
    };
    let mut record = instance.clone();
    record.operator = Arc::new(detector.checkpoint_limited(instance.quota)?);
    record.detector = Some(Arc::new(detector));
    Ok(Some(record))
}

impl<'a, E: CdcEvent, I: IdTypes, DB: DatabaseLike + 'static> DurableFollow<'a, E, I, DB>
where
    E::Backend: SqlLiteralParse,
{
    /// The tables [`Self::prepare`] takes one [`ReplayTable`] each for, captured at the engine's
    /// published boundary or rewound to it by [`DurableEngine::rewind_capture`], in id order.
    ///
    /// They are the tables a healthy instance's declaration reads under the followed rules
    /// that its operator does not retain, such as a membership table only the new read rule
    /// reads.
    ///
    /// # Errors
    /// Rejects an instance record that holds no admitted declaration.
    pub fn dependencies(&mut self) -> Result<Vec<TableId>, DurableError> {
        let judging = Judging::new(&mut self.engine.compiler, &mut self.rules);
        uncaptured(judging.compiler, &self.engine.state.instances)
    }

    /// Stages the receipt that refolds every instance under the followed rules.
    ///
    /// An instance whose plan the rules leave unchanged keeps its operator. Every other one is
    /// rebuilt from the rows it retains and from `tables`, keeping its id, its unread evidence
    /// and its last valid boundary, and the answer the new rules change records no evidence.
    /// A failed instance is rebuilt from its rows at its last valid boundary and takes nothing
    /// from `tables`.
    ///
    /// `authorize` is asked once per instance with its id and declaration, as
    /// [`DurableEngine::restore`] asks it. An instance it denies, whose declaration the rules
    /// refuse, or whose rebuilt record exceeds its quota leaves the engine with this receipt and
    /// is reported in [`DurableCommit::refused`].
    ///
    /// # Errors
    /// Rejects `tables` other than one per table [`Self::dependencies`] names, a captured row
    /// of the wrong width or with a missing cell, a primary key captured twice, an
    /// authorization service that cannot answer, and an inconsistent instance record.
    pub fn prepare(
        self,
        tables: Vec<ReplayTable<E::Backend>>,
        mut authorize: impl FnMut(
            u64,
            &SubscriptionRequest<I, E::Backend>,
        ) -> Result<(), DurableAuthorizationError>,
    ) -> Result<PreparedDurable<'a, E, I, DB>, DurableError> {
        let Self { engine, mut rules } = self;
        let mut state = engine.state.clone();
        let mut refused = Vec::new();
        {
            let judging = Judging::new(&mut engine.compiler, &mut rules);
            let captured = captured_inputs(
                &judging.compiler.database,
                &uncaptured(judging.compiler, &engine.state.instances)?,
                tables,
            )?;
            for (&id, instance) in &engine.state.instances {
                let request = instance.request.as_ref().ok_or(DurableError::State)?;
                let cause = match readmit(authorize(id, request), || {
                    refolded(judging.compiler, instance, &captured)
                })? {
                    Ok(None) => continue,
                    Ok(Some(record))
                        if record.failure.is_none() && instance_bytes(&record)? > record.quota =>
                    {
                        DurableRefusalCause::Operator(ReplayError::Capacity(record.quota))
                    }
                    Ok(Some(record)) => {
                        state.instances.insert_mut(id, Arc::new(record));
                        continue;
                    }
                    Err(cause) => cause,
                };
                refused.push(DurableRefusal {
                    instance: id,
                    consumer: request.consumer_id,
                    cause,
                });
                state.instances.remove_mut(&id);
            }
        }
        engine.prepare(
            state,
            Vec::new(),
            Vec::new(),
            refused,
            DurableOperation::Follow,
            rules,
        )
    }
}

fn instance_bytes<I: IdTypes, B: Backend, C: Checkpoint>(
    instance: &Instance<I, B, C>,
) -> Result<usize, DurableError> {
    let metadata = postcard::experimental::serialized_size(&(
        instance.quota,
        &instance.unread,
        &instance.last_valid,
        &instance.failure,
    ))?;
    Ok(
        postcard::experimental::serialized_size(&instance.declaration.len())?
            + instance.declaration.len()
            + metadata
            + postcard::experimental::serialized_size(&instance.operator.len())?
            + instance.operator.len(),
    )
}

impl<E: CdcEvent, I: IdTypes, DB: DatabaseLike + 'static> DurableEngine<E, I, DB>
where
    E::Backend: SqlLiteralParse,
{
    /// Creates an empty durable registry at a consistent source boundary.
    ///
    /// # Errors
    /// Rejects empty context identities or a compiler with registered subscriptions.
    pub fn new(
        compiler: SubscriptionEngine<E, I, DB>,
        context: DurableContext,
        at: E::Checkpoint,
    ) -> Result<Self, DurableError> {
        if context.source.is_empty() || context.authority.is_empty() {
            return Err(DurableError::Context);
        }
        if at.transaction_boundary().as_ref() != Some(&at) {
            return Err(DurableError::EventBoundary);
        }
        if compiler.subscription_count() != 0 || compiler.reread_count() != 0 {
            return Err(DurableError::Registry);
        }
        Ok(Self {
            compiler,
            state: Snapshot {
                version: VERSION,
                backend: core::any::type_name::<E::Backend>().into(),
                checkpoint_type: core::any::type_name::<E::Checkpoint>().into(),
                context: Arc::new(context),
                revision: 0,
                at,
                instances: RedBlackTreeMapSync::new_sync(),
            },
        })
    }

    /// Restores a checkpoint, asking a fresh authorization for every declaration.
    ///
    /// `authorize` receives each stored instance and its declaration. An instance
    /// whose authorization is denied, or whose operator no longer verifies against
    /// the configured compiler and catalog, is left out and reported in
    /// [`DurableRestore::refused`]. The engine keeps the stored revision, so its
    /// next receipt drops the refused instances, and a restore from the same bytes
    /// refuses them again.
    ///
    /// # Errors
    /// Rejects an incompatible context or receipt, an undecodable or inconsistent
    /// instance record, and an authorization service that cannot answer.
    pub fn restore(
        compiler: SubscriptionEngine<E, I, DB>,
        context: DurableContext,
        revision: u64,
        at: E::Checkpoint,
        bytes: &[u8],
        mut authorize: impl FnMut(
            u64,
            &SubscriptionRequest<I, E::Backend>,
        ) -> Result<(), DurableAuthorizationError>,
    ) -> Result<DurableRestore<E, I, DB>, DurableError> {
        let mut engine = Self::new(compiler, context, at)?;
        let (mut state, remaining): (Snapshot<I, E::Backend, E::Checkpoint>, _) =
            postcard::take_from_bytes(bytes)?;
        if !remaining.is_empty()
            || state.version != VERSION
            || state.backend != engine.state.backend
            || state.checkpoint_type != engine.state.checkpoint_type
            || state.context != engine.state.context
            || state.revision != revision
            || state.at != engine.state.at
        {
            return Err(DurableError::State);
        }
        let mut refused = Vec::new();
        let ids = state.instances.keys().copied().collect::<Vec<_>>();
        for id in ids {
            let instance = state.instances.get_mut(&id).ok_or(DurableError::State)?;
            let record = Arc::get_mut(instance).ok_or(DurableError::State)?;
            let request: SubscriptionRequest<I, E::Backend> =
                state_codec::decode(&record.declaration)
                    .map_err(|error| DurableError::Declaration(error.to_string()))?;
            if request.scope != SubscriptionScope::Durable
                || record.quota == 0
                || record.last_valid.transaction_boundary().as_ref() != Some(&record.last_valid)
                || (record.failure.is_none() && record.last_valid != state.at)
                || record.unread.as_ref().is_some_and(|at| {
                    at > &record.last_valid || at.transaction_boundary().as_ref() != Some(at)
                })
                || record.failure.as_ref().is_some_and(|failure| {
                    failure.instance != id
                        || matches!(failure.cause, DurableFailureCause::Capacity { quota } if quota != record.quota)
                        || failure.last_valid != record.last_valid
                        || failure.at <= record.last_valid
                        || failure.at > state.at
                        || failure.at.transaction_boundary().as_ref() != Some(&failure.at)
                })
            {
                return Err(DurableError::State);
            }
            let cause = match readmit(authorize(id, &request), || {
                engine
                    .compiler
                    .restore_replay_detector(&request, record.operator.as_slice())
            })? {
                Ok(detector) => {
                    if record.failure.is_none() && instance_bytes(record)? > record.quota {
                        return Err(DurableError::State);
                    }
                    record.detector = Some(Arc::new(detector));
                    record.request = Some(Arc::new(request));
                    continue;
                }
                Err(cause) => cause,
            };
            refused.push(DurableRefusal {
                instance: id,
                consumer: request.consumer_id,
                cause,
            });
            state.instances.remove_mut(&id);
        }
        engine.state = state;
        Ok(DurableRestore { engine, refused })
    }

    /// Starts following the access rules `rules` declares, as
    /// [`SubscriptionEngine::follow_access_rules`] does, for the instances admitted so far and
    /// every admission after.
    ///
    /// The engine judges by its earlier rules until the receipt [`DurableFollow::prepare`]
    /// stages persists, and dropping the follow or its preparation keeps them.
    pub fn follow_access_rules<R: DatabaseLike + 'static>(
        &mut self,
        rules: Arc<R>,
    ) -> DurableFollow<'_, E, I, DB> {
        let rules = Some(self.compiler.followed(rules));
        DurableFollow {
            engine: self,
            rules,
        }
    }

    /// `tables`, captured at the commit boundary `at`, as their rows stood at the engine's
    /// boundary, given `events`, every source event committed between the two in commit order.
    ///
    /// [`DurableFollow::prepare`] and [`Self::prepare_register`] take captures at the engine's
    /// boundary, while a live capture stands at a later commit whose events the engine folds
    /// afterwards. Events are undone newest first, each row located as a transaction locates it,
    /// and events of a table outside `tables` are skipped.
    ///
    /// # Errors
    /// [`DurableError::BootstrapBoundary`] for an `at` before the engine's boundary,
    /// [`DurableError::EventBoundary`] for an `at` that is not a transaction boundary or for an
    /// event out of commit order or outside the commits after the engine's boundary up to `at`.
    /// [`ReplayError::InputConflict`] for an event the captured rows contradict and
    /// [`ReplayError::IncompleteInput`] for a truncate of a captured table or a previous image
    /// missing a cell the rewind puts back, and the refusals [`DurableFollow::prepare`] gives a
    /// malformed capture.
    pub fn rewind_capture(
        &self,
        tables: Vec<ReplayTable<E::Backend>>,
        at: &E::Checkpoint,
        events: &[E],
    ) -> Result<Vec<ReplayTable<E::Backend>>, DurableError> {
        if at.transaction_boundary().as_ref() != Some(at) {
            return Err(DurableError::EventBoundary);
        }
        if *at < self.state.at {
            return Err(DurableError::BootstrapBoundary);
        }
        let mut previous = self.state.at.clone();
        for event in events {
            let boundary = event
                .checkpoint()
                .and_then(|position| position.transaction_boundary())
                .ok_or(DurableError::EventBoundary)?;
            if boundary <= self.state.at || boundary < previous || boundary > *at {
                return Err(DurableError::EventBoundary);
            }
            previous = boundary;
        }
        Ok(rewind_capture(self.compiler.database(), tables, events)?)
    }

    /// The tables [`Self::prepare_register`] takes one [`ReplayTable`] each for, in the order
    /// the admitted detector reports them, answered without any input.
    ///
    /// # Errors
    /// The refusal `prepare_register` gives `spec` past authorization and inputs,
    /// [`DurableError::Scope`] for a request that is not durable and the [`ReplayError`] for
    /// a statement or caller it does not replay.
    pub fn dependencies(
        &self,
        spec: &SubscriptionRequest<I, E::Backend>,
    ) -> Result<Vec<TableId>, DurableError> {
        if spec.scope != SubscriptionScope::Durable {
            return Err(DurableError::Scope);
        }
        Ok(self.compiler.replay_dependencies(spec)?)
    }

    /// Prepares admission from complete dependency inputs at the acknowledged boundary, as
    /// captured there or rewound to it by [`Self::rewind_capture`].
    ///
    /// # Errors
    /// Rejects unauthorized, duplicate, unsupported, incomplete or over-quota admissions.
    pub fn prepare_register(
        &mut self,
        instance: u64,
        spec: SubscriptionRequest<I, E::Backend>,
        at: E::Checkpoint,
        tables: Vec<ReplayTable<E::Backend>>,
        quota: usize,
        authorize: impl FnOnce(
            &SubscriptionRequest<I, E::Backend>,
        ) -> Result<(), DurableAuthorizationError>,
    ) -> Result<PreparedDurable<'_, E, I, DB>, DurableError> {
        if self.state.instances.contains_key(&instance) {
            return Err(DurableError::AlreadyExists(instance));
        }
        if spec.scope != SubscriptionScope::Durable {
            return Err(DurableError::Scope);
        }
        if at != self.state.at {
            return Err(DurableError::BootstrapBoundary);
        }
        authorize(&spec)?;
        let declaration =
            Arc::new(
                state_codec::encode_limited(&spec, quota).map_err(|error| match error {
                    state_codec::StateCodecError::OverBudget(_) => DurableError::Capacity {
                        required: quota.saturating_add(1),
                        quota,
                    },
                    error => DurableError::Declaration(error.to_string()),
                })?,
            );
        let request = Arc::new(spec);
        let detector = self
            .compiler
            .replay_detector_bounded(&request, tables, quota)
            .map_err(|error| admission_replay_error(error, quota))?;
        let operator = Arc::new(
            detector
                .checkpoint_limited(quota)
                .map_err(|error| admission_replay_error(error, quota))?,
        );
        let request = Some(request);
        let record = Instance {
            declaration,
            request,
            operator,
            quota,
            unread: None,
            last_valid: at,
            failure: None,
            detector: Some(Arc::new(detector)),
        };
        let required = instance_bytes(&record)?;
        if required > quota {
            return Err(DurableError::Capacity { required, quota });
        }
        let mut state = self.state.clone();
        state.instances.insert_mut(instance, Arc::new(record));
        self.prepare(
            state,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            DurableOperation::Register { instance },
            None,
        )
    }

    /// Stages one complete source transaction, returning nothing for a duplicate.
    ///
    /// # Errors
    /// Rejects source/history mismatches and events outside the declared commit. An
    /// instance whose operator refuses the transaction or exceeds its quota stops alone
    /// as a [`DurableFailure`] in the receipt.
    #[expect(
        clippy::too_many_lines,
        reason = "one pass settles each instance's operator, evidence and failure at a source boundary"
    )]
    pub fn prepare_transaction(
        &mut self,
        source: &[u8],
        after: &E::Checkpoint,
        at: E::Checkpoint,
        events: &[E],
    ) -> Result<Option<PreparedDurable<'_, E, I, DB>>, DurableError> {
        if source != self.state.context.source {
            return Err(DurableError::Context);
        }
        if at <= self.state.at {
            return Ok(None);
        }
        if after != &self.state.at || &at <= after {
            return Err(DurableError::HistoryGap);
        }
        if at.transaction_boundary().as_ref() != Some(&at)
            || events.iter().any(|event| {
                event
                    .checkpoint()
                    .and_then(|position| position.transaction_boundary())
                    .as_ref()
                    != Some(&at)
            })
        {
            return Err(DurableError::EventBoundary);
        }
        let mut state = self.state.clone();
        let mut changed = Vec::new();
        let mut failures = Vec::new();
        for (&id, published) in &self.state.instances {
            if published.failure.is_some() {
                continue;
            }
            let detector = published.detector.as_ref().ok_or(DurableError::State)?;
            let relevant = events.iter().any(|event| {
                detector
                    .dependencies()
                    .contains(&event.table_id(self.compiler.database()))
            });
            let mut staged = published.as_ref().clone();
            staged.last_valid = at.clone();
            let mut cause = None;
            let result_changed = if relevant {
                let mut detector = detector.as_ref().clone();
                match detector.apply_transaction_limited(
                    events,
                    self.compiler.database(),
                    staged.quota,
                ) {
                    Ok((changed, checkpoint)) => {
                        staged.operator = Arc::new(checkpoint);
                        staged.detector = Some(Arc::new(detector));
                        changed
                    }
                    Err(ReplayError::Capacity(_)) => {
                        cause = Some(DurableFailureCause::Capacity {
                            quota: staged.quota,
                        });
                        false
                    }
                    Err(error) => {
                        cause = Some(DurableFailureCause::Replay(error));
                        false
                    }
                }
            } else {
                false
            };
            staged.unread = if result_changed {
                Some(at.clone())
            } else {
                published.unread.clone()
            };
            let cause = match cause {
                None if instance_bytes(&staged)? > staged.quota => {
                    Some(DurableFailureCause::Capacity {
                        quota: staged.quota,
                    })
                }
                cause => cause,
            };
            if let Some(cause) = cause {
                let failure = DurableFailure {
                    instance: id,
                    at: at.clone(),
                    last_valid: published.last_valid.clone(),
                    cause,
                };
                let mut stopped = published.as_ref().clone();
                stopped.failure = Some(failure.clone());
                failures.push(failure);
                state.instances.insert_mut(id, Arc::new(stopped));
            } else {
                if result_changed {
                    changed.push(DurableChange {
                        instance: id,
                        consumer: published
                            .request
                            .as_ref()
                            .ok_or(DurableError::State)?
                            .consumer_id,
                        at: at.clone(),
                    });
                }
                state.instances.insert_mut(id, Arc::new(staged));
            }
        }
        state.at = at;
        self.prepare(
            state,
            changed,
            failures,
            Vec::new(),
            DurableOperation::Source,
            None,
        )
        .map(Some)
    }

    /// Clears only evidence covered by a freshly authorized catch-up boundary.
    ///
    /// # Errors
    /// Rejects unknown instances, authorization failures and future boundaries.
    pub fn prepare_acknowledge(
        &mut self,
        instance: u64,
        through: &E::Checkpoint,
        authorize: impl FnOnce(
            &SubscriptionRequest<I, E::Backend>,
        ) -> Result<(), DurableAuthorizationError>,
    ) -> Result<PreparedDurable<'_, E, I, DB>, DurableError> {
        let published = self
            .state
            .instances
            .get(&instance)
            .ok_or(DurableError::UnknownInstance(instance))?;
        authorize(published.request.as_deref().ok_or(DurableError::State)?)?;
        if through > &self.state.at {
            return Err(DurableError::FutureAcknowledgement);
        }
        let mut staged = published.as_ref().clone();
        if staged.unread.as_ref().is_some_and(|at| at <= through) {
            staged.unread = None;
        }
        let operation = DurableOperation::Acknowledge {
            instance,
            unread: staged.unread.clone(),
        };
        let mut state = self.state.clone();
        state.instances.insert_mut(instance, Arc::new(staged));
        self.prepare(state, Vec::new(), Vec::new(), Vec::new(), operation, None)
    }

    /// Prepares an authorized removal without moving source progress.
    ///
    /// # Errors
    /// Rejects unknown instances and authorization failures.
    pub fn prepare_remove(
        &mut self,
        instance: u64,
        authorize: impl FnOnce(
            &SubscriptionRequest<I, E::Backend>,
        ) -> Result<(), DurableAuthorizationError>,
    ) -> Result<PreparedDurable<'_, E, I, DB>, DurableError> {
        let published = self
            .state
            .instances
            .get(&instance)
            .ok_or(DurableError::UnknownInstance(instance))?;
        authorize(published.request.as_deref().ok_or(DurableError::State)?)?;
        let mut state = self.state.clone();
        state.instances.remove_mut(&instance);
        self.prepare(
            state,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            DurableOperation::Remove { instance },
            None,
        )
    }

    fn prepare(
        &mut self,
        mut state: Snapshot<I, E::Backend, E::Checkpoint>,
        changed: Vec<DurableChange<I, E::Checkpoint>>,
        failures: Vec<DurableFailure<E::Checkpoint>>,
        refused: Vec<DurableRefusal<I>>,
        operation: DurableOperation<E::Checkpoint>,
        rules: Option<Box<dyn FollowedRules>>,
    ) -> Result<PreparedDurable<'_, E, I, DB>, DurableError> {
        state.revision = self
            .state
            .revision
            .checked_add(1)
            .ok_or(DurableError::RevisionExhausted)?;
        let commit = DurableCommit {
            expected_revision: self.state.revision,
            revision: state.revision,
            previous: self.state.at.clone(),
            at: state.at.clone(),
            checkpoint: postcard::to_allocvec(&state)?,
            changed,
            failures,
            refused,
            operation,
        };
        Ok(PreparedDurable {
            engine: self,
            state,
            commit,
            rules,
        })
    }

    /// Encodes complete published state for the caller's atomic storage transaction.
    ///
    /// # Errors
    /// Returns an encoding error if any backend scalar cannot be serialized.
    pub fn checkpoint(&self) -> Result<Vec<u8>, DurableError> {
        Ok(postcard::to_allocvec(&self.state)?)
    }

    /// The complete source boundary successfully published after persistence.
    #[must_use]
    pub const fn checkpoint_position(&self) -> &E::Checkpoint {
        &self.state.at
    }

    /// The storage revision required by the next atomic compare-and-swap.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.state.revision
    }

    /// The newest selected-result change not covered by acknowledgement.
    #[must_use]
    pub fn unread(&self, instance: u64) -> Option<&E::Checkpoint> {
        self.state.instances.get(&instance)?.unread.as_ref()
    }

    /// The terminal failure, when this instance's wake guarantee has ended.
    #[must_use]
    pub fn failure(&self, instance: u64) -> Option<&DurableFailure<E::Checkpoint>> {
        self.state.instances.get(&instance)?.failure.as_ref()
    }

    /// The last boundary whose selected result this instance maintains exactly.
    #[must_use]
    pub fn last_valid(&self, instance: u64) -> Option<&E::Checkpoint> {
        Some(&self.state.instances.get(&instance)?.last_valid)
    }

    /// The selected result at the instance's last valid boundary.
    #[must_use]
    pub fn answer(&self, instance: u64) -> Option<&ReplayAnswer<E::Backend>> {
        Some(
            self.state
                .instances
                .get(&instance)?
                .detector
                .as_ref()?
                .answer(),
        )
    }

    /// The complete retained encoded instance size used for admission charging.
    ///
    /// # Errors
    /// Returns an encoding error if a backend scalar cannot be serialized.
    pub fn state_bytes(&self, instance: u64) -> Result<Option<usize>, DurableError> {
        self.state
            .instances
            .get(&instance)
            .map(|record| instance_bytes(record.as_ref()))
            .transpose()
    }
}

#[expect(
    clippy::result_large_err,
    reason = "returning the preparation preserves retryable ownership without allocation"
)]
impl<E: CdcEvent, I: IdTypes, DB: DatabaseLike> PreparedDurable<'_, E, I, DB>
where
    E::Backend: SqlLiteralParse,
{
    /// The immutable receipt to persist before publishing this preparation.
    #[must_use]
    pub const fn commit(&self) -> &DurableCommit<I, E::Checkpoint> {
        &self.commit
    }

    /// Publishes only after the callback atomically persists the complete receipt.
    ///
    /// # Errors
    /// Returns the storage error and unchanged preparation without publishing state.
    pub fn persist<P>(
        self,
        persist: impl FnOnce(&DurableCommit<I, E::Checkpoint>) -> Result<(), P>,
    ) -> Result<(), DurablePersistError<Self, P>> {
        if let Err(error) = persist(&self.commit) {
            return Err(DurablePersistError::Callback {
                error,
                preparation: self,
            });
        }
        self.publish();
        Ok(())
    }

    /// Publishes only after asynchronous persistence succeeds.
    ///
    /// # Errors
    /// Returns the storage error and unchanged preparation without publishing state.
    pub async fn persist_async<P>(
        self,
        persist: impl for<'a> core::ops::AsyncFnOnce(
            &'a DurableCommit<I, E::Checkpoint>,
        ) -> Result<(), P>,
    ) -> Result<(), DurablePersistError<Self, P>> {
        if let Err(error) = persist(&self.commit).await {
            return Err(DurablePersistError::Callback {
                error,
                preparation: self,
            });
        }
        self.publish();
        Ok(())
    }

    fn publish(self) {
        self.engine.state = self.state;
        if let Some(rules) = self.rules {
            self.engine.compiler.followed_rules = Some(rules);
        }
    }
}
