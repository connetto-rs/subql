//! What one triggered query needs from the database, and what came back.
//!
//! The async resolve runs in three phases, and these are the types that cross
//! the boundaries between them with every borrow of the engine resolved.

use super::{Arc, ReExecError, Value, Vec};
use crate::backend::{PgVersion, Postgres};

/// What one triggered query needs from the database, with every borrow of the
/// engine already resolved.
///
/// The async resolve runs in three phases: plan against a snapshot (needs
/// `&mut self`), read concurrently (needs only shared borrows), install and
/// deliver (needs `&mut self` again, between awaits). This type is what
/// crosses the first boundary, so anything the read needs from engine state
/// is owned by the time it is built. Pending keys are copied, never taken,
/// so a dropped or failed read loses nothing.
pub type KeyedRows<V> = Vec<(Vec<Value<Postgres<V>>>, Vec<Value<Postgres<V>>>)>;

/// One queued read paired with the job phase one planned for it.
pub type PlannedJob<I, C, V> = (crate::reexec::ReExecutionTrigger<I, C, V>, ResolveJob<V>);

/// Every read planned in one pass, or the first refusal that stopped it.
pub type PlannedJobs<I, C, V, E> =
    Result<alloc::vec::Vec<PlannedJob<I, C, V>>, crate::reexec::ReExecError<E>>;

/// One concurrent read's outcome, entering phase three. The trigger travels
/// with the failure too, so phase three can drop a read whose failure is
/// not retryable.
pub type ReadOutcome<I, C, V, E> = Result<
    (crate::reexec::ReExecutionTrigger<I, C, V>, Resolved<V, C>),
    (crate::reexec::ReExecutionTrigger<I, C, V>, ReExecError<E>),
>;

/// Every outcome of one concurrent drain iteration, in completion order.
pub type ReadOutcomes<I, C, V, E> = Vec<ReadOutcome<I, C, V, E>>;

pub enum ResolveJob<V: PgVersion + 'static> {
    /// A scalar the connector reads in one call.
    Scalar {
        query: crate::reexec::BoundQuery<V>,
        column_kind: crate::backend::ScalarFamily,
    },
    /// One grouped extreme and its source-row count.
    GroupedScalar {
        group: Vec<u8>,
        query: crate::reexec::BoundQuery<V>,
    },
    /// Rows for the keys that changed, read scoped to those keys. Boxed: this
    /// variant carries a parsed statement, and the others carry a string.
    Keyed(alloc::boxed::Box<KeyedJob<V>>),
    /// The whole result, paged. The generation is taken when the job is built,
    /// so a read that fails part way cannot let a later one reuse it.
    Whole {
        query: crate::reexec::BoundQuery<V>,
        generation: u64,
    },
    /// The database's current fence, read with no query behind it.
    Fence,
    /// A restated term's seed, read whole.
    TermSeed {
        slot: u16,
        query: crate::reexec::BoundQuery<V>,
    },
}

/// The keyed tier's read, as planned.
pub struct KeyedJob<V: PgVersion + 'static> {
    pub plan: Arc<crate::reexec::plan::KeyedPlan>,
    pub keys: Vec<Vec<Value<Postgres<V>>>>,
    pub query: crate::reexec::BoundQuery<V>,
    /// Keys one statement may name, carried so the read needs nothing from the
    /// engine once it is planned.
    pub max_keys: usize,
}

/// What the database answered, still owned, with the read's fence in the
/// event domain, ready to install.
pub enum Resolved<V: PgVersion + 'static, C: crate::Checkpoint> {
    Scalar {
        value: Value<Postgres<V>>,
        fence: Option<C::Fence>,
    },
    GroupedScalar {
        group: Vec<u8>,
        row: Vec<Value<Postgres<V>>>,
        fence: Option<C::Fence>,
    },
    Keyed {
        keys: Vec<Vec<Value<Postgres<V>>>>,
        columns: Vec<alloc::string::String>,
        present: KeyedRows<V>,
    },

    /// A whole re-read whose pages already streamed to the sink from the
    /// concurrent phase. Nothing is installed for it.
    WholeStreamed,
    /// A fence read's answer, ready to install with
    /// [`FenceInstall`](crate::FenceInstall). Nothing is delivered for it.
    Fence { fence: Option<C::Fence> },
    /// A term seed reread's rows, ready to install with
    /// [`TermSeedInstall`](crate::TermSeedInstall).
    TermSeed {
        slot: u16,
        rows: Vec<Vec<Value<Postgres<V>>>>,
        fence: Option<C::Fence>,
    },
}
/// One page of a whole re-read buffered for a snapshot answer, which returns
/// the whole result by contract.
pub struct ReadPage<V: PgVersion + 'static> {
    pub columns: Vec<alloc::string::String>,
    pub rows: Vec<Vec<Value<Postgres<V>>>>,
}
