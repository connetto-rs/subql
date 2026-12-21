use crate::backend::PgVersion;

use super::{RowView, RowWrite, Verdict};

/// Answers who may see a row, and who may write one.
///
/// Two methods because the two questions differ irreducibly: reading asks
/// about many watchers at once and wants a verdict each, writing asks
/// about one caller performing one verb and wants one verdict. Folding
/// them would make every read on the change path carry a verb it ignores.
///
/// Futures are `Send` so a policy can be driven from a multi-threaded
/// runtime, following [`AsyncConnector`](crate::reexec::AsyncConnector).
/// The `impl Future + Send` return shape is deliberate: `async fn` in
/// trait cannot promise `Send`.
///
/// # Watchers
///
/// [`Watcher`](Self::Watcher) is opaque and supplied by the implementor,
/// like [`Connector::AuthContext`](crate::reexec::Connector::AuthContext).
/// It carries no equality, ordering or hashing bound, because verdicts
/// are positional rather than keyed. `Send + Sync` are there only so the
/// returned futures can be `Send`.
pub trait VisibilityPolicy: Send + Sync {
    /// Who is asking. Opaque to subql, interpreted by the implementor.
    type Watcher: Send + Sync;
    /// Failure to reach an answer, never an answer of "denied".
    type Error: Send;
    /// Database whose [`Value`](crate::backend::Value) shape the row views carry.
    type Version: PgVersion + 'static;

    /// Decide, for each watcher, whether it may see `row`.
    ///
    /// Writes one verdict per watcher into `verdicts`, positionally:
    /// `verdicts[i]` answers `watchers[i]`. The caller sizes and
    /// pre-fills the buffer with [`Verdict::reset`], so an implementation
    /// only ever has to write the grants.
    ///
    /// `verdicts.len()` must equal `watchers.len()`. An implementation
    /// that is handed a shorter buffer must not panic on the caller's
    /// behalf: zipping the two slices answers what it can and leaves the
    /// rest denied.
    ///
    /// Returning `Err` means the policy could not reach an answer for
    /// everything it had left. Whatever it already wrote stands, and the
    /// rest are the caller's pre-filled denials. An implementation that
    /// wants a transient per-watcher failure to deny only that watcher
    /// writes [`Verdict::Deny`] for it and carries on rather than
    /// returning.
    fn may_see<R>(
        &self,
        row: &R,
        watchers: &[Self::Watcher],
        verdicts: &mut [Verdict],
    ) -> impl core::future::Future<Output = Result<(), Self::Error>> + Send
    where
        R: RowView<Version = Self::Version> + Sync + ?Sized;

    /// Decide, for each watcher, whether it may read the columns it reads of
    /// `row`, where the row itself is already known to be visible to it.
    ///
    /// A caller asks this once it knows the row is visible and only the
    /// columns are left, which the row's values never decide. Buffer and
    /// errors are as in [`may_see`](Self::may_see).
    ///
    /// The default asks [`may_see`](Self::may_see), which judges the row as
    /// well and so never grants more. A policy judging `row` from anything
    /// but `row`, such as a store holding the row as it stands now, overrides
    /// it, because asked about the previous version of an update it would
    /// judge the current one.
    fn may_see_columns<R>(
        &self,
        row: &R,
        watchers: &[Self::Watcher],
        verdicts: &mut [Verdict],
    ) -> impl core::future::Future<Output = Result<(), Self::Error>> + Send
    where
        R: RowView<Version = Self::Version> + Sync + ?Sized,
    {
        self.may_see(row, watchers, verdicts)
    }

    /// Decide whether `watcher` may perform `write`.
    ///
    /// One watcher, one write, one verdict. `Err` here is unambiguous:
    /// the policy could not determine an answer, which is a different
    /// thing to tell a client than "you are not allowed".
    ///
    /// [`RowWrite`] carries the row versions the verb is judged on, so a
    /// replacement arrives with both and an implementation cannot be handed
    /// half of what that question needs.
    fn may_write<R>(
        &self,
        write: RowWrite<'_, R>,
        watcher: &Self::Watcher,
    ) -> impl core::future::Future<Output = Result<Verdict, Self::Error>> + Send
    where
        R: RowView<Version = Self::Version> + Sync + ?Sized;
}
