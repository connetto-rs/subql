use rlsish::Request;

use super::{RowView, VisibilityPolicy};
use crate::{ColumnId, TableId};

/// What a [`VisibilityPolicy`]'s read answers depend on, so a caller knows
/// which answers a change may move without asking about every row again.
///
/// A change to a row of a table the policy reads moves answers on the tables
/// [`reaching`](Self::reaching) names, for the watchers
/// [`concerned`](Self::concerned) marks. A change to the columns
/// [`policy_columns`](Self::policy_columns) names moves the answer on the row
/// itself.
pub trait PolicyReach: VisibilityPolicy {
    /// The tables whose read answers read rows of `table`, `table` itself
    /// included when its own answers do.
    fn reaching(&self, table: TableId) -> &[TableId];

    /// The tables the read answers on `table` read.
    fn read_by(&self, table: TableId) -> &[TableId];

    /// Marks in `concerned` each watcher of `reached` whose read answers on it
    /// the change of a row from `previous` to `resulting` may move.
    ///
    /// The row is of another table, `previous` absent for an insert and
    /// `resulting` absent for a delete. `concerned[i]` answers `watchers[i]`.
    /// The caller pre-fills `false`, so an implementation only ever writes
    /// `true`, and one handed a shorter buffer answers what it can.
    ///
    /// # Errors
    ///
    /// `Err` when the policy cannot tell for any watcher, which leaves the
    /// caller to treat every watcher as concerned.
    fn concerned<R>(
        &self,
        previous: Option<&R>,
        resulting: Option<&R>,
        reached: TableId,
        watchers: &[Self::Watcher],
        concerned: &mut [bool],
    ) -> Result<(), Self::Error>
    where
        R: RowView<Backend = Self::Backend> + ?Sized;

    /// The columns of `table` the read answers for `request` read, every
    /// column for [`None`].
    ///
    /// A registration asks this with the request it registers under, before
    /// any watcher exists.
    fn policy_columns(&self, table: TableId, request: &Request) -> Option<&[ColumnId]>;

    /// The tables whose read answers for `watcher` may depend on the request
    /// setting `setting`, so that a change of that setting for the watcher
    /// may move its answers on them.
    ///
    /// PostgreSQL looks a setting name up without regard to ASCII case, and
    /// so does this.
    fn depending<'a>(
        &'a self,
        setting: &'a str,
        watcher: &'a Self::Watcher,
    ) -> impl Iterator<Item = TableId> + 'a;
}
