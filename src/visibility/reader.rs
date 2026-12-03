use alloc::sync::Arc;

use rlsish::Request;

use crate::{ColumnId, TableId};

/// What a watcher reads as: the PostgreSQL role and session settings its
/// connection would run with, and the columns its subscription reads.
///
/// [`crate::visibility::VisibilityPolicy::Watcher`] stays opaque to subql
/// everywhere else. [`LocalPolicy`](crate::visibility::LocalPolicy) and
/// `PostgresPolicy` judge each watcher as PostgreSQL would judge a statement
/// run under [`request`](Self::request).
pub trait Reader {
    /// The role and settings this watcher reads as.
    fn request(&self) -> &Request;

    /// The columns of `table` this watcher's subscription reads anywhere in its
    /// SQL, or [`None`] for every column, as `SELECT *` reads.
    ///
    /// An empty slice, as `SELECT 1` reads, is granted on the grant of any column.
    ///
    /// [`crate::Registered::columns_read`] holds the answer for the registered
    /// statement, so a watcher keeping it answers with
    /// [`crate::ColumnsRead::get`].
    fn columns_read(&self, table: TableId) -> Option<&[ColumnId]> {
        let _ = table;
        None
    }
}

/// A bare request reads every column.
impl Reader for Request {
    fn request(&self) -> &Request {
        self
    }
}

impl<T: Reader + ?Sized> Reader for &T {
    fn request(&self) -> &Request {
        (*self).request()
    }

    fn columns_read(&self, table: TableId) -> Option<&[ColumnId]> {
        (*self).columns_read(table)
    }
}

/// A consumer whose watcher is a shared handle over its own type cannot write
/// this itself, since [`Arc`] is not `#[fundamental]` and the orphan rule
/// refuses a foreign trait on `Arc<Local>`.
impl<T: Reader + ?Sized> Reader for Arc<T> {
    fn request(&self) -> &Request {
        (**self).request()
    }

    fn columns_read(&self, table: TableId) -> Option<&[ColumnId]> {
        (**self).columns_read(table)
    }
}
