//! The place of each row event inside the transaction that carries it.
//!
//! Logical decoding sends whole transactions in commit order, each framed by
//! a begin that names its commit position and a commit. [`TransactionOrder`]
//! is the frame the `pgoutput` reader keeps, and it
//! refuses a stream whose frames are out of place, since a row it cannot
//! place in a transaction has no position.

use crate::PgLsn;

/// A logical decoding stream whose transaction frames are out of place.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TransactionOrderError {
    /// A transaction began before the open one committed.
    #[error("a transaction began before the open one committed")]
    NestedBegin,
    /// A row change arrived with no transaction open.
    #[error("a row change arrived outside a transaction")]
    RowOutsideTransaction,
    /// A commit arrived with no transaction open.
    #[error("a commit arrived outside a transaction")]
    CommitOutsideTransaction,
    /// A commit named a commit position other than the one its begin named.
    #[error("a transaction that began to commit at {began:?} committed at {committed:?}")]
    CommitMismatch {
        /// The commit position the begin named.
        began: PgLsn,
        /// The commit position the commit named.
        committed: PgLsn,
    },
    /// A message a stream decoded without streaming or two-phase commit never
    /// carries, so its rows could not be placed in commit order.
    #[error("unexpected `{0}` message in a stream without streaming or two-phase commit")]
    UnexpectedMessage(String),
}

/// The open transaction, if any, and how many row events it has placed.
///
/// `K` identifies the commit by its `PgLsn` and `PgXid`.
#[cfg(feature = "pg-streaming")]
pub struct TransactionOrder<K> {
    open: Option<(K, u64)>,
}

#[cfg(feature = "pg-streaming")]
impl<K: Copy> TransactionOrder<K> {
    pub const fn new() -> Self {
        Self { open: None }
    }

    /// Open the transaction whose begin named `commit`.
    pub const fn begin(&mut self, commit: K) -> Result<(), TransactionOrderError> {
        if self.open.is_some() {
            return Err(TransactionOrderError::NestedBegin);
        }
        self.open = Some((commit, 0));
        Ok(())
    }

    /// Place the next row event: the open transaction's commit and the event's
    /// ordinal in it, counted from 1.
    pub fn next_row(&mut self) -> Result<(K, u64), TransactionOrderError> {
        let (commit, rows) = self
            .open
            .as_mut()
            .ok_or(TransactionOrderError::RowOutsideTransaction)?;
        *rows += 1;
        Ok((*commit, *rows))
    }

    /// Close the open transaction: its commit and how many row events it
    /// placed.
    pub fn commit(&mut self) -> Result<(K, u64), TransactionOrderError> {
        self.open
            .take()
            .ok_or(TransactionOrderError::CommitOutsideTransaction)
    }
}
