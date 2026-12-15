//! The row a program is evaluated against.

use crate::backend::{Backend, Value};
use crate::ColumnId;
use alloc::borrow::Cow;

/// One version of one row, read a cell at a time.
///
/// [`Value::Missing`] answers a column the row does not carry, which a
/// program reads as open rather than as `NULL`.
pub trait Row<B: Backend> {
    /// Why a carried cell could not be read as a [`Value`].
    type Error;

    /// The cell of `column`, lent when the row holds it decoded and owned
    /// otherwise.
    ///
    /// A borrowed answer stays borrowed on every later call for the same
    /// cell, which is what lets the VM refer back to it.
    ///
    /// # Errors
    ///
    /// [`Self::Error`] when the row carried the cell and it cannot be read.
    fn cell(&self, column: ColumnId) -> Result<Cow<'_, Value<B>>, Self::Error>;
}

/// A row held as its cells in column order, missing past its end.
impl<B: Backend> Row<B> for [Value<B>] {
    type Error = core::convert::Infallible;

    fn cell(&self, column: ColumnId) -> Result<Cow<'_, Value<B>>, Self::Error> {
        Ok(self
            .get(usize::from(column))
            .map_or(Cow::Owned(Value::Missing), Cow::Borrowed))
    }
}
