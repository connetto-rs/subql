//! The default `Connector::execute_scalar_row` rejects the multi-column
//! seed with `ScalarRowError::Unsupported`, so an external connector that
//! implements only the required methods keeps compiling and reports cleanly
//! that it cannot seed multi-column aggregates. No shipped connector
//! exercises the default (they all override it), so this pins it directly.

#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, ScalarFamily, Value};
use subql::reexec::{Connector, ReadQuery, RowPage, ScalarRowError, Snapshot};
use subql::NoCheckpoint;

/// A connector implementing only the required trait methods, leaving
/// `execute_scalar_row` at its trait default.
struct MinimalConnector;

impl Connector for MinimalConnector {
    type AuthContext = ();
    type Error = String;
    type Checkpoint = NoCheckpoint;
    type Version = Pg18;

    fn failure_class(&self, _error: &Self::Error) -> subql::reexec::FailureClass {
        subql::reexec::FailureClass::Transient
    }

    fn execute_scalar(
        &self,
        _query: &ReadQuery<'_, Pg18>,
        _kind: ScalarFamily,
        _auth: &(),
    ) -> Result<
        (
            Value<Postgres>,
            Option<<NoCheckpoint as subql::Checkpoint>::Fence>,
        ),
        String,
    > {
        Ok((Value::Int(0), None))
    }

    fn read_page(
        &self,
        _query: &ReadQuery<'_, Pg18>,
        _max_bytes: usize,
        _auth: &(),
    ) -> Result<Snapshot<RowPage<Pg18>, NoCheckpoint>, String> {
        Err("this connector reads no rows".to_string())
    }
}

#[test]
fn default_execute_scalar_row_is_unsupported() {
    let connector = MinimalConnector;
    let result = connector.execute_scalar_row(
        &subql::reexec::ReadQuery::without_binds(
            "SELECT SUM(amount) AS c0, COUNT(amount) AS c1 FROM t",
        ),
        &[ScalarFamily::Float, ScalarFamily::Int],
        &(),
    );
    assert!(matches!(result, Err(ScalarRowError::Unsupported)));
}
