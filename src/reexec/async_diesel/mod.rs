#![allow(clippy::manual_async_fn)]
#![allow(clippy::type_complexity)]
//! PostgreSQL connectors backed by `diesel-async` pools.

#[cfg(feature = "executor-diesel-async-postgres")]
use super::connector::boxed_postgres_read_query_owned;
use super::connector::ReadQuery;
use crate::backend::{Backend, ScalarFamily, Value};
use alloc::vec::Vec;
use diesel::query_builder::SqlQuery;
use diesel::sql_query;
use diesel_async::{AsyncConnection, RunQueryDsl as _};
use thiserror::Error;

#[cfg(feature = "executor-diesel-async-postgres")]
mod pg_async_diesel_connector;

#[cfg(feature = "executor-diesel-async-postgres")]
pub use pg_async_diesel_connector::PgAsyncDieselConnector;

/// Run each setup statement in order on `conn`. The async peer of the
/// [`run_setup_statements`](super::connector) shared helper: called inside the
/// transaction that serves the read and before the caller's SQL.
///
/// Each statement is arbitrary SQL the caller supplies. The typed DSL cannot
/// express these, so `sql_query` is correct here.
pub(super) async fn run_setup_statements_async<C>(
    conn: &mut C,
    statements: &[alloc::string::String],
) -> diesel::QueryResult<()>
where
    C: AsyncConnection,
    SqlQuery: diesel_async::methods::ExecuteDsl<C>,
{
    for statement in statements {
        sql_query(statement.as_str()).execute(conn).await?;
    }
    Ok(())
}

/// Errors returned by the async diesel connectors.
///
/// Separates "could not get a connection from the pool" from "the database
/// rejected the query" so callers can decide whether to back off or
/// propagate, mirroring [`PgR2D2Error`](super::connector::PgR2D2Error).
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum DieselAsyncError {
    /// The `bb8` pool refused to hand out a connection (timeout, exhausted,
    /// connection setup failed).
    #[error("bb8 pool error: {0}")]
    Pool(diesel_async::pooled_connection::bb8::RunError),
    /// Diesel returned a database error while executing the query.
    #[error("diesel error: {0}")]
    Diesel(diesel::result::Error),
}

/// Async counterpart of `load_scalar` (module-private there): read the
/// one-column scalar as a seed row of `kind`, decoded from the type the
/// database reports for the column. An interval answers [`Value::Missing`]
/// without a read, so the re-execution escalates.
#[cfg(feature = "executor-diesel-async-postgres")]
pub(super) async fn load_scalar_postgres_async(
    conn: &mut diesel_async::AsyncPgConnection,
    query: &ReadQuery<'_, crate::backend::Postgres>,
    kind: ScalarFamily,
) -> diesel::QueryResult<Value<crate::backend::Postgres>> {
    if kind == ScalarFamily::Interval {
        return Ok(Value::Missing);
    }
    Ok(load_scalar_row_postgres_async(conn, query, &[kind])
        .await?
        .pop()
        .unwrap_or(Value::Missing))
}

#[cfg(feature = "executor-diesel-async-postgres")]
pub(super) async fn load_scalar_row_postgres_async(
    conn: &mut diesel_async::AsyncPgConnection,
    query: &ReadQuery<'_, crate::backend::Postgres>,
    kinds: &[ScalarFamily],
) -> diesel::QueryResult<Vec<Value<crate::backend::Postgres>>> {
    let mut row = boxed_postgres_read_query_owned(query)?
        .get_result::<crate::diesel_decode::DynamicRow<crate::backend::Postgres>>(conn)
        .await?;
    resolve_unresolved_postgres_async(conn, core::slice::from_mut(&mut row)).await?;
    seed_row_values(row, kinds)
}

/// Reads the cells of `rows` the row decoder left to the database's
/// catalog, the async peer of the sync connector's resolution.
#[cfg(feature = "executor-diesel-async-postgres")]
async fn resolve_unresolved_postgres_async(
    conn: &mut diesel_async::AsyncPgConnection,
    rows: &mut [crate::diesel_decode::DynamicRow<crate::backend::Postgres>],
) -> diesel::QueryResult<()> {
    use diesel_async::RunQueryDsl;

    let oids = crate::diesel_decode::unresolved_oids(rows);
    if oids.is_empty() {
        return Ok(());
    }
    let enumerated: Vec<u32> = crate::diesel_decode::enumerated_types_query(oids)
        .load(conn)
        .await?;
    crate::diesel_decode::resolve_rows(rows, &enumerated)
}

/// Check an aggregate seed row's arity and lift it through
/// [`Backend::decode_group_value`], the same decoding the sync connector
/// applies.
///
/// # Errors
/// [`diesel::result::Error::DeserializationError`] when the row width does
/// not match `kinds`.
#[cfg(feature = "executor-diesel-async-postgres")]
fn seed_row_values<B: Backend>(
    row: crate::diesel_decode::DynamicRow<B>,
    kinds: &[ScalarFamily],
) -> diesel::QueryResult<Vec<Value<B>>> {
    if row.values.len() != kinds.len() {
        return Err(diesel::result::Error::DeserializationError(Box::new(
            crate::reexec::connector::ReadShapeError::ColumnCount {
                expected: kinds.len(),
                got: row.values.len(),
            },
        )));
    }
    Ok(crate::reexec::connector::decoded_group_values(row, kinds))
}

/// Read one page off an async diesel connection, decoding each row without a
/// compile-time schema and bounding the page at `max_bytes`.
///
/// The async peer of the sync `load_page`, with one difference worth knowing:
/// `diesel_async`'s `load` resolves the whole result before this can look at
/// it, so the budget trims a materialized vector here where the sync path
/// stops the decode mid-iterator. The page contract is the same either way,
/// and the rows past the budget are not a loss: a caller resumes a row page
/// in its own SQL, past the last key it saw, which is why this path needs no
/// cursor. A result with no key to resume from is what the cursor API is for.
#[cfg(feature = "executor-diesel-async-postgres")]
pub(super) async fn load_page_postgres_async(
    conn: &mut diesel_async::AsyncPgConnection,
    query: &ReadQuery<'_, crate::backend::Postgres>,
    max_bytes: usize,
) -> diesel::QueryResult<crate::reexec::RowPage<crate::backend::Postgres>> {
    use diesel_async::RunQueryDsl;

    let mut decoded: Vec<crate::diesel_decode::DynamicRow<crate::backend::Postgres>> =
        boxed_postgres_read_query_owned(query)?.load(conn).await?;
    resolve_unresolved_postgres_async(conn, &mut decoded).await?;
    Ok(finish_page(decoded, max_bytes))
}

fn finish_page<B: crate::backend::Backend>(
    decoded: Vec<crate::diesel_decode::DynamicRow<B>>,
    max_bytes: usize,
) -> crate::reexec::RowPage<B> {
    let mut columns = Vec::new();
    let mut rows = Vec::new();
    let mut spent = 0_usize;
    let mut more = false;
    for row in decoded {
        if columns.is_empty() {
            columns = row.columns;
        }
        let cost = crate::reexec::RowPage::<B>::row_bytes_of(&row.values);
        if !rows.is_empty() && spent + cost > max_bytes {
            more = true;
            break;
        }
        spent += cost;
        rows.push(row.values);
    }
    crate::reexec::RowPage {
        columns,
        rows,
        more,
    }
}

#[cfg(all(test, feature = "executor-diesel-async-postgres"))]
mod shared_loader_helpers_tests {
    use super::seed_row_values;
    use crate::backend::{Postgres, ScalarFamily, Value};
    use crate::diesel_decode::DynamicRow;
    use alloc::string::ToString as _;
    use alloc::vec;

    #[test]
    fn a_seed_row_of_matching_arity_decodes_column_by_column() {
        let row = DynamicRow::<Postgres> {
            columns: vec!["id".to_string(), "note".to_string()],
            values: vec![Value::Int(7), Value::String("x".into())],
            unresolved: vec![],
        };
        let values = seed_row_values(row, &[ScalarFamily::Int, ScalarFamily::String])
            .expect("arity matches");
        assert_eq!(values, vec![Value::Int(7), Value::String("x".into())]);
    }

    #[test]
    fn a_seed_row_of_wrong_arity_is_a_deserialization_error() {
        let row = DynamicRow::<Postgres> {
            columns: vec!["id".to_string()],
            values: vec![Value::Int(7)],
            unresolved: vec![],
        };
        let error = seed_row_values(row, &[ScalarFamily::Int, ScalarFamily::String])
            .expect_err("one column cannot answer two kinds");
        assert!(
            error.to_string().contains("expected 2"),
            "the message must survive: {error}"
        );
    }
}

#[cfg(test)]
mod finish_page_tests {
    use super::finish_page;
    use crate::backend::{Postgres, Value};
    use crate::diesel_decode::DynamicRow;
    use crate::reexec::RowPage;
    use alloc::string::ToString as _;
    use alloc::vec;
    use alloc::vec::Vec;

    fn row(id: i64) -> DynamicRow<Postgres> {
        DynamicRow {
            columns: vec!["id".to_string()],
            values: vec![Value::Int(id)],
            unresolved: Vec::new(),
        }
    }

    /// The budget stops the page at the row that would exceed it, and the page
    /// says the result went on. A page that claimed to be the last would make
    /// the caller drop every row behind it.
    #[test]
    fn the_budget_stops_the_page_and_says_the_result_went_on() {
        let cost = RowPage::<Postgres>::row_bytes_of(&row(1).values);

        let page = finish_page(vec![row(1), row(2), row(3)], cost * 2);

        assert_eq!(page.rows.len(), 2, "two rows fit the budget");
        assert!(page.more, "and the page says the result went on");
        assert_eq!(page.columns, vec!["id".to_string()]);
    }

    /// A row wider than the whole budget is delivered anyway. An empty page
    /// would make no progress, and the caller reads until a page says it is
    /// the last, so the read would never end.
    #[test]
    fn a_row_wider_than_the_budget_is_still_delivered() {
        let page = finish_page(vec![row(1), row(2)], 1);

        assert_eq!(page.rows.len(), 1, "one row, never zero");
        assert!(page.more, "and the result went on");
    }

    /// A whole result inside the budget is the last page, so a caller that
    /// trusted `more` makes no wasted read.
    #[test]
    fn a_result_inside_the_budget_is_the_last_page() {
        let page = finish_page(vec![row(1), row(2)], usize::MAX);

        assert_eq!(page.rows.len(), 2);
        assert!(!page.more);
    }

    /// An empty result still answers, with no rows and no more pages.
    #[test]
    fn an_empty_result_is_an_empty_last_page() {
        let page = finish_page(Vec::<DynamicRow<Postgres>>::new(), 4096);

        assert!(page.rows.is_empty() && page.columns.is_empty() && !page.more);
    }
}
