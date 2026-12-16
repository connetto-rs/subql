#![allow(clippy::type_complexity)]
//! Generic sync [`Connector`] backed by a single diesel connection.

#[cfg(feature = "executor-diesel-postgres")]
use super::diesel_backend::boxed_postgres_read_query;
use super::diesel_backend::{boxed_read_query, DieselBackend};
use super::{
    run_setup_statements, Connector, ReadQuery, RowPage, ScalarRowError, SessionSetup, Snapshot,
};
use crate::backend::{ScalarFamily, Value};
use alloc::boxed::Box;
use core::cell::RefCell;
use diesel::query_builder::{BoxedSqlQuery, SqlQuery};
use diesel::query_dsl::LoadQuery;
use diesel::sql_types::{BigInt, Binary, Bool, Date, Double, Json, Numeric, Text, Time, Timestamp};
use diesel::{Connection, QueryResult, RunQueryDsl};

/// Returned when the aggregate seed row has the wrong column count.
#[cfg(feature = "executor-diesel")]
#[derive(Debug, thiserror::Error)]
pub enum ReadShapeError {
    /// The seed row carries `got` values where `expected` kinds were declared.
    #[error("read returned {got} columns, expected {expected}")]
    ColumnCount { expected: usize, got: usize },
}

/// Sync [`Connector`] backed by a single diesel [`Connection`].
///
/// Holds the connection in a [`RefCell`] for the interior-mutability the
/// trait's `&self` requires. Not `Send`/`Sync` (diesel connections are
/// not `Send`). For multi-threaded use, either keep the connector
/// thread-local or implement [`Connector`] yourself over a connection
/// pool (`r2d2::Pool<ConnectionManager<C>>`, `deadpool`, `bb8`).
///
/// Type parameters:
/// * `C: Connection` - any diesel connection.
/// * `B: DieselBackend` - the subql [`crate::backend::Backend`] whose [`Value`] shape the
///   connector produces. Pick to match the diesel connection's backend
///   ([`crate::backend::Postgres`] for `PgConnection`,
///   [`crate::backend::SQLite`] for `SqliteConnection`,
///   [`crate::backend::MySql`] for `MysqlConnection`).
///
/// Bounds on the [`Connector`] impl: every read, a scalar one included,
/// decodes into a [`DynamicRow`](crate::diesel_decode::DynamicRow) from the
/// types the database reports for its columns. PostgreSQL, MySQL, and SQLite
/// all satisfy these.
///
/// # Errors
///
/// Returns [`diesel::result::Error`] for any underlying database failure
/// (network drop, statement error, decoding mismatch).
#[cfg(feature = "executor-diesel")]
pub struct DieselConnector<C: Connection, B: DieselBackend, S = ()> {
    conn: RefCell<C>,
    cursors: super::HeldCursors<B, crate::NoCheckpoint>,
    _backend: core::marker::PhantomData<fn() -> B>,
    _setup: core::marker::PhantomData<fn() -> S>,
}

#[cfg(feature = "executor-diesel")]
impl<C: Connection, B: DieselBackend> DieselConnector<C, B> {
    /// Wrap an owned connection with no session setup. The connector takes
    /// exclusive ownership and serializes access through interior mutability.
    pub const fn new(conn: C) -> Self {
        Self {
            conn: RefCell::new(conn),
            cursors: super::HeldCursors::new(),
            _backend: core::marker::PhantomData,
            _setup: core::marker::PhantomData,
        }
    }
}

#[cfg(feature = "executor-diesel")]
impl<C: Connection, B: DieselBackend, S: SessionSetup> DieselConnector<C, B, S> {
    /// Wrap an owned connection whose reads run the setup statements carried by
    /// the per-read [`SessionSetup`] value `S`. `S` is named by the return
    /// type, since the value itself arrives per read rather than being stored.
    pub const fn with_session_setup(conn: C) -> Self {
        Self {
            conn: RefCell::new(conn),
            cursors: super::HeldCursors::new(),
            _backend: core::marker::PhantomData,
            _setup: core::marker::PhantomData,
        }
    }
}

/// Read a one-column scalar the way the row path reads a cell, decoding it
/// from the type the database reports for the column, then lift it into
/// `kind` through [`Backend::decode_group_value`](crate::backend::Backend::decode_group_value).
///
/// An interval scalar answers [`Value::Missing`] without a read, so the
/// re-execution escalates.
#[cfg(feature = "executor-diesel")]
pub(super) fn load_scalar<C, B>(
    conn: &mut C,
    query: &ReadQuery<'_, B>,
    kind: ScalarFamily,
) -> QueryResult<Value<B>>
where
    C: diesel::connection::LoadConnection,
    C::Backend: super::ScalarSqlBackend + crate::diesel_decode::RowFieldDecode,
    B: DieselBackend + crate::diesel_decode::SpellCanonical,
    bool: diesel::serialize::ToSql<Bool, C::Backend>,
    i64: diesel::serialize::ToSql<BigInt, C::Backend>,
    f64: diesel::serialize::ToSql<Double, C::Backend>,
    for<'b> &'b str: diesel::serialize::ToSql<Text, C::Backend>,
    for<'b> &'b [u8]: diesel::serialize::ToSql<Binary, C::Backend>,
    for<'b> &'b chrono::NaiveDateTime: diesel::serialize::ToSql<Timestamp, C::Backend>,
    for<'b> &'b chrono::NaiveDate: diesel::serialize::ToSql<Date, C::Backend>,
    for<'b> &'b chrono::NaiveTime: diesel::serialize::ToSql<Time, C::Backend>,
    for<'b> &'b bigdecimal::BigDecimal: diesel::serialize::ToSql<Numeric, C::Backend>,
    bigdecimal::BigDecimal: diesel::serialize::ToSql<Numeric, C::Backend>,
    for<'b> &'b serde_json::Value: diesel::serialize::ToSql<Json, C::Backend>,
    for<'q> BoxedSqlQuery<'q, C::Backend, SqlQuery>:
        LoadQuery<'q, C, crate::diesel_decode::DynamicRow<B>>,
{
    if kind == ScalarFamily::Interval {
        return Ok(Value::Missing);
    }
    Ok(load_scalar_row::<C, B>(conn, query, &[kind])?
        .pop()
        .unwrap_or(Value::Missing))
}

/// Decodes one aggregate seed row using its runtime database types.
#[cfg(feature = "executor-diesel")]
pub(super) fn load_scalar_row<C, B>(
    conn: &mut C,
    query: &ReadQuery<'_, B>,
    kinds: &[ScalarFamily],
) -> QueryResult<alloc::vec::Vec<Value<B>>>
where
    C: diesel::connection::LoadConnection,
    C::Backend: super::ScalarSqlBackend + crate::diesel_decode::RowFieldDecode,
    B: DieselBackend + crate::diesel_decode::SpellCanonical,
    bool: diesel::serialize::ToSql<Bool, C::Backend>,
    i64: diesel::serialize::ToSql<BigInt, C::Backend>,
    f64: diesel::serialize::ToSql<Double, C::Backend>,
    for<'b> &'b str: diesel::serialize::ToSql<Text, C::Backend>,
    for<'b> &'b [u8]: diesel::serialize::ToSql<Binary, C::Backend>,
    for<'b> &'b chrono::NaiveDateTime: diesel::serialize::ToSql<Timestamp, C::Backend>,
    for<'b> &'b chrono::NaiveDate: diesel::serialize::ToSql<Date, C::Backend>,
    for<'b> &'b chrono::NaiveTime: diesel::serialize::ToSql<Time, C::Backend>,
    for<'b> &'b bigdecimal::BigDecimal: diesel::serialize::ToSql<Numeric, C::Backend>,
    bigdecimal::BigDecimal: diesel::serialize::ToSql<Numeric, C::Backend>,
    for<'b> &'b serde_json::Value: diesel::serialize::ToSql<Json, C::Backend>,
    for<'q> BoxedSqlQuery<'q, C::Backend, SqlQuery>:
        LoadQuery<'q, C, crate::diesel_decode::DynamicRow<B>>,
{
    let mut row = boxed_read_query::<C::Backend, B>(query)?
        .get_result::<crate::diesel_decode::DynamicRow<B>>(conn)?;
    resolve_unresolved(conn, core::slice::from_mut(&mut row))?;
    if row.values.len() != kinds.len() {
        return Err(diesel::result::Error::DeserializationError(Box::new(
            ReadShapeError::ColumnCount {
                expected: kinds.len(),
                got: row.values.len(),
            },
        )));
    }
    Ok(super::decoded_group_values(row, kinds))
}

#[cfg(feature = "executor-diesel")]
/// Reading a row needs a decoder for the connection's backend, and
/// classifying a failed read needs that backend's error codes, so this impl
/// asks for both. Every backend subql speaks has them behind that backend's
/// own feature (`diesel-typed` for Postgres, `diesel-typed-sqlite`,
/// `diesel-typed-mysql`, `executor-diesel-postgres`, `executor-diesel-mysql`),
/// and a connector that cannot decode a row cannot honestly claim to read one.
impl<C, B, S> Connector for DieselConnector<C, B, S>
where
    C: Connection + diesel::connection::LoadConnection<diesel::connection::DefaultLoadingMode>,
    C::Backend:
        super::ScalarSqlBackend + crate::diesel_decode::RowFieldDecode + super::DieselFailureClass,
    B: DieselBackend + crate::diesel_decode::SpellCanonical,
    S: SessionSetup,
    bool: diesel::serialize::ToSql<Bool, C::Backend>,
    i64: diesel::serialize::ToSql<BigInt, C::Backend>,
    f64: diesel::serialize::ToSql<Double, C::Backend>,
    for<'b> &'b str: diesel::serialize::ToSql<Text, C::Backend>,
    for<'b> &'b [u8]: diesel::serialize::ToSql<Binary, C::Backend>,
    for<'b> &'b chrono::NaiveDateTime: diesel::serialize::ToSql<Timestamp, C::Backend>,
    for<'b> &'b chrono::NaiveDate: diesel::serialize::ToSql<Date, C::Backend>,
    for<'b> &'b chrono::NaiveTime: diesel::serialize::ToSql<Time, C::Backend>,
    for<'b> &'b bigdecimal::BigDecimal: diesel::serialize::ToSql<Numeric, C::Backend>,
    bigdecimal::BigDecimal: diesel::serialize::ToSql<Numeric, C::Backend>,
    for<'b> &'b serde_json::Value: diesel::serialize::ToSql<Json, C::Backend>,
    SqlQuery: diesel::query_dsl::methods::ExecuteDsl<C, C::Backend>,
    for<'q> BoxedSqlQuery<'q, C::Backend, SqlQuery>:
        LoadQuery<'q, C, crate::diesel_decode::DynamicRow<B>>,
{
    type AuthContext = S;
    type Error = diesel::result::Error;
    /// Backend-agnostic v1 default: this connector does not report a read
    /// fence, so its fence type has no values and every read reports
    /// `None`. PG-aware variants (`PgDieselConnector`) override this to
    /// `PgCommitPosition` and report the snapshot fence the read took.
    type Checkpoint = crate::NoCheckpoint;
    type Backend = B;

    fn failure_class(&self, error: &Self::Error) -> super::FailureClass {
        <C::Backend as super::DieselFailureClass>::failure_class(error)
    }

    fn execute_scalar(
        &self,
        query: &ReadQuery<'_, B>,
        kind: ScalarFamily,
        auth: &S,
    ) -> Result<
        (
            Value<B>,
            Option<<Self::Checkpoint as crate::Checkpoint>::Fence>,
        ),
        Self::Error,
    > {
        let mut conn = self.conn.borrow_mut();
        let setup = auth.setup_statements();
        // Decision 5: this path opens no transaction today, so a caller
        // supplying nothing gets that behaviour byte for byte, and one
        // supplying statements gets a real transaction so the setup takes hold.
        let value = if setup.is_empty() {
            load_scalar::<_, B>(&mut *conn, query, kind)?
        } else {
            diesel::connection::Connection::transaction(&mut *conn, |conn| {
                run_setup_statements(conn, setup)?;
                load_scalar::<_, B>(conn, query, kind)
            })?
        };
        Ok((value, None))
    }

    fn read_page(
        &self,
        query: &ReadQuery<'_, B>,
        max_bytes: usize,
        auth: &S,
    ) -> Result<Snapshot<RowPage<B>, Self::Checkpoint>, Self::Error> {
        let mut conn = self.conn.borrow_mut();
        let setup = auth.setup_statements();
        // Decision 5, as in `execute_scalar`: a transaction only when the
        // caller supplied statements.
        let value = if setup.is_empty() {
            load_page::<_, B>(&mut *conn, query, max_bytes)?
        } else {
            diesel::connection::Connection::transaction(&mut *conn, |conn| {
                run_setup_statements(conn, setup)?;
                load_page::<_, B>(conn, query, max_bytes)
            })?
        };
        Ok(Snapshot { value, fence: None })
    }

    fn open_cursor(
        &self,
        query: &ReadQuery<'_, Self::Backend>,
        auth: &S,
    ) -> Result<super::CursorId, super::CursorError<Self::Error>> {
        self.cursors.hold(self.read_page(query, usize::MAX, auth))
    }

    fn fetch_cursor(
        &self,
        cursor: super::CursorId,
        max_bytes: usize,
    ) -> Result<Snapshot<RowPage<Self::Backend>, Self::Checkpoint>, super::CursorError<Self::Error>>
    {
        self.cursors.fetch(cursor, max_bytes)
    }

    fn close_cursor(&self, cursor: super::CursorId) -> Result<(), super::CursorError<Self::Error>> {
        self.cursors.close(cursor);
        Ok(())
    }

    fn execute_scalar_row(
        &self,
        query: &ReadQuery<'_, B>,
        kinds: &[ScalarFamily],
        auth: &S,
    ) -> Result<
        (
            alloc::vec::Vec<Value<B>>,
            Option<<Self::Checkpoint as crate::Checkpoint>::Fence>,
        ),
        ScalarRowError<Self::Error>,
    > {
        let mut conn = self.conn.borrow_mut();
        // Read every component in one transaction so a variance seed's sum,
        // sum-of-squares, and count come from a single snapshot. This basic
        // connector uses the connection's default isolation; the LSN-aware
        // `PgDieselConnector` additionally pins REPEATABLE READ.
        let values = diesel::connection::Connection::transaction(&mut *conn, |conn| {
            run_setup_statements(conn, auth.setup_statements())?;
            load_scalar_row::<_, B>(conn, query, kinds)
        })
        .map_err(ScalarRowError::Connector)?;
        Ok((values, None))
    }
}

/// Read one bounded page through a typed query.
#[cfg(feature = "executor-diesel")]
pub(super) fn load_page<C, B>(
    conn: &mut C,
    query: &ReadQuery<'_, B>,
    max_bytes: usize,
) -> QueryResult<RowPage<B>>
where
    C: diesel::connection::LoadConnection<diesel::connection::DefaultLoadingMode>,
    C::Backend: super::ScalarSqlBackend + crate::diesel_decode::RowFieldDecode,
    B: crate::diesel_decode::SpellCanonical + DieselBackend,
    bool: diesel::serialize::ToSql<Bool, C::Backend>,
    i64: diesel::serialize::ToSql<BigInt, C::Backend>,
    f64: diesel::serialize::ToSql<Double, C::Backend>,
    for<'b> &'b str: diesel::serialize::ToSql<Text, C::Backend>,
    for<'b> &'b [u8]: diesel::serialize::ToSql<Binary, C::Backend>,
    for<'b> &'b chrono::NaiveDateTime: diesel::serialize::ToSql<Timestamp, C::Backend>,
    for<'b> &'b chrono::NaiveDate: diesel::serialize::ToSql<Date, C::Backend>,
    for<'b> &'b chrono::NaiveTime: diesel::serialize::ToSql<Time, C::Backend>,
    for<'b> &'b bigdecimal::BigDecimal: diesel::serialize::ToSql<Numeric, C::Backend>,
    bigdecimal::BigDecimal: diesel::serialize::ToSql<Numeric, C::Backend>,
    for<'b> &'b serde_json::Value: diesel::serialize::ToSql<Json, C::Backend>,
    for<'q> BoxedSqlQuery<'q, C::Backend, SqlQuery>:
        LoadQuery<'q, C, crate::diesel_decode::DynamicRow<B>>,
{
    let (mut rows, more) = collect_page(
        &mut *conn,
        boxed_read_query::<C::Backend, B>(query)?,
        max_bytes,
    )?;
    resolve_unresolved(conn, &mut rows)?;
    Ok(page_of(rows, more))
}

/// Reads the cells of `rows` the row decoder left to the database's
/// catalog.
#[cfg(feature = "executor-diesel")]
fn resolve_unresolved<C, B>(
    conn: &mut C,
    rows: &mut [crate::diesel_decode::DynamicRow<B>],
) -> QueryResult<()>
where
    C: diesel::connection::LoadConnection,
    C::Backend: crate::diesel_decode::RowFieldDecode,
    B: crate::diesel_decode::SpellCanonical,
{
    let oids = crate::diesel_decode::unresolved_oids(rows);
    if oids.is_empty() {
        return Ok(());
    }
    let enumerated =
        <C::Backend as crate::diesel_decode::RowFieldDecode>::enumerated_types(conn, oids)?;
    crate::diesel_decode::resolve_rows(rows, &enumerated)
}

/// The rows of one page, read until the next would pass `max_bytes`, and
/// whether the result went on.
///
/// An unresolved cell costs its binary form, which for an enumerated type
/// is the label it resolves to.
#[cfg(feature = "executor-diesel")]
fn collect_page<'conn, C, B, Q>(
    conn: &'conn mut C,
    query: Q,
    max_bytes: usize,
) -> QueryResult<(alloc::vec::Vec<crate::diesel_decode::DynamicRow<B>>, bool)>
where
    C: diesel::connection::LoadConnection<diesel::connection::DefaultLoadingMode>,
    B: crate::diesel_decode::SpellCanonical,
    Q: LoadQuery<'conn, C, crate::diesel_decode::DynamicRow<B>>,
{
    let mut rows = alloc::vec::Vec::new();
    let mut spent = 0_usize;
    let iter = diesel::query_dsl::LoadQuery::<'conn, C, crate::diesel_decode::DynamicRow<B>>::internal_load(
        query,
        conn,
    )?;
    for row in iter {
        let row = row?;
        let cost = RowPage::<B>::row_bytes_of(&row.values)
            + row
                .unresolved
                .iter()
                .map(|cell| cell.bytes.len())
                .sum::<usize>();
        if !rows.is_empty() && spent + cost > max_bytes {
            return Ok((rows, true));
        }
        spent += cost;
        rows.push(row);
    }
    Ok((rows, false))
}

/// The page `rows` make, named by the first row's columns.
#[cfg(feature = "executor-diesel")]
fn page_of<B: crate::backend::Backend>(
    rows: alloc::vec::Vec<crate::diesel_decode::DynamicRow<B>>,
    more: bool,
) -> RowPage<B> {
    let mut columns = alloc::vec::Vec::new();
    let rows = rows
        .into_iter()
        .map(|row| {
            if columns.is_empty() {
                columns = row.columns;
            }
            row.values
        })
        .collect();
    RowPage {
        columns,
        rows,
        more,
    }
}

/// Read one bounded page using the Postgres-specific boxed query builder,
/// which supports Postgres-only bind types (UUID, JSONB, timestamptz).
#[cfg(feature = "executor-diesel-postgres")]
pub(super) fn load_page_postgres<C>(
    conn: &mut C,
    query: &ReadQuery<'_, crate::backend::Postgres>,
    max_bytes: usize,
) -> QueryResult<RowPage<crate::backend::Postgres>>
where
    C: Connection<Backend = diesel::pg::Pg>
        + diesel::connection::LoadConnection<diesel::connection::DefaultLoadingMode>,
    for<'q> BoxedSqlQuery<'q, diesel::pg::Pg, SqlQuery>:
        LoadQuery<'q, C, crate::diesel_decode::DynamicRow<crate::backend::Postgres>>,
{
    let (mut rows, more) = collect_page(&mut *conn, boxed_postgres_read_query(query)?, max_bytes)?;
    resolve_unresolved(conn, &mut rows)?;
    Ok(page_of(rows, more))
}
