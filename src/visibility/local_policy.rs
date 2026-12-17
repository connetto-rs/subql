use alloc::sync::Arc;
use core::future::Future;
use core::marker::PhantomData;

use rlsish::Request;
use sql_traits::prelude::DatabaseLike;
use sql_traits::structs::Deployment;

use super::judging::{JudgeError, Rules, WriteJudgement};
use super::{PolicyReach, Reader, RowView, RowWrite, Verdict, VisibilityPolicy};
use crate::backend::{Pg18, PgVersion, Postgres};
use crate::{ColumnId, TableId};

/// Judges PostgreSQL row-level security from the changed row and each
/// watcher's request alone, through `rlsish`.
///
/// A watcher is granted exactly where `rlsish` answers that PostgreSQL would
/// return the row, or perform the write, for a statement run under the
/// watcher's [`Reader::request`]. A row whose policies the row and the request
/// do not settle, such as a policy reading another table, is **denied**. This
/// is the policy for a caller with no database at hand. A caller holding one
/// answers those rows on the database with `PostgresPolicy`, behind the
/// `visibility-postgres` feature, instead.
///
/// # Examples
///
/// ```
/// # extern crate alloc;
/// use alloc::collections::BTreeMap;
/// use alloc::sync::Arc;
///
/// use sql_traits::structs::{Deployment, SessionSetting, SettingValue};
/// use sqlparser::{ast::DataType, dialect::PostgreSqlDialect};
/// use subql::backend::{Postgres, Value};
/// use subql::rlsish::Request;
/// use subql::testing::TestEvent;
/// use subql::visibility::{EventRow, LocalPolicy, Verdict, VisibilityPolicy};
/// use subql::{catalog_helpers, ParserDB};
///
/// let database = Arc::new(
///     ParserDB::parse(&PostgreSqlDialect {},
///         "CREATE ROLE app;
///          CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT);
///          GRANT SELECT ON docs TO app;
///          ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
///          CREATE POLICY own ON docs USING (owner = current_setting('app.user_id', true));",
///     )
///     .expect("the schema parses"),
/// );
/// let caller = SessionSetting::value("app.user_id", SettingValue::Caller(DataType::Text))
///     .expect("a caller setting");
/// let deployment = Deployment::new("app", ["app"], vec![caller]).expect("a deployment");
/// let policy: LocalPolicy<ParserDB, Request> =
///     LocalPolicy::new(Arc::clone(&database), deployment).expect("the policies walk");
///
/// let docs = catalog_helpers::table_id::<Postgres, _>(&*database, "docs").expect("docs exists");
/// let event = TestEvent::<Postgres>::insert(docs, vec![Value::Int(1), Value::String("alice".into())]);
/// let row = EventRow::current(&event, &*database).expect("an insert carries a post-image");
///
/// let reading_as = |user: &str| Request {
///     role: "app".into(),
///     settings: BTreeMap::from([("app.user_id".into(), user.into())]),
/// };
/// let watchers = [reading_as("alice"), reading_as("bob")];
/// let mut verdicts = Vec::new();
/// Verdict::reset(&mut verdicts, watchers.len());
///
/// let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
/// runtime
///     .block_on(policy.may_see(&row, &watchers, &mut verdicts))
///     .expect("the row is judged");
/// assert_eq!(verdicts, [Verdict::Allow, Verdict::Deny]);
/// ```
pub struct LocalPolicy<DB, W, V = Pg18> {
    rules: Rules<DB>,
    marker: PhantomData<fn() -> (W, V)>,
}

impl<DB: DatabaseLike, W, V> LocalPolicy<DB, W, V> {
    /// Judge rows of `database` for the roles and settings `deployment`
    /// declares.
    ///
    /// # Errors
    ///
    /// [`JudgeError`] when `rlsish` cannot walk a table's `SELECT` policies,
    /// such as for a policy reading a relation the schema does not hold, or
    /// when a gate raises on every row for the request holding no caller, as
    /// [`rlsish::Error::AbsentCallerRaises`].
    pub fn new(database: Arc<DB>, deployment: Deployment) -> Result<Self, JudgeError> {
        Ok(Self {
            rules: Rules::new(database, deployment)?,
            marker: PhantomData,
        })
    }

    /// Judge rows of the served catalog `served` by the policies of `live`,
    /// the database the server follows, for the roles and settings
    /// `deployment` declares.
    ///
    /// Rows, watchers and every answer name tables and columns by `served`'s
    /// ids. Each served table is judged by the table of `live` its written
    /// name resolves to, and each served column by the column of that table
    /// with the same stored name. A row of a served table `live` lacks is
    /// refused with [`CatalogError::UnknownTable`](crate::CatalogError::UnknownTable).
    ///
    /// # Errors
    ///
    /// [`JudgeError`] when the catalogs cannot list a table or its columns,
    /// `rlsish` cannot walk a table's `SELECT` policies, or a gate raises on
    /// every row for the request holding no caller.
    pub fn following<S: DatabaseLike>(
        served: &S,
        live: Arc<DB>,
        deployment: Deployment,
    ) -> Result<Self, JudgeError> {
        Ok(Self {
            rules: Rules::following(served, live, deployment)?,
            marker: PhantomData,
        })
    }
}

impl<DB, W, V> VisibilityPolicy for LocalPolicy<DB, W, V>
where
    DB: DatabaseLike + Send + Sync,
    W: Reader + Send + Sync,
    V: PgVersion + 'static,
{
    type Watcher = W;
    type Error = JudgeError;
    type Backend = Postgres<V>;

    fn may_see<R>(
        &self,
        row: &R,
        watchers: &[W],
        verdicts: &mut [Verdict],
    ) -> impl Future<Output = Result<(), JudgeError>> + Send
    where
        R: RowView<Backend = Postgres<V>> + Sync + ?Sized,
    {
        core::future::ready(self.rules.see(row, watchers, verdicts).map(drop))
    }

    fn may_write<R>(
        &self,
        write: RowWrite<'_, R>,
        watcher: &W,
    ) -> impl Future<Output = Result<Verdict, JudgeError>> + Send
    where
        R: RowView<Backend = Postgres<V>> + Sync + ?Sized,
    {
        core::future::ready(
            self.rules
                .write(write, watcher)
                .map(|judgement| match judgement {
                    WriteJudgement::Decided(verdict) => verdict,
                    WriteJudgement::Undecided(_) => Verdict::Deny,
                }),
        )
    }
}

impl<DB, W, V> PolicyReach for LocalPolicy<DB, W, V>
where
    DB: DatabaseLike + Send + Sync,
    W: Reader + Send + Sync,
    V: PgVersion + 'static,
{
    fn reaching(&self, table: TableId) -> Arc<[TableId]> {
        self.rules.reach().reaching(table)
    }

    fn read_by(&self, table: TableId) -> Arc<[TableId]> {
        self.rules.reach().read_by(table)
    }

    fn concerned<R>(
        &self,
        previous: Option<&R>,
        resulting: Option<&R>,
        reached: TableId,
        watchers: &[W],
        concerned: &mut [bool],
    ) -> Result<(), JudgeError>
    where
        R: RowView<Backend = Postgres<V>> + ?Sized,
    {
        self.rules
            .concerned(previous, resulting, reached, watchers, concerned)
    }

    fn policy_columns(&self, table: TableId, request: &Request) -> Option<Arc<[ColumnId]>> {
        self.rules.reach().policy_columns(table, &request.role)
    }

    fn depending(&self, setting: &str, watcher: &W) -> Arc<[TableId]> {
        self.rules
            .reach()
            .depending(setting, &watcher.request().role)
    }
}
