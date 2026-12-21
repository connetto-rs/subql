use core::future::Future;
use core::marker::PhantomData;
use pg_diesel::PgDieselDatabase;
use std::sync::Arc;

use diesel::sql_types::{Array, Bool, Nullable, Text};
use diesel_async::pooled_connection::bb8::Pool;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl as _, TransactionManager as _};
use futures_util::future::{try_join, try_join_all};
use futures_util::TryFutureExt as _;
use hashbrown::HashMap;
use parking_lot::Mutex;
use rlsish::{Answer, Request, Residual, ResidualGate, SetResidual, WriteResidual};
use sql_traits::structs::Deployment;

use super::judging::{JudgeError, Question, Rules, WriteJudgement};
use super::{PolicyReach, Reader, RowView, RowWrite, Verdict, VisibilityPolicy};
use crate::backend::{Pg18, PgVersion};
use crate::reexec::DieselAsyncError;
use crate::{ColumnId, TableId};

type PgTransaction = <AsyncPgConnection as AsyncConnection>::TransactionManager;

const SAVEPOINT: &str = "SAVEPOINT subql_visibility";
const ROLLBACK_TO_SAVEPOINT: &str = "ROLLBACK TO SAVEPOINT subql_visibility";
const PLANNING_SAVEPOINT: &str = "SAVEPOINT subql_planning";
const ROLLBACK_TO_PLANNING_SAVEPOINT: &str = "ROLLBACK TO SAVEPOINT subql_planning";
const INSUFFICIENT_PRIVILEGE: &str = "42501";

diesel::define_sql_function! {
    /// PostgreSQL's `set_config`, which sets `role` as `SET ROLE` does.
    fn set_config(name: Text, value: Text, local: Bool) -> Text;
}

/// Why [`PostgresPolicy`] could not reach an answer.
#[derive(Debug, thiserror::Error)]
pub enum PostgresPolicyError {
    /// The row could not be judged at all.
    #[error(transparent)]
    Judge(#[from] JudgeError),
    /// PostgreSQL could not be reached, or the transaction asking it broke.
    #[error(transparent)]
    Database(#[from] DieselAsyncError),
    /// PostgreSQL raised an error other than a row-level security refusal
    /// running a write `rlsish` answers with the write itself, which leaves
    /// the policy's answer unknown.
    #[error("the write raised SQLSTATE {sqlstate}: {message}")]
    WriteRaised {
        /// The SQLSTATE PostgreSQL raised.
        sqlstate: String,
        /// PostgreSQL's message.
        message: String,
    },
}

impl From<rlsish::Error> for PostgresPolicyError {
    fn from(error: rlsish::Error) -> Self {
        Self::Judge(JudgeError::Judge(error))
    }
}

impl From<diesel::result::Error> for PostgresPolicyError {
    fn from(error: diesel::result::Error) -> Self {
        Self::Database(DieselAsyncError::Diesel(error))
    }
}

/// Judges PostgreSQL row-level security as [`LocalPolicy`](super::LocalPolicy)
/// does, and answers every row `rlsish` leaves undecided by running the
/// policies on PostgreSQL itself.
///
/// The undecided watchers of one role asking one question run as
/// `rlsish::set_residual` renders their policies, one statement per clause
/// of each gate answering one boolean per watcher, with the row bound as `$1`
/// and the watchers' settings as `text[]` after it. `SetGates::groups` splits
/// them where PostgreSQL reads a setting on its own, and each group runs
/// under its role and shared settings (`set_config('role', …, true)` and
/// `set_config(…, true)`). The groups of one event share one read-only
/// transaction, which is rolled back, each behind a savepoint under which the
/// planning `EXPLAIN` runs once per distinct settings of its watchers and its
/// clause statements are pipelined. A group whose statement PostgreSQL
/// refuses is asked again watcher by watcher with `rlsish::residual`, so a
/// refusal denies only the watchers it belongs to. A watcher one of whose
/// statements raises is denied, since a raising clause leaves the read
/// raising or plan-dependent. Each residual is built once per table,
/// statement and role.
///
/// A write whose policy reads a column a firing `BEFORE` row trigger may
/// assign is asked as `rlsish` renders the write itself, run behind a
/// savepoint under the watcher's role and settings in a transaction that is
/// not read-only and is rolled back, so PostgreSQL judges the row its
/// triggers leave. The write is allowed when it changes the row and denied
/// when it leaves the row alone or PostgreSQL refuses it with SQLSTATE
/// `42501`, as it refuses a row-level security check. Any other error it
/// raises returns [`PostgresPolicyError::WriteRaised`]. Each such check fires
/// the write's triggers and draws the sequence values its defaults read,
/// which the rollback does not return.
///
/// A connection or transaction failure returns
/// [`PostgresPolicyError::Database`], which leaves every watcher not yet
/// answered denied, as the seam's per-watcher failure rule says.
///
/// The pool's connections log in as the deployment's login role, which has
/// to be a member of every role a watcher acts as.
pub struct PostgresPolicy<W, V = Pg18> {
    rules: Rules,
    pool: Pool<AsyncPgConnection>,
    residuals: Mutex<HashMap<ResidualKey, Arc<Residual>>>,
    set_residuals: Mutex<HashMap<ResidualKey, Arc<SetResidual>>>,
    marker: PhantomData<fn() -> (W, V)>,
}

#[derive(PartialEq, Eq, Hash)]
struct ResidualKey {
    table: TableId,
    question: Question,
    role: String,
}

/// The watchers one statement per clause answers together, each with where
/// its verdict goes.
struct SetGroup<'a> {
    question: Question,
    residual: Arc<SetResidual>,
    members: Vec<(usize, &'a Request)>,
}

/// The row versions the gates bind, as `$1` spells them.
struct Literals {
    existing: Option<String>,
    resulting: Option<String>,
}

impl Literals {
    /// The row version `gate` reads.
    fn of(&self, gate: &ResidualGate) -> &str {
        self.version(gate.resulting)
    }

    /// The resulting row where `resulting` holds, else the existing row.
    fn version(&self, resulting: bool) -> &str {
        if resulting {
            self.resulting.as_deref()
        } else {
            self.existing.as_deref()
        }
        .expect("every statement's gates read a row version its write carries")
    }
}

#[derive(diesel::QueryableByName)]
struct Pass {
    #[diesel(sql_type = Bool)]
    passes: bool,
}

/// The cached value under `key`, built by `build` on first use.
fn cached<T>(
    cache: &Mutex<HashMap<ResidualKey, Arc<T>>>,
    key: ResidualKey,
    build: impl FnOnce() -> Result<T, PostgresPolicyError>,
) -> Result<Arc<T>, PostgresPolicyError> {
    if let Some(found) = cache.lock().get(&key) {
        return Ok(Arc::clone(found));
    }
    let fresh = Arc::new(build()?);
    Ok(Arc::clone(cache.lock().entry(key).or_insert(fresh)))
}

/// Writes [`Verdict::Allow`] at `position` when `answer` allows.
fn record(verdicts: &mut [Verdict], position: usize, answer: &Answer) {
    if *answer == Answer::Allowed {
        if let Some(verdict) = verdicts.get_mut(position) {
            *verdict = Verdict::Allow;
        }
    }
}

impl<W, V> PostgresPolicy<W, V> {
    /// Judge rows of `database` for the roles and settings `deployment`
    /// declares, asking `pool` what the rows alone leave undecided.
    ///
    /// # Errors
    ///
    /// [`JudgeError`] when `rlsish` cannot walk a table's `SELECT` policies,
    /// such as for a policy reading a relation the schema does not hold, or
    /// when a gate raises on every row for the request holding no caller, as
    /// [`rlsish::Error::AbsentCallerRaises`].
    pub fn new(
        database: Arc<PgDieselDatabase>,
        deployment: Deployment,
        pool: Pool<AsyncPgConnection>,
    ) -> Result<Self, JudgeError> {
        Ok(Self::judging(Rules::new(database, deployment)?, pool))
    }

    /// Judge rows of the served catalog `served` by the policies of `live`,
    /// the database `pool` connects to, for the roles and settings
    /// `deployment` declares.
    ///
    /// Rows, watchers and every answer name tables and columns by `served`'s
    /// ids, matched to `live` as
    /// [`LocalPolicy::following`](super::LocalPolicy::following) matches
    /// them.
    ///
    /// # Errors
    ///
    /// [`JudgeError`] when the catalogs cannot list a table or its columns,
    /// `rlsish` cannot walk a table's `SELECT` policies, or a gate raises on
    /// every row for the request holding no caller.
    pub fn following(
        served: &PgDieselDatabase,
        live: Arc<PgDieselDatabase>,
        deployment: Deployment,
        pool: Pool<AsyncPgConnection>,
    ) -> Result<Self, JudgeError> {
        Ok(Self::judging(
            Rules::following(served, live, deployment)?,
            pool,
        ))
    }

    /// Judge rows by `rules`, asking `pool` what the rows alone leave
    /// undecided.
    fn judging(rules: Rules, pool: Pool<AsyncPgConnection>) -> Self {
        Self {
            rules,
            pool,
            residuals: Mutex::new(HashMap::new()),
            set_residuals: Mutex::new(HashMap::new()),
            marker: PhantomData,
        }
    }

    /// The residual of `question` on `table_id` for `role`, built on first use.
    fn residual(
        &self,
        table_id: TableId,
        question: &Question,
        role: &str,
    ) -> Result<Arc<Residual>, PostgresPolicyError> {
        let key = ResidualKey {
            table: table_id,
            question: question.clone(),
            role: String::from(role),
        };
        cached(&self.residuals, key, || {
            let table = self.rules.table(table_id).map_err(JudgeError::from)?;
            Ok(self.rules.residual(table, question, role)?)
        })
    }

    /// The set residual of `question` on `table_id` for `role`, built on
    /// first use.
    fn set_residual(
        &self,
        table_id: TableId,
        question: &Question,
        role: &str,
    ) -> Result<Arc<SetResidual>, PostgresPolicyError> {
        let key = ResidualKey {
            table: table_id,
            question: question.clone(),
            role: String::from(role),
        };
        cached(&self.set_residuals, key, || {
            let table = self.rules.table(table_id).map_err(JudgeError::from)?;
            Ok(self.rules.set_residual(table, question, role)?)
        })
    }

    /// Split the undecided watchers into the groups one statement per gate
    /// answers, answering in place each watcher PostgreSQL need not be asked
    /// about.
    fn group<'a>(
        &self,
        table_id: TableId,
        undecided: impl IntoIterator<Item = (usize, &'a Request, Question)>,
        verdicts: &mut [Verdict],
    ) -> Result<Vec<SetGroup<'a>>, PostgresPolicyError> {
        let mut asked: Vec<SetGroup<'a>> = Vec::new();
        for (position, request, question) in undecided {
            if let Some(group) = asked
                .iter_mut()
                .find(|group| group.question == question && group.members[0].1.role == request.role)
            {
                group.members.push((position, request));
                continue;
            }
            let residual = self.set_residual(table_id, &question, &request.role)?;
            match &*residual {
                SetResidual::Exempt => record(verdicts, position, &Answer::Allowed),
                SetResidual::Raised(_) | SetResidual::Planned(_) => {}
                SetResidual::Gates(_) | SetResidual::Written(_) => asked.push(SetGroup {
                    question,
                    residual,
                    members: vec![(position, request)],
                }),
            }
        }
        let mut groups = Vec::with_capacity(asked.len());
        for group in asked {
            let SetResidual::Gates(gates) = &*group.residual else {
                groups.push(group);
                continue;
            };
            let requests: Vec<&Request> =
                group.members.iter().map(|(_, request)| *request).collect();
            for positions in gates.groups(&requests) {
                groups.push(SetGroup {
                    question: group.question.clone(),
                    residual: Arc::clone(&group.residual),
                    members: positions
                        .into_iter()
                        .map(|position| group.members[position])
                        .collect(),
                });
            }
        }
        Ok(groups)
    }

    /// Ask PostgreSQL every group's gates in one rolled-back transaction,
    /// writing each answer to `verdicts`.
    async fn loop_back(
        &self,
        table_id: TableId,
        groups: &[SetGroup<'_>],
        literals: &Literals,
        verdicts: &mut [Verdict],
    ) -> Result<(), PostgresPolicyError> {
        let mut connection = self.pool.get().await.map_err(DieselAsyncError::Pool)?;
        PgTransaction::begin_transaction(&mut *connection).await?;
        let transaction_access = if groups
            .iter()
            .any(|group| matches!(*group.residual, SetResidual::Written(_)))
        {
            "SET TRANSACTION READ WRITE"
        } else {
            "SET TRANSACTION READ ONLY"
        };
        let ran = async {
            // Transaction control, which the query DSL does not express.
            diesel::sql_query(transaction_access)
                .execute(&mut *connection)
                .await?;
            for group in groups {
                if let SetResidual::Written(write) = &*group.residual {
                    for &(position, request) in &group.members {
                        let connected: &AsyncPgConnection = &connection;
                        let mut shared = connected;
                        // A savepoint the connection fails to open fails the
                        // rollback after it.
                        let written = diesel::sql_query(SAVEPOINT)
                            .execute(&mut shared)
                            .and_then(|_| async move {
                                let mut writer = connected;
                                diesel::select(set_config("role", &request.role, true))
                                    .execute(&mut writer)
                                    .await?;
                                for (name, value) in &request.settings {
                                    diesel::select(set_config(name, value, true))
                                        .execute(&mut writer)
                                        .await?;
                                }
                                // The write is rlsish's SQL for the statement,
                                // which no typed query can stand for.
                                let statement = diesel::sql_query(write.statement.as_str())
                                    .into_boxed()
                                    .bind::<Text, _>(literals.version(true));
                                let statement = if write.existing {
                                    statement.bind::<Text, _>(literals.version(false))
                                } else {
                                    statement
                                };
                                statement.execute(&mut writer).await
                            })
                            .await;
                        rollback_to_savepoint(&mut connection).await?;
                        match written.map_err(write_error) {
                            Ok(rows) => {
                                record(verdicts, position, &WriteResidual::answer(Ok(rows)));
                            }
                            Err(Some(error)) => return Err(error),
                            // PostgreSQL's RLS policies refused the write.
                            Err(None) => {}
                        }
                    }
                    continue;
                }
                savepoint(&mut connection).await?;
                let asked = ask_set(&connection, group, literals).await;
                rollback_to_savepoint(&mut connection).await?;
                match asked {
                    Ok(answers) => {
                        for ((position, _), answer) in group.members.iter().zip(&answers) {
                            record(verdicts, *position, answer);
                        }
                    }
                    // PostgreSQL refused the group's statement, which some
                    // watcher's own statement may raise alone.
                    Err(diesel::result::Error::DatabaseError(..)) => {
                        for &(position, request) in &group.members {
                            let residual =
                                self.residual(table_id, &group.question, &request.role)?;
                            savepoint(&mut connection).await?;
                            let asked = ask(&connection, request, &residual, literals).await;
                            rollback_to_savepoint(&mut connection).await?;
                            match asked {
                                Ok(answer) => record(verdicts, position, &answer),
                                // PostgreSQL refused this watcher's statement.
                                Err(diesel::result::Error::DatabaseError(..)) => {}
                                Err(error) => return Err(error.into()),
                            }
                        }
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            Ok::<(), PostgresPolicyError>(())
        }
        .await;
        let rolled_back = PgTransaction::rollback_transaction(&mut *connection).await;
        ran?;
        rolled_back?;
        Ok(())
    }
}

/// Opens the savepoint whose rollback undoes a group's role, its settings
/// and a refused statement.
async fn savepoint(connection: &mut AsyncPgConnection) -> Result<(), diesel::result::Error> {
    // Transaction control, which the query DSL does not express.
    diesel::sql_query(SAVEPOINT).execute(connection).await?;
    Ok(())
}

/// Rolls back to the savepoint [`savepoint`] opened.
async fn rollback_to_savepoint(
    connection: &mut AsyncPgConnection,
) -> Result<(), diesel::result::Error> {
    // Transaction control, which the query DSL does not express.
    diesel::sql_query(ROLLBACK_TO_SAVEPOINT)
        .execute(connection)
        .await?;
    Ok(())
}

/// Every answer `group`'s gates give, one per member, its clause statements
/// pipelined after its role, shared settings and planning.
async fn ask_set(
    connection: &AsyncPgConnection,
    group: &SetGroup<'_>,
    literals: &Literals,
) -> Result<Vec<Answer>, diesel::result::Error> {
    let (SetResidual::Gates(gates), Some(&(_, first))) = (&*group.residual, group.members.first())
    else {
        return Ok(Vec::new());
    };
    let mut shared = connection;
    diesel::select(set_config("role", &first.role, true))
        .execute(&mut shared)
        .await?;
    for (name, value) in gates.shared(first) {
        diesel::select(set_config(name, value, true))
            .execute(&mut shared)
            .await?;
    }
    let requests: Vec<&Request> = group.members.iter().map(|(_, request)| *request).collect();
    let mut planned: Vec<Result<(), String>> = Vec::with_capacity(requests.len());
    if let Some(planning) = gates.planning() {
        // The position of the first watcher of each distinct settings.
        let mut asked: Vec<usize> = Vec::new();
        for (position, request) in requests.iter().enumerate() {
            let answer = if let Some(&first) = asked
                .iter()
                .find(|&&first| requests[first].settings == request.settings)
            {
                planned[first].clone()
            } else {
                asked.push(position);
                plan(connection, planning, request)
                    .await?
                    .map_or(Ok(()), Err)
            };
            planned.push(answer);
        }
    } else {
        planned.resize(requests.len(), Ok(()));
    }
    let bindings = gates.bindings(&requests);
    let mut statements = Vec::new();
    for gate in gates.gates() {
        for clause in &gate.clauses {
            // The clause is rlsish's SQL for a part of a policy, which no
            // typed query can stand for.
            let mut statement = diesel::sql_query(clause.as_str())
                .into_boxed()
                .bind::<Text, _>(literals.of(gate));
            for binding in &bindings {
                statement = statement.bind::<Array<Nullable<Text>>, _>(binding);
            }
            statements.push(statement.load::<Pass>(&mut shared));
        }
    }
    let mut clauses = try_join_all(statements)
        .await?
        .into_iter()
        .map(|rows| rows.into_iter().map(|row| row.passes).collect());
    let passes: Vec<Vec<Vec<bool>>> = gates
        .gates()
        .iter()
        .map(|gate| clauses.by_ref().take(gate.clauses.len()).collect())
        .collect();
    Ok(gates.answers(&planned, &passes))
}

/// The SQLSTATE `planning` raises when `request` runs it with its settings
/// set, [`None`] where it plans.
async fn plan(
    connection: &AsyncPgConnection,
    planning: &str,
    request: &Request,
) -> Result<Option<String>, diesel::result::Error> {
    let mut shared = connection;
    // Transaction control, which the query DSL does not express.
    diesel::sql_query(PLANNING_SAVEPOINT)
        .execute(&mut shared)
        .await?;
    let ran = async {
        for (name, value) in &request.settings {
            diesel::select(set_config(name, value, true))
                .execute(&mut shared)
                .await?;
        }
        // rlsish's `EXPLAIN` of the statement, which no typed query can
        // stand for.
        diesel::sql_query(planning).execute(&mut shared).await
    }
    .await;
    // Transaction control, which the query DSL does not express.
    diesel::sql_query(ROLLBACK_TO_PLANNING_SAVEPOINT)
        .execute(&mut shared)
        .await?;
    match ran {
        Ok(_) => Ok(None),
        Err(diesel::result::Error::DatabaseError(_, information)) => {
            Ok(Some(information.sqlstate().map_or_else(
                || String::from("XX000"),
                |state| String::from(state.as_str()),
            )))
        }
        Err(error) => Err(error),
    }
}

/// The error a write failing with `error` raises, none where PostgreSQL's
/// RLS policies refused it.
fn write_error(error: diesel::result::Error) -> Option<PostgresPolicyError> {
    match error {
        diesel::result::Error::DatabaseError(_, information) => {
            let state = information.sqlstate();
            let sqlstate = state.as_ref().map_or("XX000", |state| state.as_str());
            (sqlstate != INSUFFICIENT_PRIVILEGE).then(|| PostgresPolicyError::WriteRaised {
                sqlstate: String::from(sqlstate),
                message: String::from(information.message()),
            })
        }
        error => Some(error.into()),
    }
}

/// The answer `residual`'s gates give `request` alone, its planning and
/// clause statements pipelined after its role and settings, any of them
/// raising refusing the whole.
async fn ask(
    connection: &AsyncPgConnection,
    request: &Request,
    residual: &Residual,
    literals: &Literals,
) -> Result<Answer, diesel::result::Error> {
    let Residual::Gates { planning, gates } = residual else {
        return Ok(residual.answer(Ok(()), &[]));
    };
    let mut shared = connection;
    diesel::select(set_config("role", &request.role, true))
        .execute(&mut shared)
        .await?;
    for (name, value) in &request.settings {
        diesel::select(set_config(name, value, true))
            .execute(&mut shared)
            .await?;
    }
    // rlsish's `EXPLAIN` of the statement, which no typed query can stand
    // for.
    let planned = planning
        .as_deref()
        .map(|planning| diesel::sql_query(planning).execute(&mut shared));
    let mut statements = Vec::new();
    for gate in gates {
        for clause in &gate.clauses {
            // The clause is rlsish's SQL for a part of a policy, which no
            // typed query can stand for.
            statements.push(
                diesel::sql_query(format!("SELECT passes FROM ({clause}) AS clause(passes)"))
                    .bind::<Text, _>(literals.of(gate))
                    .get_result::<Pass>(&mut shared),
            );
        }
    }
    let ((), passes) = try_join(
        async {
            if let Some(planned) = planned {
                planned.await?;
            }
            Ok(())
        },
        try_join_all(statements),
    )
    .await?;
    let mut passes = passes.into_iter().map(|row| Ok(row.passes));
    let clauses: Vec<Vec<Result<bool, String>>> = gates
        .iter()
        .map(|gate| passes.by_ref().take(gate.clauses.len()).collect())
        .collect();
    Ok(residual.answer(Ok(()), &clauses))
}

impl<W, V> VisibilityPolicy for PostgresPolicy<W, V>
where
    W: Reader + Send + Sync,
    V: PgVersion + 'static,
{
    type Watcher = W;
    type Error = PostgresPolicyError;
    type Version = V;

    fn may_see<R>(
        &self,
        row: &R,
        watchers: &[W],
        verdicts: &mut [Verdict],
    ) -> impl Future<Output = Result<(), PostgresPolicyError>> + Send
    where
        R: RowView<Version = V> + Sync + ?Sized,
    {
        let prepared = self
            .rules
            .see(row, watchers, verdicts)
            .map_err(PostgresPolicyError::from)
            .and_then(|undecided| {
                let groups = self.group(
                    undecided.table_id,
                    undecided
                        .questions
                        .into_iter()
                        .filter_map(|(position, question)| {
                            Some((position, watchers.get(position)?.request(), question))
                        }),
                    verdicts,
                )?;
                if groups.is_empty() {
                    return Ok(None);
                }
                let literals = Literals {
                    existing: Some(self.rules.row_literal(
                        undecided.table,
                        &undecided.image,
                        None,
                    )?),
                    resulting: None,
                };
                Ok(Some((undecided.table_id, groups, literals)))
            });
        async move {
            match prepared? {
                None => Ok(()),
                Some((table_id, groups, literals)) => {
                    self.loop_back(table_id, &groups, &literals, verdicts).await
                }
            }
        }
    }

    fn may_write<R>(
        &self,
        write: RowWrite<'_, R>,
        watcher: &W,
    ) -> impl Future<Output = Result<Verdict, PostgresPolicyError>> + Send
    where
        R: RowView<Version = V> + Sync + ?Sized,
    {
        let request = watcher.request();
        let prepared = self
            .rules
            .write(write, watcher)
            .map_err(PostgresPolicyError::from)
            .and_then(|judgement| {
                let undecided = match judgement {
                    WriteJudgement::Decided(verdict) => return Ok(Err(verdict)),
                    WriteJudgement::Undecided(undecided) => undecided,
                };
                let mut verdict = [Verdict::Deny];
                let groups = self.group(
                    undecided.table_id,
                    [(0, request, undecided.question.clone())],
                    &mut verdict,
                )?;
                if groups.is_empty() {
                    return Ok(Err(verdict[0]));
                }
                let literal = |image: Option<&rlsish::Image>, written| {
                    image
                        .map(|image| self.rules.row_literal(undecided.table, image, written))
                        .transpose()
                };
                let literals = Literals {
                    existing: literal(undecided.existing.as_ref(), None)?,
                    resulting: literal(undecided.resulting.as_ref(), Some(&undecided.question))?,
                };
                Ok(Ok((undecided.table_id, groups, literals)))
            });
        async move {
            match prepared? {
                Err(verdict) => Ok(verdict),
                Ok((table_id, groups, literals)) => {
                    let mut verdict = [Verdict::Deny];
                    self.loop_back(table_id, &groups, &literals, &mut verdict)
                        .await?;
                    Ok(verdict[0])
                }
            }
        }
    }
}

impl<W, V> PolicyReach for PostgresPolicy<W, V>
where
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
    ) -> Result<(), PostgresPolicyError>
    where
        R: RowView<Version = V> + ?Sized,
    {
        Ok(self
            .rules
            .concerned(previous, resulting, reached, watchers, concerned)?)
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

#[cfg(test)]
mod tests {
    use super::{write_error, PostgresPolicyError};
    use crate::reexec::DieselAsyncError;

    #[test]
    fn a_write_error_postgres_did_not_raise_is_a_database_error() {
        assert!(matches!(
            write_error(diesel::result::Error::NotFound),
            Some(PostgresPolicyError::Database(DieselAsyncError::Diesel(
                diesel::result::Error::NotFound
            )))
        ));
    }
}
