use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::future::Future;
use core::marker::PhantomData;

use diesel::sql_types::{Bool, Text};
use diesel_async::pooled_connection::bb8::Pool;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl as _, TransactionManager as _};
use futures_util::future::try_join_all;
use hashbrown::HashMap;
use parking_lot::Mutex;
use rlsish::{Answer, Request, Residual};
use sql_traits::prelude::DatabaseLike;
use sql_traits::structs::Deployment;

use super::judging::{JudgeError, Question, Rules, WriteJudgement};
use super::{Reader, RowView, RowWrite, Verdict, VisibilityPolicy};
use crate::backend::{Pg18, PgVersion, Postgres};
use crate::reexec::DieselAsyncError;
use crate::TableId;

type PgTransaction = <AsyncPgConnection as AsyncConnection>::TransactionManager;

const SAVEPOINT: &str = "SAVEPOINT subql_visibility";
const ROLLBACK_TO_SAVEPOINT: &str = "ROLLBACK TO SAVEPOINT subql_visibility";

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
/// An undecided watcher's policies run as `rlsish::residual` renders them,
/// one `SELECT` of one boolean per gate with the row bound as `$1`, under the
/// watcher's role and settings (`set_config('role', …, true)` and
/// `set_config(…, true)` for each setting). The watchers of one event share one
/// read-only transaction, which is rolled back, and the watchers sharing one
/// request share one savepoint, under which their gate statements are
/// pipelined. Each residual is built once per table, statement and role.
///
/// A gate PostgreSQL refuses to evaluate denies the watchers sharing its
/// request and the rest go on. A connection or transaction failure returns
/// [`PostgresPolicyError::Database`], which leaves every watcher not yet
/// answered denied, as the seam's per-watcher failure rule says.
///
/// The pool's connections log in as the deployment's login role, which has
/// to be a member of every role a watcher acts as.
pub struct PostgresPolicy<DB, W, V = Pg18> {
    rules: Rules<DB>,
    pool: Pool<AsyncPgConnection>,
    residuals: Mutex<HashMap<ResidualKey, Arc<Residual>>>,
    marker: PhantomData<fn() -> (W, V)>,
}

#[derive(PartialEq, Eq, Hash)]
struct ResidualKey {
    table: TableId,
    question: Question,
    role: String,
}

/// The gates one watcher still waits on, and where its verdict goes.
struct Pending {
    position: usize,
    residual: Arc<Residual>,
}

/// The watchers sharing one request.
struct Group<'a> {
    request: &'a Request,
    pending: Vec<Pending>,
}

/// The row versions the gates bind, as `$1` spells them.
struct Literals {
    existing: Option<String>,
    resulting: Option<String>,
}

#[derive(diesel::QueryableByName)]
struct Pass {
    #[diesel(sql_type = Bool)]
    pass: bool,
}

impl<DB: DatabaseLike, W, V> PostgresPolicy<DB, W, V> {
    /// Judge rows of `database` for the roles and settings `deployment`
    /// declares, asking `pool` what the rows alone leave undecided.
    #[must_use]
    pub fn new(database: Arc<DB>, deployment: Deployment, pool: Pool<AsyncPgConnection>) -> Self {
        Self {
            rules: Rules::new(database, deployment),
            pool,
            residuals: Mutex::new(HashMap::new()),
            marker: PhantomData,
        }
    }

    /// The residual of `question` on `table` for `role`, built on first use.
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
        if let Some(residual) = self.residuals.lock().get(&key) {
            return Ok(Arc::clone(residual));
        }
        let table = self.rules.table(table_id).map_err(JudgeError::from)?;
        let residual = Arc::new(self.rules.residual(table, question, role)?);
        Ok(Arc::clone(
            self.residuals.lock().entry(key).or_insert(residual),
        ))
    }

    /// Ask PostgreSQL every group's gates in one rolled-back transaction,
    /// writing each answer to `verdicts`.
    async fn loop_back(
        &self,
        groups: &[Group<'_>],
        literals: &Literals,
        verdicts: &mut [Verdict],
    ) -> Result<(), PostgresPolicyError> {
        let mut connection = self.pool.get().await.map_err(DieselAsyncError::Pool)?;
        PgTransaction::begin_transaction(&mut *connection).await?;
        let ran = async {
            // Transaction control, which the query DSL does not express.
            diesel::sql_query("SET TRANSACTION READ ONLY")
                .execute(&mut *connection)
                .await?;
            for group in groups {
                // Transaction control, which the query DSL does not express.
                diesel::sql_query(SAVEPOINT)
                    .execute(&mut *connection)
                    .await?;
                let asked = ask(&connection, group, literals).await;
                // Undoes the group's role and settings, and a gate's failure.
                diesel::sql_query(ROLLBACK_TO_SAVEPOINT)
                    .execute(&mut *connection)
                    .await?;
                match asked {
                    Ok(answers) => {
                        for (pending, answer) in group.pending.iter().zip(answers) {
                            if answer == Answer::Allowed {
                                if let Some(verdict) = verdicts.get_mut(pending.position) {
                                    *verdict = Verdict::Allow;
                                }
                            }
                        }
                    }
                    // PostgreSQL refused a statement, which denies this group.
                    Err(diesel::result::Error::DatabaseError(..)) => {}
                    Err(error) => return Err(error),
                }
            }
            Ok::<(), diesel::result::Error>(())
        }
        .await;
        let rolled_back = PgTransaction::rollback_transaction(&mut *connection).await;
        ran?;
        rolled_back?;
        Ok(())
    }

    /// Group the undecided watchers by request, answering each residual
    /// PostgreSQL need not be asked about in place.
    fn group<'a>(
        &self,
        table_id: TableId,
        undecided: impl IntoIterator<Item = (usize, &'a Request, Question)>,
        verdicts: &mut [Verdict],
    ) -> Result<Vec<Group<'a>>, PostgresPolicyError> {
        let mut groups: Vec<Group<'a>> = Vec::new();
        for (position, request, question) in undecided {
            let residual = self.residual(table_id, &question, &request.role)?;
            if !matches!(*residual, Residual::Gates(_)) {
                if residual.answer(&[]) == Answer::Allowed {
                    if let Some(verdict) = verdicts.get_mut(position) {
                        *verdict = Verdict::Allow;
                    }
                }
                continue;
            }
            let pending = Pending { position, residual };
            match groups.iter_mut().find(|group| group.request == request) {
                Some(group) => group.pending.push(pending),
                None => groups.push(Group {
                    request,
                    pending: alloc::vec![pending],
                }),
            }
        }
        Ok(groups)
    }
}

/// Every answer `group`'s gates give, one per pending watcher, its gate
/// statements pipelined after its role and settings.
async fn ask(
    connection: &AsyncPgConnection,
    group: &Group<'_>,
    literals: &Literals,
) -> Result<Vec<Answer>, diesel::result::Error> {
    let mut shared = connection;
    diesel::select(set_config("role", &group.request.role, true))
        .execute(&mut shared)
        .await?;
    for (name, value) in &group.request.settings {
        diesel::select(set_config(name, value, true))
            .execute(&mut shared)
            .await?;
    }
    let mut gates = Vec::new();
    for pending in &group.pending {
        let Residual::Gates(residual) = &*pending.residual else {
            continue;
        };
        for gate in residual {
            let literal = if gate.resulting {
                literals.resulting.as_deref()
            } else {
                literals.existing.as_deref()
            }
            .expect("every statement's gates read a row version its write carries");
            // The gate is rlsish's SQL for a policy, which no typed query
            // can stand for.
            gates.push(
                diesel::sql_query(format!("SELECT pass FROM ({}) AS gate(pass)", gate.sql))
                    .bind::<Text, _>(literal)
                    .get_result::<Pass>(&mut shared),
            );
        }
    }
    let passes: Vec<bool> = try_join_all(gates)
        .await?
        .into_iter()
        .map(|row| row.pass)
        .collect();
    let mut answers = Vec::with_capacity(group.pending.len());
    let mut start = 0;
    for pending in &group.pending {
        let count = match &*pending.residual {
            Residual::Gates(gates) => gates.len(),
            Residual::Exempt | Residual::Raised(_) => 0,
        };
        answers.push(pending.residual.answer(&passes[start..start + count]));
        start += count;
    }
    Ok(answers)
}

impl<DB, W, V> VisibilityPolicy for PostgresPolicy<DB, W, V>
where
    DB: DatabaseLike + Send + Sync,
    W: Reader + Send + Sync,
    V: PgVersion + 'static,
{
    type Watcher = W;
    type Error = PostgresPolicyError;
    type Backend = Postgres<V>;

    fn may_see<R>(
        &self,
        row: &R,
        watchers: &[W],
        verdicts: &mut [Verdict],
    ) -> impl Future<Output = Result<(), PostgresPolicyError>> + Send
    where
        R: RowView<Backend = Postgres<V>> + Sync + ?Sized,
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
                let table = self
                    .rules
                    .table(undecided.table_id)
                    .map_err(JudgeError::from)?;
                let literals = Literals {
                    existing: Some(self.rules.row_literal(table, &undecided.image)?),
                    resulting: None,
                };
                Ok(Some((groups, literals)))
            });
        async move {
            match prepared? {
                None => Ok(()),
                Some((groups, literals)) => self.loop_back(&groups, &literals, verdicts).await,
            }
        }
    }

    fn may_write<R>(
        &self,
        write: RowWrite<'_, R>,
        watcher: &W,
    ) -> impl Future<Output = Result<Verdict, PostgresPolicyError>> + Send
    where
        R: RowView<Backend = Postgres<V>> + Sync + ?Sized,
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
                    [(0, request, undecided.question)],
                    &mut verdict,
                )?;
                if groups.is_empty() {
                    return Ok(Err(verdict[0]));
                }
                let table = self
                    .rules
                    .table(undecided.table_id)
                    .map_err(JudgeError::from)?;
                let literal = |image: Option<&rlsish::Image>| {
                    image
                        .map(|image| self.rules.row_literal(table, image))
                        .transpose()
                };
                let literals = Literals {
                    existing: literal(undecided.existing.as_ref())?,
                    resulting: literal(undecided.resulting.as_ref())?,
                };
                Ok(Ok((groups, literals)))
            });
        async move {
            match prepared? {
                Err(verdict) => Ok(verdict),
                Ok((groups, literals)) => {
                    let mut verdict = [Verdict::Deny];
                    self.loop_back(&groups, &literals, &mut verdict).await?;
                    Ok(verdict[0])
                }
            }
        }
    }
}
