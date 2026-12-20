//! What [`LocalPolicy`](super::LocalPolicy) and `PostgresPolicy` share: the
//! schema and deployment they judge by, and the statement each question is.

use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;

use rlsish::{Answer, Image, Request, Statement};
use sql_traits::prelude::DatabaseLike;
use sql_traits::structs::Deployment;

use super::reach::Reach;
use super::served::ServedIds;
use super::{row_image, Reader, RowView, RowWrite, Verdict};
use crate::backend::PgVersion;
use crate::{catalog_helpers, CatalogError, ColumnId, TableId, ValueError};

/// Why a policy could not judge a row.
#[derive(Debug, thiserror::Error)]
pub enum JudgeError {
    /// The catalog does not know the row's table or one of its columns.
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    /// A carried cell does not decode as its column's type.
    #[error(transparent)]
    Cell(#[from] ValueError),
    /// `rlsish` could not judge the row, such as for a role the schema never
    /// declares.
    #[error(transparent)]
    Judge(#[from] rlsish::Error),
}

/// The statement kind a question is, without its columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StatementKind {
    Select,
    SelectLocking,
    Insert,
    Update,
    Delete,
}

/// One question about one row, its columns named as `rlsish` looks them up.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Question {
    pub(crate) kind: StatementKind,
    /// The columns read, or for an `INSERT` the columns given a value.
    pub(crate) reads: Arc<[String]>,
    /// The columns an `UPDATE` sets, empty for every other statement.
    pub(crate) sets: Arc<[String]>,
}

impl Question {
    /// The `rlsish` statement, borrowing `reads` and `sets` as `names`.
    pub(crate) const fn statement<'a>(
        &self,
        reads: &'a [&'a str],
        sets: &'a [&'a str],
    ) -> Statement<'a> {
        match self.kind {
            StatementKind::Select => Statement::Select { columns: reads },
            StatementKind::SelectLocking => Statement::SelectLocking { columns: reads },
            StatementKind::Insert => Statement::Insert { columns: reads },
            StatementKind::Update => Statement::Update { reads, sets },
            StatementKind::Delete => Statement::Delete { reads },
        }
    }
}

/// The schema and deployment the policies judge rows by, with what their
/// read answers depend on, every table and column named by the served
/// catalog's ids.
pub struct Rules<DB> {
    database: Arc<DB>,
    deployment: Deployment,
    served: ServedIds,
    reach: Reach,
}

impl<DB: DatabaseLike> Rules<DB> {
    /// The rules of `database` under `deployment`, its policies walked once,
    /// `database` being the served catalog itself.
    ///
    /// # Errors
    ///
    /// [`JudgeError`] when `rlsish` cannot walk a table's `SELECT` policies,
    /// or a gate raises on every row for the request holding no caller.
    pub(crate) fn new(database: Arc<DB>, deployment: Deployment) -> Result<Self, JudgeError> {
        let served = ServedIds::identity(&*database)?;
        Self::judging(database, deployment, served)
    }

    /// The rules of `live` under `deployment`, its policies walked once,
    /// answering under the ids of `served`'s tables and columns.
    ///
    /// # Errors
    ///
    /// [`JudgeError`] when `rlsish` cannot walk a table's `SELECT` policies,
    /// or a gate raises on every row for the request holding no caller.
    pub(crate) fn following<S: DatabaseLike>(
        served: &S,
        live: Arc<DB>,
        deployment: Deployment,
    ) -> Result<Self, JudgeError> {
        let served = ServedIds::matched(served, &*live)?;
        Self::judging(live, deployment, served)
    }

    /// The rules of `database` under `deployment`, answering under `served`.
    fn judging(
        database: Arc<DB>,
        deployment: Deployment,
        served: ServedIds,
    ) -> Result<Self, JudgeError> {
        let reach = Reach::new(&*database, &deployment, &served)?;
        Ok(Self {
            database,
            deployment,
            served,
            reach,
        })
    }

    /// What the read answers depend on.
    pub(crate) const fn reach(&self) -> &Reach {
        &self.reach
    }

    /// Marks in `concerned` each watcher of `reached` whose read answers the
    /// change of a row from `previous` to `resulting` may move.
    ///
    /// A watcher is concerned when a read the policies of `reached` make
    /// under its role concerns either version under its request. A role the
    /// index never walked, a version whose cells do not decode, and a read
    /// `rlsish` cannot evaluate each count as concerning.
    ///
    /// # Errors
    ///
    /// [`JudgeError::Catalog`] when the catalog does not know the changed
    /// row's table.
    pub(crate) fn concerned<R, V, W>(
        &self,
        previous: Option<&R>,
        resulting: Option<&R>,
        reached: TableId,
        watchers: &[W],
        concerned: &mut [bool],
    ) -> Result<(), JudgeError>
    where
        R: RowView<Version = V> + ?Sized,
        V: PgVersion + 'static,
        W: Reader,
    {
        let Some(changed) = previous.or(resulting).map(RowView::table_id) else {
            return Ok(());
        };
        if self.reach.readings(changed, reached).next().is_none() {
            return Ok(());
        }
        let table = self.table(changed)?;
        let images: Vec<Option<Image>> = previous
            .into_iter()
            .chain(resulting)
            .map(|row| self.image(changed, table, row).ok())
            .collect();
        self.concerned_images(changed, reached, &images, watchers, concerned);
        Ok(())
    }

    /// Marks in `concerned` each watcher of `reached` a read of `changed` by
    /// its policies concerns in one of `images`, the versions of the changed
    /// row, [`None`] for one whose cells do not decode.
    pub(crate) fn concerned_images<W: Reader>(
        &self,
        changed: TableId,
        reached: TableId,
        images: &[Option<Image>],
        watchers: &[W],
        concerned: &mut [bool],
    ) {
        for (watcher, flag) in watchers.iter().zip(concerned.iter_mut()) {
            let request = watcher.request();
            *flag = *flag
                || !self.reach.walked(&request.role)
                || self
                    .reach
                    .readings(changed, reached)
                    .filter(|reading| reading.role == request.role)
                    .any(|reading| {
                        images.iter().any(|image| {
                            image.as_ref().is_none_or(|image| {
                                reading
                                    .read
                                    .concerns(&*self.database, &self.deployment, request, image)
                                    .unwrap_or(true)
                            })
                        })
                    });
        }
    }

    /// The judged table the served `table_id` names.
    pub(crate) fn table(&self, table_id: TableId) -> Result<&DB::Table, CatalogError> {
        catalog_helpers::lookup_table(&*self.database, self.served.table(table_id)?.judged)
    }

    /// `row` of the served `table_id` as `rlsish` reads it in `table`, the
    /// judged table [`table`](Self::table) answers for it.
    pub(crate) fn image<R, V>(
        &self,
        table_id: TableId,
        table: &DB::Table,
        row: &R,
    ) -> Result<Image, JudgeError>
    where
        R: RowView<Version = V> + ?Sized,
        V: PgVersion + 'static,
    {
        let carried = &self.served.table(table_id)?.carried;
        row_image::image_of(&*self.database, table_id, table, carried, row)
    }

    /// The names `rlsish` looks the served `columns` of `table_id` up by,
    /// every served column for [`None`].
    pub(crate) fn column_names(
        &self,
        table_id: TableId,
        columns: Option<&[ColumnId]>,
    ) -> Result<Vec<String>, CatalogError> {
        self.served.table(table_id)?.column_names(table_id, columns)
    }

    /// Judge `row` for every watcher reading it, granting in `verdicts` each
    /// watcher `rlsish` allows, and hand back what it left undecided.
    pub(crate) fn see<R, V, W>(
        &self,
        row: &R,
        watchers: &[W],
        verdicts: &mut [Verdict],
    ) -> Result<UndecidedReads<'_, DB::Table>, JudgeError>
    where
        R: RowView<Version = V> + ?Sized,
        V: PgVersion + 'static,
        W: Reader,
    {
        let table_id = row.table_id();
        let table = self.table(table_id)?;
        let image = self.image(table_id, table, row)?;
        let mut every_column: Option<Arc<[String]>> = None;
        let mut undecided = Vec::new();
        for (position, (watcher, verdict)) in watchers.iter().zip(verdicts.iter_mut()).enumerate() {
            let reads: Arc<[String]> = match watcher.columns_read(table_id) {
                Some(columns) => self.column_names(table_id, Some(columns))?.into(),
                None => match &every_column {
                    Some(names) => Arc::clone(names),
                    None => {
                        Arc::clone(every_column.insert(self.column_names(table_id, None)?.into()))
                    }
                },
            };
            let question = Question {
                kind: StatementKind::Select,
                reads,
                sets: Arc::from([]),
            };
            match self.judge(table, &question, watcher.request(), Some(&image), None)? {
                Answer::Allowed => *verdict = Verdict::Allow,
                Answer::Undecided => undecided.push((position, question)),
                Answer::Filtered | Answer::Raised(_) | Answer::PlanDependent(_) => {}
            }
        }
        Ok(UndecidedReads {
            table_id,
            table,
            image,
            questions: undecided,
        })
    }

    /// Judge `write` for `watcher`.
    pub(crate) fn write<R, V, W>(
        &self,
        write: RowWrite<'_, R>,
        watcher: &W,
    ) -> Result<WriteJudgement<'_, DB::Table>, JudgeError>
    where
        R: RowView<Version = V> + ?Sized,
        V: PgVersion + 'static,
        W: Reader + ?Sized,
    {
        let (anchor, old, new) = match write {
            RowWrite::Insert { new, .. } => (new, None, Some(new)),
            RowWrite::Update { old, new, .. } => (old, Some(old), Some(new)),
            RowWrite::UpdateUsing { old, .. } | RowWrite::Delete { old, .. } => {
                (old, Some(old), None)
            }
        };
        let table_id = anchor.table_id();
        let table = self.table(table_id)?;
        let existing = old
            .map(|row| self.image(table_id, table, row))
            .transpose()?;
        let resulting = new
            .map(|row| self.image(table_id, table, row))
            .transpose()?;
        let reads = match write {
            RowWrite::Insert { assigned, .. } => assigned,
            _ => write.read(),
        };
        let question = Question {
            kind: match write {
                RowWrite::Insert { .. } => StatementKind::Insert,
                RowWrite::Update { .. } => StatementKind::Update,
                // A replacement judged on the row as it stands is a locking
                // read, which PostgreSQL filters by the update policies'
                // `USING` as well.
                RowWrite::UpdateUsing { .. } => StatementKind::SelectLocking,
                RowWrite::Delete { .. } => StatementKind::Delete,
            },
            reads: self.column_names(table_id, Some(reads))?.into(),
            sets: match write {
                RowWrite::Update { assigned, .. } => {
                    self.column_names(table_id, Some(assigned))?.into()
                }
                _ => Arc::from([]),
            },
        };
        let answer = self.judge(
            table,
            &question,
            watcher.request(),
            existing.as_ref(),
            resulting.as_ref(),
        )?;
        Ok(match answer {
            Answer::Allowed => WriteJudgement::Decided(Verdict::Allow),
            Answer::Filtered | Answer::Raised(_) | Answer::PlanDependent(_) => {
                WriteJudgement::Decided(Verdict::Deny)
            }
            Answer::Undecided => WriteJudgement::Undecided(UndecidedWrite {
                table_id,
                table,
                question,
                existing,
                resulting,
            }),
        })
    }

    /// The policies `question` on `table` runs when `role` acts, as
    /// statements PostgreSQL answers.
    #[cfg(feature = "visibility-postgres")]
    pub(crate) fn residual(
        &self,
        table: &DB::Table,
        question: &Question,
        role: &str,
    ) -> Result<rlsish::Residual, rlsish::Error> {
        let reads: Vec<&str> = question.reads.iter().map(String::as_str).collect();
        let sets: Vec<&str> = question.sets.iter().map(String::as_str).collect();
        rlsish::residual(
            &*self.database,
            table,
            question.statement(&reads, &sets),
            role,
        )
    }

    /// The policies `question` on `table` runs when `role` acts, as
    /// statements PostgreSQL answers for many watchers of `role` at once.
    #[cfg(feature = "visibility-postgres")]
    pub(crate) fn set_residual(
        &self,
        table: &DB::Table,
        question: &Question,
        role: &str,
    ) -> Result<rlsish::SetResidual, rlsish::Error> {
        let reads: Vec<&str> = question.reads.iter().map(String::as_str).collect();
        let sets: Vec<&str> = question.sets.iter().map(String::as_str).collect();
        rlsish::set_residual(
            &*self.database,
            table,
            question.statement(&reads, &sets),
            role,
        )
    }

    /// `image` as a residual gate binds it to `$1`, the row `written` leaves
    /// behind, whose omitted and generated columns the gate fills, or the
    /// existing row where `written` is absent.
    #[cfg(feature = "visibility-postgres")]
    pub(crate) fn row_literal(
        &self,
        table: &DB::Table,
        image: &Image,
        written: Option<&Question>,
    ) -> Result<String, rlsish::Error> {
        let Some(question) = written else {
            return rlsish::ResidualGate::row(&*self.database, table, image, None);
        };
        let reads: Vec<&str> = question.reads.iter().map(String::as_str).collect();
        let sets: Vec<&str> = question.sets.iter().map(String::as_str).collect();
        rlsish::ResidualGate::row(
            &*self.database,
            table,
            image,
            Some(question.statement(&reads, &sets)),
        )
    }

    /// What `question` does to the row whose versions are `existing` and
    /// `resulting` when `request` runs it.
    fn judge(
        &self,
        table: &DB::Table,
        question: &Question,
        request: &Request,
        existing: Option<&Image>,
        resulting: Option<&Image>,
    ) -> Result<Answer, rlsish::Error> {
        let reads: Vec<&str> = question.reads.iter().map(String::as_str).collect();
        let sets: Vec<&str> = question.sets.iter().map(String::as_str).collect();
        rlsish::judge(
            &*self.database,
            &self.deployment,
            table,
            question.statement(&reads, &sets),
            request,
            existing,
            resulting,
        )
    }
}

/// The watchers of one row of `table` `rlsish` left undecided, each by its
/// position and the question it asked.
#[cfg_attr(
    not(feature = "visibility-postgres"),
    expect(
        dead_code,
        reason = "only the PostgreSQL seam asks PostgreSQL about undecided rows"
    )
)]
pub struct UndecidedReads<'r, T> {
    pub(crate) table_id: TableId,
    pub(crate) table: &'r T,
    pub(crate) image: Image,
    pub(crate) questions: Vec<(usize, Question)>,
}

/// One write's judgement.
#[cfg_attr(
    not(feature = "visibility-postgres"),
    expect(
        dead_code,
        reason = "only the PostgreSQL seam asks PostgreSQL about undecided writes"
    )
)]
pub enum WriteJudgement<'r, T> {
    /// `rlsish` settled it.
    Decided(Verdict),
    /// Only PostgreSQL can settle it.
    Undecided(UndecidedWrite<'r, T>),
}

/// A write to `table` `rlsish` left undecided, with the row versions it
/// reads.
#[cfg_attr(
    not(feature = "visibility-postgres"),
    expect(
        dead_code,
        reason = "only the PostgreSQL seam asks PostgreSQL about undecided writes"
    )
)]
pub struct UndecidedWrite<'r, T> {
    pub(crate) table_id: TableId,
    pub(crate) table: &'r T,
    pub(crate) question: Question,
    pub(crate) existing: Option<Image>,
    pub(crate) resulting: Option<Image>,
}
