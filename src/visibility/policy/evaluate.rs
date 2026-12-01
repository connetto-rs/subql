use alloc::vec::Vec;

use rls2fga_types::RecordDescription;
use rls2fga_types::{ActionAnswer, ActionJudgement, ActionStatement, RowVersion};
use rls2fga_types::{CallerGate, RequestComparison, RequestPredicate, RowDecision};
use sql_traits::prelude::DatabaseLike;

use crate::visibility::records::{grants_everyone, records_from_row_view};
use crate::visibility::{RowView, RowWrite, Verdict, VisibilityPolicy};
use crate::TableId;

use super::request_values::RequestValues;
use super::row_policy::RowPolicy;
use super::subject::Subject;
use super::write_statement::{image_of, statement_of, table_of};

/// What the changed row settles about one watcher.
///
/// Three answers rather than two, because "the row does not say" is not a
/// denial. Collapsing it into one would either delegate a question the row
/// answered, which costs a round trip, or answer one it did not, which is a
/// wrong verdict.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Local {
    /// An arm the row settles grants this watcher.
    Allow,
    /// Every arm was read and none grants this watcher.
    Deny,
    /// Something the row does not settle, so the service has to be asked.
    Unresolved,
}

/// What the changed row settles about one watcher's whole statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Settled {
    /// The row's answer is the statement's, or the row leaves it all to the
    /// service.
    Row(Local),
    /// The row grants, and the columns the statement touches are left, which
    /// only the service holds.
    Columns,
}

/// Watchers handed to the delegate, beside where each one's answer goes.
struct Delegated<W> {
    watchers: Vec<W>,
    places: Vec<usize>,
}

impl<W> Delegated<W> {
    const fn new() -> Self {
        Self {
            watchers: Vec::new(),
            places: Vec::new(),
        }
    }

    fn push(&mut self, place: usize, watcher: W) {
        self.watchers.push(watcher);
        self.places.push(place);
    }

    /// Write `answers`, one per delegated watcher, back where each came from.
    fn land(&self, answers: &[Verdict], verdicts: &mut [Verdict]) {
        for (place, answer) in self.places.iter().zip(answers) {
            if let Some(verdict) = verdicts.get_mut(*place) {
                *verdict = *answer;
            }
        }
    }
}

/// What the model says answering one statement on one table takes.
///
/// States rather than a list of judgements, because two of them are not
/// lists: a statement the model grants every acting role without a row or
/// request condition has nothing to satisfy and grants, and one the model
/// refuses grants nobody. An empty list cannot spell both, and reading it as
/// either is a wrong verdict half the time.
#[derive(Clone, Copy, Debug)]
enum Requirement<'a> {
    /// Nothing has to be satisfied, so every watcher is granted.
    Granted,
    /// Nobody is granted, whatever the row says.
    Refused,
    /// Every judgement has to grant, read against the version it names. Never
    /// empty.
    Judged(&'a [ActionJudgement]),
    /// Rows to satisfy beside columns asked on the gate, which no row settles,
    /// so the row can refuse and never grant.
    ByColumn(&'a ActionAnswer),
}

impl<'a> Requirement<'a> {
    /// What `answer` requires, or [`None`] when nothing here can read it.
    ///
    /// The wildcard covers a relation that fuses both versions, which no single
    /// image answers, and every answer a later revision adds. Neither is reached
    /// by the four statements a write asks about today, since the fused one is
    /// reported for an update naming no rows and nothing here asks that. It is
    /// the guard for the next variant rather than a live branch.
    fn of(answer: &'a ActionAnswer) -> Option<Self> {
        Some(match answer {
            ActionAnswer::Unrestricted => Self::Granted,
            ActionAnswer::Denied => Self::Refused,
            ActionAnswer::Judged(judges) if !judges.is_empty() => Self::Judged(judges),
            ActionAnswer::ByColumn(columns) => Self::ByColumn(&columns.rows),
            _ => return None,
        })
    }
}

/// Evaluate `decision` against `row` for one watcher.
///
/// Per watcher rather than per row, which a request-gated arm forces: its
/// answer is not a set of names but a comparison against each watcher's own
/// values, so there is nothing to return once for everybody.
fn evaluate<R, DB, S>(
    decision: &RowDecision,
    row: &R,
    db: &DB,
    watcher: &S,
    values: &mut RequestValues,
) -> Local
where
    R: RowView + ?Sized,
    DB: DatabaseLike,
    S: Subject + ?Sized,
{
    match decision {
        RowDecision::Leaf { shapes, .. } => {
            let mut granted = false;
            for shape in shapes {
                let Ok(records) = records_from_row_view::<R, DB>(shape, row, db) else {
                    return Local::Unresolved;
                };
                granted |= records.iter().any(|record| {
                    watcher
                        .subjects()
                        .any(|name| name.as_ref() == record.subject)
                });
            }
            if granted {
                Local::Allow
            } else {
                Local::Deny
            }
        }
        RowDecision::RequestGated { shapes, gates, .. } => {
            request_gated::<R, DB, S>(shapes, gates, row, db, watcher, values)
        }
        RowDecision::Everyone { shapes, .. } => everyone::<R, DB, S>(shapes, row, db, watcher),
        RowDecision::Request {
            shapes,
            subject_type,
            predicate,
            ..
        } => request::<R, DB, S>(
            shapes,
            subject_type.as_str(),
            predicate,
            row,
            db,
            watcher,
            values,
        ),
        RowDecision::Any(children) => any(children
            .iter()
            .map(|child| evaluate(child, row, db, watcher, values))),
        RowDecision::All(children) => all(children
            .iter()
            .map(|child| evaluate(child, row, db, watcher, values))),
    }
}

/// A union of `arms`.
///
/// One arm granting settles it, whatever the others say. This is what keeps
/// one unreadable arm from disabling the whole table.
fn any(arms: impl Iterator<Item = Local>) -> Local {
    let mut unresolved = false;
    for arm in arms {
        match arm {
            Local::Allow => return Local::Allow,
            Local::Unresolved => unresolved = true,
            Local::Deny => {}
        }
    }
    if unresolved {
        Local::Unresolved
    } else {
        Local::Deny
    }
}

/// An intersection of `arms`.
///
/// A denying arm beside an unreadable one is deliberately not a local refusal.
/// It would be correct, and a subtly wrong exclusion is a silent wrong refusal,
/// so it waits for a restrictive policy to exist and be tested against.
fn all(arms: impl Iterator<Item = Local>) -> Local {
    let mut denied = false;
    for arm in arms {
        match arm {
            Local::Unresolved => return Local::Unresolved,
            Local::Deny => denied = true,
            Local::Allow => {}
        }
    }
    if denied {
        Local::Deny
    } else {
        Local::Allow
    }
}

/// Whether the row admits every user and `watcher` is one.
///
/// The records name the wildcard, which no watcher is called, so what the row
/// settles is whether a shape yields a record at all. The shape's guards decide
/// that, a key that cannot be named among them.
///
/// A watcher counts when it is known by a name of the granted type, which is
/// what the wildcard admits on the service. A userset is not a member of that
/// type and is not admitted there either.
fn everyone<R, DB, S>(shapes: &[RecordDescription], row: &R, db: &DB, watcher: &S) -> Local
where
    R: RowView + ?Sized,
    DB: DatabaseLike,
    S: Subject + ?Sized,
{
    let mut granted = false;
    for shape in shapes {
        // Indexing refuses any other shape, so this is defence in depth.
        let Some(subject_type) = grants_everyone(shape) else {
            return Local::Unresolved;
        };
        let Ok(records) = records_from_row_view::<R, DB>(shape, row, db) else {
            return Local::Unresolved;
        };
        granted |= !records.is_empty() && named_by_type(watcher, subject_type.as_str());
    }
    if granted {
        Local::Allow
    } else {
        Local::Deny
    }
}

/// Whether `watcher` is known by a name of `subject_type`, which is what that
/// type's wildcard admits on the service. A userset is not a member of the type
/// and is not admitted there either.
fn named_by_type<S: Subject + ?Sized>(watcher: &S, subject_type: &str) -> bool {
    watcher.subjects().any(|name| {
        name.split_once(':')
            .is_some_and(|(kind, key)| kind == subject_type && !key.contains('#'))
    })
}

/// Whether the caller's own values complete every comparison this row's side
/// half-settles.
///
/// The records here grant the wildcard of their subject type, so taking their
/// subject at face value grants every watcher of that type. The row's side of
/// each gate is in the record's condition context, under that gate's context
/// key, and only the caller's values decide it. One record has to satisfy
/// every gate, as one tuple's condition does on the service, so two records
/// each passing a different gate grant nothing.
fn request_gated<R, DB, S>(
    shapes: &[RecordDescription],
    gates: &[CallerGate],
    row: &R,
    db: &DB,
    watcher: &S,
    values: &mut RequestValues,
) -> Local
where
    R: RowView + ?Sized,
    DB: DatabaseLike,
    S: Subject + ?Sized,
{
    // Each record's context, beside whether every gate read so far grants it.
    let mut candidates = Vec::new();
    for shape in shapes {
        let Ok(records) = records_from_row_view::<R, DB>(shape, row, db) else {
            return Local::Unresolved;
        };
        for record in records {
            // The service admits a watcher of the wildcard's type and nobody
            // else. A named subject is not what this variant carries, so it is
            // delegated rather than read.
            let Some((subject_type, "*")) = record.subject.split_once(':') else {
                return Local::Unresolved;
            };
            let admitted = named_by_type(watcher, subject_type);
            let Some(context) = record.context else {
                // A record with no context cannot be the row's side of a
                // comparison, and its subject is the wildcard, so reading it
                // as a grant would grant everyone.
                return Local::Unresolved;
            };
            // A parameter no gate reads is a condition half nothing here
            // evaluates, the clock being the live case, so a context carrying
            // one delegates.
            if !context
                .values
                .keys()
                .all(|key| gates.iter().any(|gate| gate.context_key == *key))
            {
                return Local::Unresolved;
            }
            candidates.push((context.values, admitted));
        }
    }

    for gate in gates {
        values.reset();
        if !watcher.request_value(&gate.request_parameter, values) {
            // The watcher cannot say what it sent, so nothing completes the
            // comparison here. It loses speed and never correctness.
            return Local::Unresolved;
        }
        for (context, granted) in &mut candidates {
            let Some(value) = context.get(&gate.context_key) else {
                return Local::Unresolved;
            };
            *granted &= compares(gate.comparison, values, value);
        }
    }

    if candidates.iter().any(|(_, granted)| *granted) {
        Local::Allow
    } else {
        Local::Deny
    }
}

/// Whether the caller's values satisfy `comparison` against `value`.
fn compares(comparison: RequestComparison, values: &RequestValues, value: &str) -> bool {
    match comparison {
        RequestComparison::CallerSetHolds => values.holds(value),
        // One value, not one of several: a watcher that sent a set where the
        // policy compares a single value has not satisfied it, and reading any
        // element as a match is a wrong allow.
        RequestComparison::CallerValueEquals => values.len() == 1 && values.holds(value),
        RequestComparison::CallerValueUnequals => values.len() == 1 && !values.holds(value),
    }
}

/// Whether a row that yields its link to the table's request gate admits
/// `watcher`, which the caller's own values decide the same way on every row.
///
/// The gate grants the wildcard of `subject_type`, so a watcher named by
/// another type or a userset is refused whatever it sent, as on the service.
fn request<R, DB, S>(
    shapes: &[RecordDescription],
    subject_type: &str,
    predicate: &RequestPredicate,
    row: &R,
    db: &DB,
    watcher: &S,
    values: &mut RequestValues,
) -> Local
where
    R: RowView + ?Sized,
    DB: DatabaseLike,
    S: Subject + ?Sized,
{
    if !named_by_type(watcher, subject_type) {
        return Local::Deny;
    }
    let mut linked = false;
    for shape in shapes {
        let Ok(records) = records_from_row_view::<R, DB>(shape, row, db) else {
            return Local::Unresolved;
        };
        linked |= !records.is_empty();
    }
    if linked {
        holds(
            predicate,
            watcher.acting_role(),
            &|parameter, out| watcher.request_value(parameter, out),
            values,
        )
    } else {
        Local::Deny
    }
}

/// Whether the values `sent` answers satisfy `predicate` for a caller acting as `acting_role`, or `None` when it cannot say what was sent for a parameter the predicate reads.
#[cfg(feature = "membership-term")]
pub fn request_holds(
    predicate: &RequestPredicate,
    acting_role: Option<&str>,
    sent: &impl Fn(&str, &mut RequestValues) -> bool,
    values: &mut RequestValues,
) -> Option<bool> {
    match holds(predicate, acting_role, sent, values) {
        Local::Allow => Some(true),
        Local::Deny => Some(false),
        Local::Unresolved => None,
    }
}

/// Whether the values `sent` answers, as `Subject::request_value` does, satisfy `predicate`.
fn holds(
    predicate: &RequestPredicate,
    acting_role: Option<&str>,
    sent: &impl Fn(&str, &mut RequestValues) -> bool,
    values: &mut RequestValues,
) -> Local {
    match predicate {
        RequestPredicate::ActsAs { role } => match acting_role {
            Some(acting) if acting == role => Local::Allow,
            Some(_) => Local::Deny,
            None => Local::Unresolved,
        },
        RequestPredicate::Holds(atom) => {
            values.reset();
            // A watcher that cannot say what it sent loses speed and never
            // correctness.
            if !sent(&atom.request_parameter, values) {
                return Local::Unresolved;
            }
            if compares(atom.comparison, values, &atom.value) {
                Local::Allow
            } else {
                Local::Deny
            }
        }
        RequestPredicate::Any(children) => any(children
            .iter()
            .map(|child| holds(child, acting_role, sent, values))),
        RequestPredicate::Carries { request_parameter }
        | RequestPredicate::Omits { request_parameter } => {
            values.reset();
            if !sent(request_parameter, values) {
                return Local::Unresolved;
            }
            let mut sent = values.values();
            // A `''` is the value the policy's `NULLIF` read reads as unset.
            let carried = match (sent.next(), sent.next()) {
                // Several values have not answered a parameter declared to
                // hold one, and are granted by neither state.
                (Some(_), Some(_)) => return Local::Deny,
                (Some(one), None) => !one.is_empty(),
                (None, _) => false,
            };
            if carried == matches!(predicate, RequestPredicate::Carries { .. }) {
                Local::Allow
            } else {
                Local::Deny
            }
        }
        RequestPredicate::All(children) => all(children
            .iter()
            .map(|child| holds(child, acting_role, sent, values))),
    }
}

impl<DB, P> VisibilityPolicy for RowPolicy<DB, P>
where
    DB: DatabaseLike + Send + Sync,
    P: VisibilityPolicy,
    P::Watcher: Subject + Clone,
{
    type Watcher = P::Watcher;
    type Error = P::Error;
    type Backend = P::Backend;

    fn may_see<R>(
        &self,
        row: &R,
        watchers: &[Self::Watcher],
        verdicts: &mut [Verdict],
    ) -> impl core::future::Future<Output = Result<(), Self::Error>> + Send
    where
        R: RowView<Backend = Self::Backend> + Sync + ?Sized,
    {
        // Reading the row happens here rather than in the block, so an event
        // answered for every watcher never suspends.
        let mut whole = Delegated::new();
        let mut columns = Delegated::new();
        match self.requirement(row.table_id(), ActionStatement::Select) {
            None => {
                for (place, watcher) in watchers.iter().enumerate() {
                    whole.push(place, watcher.clone());
                }
            }
            Some(required) => {
                let mut values = RequestValues::new();
                for (place, (watcher, verdict)) in
                    watchers.iter().zip(verdicts.iter_mut()).enumerate()
                {
                    // A read judges the row as it is, so every judgement reads
                    // the one image a read has.
                    match self.settle(required, |_| Some(row), watcher, &mut values) {
                        Settled::Row(Local::Allow) => *verdict = Verdict::Allow,
                        // The caller pre-filled a denial, so a local refusal is
                        // already written.
                        Settled::Row(Local::Deny) => {}
                        Settled::Row(Local::Unresolved) => whole.push(place, watcher.clone()),
                        Settled::Columns => columns.push(place, watcher.clone()),
                    }
                }
            }
        }

        async move {
            let mut answers = Vec::new();
            // Only the watchers the row left unresolved are asked about, and
            // their answers land back where they came from.
            if !whole.watchers.is_empty() {
                Verdict::reset(&mut answers, whole.watchers.len());
                self.inner()
                    .may_see(row, &whole.watchers, &mut answers)
                    .await?;
                whole.land(&answers, verdicts);
            }
            // The row is settled for these, so asking the delegate about it
            // again would judge whatever version the delegate holds, which for
            // the previous version of an update is the wrong one.
            if !columns.watchers.is_empty() {
                Verdict::reset(&mut answers, columns.watchers.len());
                self.inner()
                    .may_see_columns(row, &columns.watchers, &mut answers)
                    .await?;
                columns.land(&answers, verdicts);
            }
            Ok(())
        }
    }

    fn may_write<R>(
        &self,
        write: RowWrite<'_, R>,
        watcher: &Self::Watcher,
    ) -> impl core::future::Future<Output = Result<Verdict, Self::Error>> + Send
    where
        R: RowView<Backend = Self::Backend> + Sync + ?Sized,
    {
        let answered = self.settles(write, watcher);
        async move {
            match answered {
                Some(verdict) => Ok(verdict),
                None => self.inner().may_write(write, watcher).await,
            }
        }
    }
}

impl<DB, P> RowPolicy<DB, P>
where
    DB: DatabaseLike + Send + Sync,
    P: VisibilityPolicy,
    P::Watcher: Subject,
{
    /// The verdict the changed row settles for `write`, or [`None`] to delegate.
    ///
    /// Reading the row happens here rather than inside the returned future, so
    /// a locally answered write never suspends.
    ///
    /// Which relations answer the statement, and which version each judges, is
    /// the model's to say rather than this one's. A policy giving one condition
    /// is answered by one relation against both versions, because Postgres
    /// applies a lone `USING` clause to the result as well, and a policy giving
    /// both clauses is answered by one relation per version. Choosing here
    /// instead names relations the model does not always define.
    fn settles<R>(&self, write: RowWrite<'_, R>, watcher: &P::Watcher) -> Option<Verdict>
    where
        R: RowView<Backend = P::Backend> + ?Sized,
    {
        let required = self.requirement(table_of(&write), statement_of(&write))?;
        let mut values = RequestValues::new();
        let local = self.settle(
            required,
            |version| image_of(&write, version),
            watcher,
            &mut values,
        );
        match local {
            Settled::Row(Local::Allow) => Some(Verdict::Allow),
            Settled::Row(Local::Deny) => Some(Verdict::Deny),
            // A write's stored version is the row as it stands, which the
            // delegate judges, so it is asked the whole write.
            Settled::Row(Local::Unresolved) | Settled::Columns => None,
        }
    }

    /// What answering `statement` on rows of `table` takes, or [`None`] when
    /// nothing here can answer it.
    fn requirement(&self, table: TableId, statement: ActionStatement) -> Option<Requirement<'_>> {
        Requirement::of(self.shapes().answer(table, statement)?)
    }

    /// What the row settles of `required` for `watcher`, telling rows that
    /// grant with columns still to ask from an answer the row gives alone.
    fn settle<'a, R, F>(
        &self,
        required: Requirement<'_>,
        image: F,
        watcher: &P::Watcher,
        values: &mut RequestValues,
    ) -> Settled
    where
        R: RowView + ?Sized + 'a,
        F: Fn(RowVersion) -> Option<&'a R>,
    {
        match (self.judge(required, image, watcher, values), required) {
            (Local::Allow, Requirement::ByColumn(_)) => Settled::Columns,
            (local, _) => Settled::Row(local),
        }
    }

    /// Read the rows `required` asks about against the row versions `image`
    /// hands out.
    ///
    /// The two states that are not lists answer without reading anything: one
    /// grants because there is no rule, the other refuses because no rule can
    /// ever grant. A refusal on any judgement is definite whatever the others
    /// say, so it answers rather than delegating, and an unreadable one is not
    /// an answer. Where the columns are asked as well, this answers the rows
    /// alone, since only the service holds the caller's columns.
    fn judge<'a, R, F>(
        &self,
        required: Requirement<'_>,
        image: F,
        watcher: &P::Watcher,
        values: &mut RequestValues,
    ) -> Local
    where
        R: RowView + ?Sized + 'a,
        F: Fn(RowVersion) -> Option<&'a R>,
    {
        let judges = match required {
            Requirement::Granted => return Local::Allow,
            Requirement::Refused => return Local::Deny,
            Requirement::Judged(judges) => judges,
            Requirement::ByColumn(rows) => match Requirement::of(rows) {
                Some(Requirement::Judged(judges)) => judges,
                Some(Requirement::Granted) => return Local::Allow,
                Some(Requirement::Refused) => return Local::Deny,
                // rls2fga nests no `ByColumn` in another.
                _ => return Local::Unresolved,
            },
        };
        for judge in judges {
            let Some(row) = image(judge.version) else {
                return Local::Unresolved;
            };
            let Some(decision) = self.shapes().recipe(row.table_id(), judge) else {
                return Local::Unresolved;
            };
            match evaluate::<R, _, _>(decision, row, self.shapes().catalog(), watcher, values) {
                Local::Deny => return Local::Deny,
                Local::Unresolved => return Local::Unresolved,
                Local::Allow => {}
            }
        }
        Local::Allow
    }
}
