//! The membership term's vocabulary: what the compiler lifted out of a filter,
//! and how the subscriber lookup it needs is keyed.
//!
//! A membership subquery answers "which subscribers does this changed row
//! reach" by reading one column off the row and looking the value up. That
//! makes the value a map key, and [`Value`] cannot be one: [`ScalarCore`]
//! bounds equality at `PartialEq` because a float is not equal to itself,
//! and `Missing` and `Null` are not values at all.
//!
//! [`TermKey`] is the subset that can be a key. The three scalars it omits are
//! refused at registration, which is what makes its `Eq` honest rather than
//! asserted: nothing here claims reflexivity for a type that lacks it.
//!
//! [`ScalarCore`]: crate::backend::ScalarCore

use crate::backend::{Backend, PgVersion, Postgres};

use sql_values::postgres::{
    PgDate, PgInterval, PgNumeric, PgTime, PgTimestamp, PgTimestampTz, PgUuid,
};
use sqlparser::ast::{Expr, InTarget};

use crate::backend::{CustomScalars, ScalarFamily, ScalarKind, ScalarKindOf, Value};
use crate::{catalog_helpers, ColumnId, RegisterError, TableId};

/// The values one membership term compares, in the filter's column order.
/// One-wide for the ordinary single-column term.
pub type TermRow = Vec<TermKey>;

/// The values naming one subject: one for the caller's identity or a member
/// of its set, and one per field for a row of a set of rows.
pub type TermSubject = Vec<TermKey>;

/// A value row beside the subject granting it.
pub type TermGrant = (TermSubject, TermRow);

/// The value rows a restatement admitted and withdrew, in that order.
pub type TermRestated = (Vec<TermRow>, Vec<TermRow>);

pub use sql_predicate_vm::compile::{term_columns, CompiledTerm};

/// What registration settled about one term, beyond what the compiler saw.
///
/// The compiler knows which columns the filter compares. Whether the
/// relationship can be served, which table's rows move it, and which of the
/// caller's values it matches, is what `rlsish` and the deployment answer, and
/// this is that answer resolved to subql's own ids.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TermPlan {
    /// The slot this plan belongs to.
    pub slot: u16,
    /// The columns of the subscribed table the term compares, in written order.
    pub columns: Vec<ColumnId>,
    /// Which of the caller's values a record's subject is matched against.
    pub caller: TermCaller,
    /// For a comparison with the caller, the position in each stated subject
    /// of the value compared with each of [`columns`](Self::columns), in
    /// order. Empty for a membership subquery, whose member rows name each
    /// subject in the order the caller states it.
    pub stated: Vec<usize>,
    /// For a comparison with the caller, each column a stated subject's
    /// values are compared with, in the order the caller states them. Empty
    /// for a membership subquery.
    pub caller_columns: Vec<TermSubjectColumn>,
    /// The rows that move which subscribers the term admits.
    ///
    /// `None` for a caller comparison: its set is the caller's values
    /// themselves, and those do not change, so no table's rows are watched
    /// for it.
    pub moved_by: Option<TermMovement>,
}

/// Which of the caller's values a term matches a record's subject against.
///
/// Both spellings compile to the same subject-keyed records, and the SQL they
/// run differs. `user_id = current_setting('app.user_id', true)` reads one
/// session value, `user_id = ANY(string_to_array(current_setting('app.subjects',
/// true), ','))` reads the set, and a term matching the other one would admit
/// rows the registered query does not return.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TermCaller {
    /// The one value [`SubscriptionRequest::subscriber`] states.
    ///
    /// [`SubscriptionRequest::subscriber`]: crate::SubscriptionRequest::subscriber
    Identity,
    /// Any of the values [`SubscriptionRequest::subjects`] states.
    ///
    /// [`SubscriptionRequest::subjects`]: crate::SubscriptionRequest::subjects
    Subjects,
    /// Any of the rows [`SubscriptionRequest::subject_rows`] states, compared
    /// with every field of a set of rows the request carries, such as
    /// `(namespace_id, id) IN (SELECT link.namespace_id, link.id FROM
    /// jsonb_to_recordset(current_setting('app.link_ids', true)::jsonb) AS
    /// link(namespace_id uuid, id uuid))`.
    ///
    /// [`SubscriptionRequest::subject_rows`]: crate::SubscriptionRequest::subject_rows
    Rows,
}

/// The table and columns whose changed rows move a membership term's set.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TermMovement {
    /// The table whose changed rows move which subscribers the term admits.
    ///
    /// The subscribed table itself when the filter names the caller from its
    /// own rows, and the membership table when it names the caller through a
    /// related row. One walk covers both, because in each case it is the table
    /// the shape that names a caller reads.
    pub member_table: TableId,
    /// The columns of `member_table` carrying the values the term's compared
    /// columns are compared against, pairwise with
    /// [`TermPlan::columns`] in the same order.
    pub member_keys: Vec<ColumnId>,
    /// The columns of `member_table` naming the subscriber a row admits, in
    /// the order the caller states each subject's values.
    pub member_subjects: Vec<ColumnId>,
    /// How the set moves when the member table's read policy reads other
    /// tables or the clock, absent when a member row alone says whom it admits.
    pub restated: Option<TermRestatement>,
}

/// A term whose member rows a subscriber reads depend on other tables or the
/// clock, so its set moves by rereading the seed as the subscriber.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TermRestatement {
    /// The tables the member policies read, whose changes may move any
    /// subscriber's member rows.
    pub dependencies: Vec<TableId>,
    /// Whether the member policies may read the clock, which moves the set
    /// with no change to any table.
    pub reads_clock: bool,
    /// The seed read, as [`MembershipTermDescription::seed_sql`] names it.
    pub seed_sql: String,
}

/// What one subscription seeds one term with.
pub struct TermSeed {
    /// The caller's subjects a record's subject is matched against.
    pub subjects: Vec<TermSubject>,
    /// The value rows the subscription matches today, each under the subject
    /// granting it. A caller comparison seeds itself, one row per subject.
    pub rows: Vec<TermGrant>,
}

/// What a caller has to state, and at which kinds, to register one membership
/// term.
///
/// [`TermPlan`] in the catalog's own words. A membership subquery carries the
/// seed read itself: registration consumes the seed and an absent one admits
/// nobody, so the caller needs this before it registers, and deriving it a
/// second time from the SQL leaves two readers of one text that can disagree.
/// A caller comparison carries the kind the subscriber has to be built at,
/// since one built at another kind is refused.
///
/// Answered by
/// [`SubscriptionEngine::describe_terms`](crate::SubscriptionEngine::describe_terms).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TermDescription {
    /// A membership subquery: run [`seed_sql`](MembershipTermDescription::seed_sql)
    /// as the caller and state what came back.
    Membership(MembershipTermDescription),
    /// A comparison of a column to the caller: build the caller's values the
    /// request states at the named kind. It seeds itself, so there is no read.
    Caller(CallerTermDescription),
}

/// The seed read one membership subquery needs, and the columns it pairs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MembershipTermDescription {
    /// The compared columns and the membership columns they pair with, in the
    /// order the filter wrote them, which is also the order
    /// [`seed_sql`](Self::seed_sql) projects them and each stated row's values
    /// follow, after the subject it projects first.
    pub pairs: Vec<TermColumnPair>,
    /// The table whose changed rows move which subscribers the term admits,
    /// by the schema and name the database stores, which
    /// [`stored_table_id`](catalog_helpers::stored_table_id) resolves back to
    /// the table [`seed_sql`](Self::seed_sql) reads.
    pub member_table: catalog_helpers::StoredTableName<'static>,
    /// The other tables the member table's read policies read, by the schema
    /// and name the database stores, as [`member_table`](Self::member_table)
    /// is named. Empty when a member row alone says whom it admits.
    ///
    /// A change to one of them moves the set too, by a reread of
    /// [`seed_sql`](Self::seed_sql) as the subscriber, which the engine
    /// queues as [`ReExecutionRead::TermSeed`](crate::reexec::ReExecutionRead::TermSeed).
    pub dependencies: Vec<catalog_helpers::StoredTableName<'static>>,
    /// Whether the member table's read policies may read the clock, which
    /// moves the set with no change to any table, by the reread
    /// [`SubscriptionEngine::clock_term_rereads`](crate::SubscriptionEngine::clock_term_rereads)
    /// queues.
    pub reads_clock: bool,
    /// The columns of `member_table` naming the subscriber a row admits, in
    /// the order the caller states each subject's values and
    /// [`seed_sql`](Self::seed_sql) projects them first.
    pub member_subjects: Vec<TermSubjectColumn>,
    /// Which of the caller's values a membership row's subject is matched
    /// against, and so which of [`SubscriptionRequest::subscriber`],
    /// [`SubscriptionRequest::subjects`] and
    /// [`SubscriptionRequest::subject_rows`] the request has to state, and
    /// which grants every stated row.
    ///
    /// [`SubscriptionRequest::subscriber`]: crate::SubscriptionRequest::subscriber
    /// [`SubscriptionRequest::subjects`]: crate::SubscriptionRequest::subjects
    /// [`SubscriptionRequest::subject_rows`]: crate::SubscriptionRequest::subject_rows
    pub caller: TermCaller,
    /// The seed read: the subject granting each row, one projected column per
    /// member subject column, then the membership columns, the values this
    /// caller's subjects currently match, one projected column per pair and
    /// in pair order.
    ///
    /// Run it as the caller, because it names the caller the way the snapshot
    /// does, then state what came back under the pairs' compared columns.
    /// Reading the membership table is what makes the seed complete: a
    /// snapshot of the subscribed table omits every value whose rows do not
    /// exist yet, and no later membership change repairs that, because the
    /// membership did not change.
    ///
    /// The subject rides first because a caller is a set: a value two of its
    /// subjects grant has to survive either one of them losing its membership,
    /// and only the row's own subject says which withdrawal touches it.
    pub seed_sql: String,
}

/// One compared column of the subscribed table and the membership column it
/// pairs with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TermColumnPair {
    /// The compared column of the subscribed table, as the database stores
    /// its name, so a PostgreSQL column declared `ProjectId` is `projectid`
    /// and one declared `"ProjectId"` is `ProjectId`.
    ///
    /// One of the names
    /// [`SubscriptionRequest::term_values`](crate::SubscriptionRequest::term_values)
    /// is keyed by, since the compared columns are what both sides share.
    pub column: String,
    /// The column of `member_table` [`seed_sql`](MembershipTermDescription::seed_sql)
    /// projects at this position, as the database stores its name.
    pub member_key: String,
    /// The kind the seed column decodes as, which is also the kind
    /// [`column`](Self::column) holds.
    pub kind: ScalarFamily,
    /// The custom type [`kind`](Self::kind) carries, when the column is one,
    /// as it prints.
    pub custom: Option<String>,
}

/// The kinds the caller's values a caller comparison admits have to be built at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallerTermDescription {
    /// The compared columns of the subscribed table, in the order the caller
    /// states each subject's values.
    pub columns: Vec<TermSubjectColumn>,
    /// Which of the caller's values the comparison admits, and so which of
    /// [`SubscriptionRequest::subscriber`], [`SubscriptionRequest::subjects`]
    /// and [`SubscriptionRequest::subject_rows`] the request has to state.
    ///
    /// [`SubscriptionRequest::subscriber`]: crate::SubscriptionRequest::subscriber
    /// [`SubscriptionRequest::subjects`]: crate::SubscriptionRequest::subjects
    /// [`SubscriptionRequest::subject_rows`]: crate::SubscriptionRequest::subject_rows
    pub caller: TermCaller,
}

/// One column naming a subject, and the kind the caller builds its value at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TermSubjectColumn {
    /// The column, as the database stores its name.
    pub column: String,
    /// The kind to build the caller's value at, and the kind a seed read
    /// decodes the column as.
    ///
    /// [`TermKey`] keys a string and a UUID under different variants, so a
    /// value supplied at another kind could match no row, and is refused at
    /// registration rather than admitting nobody in silence.
    pub kind: ScalarFamily,
    /// The custom type [`kind`](Self::kind) carries, when the column is one,
    /// as it prints.
    ///
    /// The kind above names the shape the caller reads and supplies, since
    /// that is what the database hands them and the conversion into the
    /// custom type is subql's to run. This names what it means.
    pub custom: Option<String>,
}

impl TermDescription {
    /// Resolve `plan` and the term it was settled from against the catalog.
    ///
    /// # Errors
    ///
    /// [`RegisterError::MembershipTermRefused`] when the catalog does not name
    /// one of the plan's ids, or when the term was lifted from a shape whose
    /// seed read cannot be named.
    pub(crate) fn resolve<V: PgVersion + 'static>(
        plan: &TermPlan,
        term: &CompiledTerm,
        table: TableId,
        database: &crate::PgDieselDatabase,
        dialect: &dyn sqlparser::dialect::Dialect,
    ) -> Result<Self, RegisterError> {
        // A caller comparison seeds itself, so the kinds its values are built at are all it needs.
        let Some(movement) = &plan.moved_by else {
            return Ok(Self::Caller(CallerTermDescription {
                columns: plan.caller_columns.clone(),
                caller: plan.caller,
            }));
        };

        // A term compiles from `IN (SELECT ...)` or the bounded `EXISTS`,
        // whose shapes the compiler already checked. A shape a later compiler
        // lifts a term from is refused rather than served with no seed read,
        // since an unseeded term admits nobody in silence.
        let mut member_subjects = Vec::with_capacity(movement.member_subjects.len());
        for column in &movement.member_subjects {
            member_subjects.push(subject_column::<V>(
                database,
                movement.member_table,
                *column,
            )?);
        }
        let subject_names: Vec<&str> = member_subjects
            .iter()
            .map(|subject| subject.column.as_str())
            .collect();
        let seed_sql = seed_sql::<V>(term, table, database, &subject_names, dialect)?;

        let mut pairs = Vec::with_capacity(plan.columns.len());
        for (compared, member_key) in plan.columns.iter().zip(&movement.member_keys) {
            let compared_kind = kind::<V>(database, table, *compared)?;
            pairs.push(TermColumnPair {
                column: name::<V>(database, table, *compared)?,
                member_key: name::<V>(database, movement.member_table, *member_key)?,
                kind: carrier_of::<V>(compared_kind),
                custom: custom_name::<V>(compared_kind),
            });
        }
        let (dependencies, reads_clock) = match &movement.restated {
            Some(restated) => (
                restated
                    .dependencies
                    .iter()
                    .map(|dependency| {
                        catalog_helpers::stored_table_name::<V>(database, *dependency)
                            .map(catalog_helpers::StoredTableName::into_owned)
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                restated.reads_clock,
            ),
            None => (Vec::new(), false),
        };
        Ok(Self::Membership(MembershipTermDescription {
            pairs,
            member_table: catalog_helpers::stored_table_name::<V>(database, movement.member_table)?
                .into_owned(),
            dependencies,
            reads_clock,
            member_subjects,
            caller: plan.caller,
            seed_sql,
        }))
    }
}

/// The name and kinds of `column` of `table` as a column naming a subject.
fn subject_column<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    table: TableId,
    column: ColumnId,
) -> Result<TermSubjectColumn, RegisterError> {
    TermSubjectColumn::at::<V>(database, table, column).ok_or_else(|| {
        RegisterError::MembershipTermRefused(format!(
            "column {column} of table {table} names a subject in a SQL type SubQL cannot read, \
             so a caller cannot build a value equal to it"
        ))
    })
}

impl TermSubjectColumn {
    /// `column` of `table`, or [`None`] when the catalog lacks it or SubQL
    /// cannot read its type.
    fn at<V: PgVersion + 'static>(
        database: &crate::PgDieselDatabase,
        table: TableId,
        column: ColumnId,
    ) -> Option<Self> {
        catalog_helpers::column_name::<V>(database, table, column)
            .zip(catalog_helpers::column_scalar_kind::<Postgres<V>>(
                database, table, column,
            ))
            .map(|(name, kind)| Self {
                column: name,
                kind: carrier_of::<V>(kind),
                custom: custom_name::<V>(kind),
            })
    }

    /// The column of `table` stored under `name`, beside its id, or [`None`]
    /// when the catalog lacks it or SubQL cannot read its type.
    #[cfg(feature = "membership-term")]
    pub(crate) fn named<V: PgVersion + 'static>(
        database: &crate::PgDieselDatabase,
        table: TableId,
        name: &str,
    ) -> Option<(ColumnId, Self)> {
        catalog_helpers::stored_column_id::<V>(database, table, name)
            .and_then(|id| Self::at::<V>(database, table, id).map(|column| (id, column)))
    }
}

/// The seed read of `term` on `table`, projecting `member_subjects` first.
///
/// # Errors
///
/// [`RegisterError::MembershipTermRefused`] when the term was lifted from a
/// shape whose seed read cannot be named.
pub(crate) fn seed_sql<V: PgVersion + 'static>(
    term: &CompiledTerm,
    table: TableId,
    database: &crate::PgDieselDatabase,
    member_subjects: &[&str],
    dialect: &dyn sqlparser::dialect::Dialect,
) -> Result<String, RegisterError> {
    match &term.expr {
        Expr::In {
            target: InTarget::Subquery(subquery),
            ..
        } => crate::compiler::sql_shape::subquery_seed_select(subquery, member_subjects, dialect)
            .ok_or_else(|| {
                RegisterError::MembershipTermRefused(
                    "this membership term's subquery lost its recognized shape, so SubQL cannot \
                     say which read seeds it"
                        .into(),
                )
            }),
        Expr::Exists { subquery, .. } => {
            crate::compiler::sql_shape::exists_seed_select::<V>(subquery, table, database)
                .ok_or_else(|| {
                    RegisterError::MembershipTermRefused(
                        "this membership term's EXISTS lost its recognized shape, so SubQL cannot \
                         say which read seeds it"
                            .into(),
                    )
                })
        }
        _ => Err(RegisterError::MembershipTermRefused(
            "this membership term was not lifted from an IN (SELECT ...) or a bounded EXISTS, so \
             SubQL cannot say which read seeds it"
                .into(),
        )),
    }
}

/// The tail every refusal below shares.
const CANNOT_SAY: &str = "so SubQL cannot say what seeds the membership subquery comparing it";

/// A column's stored name, or the refusal for a column the catalog forgot.
fn name<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    table: TableId,
    column: ColumnId,
) -> Result<String, RegisterError> {
    catalog_helpers::column_name::<V>(database, table, column).ok_or_else(|| {
        RegisterError::MembershipTermRefused(format!(
            "column {column} of table {table} is not in the catalog under a name, {CANNOT_SAY}"
        ))
    })
}

/// The builtin shape a column's kind is read at: itself for a builtin, its
/// carrier for a custom.
///
/// What a caller reads out of the database and supplies back, since the
/// conversion into a custom value is subql's to run.
const fn carrier_of<V: PgVersion + 'static>(kind: ScalarKindOf<Postgres<V>>) -> ScalarFamily {
    match kind {
        ScalarKind::Builtin(builtin) => builtin.family(),
        ScalarKind::Custom(custom) => match custom {},
    }
}

/// The custom type a kind names, as it prints, or `None` for a builtin.
fn custom_name<V: PgVersion + 'static>(kind: ScalarKindOf<Postgres<V>>) -> Option<String> {
    kind.custom().map(|custom| format!("{custom:?}"))
}

/// A column's scalar kind, or the refusal for one the catalog cannot type.
fn kind<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    table: TableId,
    column: ColumnId,
) -> Result<ScalarKindOf<Postgres<V>>, RegisterError> {
    catalog_helpers::column_scalar_kind::<Postgres<V>>(database, table, column).ok_or_else(|| {
        RegisterError::MembershipTermRefused(format!(
            "column {column} of table {table} holds a SQL type SubQL cannot read, {CANNOT_SAY}"
        ))
    })
}

/// A changed row’s link value used as a subscriber lookup key.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum TermKey {
    /// [`Backend::Bool`] payload.
    Bool(bool),
    /// [`Backend::Int`] payload.
    Int(i64),
    /// [`Backend::String`] payload.
    String(String),
    /// [`Backend::Bytes`] payload.
    Bytes(Vec<u8>),
    /// [`Backend::Uuid`] payload.
    Uuid(PgUuid),
    /// [`Backend::Timestamp`] payload.
    Timestamp(PgTimestamp),
    /// [`Backend::TimestampTz`] payload.
    TimestampTz(PgTimestampTz),
    /// [`Backend::Date`] payload.
    Date(PgDate),
    /// [`Backend::Time`] payload.
    Time(PgTime),
    /// [`Backend::Decimal`] payload.
    Decimal(PgNumeric),
    /// A PostgreSQL interval keyed by span.
    Interval(PgInterval),
}

impl TermKey {
    /// The value this key was read from.
    #[must_use]
    pub fn into_value<V: PgVersion + 'static>(self) -> Value<Postgres<V>> {
        match self {
            Self::Bool(v) => Value::Bool(v),
            Self::Int(v) => Value::Int(v),
            Self::String(v) => Value::String(v),
            Self::Bytes(v) => Value::Bytes(v),
            Self::Uuid(v) => Value::Uuid(v),
            Self::Timestamp(v) => Value::Timestamp(v),
            Self::TimestampTz(v) => Value::TimestampTz(v),
            Self::Date(v) => Value::Date(v),
            Self::Time(v) => Value::Time(v),
            Self::Decimal(v) => Value::Decimal(v),
            Self::Interval(v) => Value::Interval(crate::backend::Interval::from(v)),
        }
    }

    /// The kind this key holds.
    #[must_use]
    pub const fn scalar_kind<V: PgVersion + 'static>(
        &self,
    ) -> crate::backend::ValueKindOf<Postgres<V>> {
        match self {
            Self::Bool(_) => crate::backend::ValueKind::Builtin(ScalarFamily::Bool),
            Self::Int(_) => crate::backend::ValueKind::Builtin(ScalarFamily::Int),
            Self::String(_) => crate::backend::ValueKind::Builtin(ScalarFamily::String),
            Self::Bytes(_) => crate::backend::ValueKind::Builtin(ScalarFamily::Bytes),
            Self::Uuid(_) => crate::backend::ValueKind::Builtin(ScalarFamily::Uuid),
            Self::Timestamp(_) => crate::backend::ValueKind::Builtin(ScalarFamily::Timestamp),
            Self::TimestampTz(_) => crate::backend::ValueKind::Builtin(ScalarFamily::TimestampTz),
            Self::Date(_) => crate::backend::ValueKind::Builtin(ScalarFamily::Date),
            Self::Time(_) => crate::backend::ValueKind::Builtin(ScalarFamily::Time),
            Self::Decimal(_) => crate::backend::ValueKind::Builtin(ScalarFamily::Decimal),
            Self::Interval(_) => crate::backend::ValueKind::Builtin(ScalarFamily::Interval),
        }
    }
}

/// What a changed row's link value says about the subscribers a term admits.
///
/// Three outcomes rather than two, because `Null` and `Missing` mean different
/// things and collapsing them would turn "cannot say" into "no".
pub enum TermLookup {
    /// Look the subscribers up under this key.
    Key(TermKey),
    /// SQL `NULL`. `NULL IN (SELECT ...)` is never true, so the term admits
    /// nobody and the row reaches no subscriber through it.
    Nobody,
    /// The term cannot say: either the source did not carry the column, or the
    /// value is of a kind that cannot be a key. Propagates as
    /// [`Tri::Unknown`](crate::compiler::Tri) through the surrounding filter,
    /// which dispatch treats as not matching.
    Unknown,
}

impl TermLookup {
    /// Read a changed row's link value as a lookup.
    ///
    /// A `Float`, `Json` or `Jsonb` value answers [`TermLookup::Unknown`]. It
    /// cannot arrive, because a term comparing such a column is refused at
    /// registration, and answering "cannot say" rather than panicking keeps a
    /// registration bug from taking the dispatch loop down with it.
    #[must_use]
    pub fn of<V: PgVersion + 'static>(value: Value<Postgres<V>>) -> Self {
        match value {
            Value::Custom(v) => match v {},
            Value::Bool(v) => Self::Key(TermKey::Bool(v)),
            Value::Int(v) => Self::Key(TermKey::Int(v)),
            Value::String(v) => Self::Key(TermKey::String(v)),
            Value::Bytes(v) => Self::Key(TermKey::Bytes(v)),
            Value::Uuid(v) => Self::Key(TermKey::Uuid(v)),
            Value::Timestamp(v) => Self::Key(TermKey::Timestamp(v)),
            Value::TimestampTz(v) => Self::Key(TermKey::TimestampTz(v)),
            Value::Date(v) => Self::Key(TermKey::Date(v)),
            Value::Time(v) => Self::Key(TermKey::Time(v)),
            Value::Decimal(v) => Self::Key(TermKey::Decimal(v)),
            Value::Interval(v) => Self::Key(TermKey::Interval(v.span())),
            Value::Null => Self::Nobody,
            Value::Missing | Value::Float(_) | Value::Json(_) | Value::Jsonb(_) => Self::Unknown,
        }
    }
}

/// Can a column of this kind be the one a membership term compares?
///
/// The three that cannot are exactly those whose equality is not reflexive, so
/// a lookup keyed on one could not find what it stored. Registration refuses a
/// term on such a column rather than serving one that answers inconsistently.
#[must_use]
pub fn kind_can_key<V: PgVersion + 'static>(kind: ScalarKindOf<Postgres<V>>) -> bool {
    match kind {
        // A custom type answers for itself. Its value is `Eq + Hash`, so the
        // reflexivity the builtin rule demands is already promised.
        ScalarKind::Custom(custom) => {
            <<Postgres<V> as Backend>::Custom as CustomScalars>::can_key(custom)
        }
        ScalarKind::Builtin(builtin) => match builtin.family() {
            ScalarFamily::Bool
            | ScalarFamily::Int
            | ScalarFamily::String
            | ScalarFamily::Bytes
            | ScalarFamily::Uuid
            | ScalarFamily::Timestamp
            | ScalarFamily::TimestampTz
            | ScalarFamily::Date
            | ScalarFamily::Time
            | ScalarFamily::Decimal
            | ScalarFamily::Interval => true,
            ScalarFamily::Float | ScalarFamily::Json | ScalarFamily::Jsonb => false,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{kind_can_key, TermKey, TermLookup};
    use crate::backend::{Pg18, Postgres, ScalarFamily, Value};
    use hashbrown::HashMap;
    use sql_values::postgres::{parse_timestamp, parse_timestamp_tz, PgJsonb, PgTime, PgUuid};

    /// Both keys must go through the *same* hasher. `DefaultHashBuilder` is
    /// randomly seeded per instance, so hashing each key with its own builder
    /// compares two unrelated numbers and would pass for identical keys.
    fn hashes_alike(left: &TermKey, right: &TermKey) -> bool {
        use core::hash::BuildHasher;
        let builder = hashbrown::DefaultHashBuilder::default();
        builder.hash_one(left) == builder.hash_one(right)
    }

    /// A changed row's `30 days` finds the subscribers keyed on `1 mon`, as
    /// PostgreSQL's `=` would, and reports back the value it arrived as.
    #[test]
    fn an_interval_term_key_is_found_by_span() {
        let interval =
            |text| crate::backend::Interval::parse(text).expect("PostgreSQL reads this interval");
        let mut map: HashMap<TermKey, u32> = HashMap::new();
        map.insert(TermKey::Interval(interval("1 mon").span()), 1);
        for (value, keyed) in [
            (Value::<Postgres>::Interval(interval("30 days")), true),
            (Value::<Postgres>::Int(7), false),
        ] {
            assert_eq!(
                matches!(TermLookup::of(value), TermLookup::Key(TermKey::Interval(_))),
                keyed,
                "an interval row is keyed by its span, and no other kind is"
            );
        }
        let key = TermKey::Interval(interval("30 days").span());
        assert_eq!(map.get(&key), Some(&1));
        let cloned = key.clone();
        assert_eq!(
            map.get(&cloned),
            Some(&1),
            "a cloned key finds the same subscriber"
        );
        assert!(hashes_alike(
            &key,
            &TermKey::Interval(interval("720:00:00").span())
        ));
        assert_eq!(
            key.scalar_kind::<Pg18>(),
            crate::backend::ValueKind::Builtin(ScalarFamily::Interval)
        );
        assert_eq!(
            key.into_value::<Pg18>(),
            Value::Interval(interval("30 days"))
        );
        assert_eq!(
            map.get(&TermKey::Interval(interval("31 days").span())),
            None
        );
    }

    /// `NULL` and a cell the source omitted are different answers. `NULL IN
    /// (...)` is never true, so it admits nobody; an absent cell cannot say.
    #[test]
    fn null_admits_nobody_and_a_missing_cell_cannot_say() {
        assert!(matches!(
            TermLookup::of(Value::<Postgres>::Null),
            TermLookup::Nobody
        ));
        assert!(matches!(
            TermLookup::of(Value::<Postgres>::Missing),
            TermLookup::Unknown
        ));
    }

    #[test]
    fn the_registration_gate_matches_what_the_conversion_accepts() {
        let epoch = parse_timestamp("1970-01-01 00:00:00").expect("the Unix epoch is a timestamp");
        let cases = [
            (ScalarFamily::Bool, Value::<Postgres>::Bool(true)),
            (ScalarFamily::Int, Value::Int(1)),
            (ScalarFamily::Float, Value::Float(1.0)),
            (ScalarFamily::String, Value::String("x".to_string())),
            (ScalarFamily::Bytes, Value::Bytes(vec![1])),
            (ScalarFamily::Uuid, Value::Uuid(PgUuid::from([0; 16]))),
            (ScalarFamily::Timestamp, Value::Timestamp(epoch)),
            (
                ScalarFamily::TimestampTz,
                Value::TimestampTz(
                    parse_timestamp_tz("1970-01-01 00:00:00+00")
                        .expect("the Unix epoch is an instant"),
                ),
            ),
            (ScalarFamily::Date, Value::Date(epoch.date())),
            (
                ScalarFamily::Time,
                Value::Time(PgTime::from_micros(0).expect("midnight is a time")),
            ),
            (
                ScalarFamily::Decimal,
                Value::Decimal(sql_values::postgres::PgNumeric::from(1_i64)),
            ),
            (ScalarFamily::Json, Value::Json(serde_json::Value::Null)),
            (
                ScalarFamily::Jsonb,
                Value::Jsonb(PgJsonb::parse("null").expect("null is a jsonb document")),
            ),
        ];
        let interval = crate::backend::Interval::parse("1 mon").expect("the interval parses");
        for (kind, value) in cases
            .into_iter()
            .chain([(ScalarFamily::Interval, Value::Interval(interval))])
        {
            let supported = matches!(
                kind,
                ScalarFamily::Bool
                    | ScalarFamily::Int
                    | ScalarFamily::String
                    | ScalarFamily::Bytes
                    | ScalarFamily::Uuid
                    | ScalarFamily::Timestamp
                    | ScalarFamily::TimestampTz
                    | ScalarFamily::Date
                    | ScalarFamily::Time
                    | ScalarFamily::Decimal
                    | ScalarFamily::Interval
            );
            assert_eq!(kind_can_key::<Pg18>(kind.into()), supported, "{kind:?}");
            let lookup = TermLookup::of(value.clone());
            assert_eq!(matches!(lookup, TermLookup::Key(_)), supported, "{kind:?}");
            if let TermLookup::Key(key) = lookup {
                assert_eq!(key.scalar_kind::<Pg18>(), kind.into());
                let subscribers: HashMap<TermKey, u64> = HashMap::from([(key, 7)]);
                let TermLookup::Key(probe) = TermLookup::of(value) else {
                    panic!("the supported value must key")
                };
                assert_eq!(subscribers.get(&probe), Some(&7), "{kind:?}");
            }
        }
    }
}
