use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::{String, ToString};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::marker::PhantomData;
use std::collections::HashMap as StructFields;

use openfga_client::client::batch_check_single_result::CheckResult;
use openfga_client::client::relation_reference::RelationOrWildcard;
use openfga_client::client::{
    AuthorizationModel, BatchCheckItem, BatchCheckRequest, CheckRequestTupleKey,
    ConsistencyPreference, ContextualTupleKeys, OpenFgaServiceClient, ReadRequest,
    ReadRequestTupleKey, RelationshipCondition, TupleKey, TupleKeyWithoutCondition, WriteRequest,
    WriteRequestDeletes, WriteRequestWrites,
};
use openfga_client::prost_wkt_types::{value::Kind, ListValue, Struct, Value as ProstValue};
use openfga_client::tonic::body::Body;
use openfga_client::tonic::client::GrpcService;
use openfga_client::tonic::codegen::{Bytes, StdError};
use rls2fga_types::{ConditionName, Record, RecordContextValue, ReplayScope};
use rls2fga_types::{RelationName, TypeName};
use sql_traits::prelude::DatabaseLike;

use crate::backend::Backend;
use crate::visibility::policy::{image_of, statement_of, table_of, RequestValues, Subject};
use crate::{catalog_helpers, ColumnId, TableId};
use core::ops::Not;

use rls2fga_types::{
    ActionAnswer, ActionJudgement, ActionStatement, ColumnAnswer, ColumnCommand, RowVersion,
};

use crate::visibility::records::render_text;
use crate::visibility::shapes::{RequiredParameter, Shapes, SharedShapes};
use crate::visibility::store::{KeyedRequery, Materialisation, Region, Replayer, StoreDiff};
use crate::visibility::{RowView, RowWrite, Verdict, VisibilityPolicy};

use super::errors::OpenFgaError;

/// OpenFGA's own default for `MaxChecksPerBatchCheck`.
///
/// A constructor parameter rather than a constant because it cannot be
/// discovered: it is server configuration, and none of the service's twenty
/// calls reports the server's limits.
const DEFAULT_MAX_CHECKS_PER_BATCH: usize = 50;

/// How many times a transport failure is retried before giving up.
const DEFAULT_CONNECT_RETRIES: u32 = 2;

/// The relation a request's acting role stands under.
const ROLE_USAGE: &str = "usage";

/// Answers by asking an OpenFGA server.
///
/// `T` is the transport the caller built, so TLS, bearer tokens and
/// interceptors stay its business: it hands over whatever
/// [`OpenFgaServiceClient`] it assembled.
///
/// Requires OpenFGA 1.10 or newer for retry-safe writes.
#[derive(Debug, Clone)]
pub struct OpenFgaPolicy<DB, T, W, B> {
    shapes: SharedShapes<DB>,
    client: OpenFgaServiceClient<T>,
    store_id: String,
    /// The model the questions ask against, with the subject admission it
    /// states, shared by every clone.
    model: Arc<BoundModel>,
    max_checks_per_batch: usize,
    connect_retries: u32,
    read_consistency: ConsistencyPreference,
    watcher: PhantomData<fn(W)>,
    backend: PhantomData<fn(B)>,
}

impl<DB, T, W, B> OpenFgaPolicy<DB, T, W, B>
where
    DB: DatabaseLike,
{
    /// Ask `client` about the store `store_id`, reading `shapes` for what the
    /// questions have to name, and asking against `model`, whose installed ID
    /// every delegated check states.
    ///
    /// The index is shared with the wrapper in front of this one, so both read
    /// one catalog and one set of descriptions. The caller supplies model
    /// contents matching the ID, and construction makes no network requests,
    /// so local authorization stays available offline. A contextual role tuple
    /// travels only where the model's typed relation metadata admits its
    /// subject as a direct one.
    ///
    /// # Errors
    ///
    /// [`OpenFgaError::MissingRequiredParameters`] when a recipe grants through
    /// a comparison the caller's request completes and the index carries no
    /// required parameters. That combination means every such question would be
    /// refused by the server, and refusing to construct says so once rather
    /// than once per event.
    ///
    /// The check exists because the parameters arrive in a report whose type is
    /// `#[non_exhaustive]`, so a variant renamed upstream would be read as "no
    /// parameters required" rather than failing to compile.
    ///
    /// [`OpenFgaError::MissingAuthorizationModelId`] when the model states no
    /// ID, which no delegated check could state.
    pub fn new(
        shapes: SharedShapes<DB>,
        client: OpenFgaServiceClient<T>,
        store_id: impl Into<String>,
        model: &AuthorizationModel,
    ) -> Result<Self, OpenFgaError> {
        usable_index(&shapes)?;
        Ok(Self {
            shapes,
            client,
            store_id: store_id.into(),
            model: Arc::new(BoundModel::bind(model)?),
            max_checks_per_batch: DEFAULT_MAX_CHECKS_PER_BATCH,
            connect_retries: DEFAULT_CONNECT_RETRIES,
            read_consistency: ConsistencyPreference::MinimizeLatency,
            watcher: PhantomData,
            backend: PhantomData,
        })
    }

    /// How many questions travel in one call, defaulting to OpenFGA's own
    /// `MaxChecksPerBatchCheck`.
    ///
    /// Set it to match the server: it caps this too, reports the limit through
    /// no call, and rejects a batch over it.
    #[must_use]
    pub const fn max_checks_per_batch(mut self, checks: usize) -> Self {
        self.max_checks_per_batch = if checks == 0 { 1 } else { checks };
        self
    }

    /// Ask read questions on `preference` rather than the cheap path.
    ///
    /// Only the read path is settable. A write always asks authoritatively,
    /// because a write accepted against a permission already withdrawn is not
    /// undone afterwards, so offering to lower it would offer to reintroduce
    /// exactly that.
    #[must_use]
    pub const fn read_consistency(mut self, preference: ConsistencyPreference) -> Self {
        self.read_consistency = preference;
        self
    }

    /// How many times a transport failure is retried.
    ///
    /// Bounded on purpose. A retry runs while the change stream is held, so it
    /// is backpressure on every subscriber including those answered from the
    /// row, and an unbounded one stalls delivery for everybody.
    #[must_use]
    pub const fn connect_retries(mut self, retries: u32) -> Self {
        self.connect_retries = retries;
        self
    }

    /// The index, shared with the wrapper in front of this one.
    #[must_use]
    pub const fn shapes(&self) -> &SharedShapes<DB> {
        &self.shapes
    }

    /// Name `row` as the model names it.
    fn object_of<R>(&self, row: &R) -> Result<String, OpenFgaError>
    where
        R: RowView + ?Sized,
    {
        let naming = self
            .shapes
            .naming(row.table_id())
            .ok_or(OpenFgaError::RowCannotBeNamed)?;
        let values = crate::visibility::records::row_values(row, self.shapes.catalog());
        naming
            .render(&values)
            .ok()
            .flatten()
            .ok_or(OpenFgaError::RowCannotBeNamed)
    }
}

/// The installed model's ID and unconditional role-subject restrictions.
#[derive(Debug)]
struct BoundModel {
    /// The ID every delegated check states.
    id: String,
    /// Unconditional `usage` subjects, by object type and subject type.
    admission: BTreeMap<String, BTreeMap<String, Admitted>>,
}

/// The subject spellings one relation admits on one object type, for one
/// subject type.
#[derive(Debug, Default)]
struct Admitted {
    /// A plain `type:id` subject.
    direct: bool,
    /// A `type:*` subject.
    wildcard: bool,
    /// A `type:id#relation` subject, by the relation it names.
    usersets: BTreeSet<String>,
}

impl BoundModel {
    /// Bind `model` to the questions, or [`OpenFgaError::MissingAuthorizationModelId`]
    /// where it states no ID.
    fn bind(model: &AuthorizationModel) -> Result<Self, OpenFgaError> {
        if model.id.is_empty() {
            return Err(OpenFgaError::MissingAuthorizationModelId);
        }
        let mut admission: BTreeMap<String, BTreeMap<String, Admitted>> = BTreeMap::new();
        for definition in &model.type_definitions {
            let Some(rules) = definition
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.relations.get(ROLE_USAGE))
            else {
                continue;
            };
            for reference in &rules.directly_related_user_types {
                if !reference.condition.is_empty() {
                    continue;
                }
                let kinds = admission
                    .entry(definition.r#type.clone())
                    .or_default()
                    .entry(reference.r#type.clone())
                    .or_default();
                match &reference.relation_or_wildcard {
                    None => kinds.direct = true,
                    Some(RelationOrWildcard::Wildcard(_)) => kinds.wildcard = true,
                    Some(RelationOrWildcard::Relation(name)) => {
                        kinds.usersets.insert(name.clone());
                    }
                }
            }
        }
        Ok(Self {
            id: model.id.clone(),
            admission,
        })
    }

    /// Whether the model admits the unconditional role tuple of `subject` on
    /// `object`.
    fn admits(&self, object: &str, subject: &str) -> bool {
        let object_type = object
            .split_once(':')
            .map_or(object, |(type_name, _)| type_name);
        let Some((subject_type, rest)) = subject.split_once(':') else {
            return false;
        };
        let Some(kinds) = self
            .admission
            .get(object_type)
            .and_then(|by_subject| by_subject.get(subject_type))
        else {
            return false;
        };
        match rest {
            "" => false,
            "*" => kinds.wildcard,
            _ => match rest.rsplit_once('#') {
                Some((id, userset)) => !id.is_empty() && kinds.usersets.contains(userset),
                None => kinds.direct,
            },
        }
    }
}

/// Whether `shapes` carries what the questions will need.
///
/// A recipe granting through a comparison the caller's request completes needs
/// the parameters that comparison reads, and a question missing one is refused
/// by the server rather than answered. Saying so once at construction beats
/// discovering it per event, and it is the guard against the report's type being
/// `#[non_exhaustive]`: a variant renamed upstream reads as "none required"
/// rather than failing to compile.
fn usable_index<DB: DatabaseLike>(shapes: &Shapes<DB>) -> Result<(), OpenFgaError> {
    if shapes.has_request_gated_recipe() && shapes.required_parameters().is_empty() {
        return Err(OpenFgaError::MissingRequiredParameters);
    }
    Ok(())
}

/// Render request values, with scalar settings nested under `settings`.
fn context_for<W: Subject + ?Sized>(
    required: &[RequiredParameter],
    watcher: &W,
    values: &mut RequestValues,
) -> Option<Struct> {
    let mut fields = StructFields::new();
    let mut settings = StructFields::new();
    let mut settings_answered = false;
    for parameter in required {
        if !parameter.watcher_supplied() {
            continue;
        }
        values.reset();
        if !watcher.request_value(&parameter.parameter, values) {
            continue;
        }
        if parameter.list {
            fields.insert(
                parameter.parameter.clone(),
                ProstValue {
                    kind: Some(Kind::ListValue(ListValue {
                        values: values
                            .values()
                            .map(|held| ProstValue {
                                kind: Some(Kind::StringValue(held.to_string())),
                            })
                            .collect(),
                    })),
                },
            );
            continue;
        }
        // Several values have not answered a parameter declared to hold one.
        if values.len() > 1 {
            continue;
        }
        settings_answered = true;
        let Some(one) = values.values().next() else {
            continue;
        };
        settings.insert(
            parameter.parameter.clone(),
            ProstValue {
                kind: Some(Kind::StringValue(one.to_string())),
            },
        );
    }
    if settings_answered {
        fields.insert(
            "settings".to_string(),
            ProstValue {
                kind: Some(Kind::StructValue(Struct { fields: settings })),
            },
        );
    }
    if fields.is_empty() {
        None
    } else {
        Some(Struct { fields })
    }
}

/// One question, which watcher it belongs to, and which of that watcher's
/// requirements it answers.
struct Question {
    /// Where the answer goes.
    place: usize,
    /// Which requirement of the watcher this answers. A watcher is granted once
    /// every requirement it carries has a granting answer, and a name granting
    /// one requirement satisfies that one alone.
    requirement: usize,
    item: BatchCheckItem,
}

/// What one question asks, apart from who asks it.
struct Target<'q> {
    /// The object asked about.
    object: &'q str,
    /// The relation asked.
    relation: &'q str,
    /// The facts the question carries beside the acting role's.
    contextual: &'q [TupleKey],
}

/// What a read of one table asks, where the model names something to ask.
struct ReadPlan<'s> {
    /// The relation judging the row as it is, or [`None`] where nothing
    /// restricts the rows.
    rows: Option<&'s RelationName>,
    /// The column relations asked beside the rows, where some acting role
    /// reads some columns only.
    columns: Option<&'s ColumnAnswer>,
}

impl ReadPlan<'_> {
    /// This plan without the row's relation where columns are asked beside it,
    /// for a read whose row is already settled. A plan asking no columns stays
    /// whole, since asking it nothing would refuse a read the model may grant.
    const fn columns_only(self) -> Self {
        match self.columns {
            Some(_) => Self { rows: None, ..self },
            None => self,
        }
    }
}

/// What answering a statement takes, where the model states a refusal instead of
/// naming anything to ask.
///
/// A refusal is an answer, and the cheapest one there is, so it travels as a
/// state rather than as [`OpenFgaError::StatementNotAnswered`], which means no
/// answer was reached and tells a caller that fails closed to hold the event and
/// try again.
#[derive(Debug, PartialEq, Eq)]
enum Asked<T> {
    /// The model grants nobody, so nobody is asked.
    Refused,
    /// What has to be asked.
    Ask(T),
}

/// Which consistency preference a question about `statement` needs, where `read`
/// is what the caller chose for reads.
///
/// The server may answer a check from its own cache unless the question says
/// otherwise, and `ConsistencyPreference::Unspecified` is documented as
/// behaving like the cheap path, so leaving it unset asks for the cached answer
/// rather than for no preference.
///
/// A write therefore asks authoritatively: it is authorised once, and a write
/// accepted against a permission the cache has not caught up to is not undone
/// later. A read may take the cheap path, because the change path asks again on
/// the next event, so a stale answer costs freshness rather than disclosure.
///
/// The wildcard is the safe direction rather than laziness: [`ActionStatement`]
/// is `#[non_exhaustive]`, and a statement added upstream is answered
/// authoritatively until someone decides it is a read.
const fn consistency_for(
    statement: ActionStatement,
    read: ConsistencyPreference,
) -> ConsistencyPreference {
    match statement {
        ActionStatement::Select => read,
        _ => ConsistencyPreference::HigherConsistency,
    }
}

/// One call's worth of questions, asked at `consistency`.
fn batch_request(
    store_id: &str,
    authorization_model_id: &str,
    chunk: &[Question],
    consistency: ConsistencyPreference,
) -> BatchCheckRequest {
    BatchCheckRequest {
        store_id: store_id.to_string(),
        checks: chunk.iter().map(|question| question.item.clone()).collect(),
        authorization_model_id: authorization_model_id.to_string(),
        // Discriminant extraction: the generated field is a bare `i32`.
        consistency: consistency as i32,
    }
}

impl<DB, T, W, B> OpenFgaPolicy<DB, T, W, B>
where
    DB: DatabaseLike + Send + Sync,
    T: GrpcService<Body> + Clone + Send + Sync + 'static,
    T::Error: Into<StdError>,
    T::ResponseBody: openfga_client::tonic::codegen::Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as openfga_client::tonic::codegen::Body>::Error: Into<StdError> + Send,
    T::Future: Send,
    W: Subject + Send + Sync,
    B: Backend,
{
    /// Ask `questions` at `consistency`, in calls of at most the configured cap,
    /// granting a watcher once every requirement it carries has a granting answer.
    async fn ask(
        &self,
        questions: Vec<Question>,
        verdicts: &mut [Verdict],
        consistency: ConsistencyPreference,
    ) -> Result<(), OpenFgaError> {
        let mut granted: BTreeMap<(usize, usize), bool> = questions
            .iter()
            .map(|question| ((question.place, question.requirement), false))
            .collect();
        for chunk in questions.chunks(self.max_checks_per_batch) {
            let request = batch_request(&self.store_id, &self.model.id, chunk, consistency);
            let answers = self.batch_check(request).await?;

            let mut unanswered = 0;
            for question in chunk {
                let Some(result) = answers.get(&question.item.correlation_id) else {
                    unanswered += 1;
                    continue;
                };
                if !*result {
                    continue;
                }
                let place = question.place;
                granted.insert((place, question.requirement), true);
                // Written at once, so a grant reached before a later call fails stands.
                if granted
                    .range((place, 0)..=(place, usize::MAX))
                    .all(|(_, held)| *held)
                {
                    if let Some(verdict) = verdicts.get_mut(place) {
                        *verdict = Verdict::Allow;
                    }
                }
            }
            if unanswered > 0 {
                return Err(OpenFgaError::Incomplete {
                    questions: unanswered,
                });
            }
        }
        Ok(())
    }

    /// One call, retried while the failure is the transport's.
    async fn batch_check(
        &self,
        request: BatchCheckRequest,
    ) -> Result<BTreeMap<String, bool>, OpenFgaError> {
        let response = self
            .with_transport_retry(|mut client| {
                let request = request.clone();
                async move { client.batch_check(request).await }
            })
            .await?;
        let mut out = BTreeMap::new();
        for (correlation, result) in response.result {
            // An error on one question is not an answer to it, so it is left
            // out and reported as unanswered rather than read as a refusal.
            let Some(CheckResult::Allowed(allowed)) = result.check_result else {
                continue;
            };
            out.insert(correlation, allowed);
        }
        Ok(out)
    }

    /// One call to the store through `call`, retried while its failure is the
    /// transport's and at most as often as configured.
    async fn with_transport_retry<R, F, Fut>(&self, mut call: F) -> Result<R, OpenFgaError>
    where
        F: FnMut(OpenFgaServiceClient<T>) -> Fut,
        Fut: core::future::Future<
            Output = Result<openfga_client::tonic::Response<R>, openfga_client::tonic::Status>,
        >,
    {
        let mut attempts = 0;
        loop {
            attempts += 1;
            match call(self.client.clone()).await {
                Ok(response) => return Ok(response.into_inner()),
                Err(status) if OpenFgaError::is_transport(status.code()) => {
                    if attempts > self.connect_retries {
                        return Err(OpenFgaError::Transport {
                            attempts,
                            message: status.message().to_string(),
                        });
                    }
                }
                Err(status) => {
                    return Err(OpenFgaError::Rejected {
                        message: status.message().to_string(),
                    })
                }
            }
        }
    }

    /// Every question one relation on `object` raises for `watchers`, each the
    /// watcher's only requirement.
    fn questions(
        &self,
        object: &str,
        relation: &str,
        watchers: &[W],
        contextual: &[TupleKey],
    ) -> Vec<Question> {
        let target = Target {
            object,
            relation,
            contextual,
        };
        let mut values = RequestValues::new();
        let mut questions = Vec::new();
        for (place, watcher) in watchers.iter().enumerate() {
            let context = context_for(self.shapes.required_parameters(), watcher, &mut values);
            self.push_questions(
                &mut questions,
                (place, 0),
                watcher,
                &target,
                context.as_ref(),
            );
        }
        questions
    }

    /// The questions asking `target` for `watcher`, answering the requirement
    /// `key` names, one per name the watcher is known by.
    fn push_questions(
        &self,
        out: &mut Vec<Question>,
        (place, requirement): (usize, usize),
        watcher: &W,
        target: &Target<'_>,
        context: Option<&Struct>,
    ) {
        // The role the request acts as travels with each question, stated only
        // where the model admits it.
        let role = watcher.acting_role();
        // A requirement met by any of several relations already holds questions,
        // and they are contiguous, so numbering continues after them.
        let asked = out
            .iter()
            .rev()
            .take_while(|held| (held.place, held.requirement) == (place, requirement))
            .count();
        // A watcher may authenticate as several names, and any of them
        // granting grants the watcher, so each is its own question.
        for (nth, name) in (asked..).zip(watcher.subjects()) {
            let user = name.into_owned();
            let mut tuple_keys = Vec::new();
            if !target.contextual.is_empty() {
                tuple_keys.extend_from_slice(target.contextual);
            }
            if let Some(role) = role {
                if let Some(object) = self.shapes.acting_object(role) {
                    // The fact names the role's usage object, and the model
                    // states which subject may stand for it.
                    if self.model.admits(object, &user) {
                        tuple_keys.push(TupleKey {
                            user: user.clone(),
                            relation: ROLE_USAGE.to_string(),
                            object: object.to_string(),
                            condition: None,
                        });
                    }
                }
            }
            out.push(Question {
                place,
                requirement,
                item: BatchCheckItem {
                    tuple_key: Some(CheckRequestTupleKey {
                        user,
                        relation: target.relation.to_string(),
                        object: target.object.to_string(),
                    }),
                    contextual_tuples: (!tuple_keys.is_empty())
                        .then_some(ContextualTupleKeys { tuple_keys }),
                    context: context.cloned(),
                    correlation_id: alloc::format!("w{place}r{requirement}n{nth}"),
                },
            });
        }
    }

    /// The relations `answer` asks on its gate, each once, for a statement
    /// touching `touched(command)` of `table` with each command it carries, or
    /// [`None`] where a command has no column set or a column is not in `table`.
    fn gate_relations<'s, 'c>(
        &'s self,
        table: TableId,
        answer: &'s ColumnAnswer,
        touched: impl Fn(ColumnCommand) -> Option<&'c [ColumnId]>,
    ) -> Option<BTreeSet<&'s RelationName>> {
        let mut relations = BTreeSet::new();
        for command in &answer.commands {
            relations.extend(self.shapes.column_relations(
                table,
                command,
                touched(command.command)?,
            )?);
        }
        Some(relations)
    }

    /// Every question a read of `row` raises for `watchers`, under the plan
    /// the model gives its table as `narrow` leaves it.
    fn read_asked<'s, R>(
        &'s self,
        row: &R,
        watchers: &[W],
        narrow: impl FnOnce(ReadPlan<'s>) -> ReadPlan<'s>,
    ) -> Result<Vec<Question>, OpenFgaError>
    where
        R: RowView + ?Sized,
    {
        match self.read_plan(row.table_id())? {
            // Nobody is granted, and the caller pre-filled a denial for every
            // watcher, so there is nothing to ask and nothing to write.
            Asked::Refused => Ok(Vec::new()),
            Asked::Ask(plan) => self.read_questions(row, &narrow(plan), watchers),
        }
    }

    /// Every question a read of `row` raises for `watchers` under `plan`.
    fn read_questions<R>(
        &self,
        row: &R,
        plan: &ReadPlan<'_>,
        watchers: &[W],
    ) -> Result<Vec<Question>, OpenFgaError>
    where
        R: RowView + ?Sized,
    {
        let unanswered = || OpenFgaError::StatementNotAnswered {
            statement: ActionStatement::Select,
        };
        let table = row.table_id();
        let object = plan.rows.map(|_| self.object_of(row)).transpose()?;
        // What a watcher naming no columns reads, built once per row.
        let every: Vec<ColumnId> = match plan.columns {
            Some(_) => {
                let arity = catalog_helpers::table_arity(self.shapes.catalog(), table)
                    .map_err(|_| unanswered())?;
                (0..arity)
                    .map(ColumnId::try_from)
                    .collect::<Result<_, _>>()
                    .map_err(|_| unanswered())?
            }
            None => Vec::new(),
        };
        let mut values = RequestValues::new();
        let mut questions = Vec::new();
        for (place, watcher) in watchers.iter().enumerate() {
            let context = context_for(self.shapes.required_parameters(), watcher, &mut values);
            let mut requirement = 0;
            if let (Some(relation), Some(object)) = (plan.rows, object.as_deref()) {
                let target = Target {
                    object,
                    relation: relation.as_str(),
                    contextual: &[],
                };
                self.push_questions(
                    &mut questions,
                    (place, 0),
                    watcher,
                    &target,
                    context.as_ref(),
                );
                requirement += 1;
            }
            let Some(columns) = plan.columns else {
                continue;
            };
            let read = watcher.columns_read(table).unwrap_or(&every);
            // A read of no column passes on any column's grant, so its relations
            // share one requirement, and any of them granting satisfies it.
            let any = read.is_empty();
            let relations: BTreeSet<&RelationName> = if any {
                columns
                    .commands
                    .iter()
                    .filter(|command| command.command == ColumnCommand::Select)
                    .flat_map(|command| command.columns.values().chain([&command.on_table]))
                    .collect()
            } else {
                self.gate_relations(table, columns, |command| {
                    (command == ColumnCommand::Select).then_some(read)
                })
                .ok_or_else(unanswered)?
            };
            for relation in relations {
                let target = Target {
                    object: &columns.gate,
                    relation: relation.as_str(),
                    contextual: &[],
                };
                self.push_questions(
                    &mut questions,
                    (place, requirement),
                    watcher,
                    &target,
                    context.as_ref(),
                );
                if !any {
                    requirement += 1;
                }
            }
        }
        Ok(questions)
    }

    /// The questions `write` raises, one group per rule that has to grant, or
    /// [`Asked::Refused`] where the model grants nobody and nothing is worth
    /// asking.
    ///
    /// A replacement is two rules across two versions. The one choosing which
    /// rows may be touched reads the stored row. The one admitting the result
    /// reads a row the store has never seen, on the type the model judges such
    /// rows on, so that group carries the facts the new row states. Where some
    /// acting role holds a command on some columns only, the columns the write
    /// touches are one more group.
    fn write_plan<R>(
        &self,
        write: RowWrite<'_, R>,
        watcher: &W,
    ) -> Result<Asked<Vec<Vec<Question>>>, OpenFgaError>
    where
        R: RowView + ?Sized,
    {
        let statement = statement_of(&write);
        let table = table_of(&write);
        let answer = self
            .shapes
            .answer(table, statement)
            .ok_or(OpenFgaError::StatementNotAnswered { statement })?;
        let unanswered = || OpenFgaError::StatementNotAnswered { statement };
        let (judges, columns): (&[ActionJudgement], _) = match answer {
            // The model grants every acting role without a row or request
            // condition, so there is nothing to ask and no group has to grant.
            ActionAnswer::Unrestricted => return Ok(Asked::Ask(Vec::new())),
            // The model grants nobody, so the write is refused without asking.
            ActionAnswer::Denied => return Ok(Asked::Refused),
            ActionAnswer::Judged(judges) if judges.is_empty().not() => (judges, None),
            ActionAnswer::ByColumn(columns) => match &*columns.rows {
                ActionAnswer::Unrestricted => (&[], Some(columns)),
                ActionAnswer::Judged(judges) if judges.is_empty().not() => (judges, Some(columns)),
                _ => return Err(unanswered()),
            },
            // One relation fusing both versions cannot be asked against either
            // image: judging the check clause on the row as it is grants a
            // change that clause was written to refuse.
            _ => return Err(unanswered()),
        };

        let only = core::slice::from_ref(watcher);
        let mut plan = Vec::with_capacity(judges.len());
        for judge in judges {
            let row = image_of(&write, judge.version).ok_or_else(unanswered)?;
            let relation = judge.relation.as_str();
            plan.push(match judge.version {
                RowVersion::Resulting => {
                    let (object, contextual) = self.resulting_check(row, &judge.type_name)?;
                    self.questions(&object, relation, only, &contextual)
                }
                _ => self.questions(&self.object_of(row)?, relation, only, &[]),
            });
        }
        if let Some(columns) = columns {
            let relations = self
                .gate_relations(table, columns, |command| {
                    Some(match command {
                        ColumnCommand::Select => write.read(),
                        ColumnCommand::Insert | ColumnCommand::Update => write.assigned(),
                    })
                })
                .ok_or_else(unanswered)?;
            // A write touching no column with a column-only grant asks nothing more.
            if relations.is_empty() {
                return Ok(Asked::Ask(plan));
            }
            let context = context_for(
                self.shapes.required_parameters(),
                watcher,
                &mut RequestValues::new(),
            );
            let mut questions = Vec::new();
            for (requirement, relation) in relations.into_iter().enumerate() {
                let target = Target {
                    object: &columns.gate,
                    relation: relation.as_str(),
                    contextual: &[],
                };
                self.push_questions(
                    &mut questions,
                    (0, requirement),
                    watcher,
                    &target,
                    context.as_ref(),
                );
            }
            // Kept even when the watcher has no name to ask with, so the group refuses.
            plan.push(questions);
        }
        Ok(Asked::Ask(plan))
    }

    /// What answers a read of `table`, as the model reports it, or
    /// [`Asked::Refused`] where the model grants nobody.
    ///
    /// A read judges the existing row against one relation, and the columns it
    /// reads where some acting role reads some columns only.
    ///
    /// # Errors
    ///
    /// [`OpenFgaError::RowCannotBeNamed`] when the model names no row type, and
    /// [`OpenFgaError::StatementNotAnswered`] when it reports no single
    /// existing-row relation to ask.
    fn read_plan(&self, table: TableId) -> Result<Asked<ReadPlan<'_>>, OpenFgaError> {
        fn existing(judges: &[ActionJudgement]) -> Option<&RelationName> {
            match judges {
                [judge] if judge.version == RowVersion::Existing => Some(&judge.relation),
                _ => None,
            }
        }
        if self.shapes.naming(table).is_none() {
            return Err(OpenFgaError::RowCannotBeNamed);
        }
        let statement = ActionStatement::Select;
        let unanswered = || OpenFgaError::StatementNotAnswered { statement };
        match self
            .shapes
            .answer(table, statement)
            .ok_or_else(unanswered)?
        {
            // The model grants nobody, so the read is refused without asking.
            ActionAnswer::Denied => Ok(Asked::Refused),
            ActionAnswer::Judged(judges) => Ok(Asked::Ask(ReadPlan {
                rows: Some(existing(judges).ok_or_else(unanswered)?),
                columns: None,
            })),
            ActionAnswer::ByColumn(columns) => Ok(Asked::Ask(ReadPlan {
                rows: match &*columns.rows {
                    ActionAnswer::Unrestricted => None,
                    ActionAnswer::Judged(judges) => Some(existing(judges).ok_or_else(unanswered)?),
                    _ => return Err(unanswered()),
                },
                columns: Some(columns),
            })),
            // An unrestricted table has nothing to ask, and this path exists to
            // ask, so the caller answers it locally or not at all.
            _ => Err(unanswered()),
        }
    }

    /// The object a check about `row`, the row a write produces, asks on
    /// `type_name`, and the facts that row states as tuples the check carries.
    ///
    /// The stored row's object holds the stored row's facts, so asking there
    /// would read both versions at once. Nothing stores the type a written row
    /// is judged on, which reaches the stored row only through the link the
    /// check carries.
    fn resulting_check<R>(
        &self,
        row: &R,
        type_name: &TypeName,
    ) -> Result<(String, Vec<TupleKey>), OpenFgaError>
    where
        R: RowView + ?Sized,
    {
        let resulting = self
            .shapes
            .resulting_row(row.table_id())
            .filter(|resulting| resulting.type_name == *type_name)
            .ok_or(OpenFgaError::RowCannotBeNamed)?;
        let catalog = self.shapes.catalog();
        let object = resulting
            .object(&crate::visibility::records::row_values(row, catalog))
            .ok()
            .flatten()
            .ok_or(OpenFgaError::RowCannotBeNamed)?;
        let contextual = crate::visibility::records::resulting_records(resulting, row, catalog)
            .map_err(OpenFgaError::ResultingRowUnreadable)?
            .into_iter()
            .map(|record| TupleKey {
                condition: record.context.as_ref().map(condition_of),
                user: record.subject,
                relation: record.relation.to_string(),
                object: record.object,
            })
            .collect();
        Ok((object, contextual))
    }
}

/// OpenFGA's own default limit on tuples per write.
///
/// Server configuration again, and again not reported by any call, so the
/// default matches the server's and a difference larger than one write is split.
const MAX_TUPLES_PER_WRITE: usize = 100;

/// Whether a difference's two halves can travel in one call.
///
/// Two conditions, and the second is not a size. The server's tuple key is the
/// subject, the relation and the object, and a conditional tuple's context is
/// not part of it, so a change that moves only a context states one key on both
/// sides. A call carrying a key twice is refused outright, whatever the sizes,
/// and the held-key arm rls2fga models as a condition over the wildcard reaches
/// this on the most ordinary event there is: an owner change, where every owner
/// shares the subject `user:*`.
///
/// Scanning is quadratic and guarded by the size test, so it runs only over
/// lists already known to be small, and it allocates nothing.
fn fits_one_call(writes: &[TupleKey], deletes: &[TupleKeyWithoutCondition]) -> bool {
    writes.len() + deletes.len() <= MAX_TUPLES_PER_WRITE
        && !deletes.iter().any(|delete| {
            writes.iter().any(|write| {
                write.user == delete.user
                    && write.relation == delete.relation
                    && write.object == delete.object
            })
        })
}

impl<DB, T, W, B> OpenFgaPolicy<DB, T, W, B>
where
    DB: DatabaseLike + Send + Sync,
    T: GrpcService<Body> + Clone + Send + Sync + 'static,
    T::Error: Into<StdError>,
    T::ResponseBody: openfga_client::tonic::codegen::Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as openfga_client::tonic::codegen::Body>::Error: Into<StdError> + Send,
    T::Future: Send,
    W: Subject + Send + Sync,
    B: Backend,
{
    /// Write what one changed row moved.
    ///
    /// Only subql sees both the change stream and the questions, so only subql
    /// can order a write against the question that reads it. A store written by
    /// one component and read by another has no ordering between them, and a
    /// question landing in the gap answers from facts that have already moved.
    ///
    /// A difference that fits one call is applied atomically, so a row changing
    /// hands never has a moment where both subjects hold it. One too large for a
    /// single call, or one stating a key on both sides, cannot be, and then
    /// removals go first, which is the fail-closed order.
    ///
    /// The [`Requeries`](crate::visibility::store::Requeries) handed back
    /// beside the difference are **not** covered here. Those are the facts
    /// no single row settles, and running their SQL belongs to the caller,
    /// which then hands the rows back through
    /// [`reconcile_records`](Self::reconcile_records).
    ///
    /// # Errors
    ///
    /// [`OpenFgaError::Transport`] when the server could not be reached, and
    /// [`OpenFgaError::Rejected`] when it refused the write.
    pub async fn apply(&self, diff: &StoreDiff) -> Result<(), OpenFgaError> {
        let mut writes = Vec::with_capacity(diff.added.len());
        for record in &diff.added {
            writes.push(tuple_of(record));
        }
        let deletes: Vec<TupleKeyWithoutCondition> = diff
            .removed
            .iter()
            .map(|record| TupleKeyWithoutCondition {
                user: record.subject.clone(),
                relation: record.relation.clone().to_string(),
                object: record.object.clone(),
            })
            .collect();
        self.write_difference(writes, deletes).await
    }

    /// Replace what the store holds for the slice `requery` determines with
    /// `records`, which is what replaying it returned, and report what moved.
    ///
    /// The replay's result is the whole truth for its slice, so a stored fact
    /// in the slice the result no longer states is stale and is deleted, which
    /// is what [`write_records`](Self::write_records) can never do. This is
    /// where a caller puts what replaying a
    /// [`KeyedRequery`] returned, due before the
    /// event is delivered, exactly as the store module's contract says.
    ///
    /// The whole-store counterpart is
    /// [`reconcile_store`](Self::reconcile_store), authoritative over every
    /// region the translation owns at once.
    ///
    /// The read asks authoritatively whatever the configured read preference
    /// says, because it reads this policy's own writes: a replica missing the
    /// newest one would resurrect what was just deleted.
    ///
    /// # Errors
    ///
    /// As [`apply`](Self::apply), and
    /// [`OpenFgaError::SliceCannotBeNamed`] when the replayed key cannot name
    /// the slice, or a record lies outside it, which means the query and its
    /// declaration disagree and nothing here can say which one is right.
    pub async fn reconcile_records(
        &self,
        requery: &KeyedRequery<'_, B>,
        records: &[Record],
    ) -> Result<Reconciled, OpenFgaError> {
        let scope = requery.query.scope();
        let mut rendered = Vec::with_capacity(requery.key.len());
        for value in &requery.key {
            let Some(text) = render_text(value) else {
                return Err(OpenFgaError::SliceCannotBeNamed {
                    message: "a bound key value has no text form".to_string(),
                });
            };
            rendered.push(text);
        }
        let slice = scope
            .rendered_key(&rendered.iter().map(String::as_str).collect::<Vec<_>>())
            .map_err(|error| OpenFgaError::SliceCannotBeNamed {
                message: error.to_string(),
            })?;
        for record in records {
            if !in_slice(scope, &slice, record) {
                return Err(OpenFgaError::SliceCannotBeNamed {
                    message: alloc::format!(
                        "the replayed record ({}, {}, {}) lies outside the slice {slice}",
                        record.subject,
                        record.relation,
                        record.object
                    ),
                });
            }
        }

        let mut stored: BTreeMap<Triple, Option<RelationshipCondition>> = BTreeMap::new();
        for tuple in self.read_slice(scope, &slice).await? {
            // An object slice reads every relation on the object, and the ones
            // outside the declared set are other shapes' facts.
            if let ReplayScope::Object { relations, .. } = scope {
                if !relations.iter().any(|known| *known == tuple.relation) {
                    continue;
                }
            }
            stored.insert(
                (
                    tuple.user.clone(),
                    tuple.relation.clone(),
                    tuple.object.clone(),
                ),
                tuple.condition,
            );
        }
        let moved = difference(&stored, records.iter());
        self.send(&moved).await?;
        Ok(moved)
    }

    /// Replace what the store holds in one group's region with the union of
    /// every member's replay, and report what moved.
    ///
    /// One authoritative operation per region, add and remove. Every member is
    /// run before anything is deleted, because a fact one member stopped
    /// returning may be a fact another still states, and the union is the only
    /// thing that is the whole truth for the region.
    ///
    /// The store is read once for the whole pass and filtered in memory.
    /// `Read` takes a user or an object id and nothing else, so a region is
    /// not a filter the server accepts, and one unfiltered pass shared by
    /// every group beats one per group. Sharing it is sound because groups are
    /// closed over region overlap, so no group's writes fall in another's
    /// region.
    ///
    /// A load runs every group through
    /// [`reconcile_store`](Self::reconcile_store) and an event runs the ones it
    /// obliged through this, which is the same reconcile, so the load heals
    /// whatever drifted.
    ///
    /// # A failure part way through a pass keeps what it already wrote
    ///
    /// Groups are reconciled one after another, and each one's difference is
    /// sent before the next is read. An error therefore leaves the groups
    /// before it applied and the rest untouched, which is worth stating rather
    /// than leaving a caller to assume either all or nothing. Retrying the
    /// whole pass is safe: every group's reconcile is authoritative over its
    /// own region, so re-running one that already succeeded sends no writes.
    ///
    /// # Errors
    ///
    /// [`ReconcileError::Replay`] carrying the caller's own error when a
    /// member's query could not be run, [`ReconcileError::OutOfRegion`] when
    /// a replay returned a fact outside the region its group declared,
    /// [`ReconcileError::Contradiction`] when two members state one fact
    /// under different conditions, and [`ReconcileError::Store`] as
    /// [`apply`](Self::apply). Only the last of the four is worth retrying
    /// unchanged, and the first three are raised before anything is written
    /// for the group that caused them.
    pub async fn materialise<'a, R>(
        &self,
        groups: impl IntoIterator<Item = &'a Materialisation> + Send,
        replayer: &R,
    ) -> Result<Vec<Reconciled>, ReconcileError<R::Error>>
    where
        R: Replayer + Sync,
    {
        // One pass may name a group once per table of it the event touched.
        let mut pass: Vec<&Materialisation> = Vec::new();
        for group in groups {
            if !pass.iter().any(|seen| seen.region() == group.region()) {
                pass.push(group);
            }
        }
        if pass.is_empty() {
            return Ok(Vec::new());
        }

        let held = self.read_every_tuple().await?;
        let stored =
            RegionIndex::new(pass.iter().map(|group| group.region()).collect()).stored(&held);
        let mut reports = Vec::with_capacity(pass.len());
        for (group, stored) in pass.into_iter().zip(&stored) {
            let moved = group_difference(group, replayer, stored).await?;
            self.send(&moved).await?;
            reports.push(moved);
        }
        Ok(reports)
    }

    /// Make the store state exactly what `records` and `replayer` state, over
    /// every region the translation owns, and report what moved.
    ///
    /// `records` is the whole load, every row every tuple query returned, not
    /// the keyed ones alone. A region is authoritative over every fact it
    /// states, so a row the load stopped returning withdraws a fact, and a
    /// caller handing over a subset withdraws the facts of the shapes it left
    /// out.
    ///
    /// Both authorities are reconciled. Every region of
    /// [`Shapes::load_regions`](Shapes::load_regions) becomes what the records
    /// lying in it state, which is the row-settled and keyed shapes, and every
    /// [`Shapes::materialisations`](Shapes::materialisations) region becomes
    /// the union of its members' replays. These are the operations the change
    /// path runs per event, which is what makes a boot heal whatever drifted
    /// while it was down.
    ///
    /// Facts outside every region the translation declares are left alone, so
    /// a store shared with another writer keeps its own facts, and so does a
    /// constant or a shape named by
    /// [`Shapes::uncovered`](Shapes::uncovered), neither of which this call
    /// may place.
    ///
    /// # One read is enough because the regions are disjoint
    ///
    /// `Read` filters by a user or an object id and nothing narrower, so the
    /// whole store is read once and every region is filtered out of that in
    /// memory. Every difference comes from that one read, and it stays right
    /// while the earlier regions' writes go out, because no region of
    /// [`Shapes::load_regions`](Shapes::load_regions) overlaps another or any
    /// group's. Overlap is what gathers producers into a group, so no write
    /// lands where another region's difference reads.
    ///
    /// # Nothing is written until every truth is known
    ///
    /// Every replay runs and every difference is computed before the first
    /// write, so a query that fails or one fact stated under two conditions
    /// stops the pass with the store untouched. The sends then go region by
    /// region, and a transport failure leaves the regions before it applied.
    /// Retrying the whole call is safe, since each region's reconcile is
    /// authoritative over its own region and re-running one that succeeded
    /// sends nothing.
    ///
    /// A store already equal to the load costs the read and sends no writes.
    /// The read and the load are each bucketed by region in one pass, so the
    /// sweep grows with the store and the load rather than with their product
    /// over the regions.
    ///
    /// # This is not the loader
    ///
    /// Nothing outside the named regions is written, so a translation whose
    /// every producer is refused makes this a read that changes nothing, and a
    /// constant outside every region is never written here. A boot writes the
    /// load through [`write_records`](Self::write_records) and then reconciles
    /// it here.
    ///
    /// # Errors
    ///
    /// [`ReconcileError::Replay`] carrying the caller's own error when a
    /// member's query could not be run, [`ReconcileError::OutOfRegion`] when a
    /// replay returned a fact outside the region its group declared,
    /// [`ReconcileError::Contradiction`] when one fact is stated under two
    /// conditions, and [`ReconcileError::Store`] as [`apply`](Self::apply).
    /// The first three are raised before the first write.
    pub async fn reconcile_store<R>(
        &self,
        records: &[Record],
        replayer: &R,
    ) -> Result<Vec<Reconciled>, ReconcileError<R::Error>>
    where
        R: Replayer + Sync,
    {
        let held = self.read_every_tuple().await?;
        let load = self.shapes.load_regions();
        let groups = self.shapes.materialisations();
        let index = RegionIndex::new(
            load.iter()
                .chain(groups.iter().map(Materialisation::region))
                .collect(),
        );
        let stored = index.stored(&held);
        let mut truths: Vec<Vec<&Record>> = alloc::vec![Vec::new(); load.len()];
        for record in records {
            // A record in a group's region is the group's replay's to state.
            if let Some(truth) = index
                .holding(&record.object, record.relation.as_str(), &record.subject)
                .and_then(|position| truths.get_mut(position))
            {
                truth.push(record);
            }
        }

        let mut pass: Vec<Reconciled> = Vec::new();
        for (truth, stored) in truths.iter().zip(&stored) {
            if let Some(fact) = contradiction(truth.iter().copied()) {
                return Err(ReconcileError::Contradiction(fact));
            }
            let moved = difference(stored, truth.iter().copied());
            if moved.is_empty().not() {
                pass.push(moved);
            }
        }
        for (group, stored) in groups.iter().zip(&stored[load.len()..]) {
            let moved = group_difference(group, replayer, stored).await?;
            if moved.is_empty().not() {
                pass.push(moved);
            }
        }
        for moved in &pass {
            self.send(moved).await?;
        }
        Ok(pass)
    }

    /// Send one reconciliation's difference.
    ///
    /// A context that moved is a delete and a write of the same key, which
    /// `write_difference` already refuses to send as one call and orders
    /// removals first.
    async fn send(&self, moved: &Reconciled) -> Result<(), OpenFgaError> {
        let deletes: Vec<TupleKeyWithoutCondition> = moved
            .removed
            .iter()
            .map(|fact| TupleKeyWithoutCondition {
                user: fact.subject.clone(),
                relation: fact.relation.clone(),
                object: fact.object.clone(),
            })
            .collect();
        let writes: Vec<TupleKey> = moved.added.iter().map(tuple_of).collect();
        self.write_difference(writes, deletes).await
    }

    /// Every tuple the store holds, read page by page.
    ///
    /// Unfiltered because `Read` accepts a non-empty user or a non-empty
    /// object id and nothing else, so a `(type, relation)` region cannot be
    /// asked for.
    async fn read_every_tuple(&self) -> Result<Vec<TupleKey>, OpenFgaError> {
        self.read_all(None).await
    }

    /// Every tuple the store holds in `slice`, read page by page.
    async fn read_slice(
        &self,
        scope: &ReplayScope,
        slice: &str,
    ) -> Result<Vec<TupleKey>, OpenFgaError> {
        let filter = match scope {
            ReplayScope::Object { .. } => ReadRequestTupleKey {
                user: String::new(),
                relation: String::new(),
                object: slice.to_string(),
            },
            ReplayScope::Subject {
                relation,
                object_type,
                ..
            } => ReadRequestTupleKey {
                user: slice.to_string(),
                relation: relation.as_str().to_string(),
                object: alloc::format!("{object_type}:"),
            },
        };
        self.read_all(Some(filter)).await
    }

    /// Every tuple `filter` selects, or the whole store for `None`, read page
    /// by page.
    ///
    /// Authoritative regardless of the configured read preference, since
    /// every caller builds a write from what it reads.
    async fn read_all(
        &self,
        filter: Option<ReadRequestTupleKey>,
    ) -> Result<Vec<TupleKey>, OpenFgaError> {
        let mut out = Vec::new();
        let mut continuation_token = String::new();
        loop {
            let request = ReadRequest {
                store_id: self.store_id.clone(),
                tuple_key: filter.clone(),
                page_size: None,
                continuation_token: core::mem::take(&mut continuation_token),
                // Discriminant extraction: the generated field is a bare `i32`.
                consistency: ConsistencyPreference::HigherConsistency as i32,
            };
            let response = self
                .with_transport_retry(|mut client| {
                    let request = request.clone();
                    async move { client.read(request).await }
                })
                .await?;
            out.extend(response.tuples.into_iter().filter_map(|tuple| tuple.key));
            if response.continuation_token.is_empty() {
                return Ok(out);
            }
            continuation_token = response.continuation_token;
        }
    }

    /// Apply `writes` and `deletes` as [`apply`](Self::apply) documents:
    /// atomically when the server accepts one call, and removals first
    /// otherwise, which is the fail-closed order.
    async fn write_difference(
        &self,
        writes: Vec<TupleKey>,
        deletes: Vec<TupleKeyWithoutCondition>,
    ) -> Result<(), OpenFgaError> {
        // One call whenever the server accepts one, because it applies a write
        // atomically: a row changing hands then has no moment where both the old
        // and the new subject hold it, and none where neither does.
        if fits_one_call(&writes, &deletes) {
            return self
                .write(
                    (!writes.is_empty()).then(|| WriteRequestWrites {
                        tuple_keys: writes,
                        on_duplicate: "ignore".to_owned(),
                    }),
                    (!deletes.is_empty()).then(|| WriteRequestDeletes {
                        tuple_keys: deletes,
                        on_missing: "ignore".to_owned(),
                    }),
                )
                .await;
        }

        // Not sendable as one call, so the atomicity is gone and the order is
        // what is left to choose. Removals go first: between the calls the row
        // then reaches nobody rather than everybody, and a client told too late
        // that it may see a row loses nothing it was entitled to. Splitting only
        // the colliding key and keeping the rest atomic was rejected for that
        // reason: it leaves the subject losing the row holding it through its
        // other, uncollided facts for the length of the gap.
        for chunk in deletes.chunks(MAX_TUPLES_PER_WRITE) {
            self.write(
                None,
                Some(WriteRequestDeletes {
                    tuple_keys: chunk.to_vec(),
                    on_missing: "ignore".to_owned(),
                }),
            )
            .await?;
        }
        for chunk in writes.chunks(MAX_TUPLES_PER_WRITE) {
            self.write(
                Some(WriteRequestWrites {
                    tuple_keys: chunk.to_vec(),
                    on_duplicate: "ignore".to_owned(),
                }),
                None,
            )
            .await?;
        }
        Ok(())
    }

    /// Write `records` as tuples, splitting them across calls the server accepts.
    ///
    /// It only ever writes, so a load that has to take out what the database
    /// stopped stating goes through [`reconcile_store`](Self::reconcile_store),
    /// and what a replayed [`KeyedRequery`] returned goes through
    /// [`reconcile_records`](Self::reconcile_records).
    ///
    /// # Errors
    ///
    /// As [`apply`](Self::apply).
    pub async fn write_records(&self, records: &[Record]) -> Result<(), OpenFgaError> {
        for chunk in records.chunks(MAX_TUPLES_PER_WRITE) {
            let mut tuple_keys = Vec::with_capacity(chunk.len());
            for record in chunk {
                tuple_keys.push(tuple_of(record));
            }
            self.write(
                Some(WriteRequestWrites {
                    tuple_keys,
                    on_duplicate: "ignore".to_owned(),
                }),
                None,
            )
            .await?;
        }
        Ok(())
    }

    async fn write(
        &self,
        writes: Option<WriteRequestWrites>,
        deletes: Option<WriteRequestDeletes>,
    ) -> Result<(), OpenFgaError> {
        if writes.as_ref().is_none_or(|w| w.tuple_keys.is_empty())
            && deletes.as_ref().is_none_or(|d| d.tuple_keys.is_empty())
        {
            return Ok(());
        }
        let request = WriteRequest {
            store_id: self.store_id.clone(),
            writes,
            deletes,
            authorization_model_id: self.model.id.clone(),
        };
        self.with_transport_retry(|mut client| {
            let request = request.clone();
            async move { client.write(request).await }
        })
        .await?;
        Ok(())
    }
}

/// Why an authoritative reconcile could not be carried out.
///
/// Four causes, kept apart because only one of them is worth retrying, since a
/// store that could not be reached may work on the next attempt while a replay
/// that returned the wrong facts returns them again for ever.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ReconcileError<E> {
    /// A member's query could not be run.
    #[error("replaying a group member failed: {0}")]
    Replay(E),
    /// A replay returned a fact outside the region its group declared, so the
    /// query and the declaration disagree and nothing here can say which is
    /// right.
    #[error("a replayed fact lies outside its group's region: {0}")]
    OutOfRegion(String),
    /// One fact stated under two conditions, by two group members or by two
    /// rows of one load, so nothing here can say which of them is the grant.
    /// A tuple carries one condition, and collapsing to either would hand
    /// somebody access on terms a producer did not state.
    #[error("{0} is stated under two different conditions")]
    Contradiction(String),
    /// The store could not be read or written, which is the retryable one.
    #[error(transparent)]
    Store(#[from] OpenFgaError),
}

/// What one region's stored facts have to become for `records` to be its whole
/// truth.
///
/// The report and the sent difference come from one filtering each, so the two
/// cannot disagree about what moved. Both take the first record naming a
/// triple: one fact stated by two members collapses, and the two filters agree
/// about which of them they collapsed to. Reading the last here and the first
/// below would delete a tuple and write nothing in its place.
fn difference<'r>(
    stored: &BTreeMap<Triple, Option<RelationshipCondition>>,
    records: impl Iterator<Item = &'r Record> + Clone,
) -> Reconciled {
    let mut desired: BTreeMap<Triple, Option<RelationshipCondition>> = BTreeMap::new();
    for record in records.clone() {
        desired
            .entry(triple_of(record))
            .or_insert_with(|| record.context.as_ref().map(condition_of));
    }
    let removed: Vec<WithdrawnFact> = stored
        .iter()
        .filter(|(key, condition)| desired.get(*key) != Some(condition))
        .map(|((subject, relation, object), condition)| WithdrawnFact {
            subject: subject.clone(),
            relation: relation.clone(),
            object: object.clone(),
            context: condition.as_ref().and_then(context_of),
        })
        .collect();
    let mut added = Vec::new();
    let mut taken = alloc::collections::BTreeSet::new();
    for record in records {
        let key = triple_of(record);
        if !taken.insert(key.clone()) {
            continue;
        }
        if stored.get(&key) != Some(&record.context.as_ref().map(condition_of)) {
            added.push(record.clone());
        }
    }
    Reconciled { added, removed }
}

/// The first fact two records state under different conditions, spelled for a
/// report.
///
/// One fact stated twice identically is a duplicate and collapses. One stated
/// twice with different conditions is a contradiction between its producers,
/// because the tuple can carry one condition and nothing here can say which of
/// them is the grant. Collapsing to either would hand somebody access on terms
/// a producer did not state.
fn contradiction<'r>(records: impl IntoIterator<Item = &'r Record>) -> Option<String> {
    let mut seen: BTreeMap<Triple, Option<RelationshipCondition>> = BTreeMap::new();
    for record in records {
        let condition = record.context.as_ref().map(condition_of);
        let key = triple_of(record);
        match seen.get(&key) {
            Some(held) if *held != condition => {
                return Some(alloc::format!(
                    "({}, {}, {})",
                    record.subject,
                    record.relation,
                    record.object
                ))
            }
            Some(_) => {}
            None => {
                seen.insert(key, condition);
            }
        }
    }
    None
}

/// The stored facts of each region, keyed as the server keys them.
type Stored = BTreeMap<Triple, Option<RelationshipCondition>>;

/// Regions indexed by the object type and relation of their parts, so the
/// region a fact lies in is one lookup rather than a scan of every region.
///
/// `Read` cannot filter by region, so the one store read holds every region's
/// facts, and each reconcile takes its own out of it here.
struct RegionIndex<'r> {
    regions: Vec<&'r Region>,
    by_part: BTreeMap<(&'r str, &'r str), Vec<usize>>,
}

impl<'r> RegionIndex<'r> {
    fn new(regions: Vec<&'r Region>) -> Self {
        let mut by_part: BTreeMap<(&str, &str), Vec<usize>> = BTreeMap::new();
        for (position, region) in regions.iter().enumerate() {
            for part in region.parts() {
                let slot = by_part
                    .entry((part.object_type(), part.relation().as_str()))
                    .or_default();
                if !slot.contains(&position) {
                    slot.push(position);
                }
            }
        }
        Self { regions, by_part }
    }

    /// Every region holding the fact, in index order.
    fn every_holding<'q>(
        &'q self,
        object: &'q str,
        relation: &'q str,
        subject: &'q str,
    ) -> impl Iterator<Item = usize> + 'q {
        object
            .split_once(':')
            .and_then(|(kind, _)| self.by_part.get(&(kind, relation)))
            .into_iter()
            .flatten()
            .copied()
            .filter(move |position| self.regions[*position].holds(object, relation, subject))
    }

    /// The first region holding the fact, which is the only one where the
    /// regions come from one index and so never overlap.
    fn holding(&self, object: &str, relation: &str, subject: &str) -> Option<usize> {
        self.every_holding(object, relation, subject).next()
    }

    /// What the store holds in each region, in index order.
    fn stored(&self, held: &[TupleKey]) -> Vec<Stored> {
        let mut out: Vec<Stored> = (0..self.regions.len()).map(|_| BTreeMap::new()).collect();
        for tuple in held {
            for position in self.every_holding(&tuple.object, &tuple.relation, &tuple.user) {
                out[position].insert(
                    (
                        tuple.user.clone(),
                        tuple.relation.clone(),
                        tuple.object.clone(),
                    ),
                    tuple.condition.clone(),
                );
            }
        }
        out
    }
}

/// What one group's replay states over what the store holds in its region,
/// decided before anything is sent.
///
/// Every member runs first, because a fact one member stopped returning may be
/// a fact another still states, and only the union is the whole truth for the
/// region.
async fn group_difference<R>(
    group: &Materialisation,
    replayer: &R,
    stored: &Stored,
) -> Result<Reconciled, ReconcileError<R::Error>>
where
    R: Replayer + Sync + ?Sized,
{
    let mut records = Vec::new();
    for member in group.members() {
        records.extend(
            replayer
                .replay(member)
                .await
                .map_err(ReconcileError::Replay)?,
        );
    }
    records.extend_from_slice(group.constants());
    for record in &records {
        if !group.region().holds_record(record) {
            return Err(ReconcileError::OutOfRegion(alloc::format!(
                "({}, {}, {})",
                record.subject,
                record.relation,
                record.object
            )));
        }
    }
    if let Some(fact) = contradiction(records.iter()) {
        return Err(ReconcileError::Contradiction(fact));
    }
    Ok(difference(stored, records.iter()))
}

/// What one authoritative reconcile moved.
///
/// `added` is in the differenced path's own currency, since those facts are
/// the caller's records. `removed` came back from the server, and a
/// [`Record`]'s relation is a name only `rls2fga` can mint (holding one is
/// proof its clamp and collision check ran), so what the store held reports
/// at the server's own spelling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reconciled {
    /// Facts the slice now states and the store did not hold.
    pub added: Vec<Record>,
    /// Facts the store held and the slice no longer states, deleted by this
    /// call.
    pub removed: Vec<WithdrawnFact>,
}

impl Reconciled {
    /// Whether the reconcile moved nothing.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty()
    }
}

/// One fact the store held and the reconciled slice no longer states.
///
/// The context the withdrawn tuple carried travels with it, in the currency an
/// added [`Record`] states its own in. A conditional grant names the wildcard
/// as its subject, so the triple alone says that somebody lost access without
/// saying who, and only the context names the bearer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WithdrawnFact {
    /// `type:key`, or `user:*` for a wildcard.
    pub subject: String,
    /// Relation name, as the server spells it.
    pub relation: String,
    /// `type:key`.
    pub object: String,
    /// The condition context the deleted tuple carried, and `None` for an
    /// unconditional one.
    ///
    /// Also `None` where the store spelled a value no context this policy
    /// writes can hold, since those render as the tuple SQL rendered them and
    /// nothing here may invent a rendering for anything else. A consumer
    /// reading `None` on a wildcard subject cannot name a bearer and has to
    /// tell everyone the shape reaches.
    pub context: Option<RecordContextValue>,
}

/// One tuple's identity to the server: subject, relation, object. A condition's
/// context is not part of it, so a context that moved compares as the same key
/// with a different value.
type Triple = (String, String, String);

/// The key `record` states, in the server's own terms.
fn triple_of(record: &Record) -> Triple {
    (
        record.subject.clone(),
        record.relation.clone().to_string(),
        record.object.clone(),
    )
}

/// Whether `record` lies in the slice `scope` names as `slice`.
fn in_slice(scope: &ReplayScope, slice: &str, record: &Record) -> bool {
    match scope {
        ReplayScope::Object { relations, .. } => {
            record.object == slice && relations.contains(&record.relation)
        }
        ReplayScope::Subject {
            relation,
            object_type,
            ..
        } => {
            record.subject == slice
                && record.relation == *relation
                && record
                    .object
                    .strip_prefix(object_type.as_str())
                    .is_some_and(|rest| rest.starts_with(':'))
        }
    }
}

/// One record as a tuple, carrying its condition when it has one.
///
/// Free rather than a method, and infallible, because the condition name travels
/// on the record. Looking it up by relation, which is what this did before, was a
/// second copy of something rls2fga already states.
fn tuple_of(record: &Record) -> TupleKey {
    TupleKey {
        user: record.subject.clone(),
        relation: record.relation.clone().to_string(),
        object: record.object.clone(),
        condition: record.context.as_ref().map(condition_of),
    }
}

/// The condition a record's context asks the server to complete.
fn condition_of(context: &RecordContextValue) -> RelationshipCondition {
    RelationshipCondition {
        name: context.condition.to_string(),
        context: Some(Struct {
            fields: context
                .values
                .iter()
                .map(|(key, value)| {
                    (
                        key.clone(),
                        ProstValue {
                            kind: Some(Kind::StringValue(value.clone())),
                        },
                    )
                })
                .collect(),
        }),
    }
}

/// What a stored condition states, read back into the currency a record's
/// context is written in, so a withdrawal and a grant compare directly.
///
/// `None` where a value is not a string or the name is not a valid condition
/// name, which no context this policy writes can be. A record renders its
/// values as the tuple SQL rendered them and the spelling is the identity
/// there, so a number read as `1` where the database rendered `1.00` would
/// name a bearer nothing granted.
fn context_of(condition: &RelationshipCondition) -> Option<RecordContextValue> {
    let mut values = BTreeMap::new();
    for (key, value) in condition.context.iter().flat_map(|struct_| &struct_.fields) {
        let Some(Kind::StringValue(text)) = &value.kind else {
            return None;
        };
        values.insert(key.clone(), text.clone());
    }
    Some(RecordContextValue {
        condition: ConditionName::try_from(condition.name.clone()).ok()?,
        values,
    })
}

impl<DB, T, W, B> VisibilityPolicy for OpenFgaPolicy<DB, T, W, B>
where
    DB: DatabaseLike + Send + Sync,
    T: GrpcService<Body> + Clone + Send + Sync + 'static,
    T::Error: Into<StdError>,
    T::ResponseBody: openfga_client::tonic::codegen::Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as openfga_client::tonic::codegen::Body>::Error: Into<StdError> + Send,
    T::Future: Send,
    W: Subject + Send + Sync,
    B: Backend,
{
    type Watcher = W;
    type Error = OpenFgaError;
    type Backend = B;

    fn may_see<R>(
        &self,
        row: &R,
        watchers: &[Self::Watcher],
        verdicts: &mut [Verdict],
    ) -> impl core::future::Future<Output = Result<(), Self::Error>> + Send
    where
        R: RowView<Backend = Self::Backend> + Sync + ?Sized,
    {
        let questions = self.read_asked(row, watchers, |plan| plan);
        let consistency = consistency_for(ActionStatement::Select, self.read_consistency);
        async move { self.ask(questions?, verdicts, consistency).await }
    }

    /// Asks only the column relations, where the model asks any. The row's
    /// relation is asked on the row's stored object, which holds the row as
    /// it stands now, so asked about the previous version of an update it
    /// would judge the current one.
    fn may_see_columns<R>(
        &self,
        row: &R,
        watchers: &[Self::Watcher],
        verdicts: &mut [Verdict],
    ) -> impl core::future::Future<Output = Result<(), Self::Error>> + Send
    where
        R: RowView<Backend = Self::Backend> + Sync + ?Sized,
    {
        let questions = self.read_asked(row, watchers, ReadPlan::columns_only);
        let consistency = consistency_for(ActionStatement::Select, self.read_consistency);
        async move { self.ask(questions?, verdicts, consistency).await }
    }

    fn may_write<R>(
        &self,
        write: RowWrite<'_, R>,
        watcher: &Self::Watcher,
    ) -> impl core::future::Future<Output = Result<Verdict, Self::Error>> + Send
    where
        R: RowView<Backend = Self::Backend> + Sync + ?Sized,
    {
        let statement = statement_of(&write);
        let consistency = consistency_for(statement, self.read_consistency);
        let plan = self.write_plan(write, watcher);
        async move {
            let groups = match plan? {
                Asked::Refused => return Ok(Verdict::Deny),
                Asked::Ask(groups) => groups,
            };
            // Every half must grant, so the first refusal is the answer and the
            // rest are never asked.
            for questions in groups {
                let mut verdict = [Verdict::Deny];
                self.ask(questions, &mut verdict, consistency).await?;
                if verdict[0] == Verdict::Deny {
                    return Ok(Verdict::Deny);
                }
            }
            Ok(Verdict::Allow)
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use alloc::borrow::Cow;
    use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
    use alloc::vec;
    use alloc::vec::Vec;

    use rls2fga::generator::well_known::WellKnownTypes;
    use rls2fga::translator::TranslatorBuilder;
    use rls2fga_types::ConfidenceLevel;
    use sql_traits::structs::{Deployment, SessionSetting, SettingValue};
    use sqlparser::ast::DataType;
    use sqlparser::dialect::PostgreSqlDialect;

    use super::{
        batch_request, condition_of, consistency_for, context_for, difference, fits_one_call,
        triple_of, tuple_of, usable_index, ActionAnswer, ActionStatement, Asked, BatchCheckItem,
        BatchCheckRequest, CheckRequestTupleKey, ColumnAnswer, ColumnCommand, ConditionName,
        ConsistencyPreference, Kind, OpenFgaError, OpenFgaPolicy, OpenFgaServiceClient, ProstValue,
        Question, ReconcileError, Record, RecordContextValue, RelationName, RelationshipCondition,
        RequestValues, RequiredParameter, RowWrite, Struct, Subject, TupleKey,
        TupleKeyWithoutCondition, WriteRequest, MAX_TUPLES_PER_WRITE, ROLE_USAGE,
    };
    use crate::backend::{Postgres, Value};
    use crate::testing::{actor::Actor, block_on, deployment, TestEvent};
    use crate::visibility::policy::RowPolicy;
    use crate::visibility::shapes::Shapes;
    use crate::visibility::store::{Enumeration, Replay, Replayer, Requeries, Requery, StoreDiff};
    use crate::visibility::transition::{transitions, Entry, Transitions};
    use crate::visibility::{test_names, test_pooling, EventRow, Verdict, VisibilityPolicy};
    use crate::{catalog_helpers, ParserDB, TableId};
    use alloc::string::String;
    use alloc::sync::Arc;
    use core::future::Future;
    use core::pin::Pin;
    use core::task::{Context as CoreContext, Poll};
    use openfga_client::client::relation_reference::RelationOrWildcard;
    use openfga_client::client::{
        batch_check_single_result::CheckResult, AuthorizationModel, BatchCheckResponse,
        BatchCheckSingleResult, ReadResponse, RelationReference, Tuple, Wildcard, WriteResponse,
    };
    use openfga_client::tonic::client::GrpcService;
    use openfga_client::tonic::codec::{Codec, EncodeBody, SingleMessageCompressionOverride};
    use openfga_client::tonic::codegen::http::{Request, Response};
    use openfga_client::tonic::codegen::{Body as HttpBody, Bytes};
    use openfga_client::tonic::{body::Body, Code, Status};
    use parking_lot::Mutex;
    use tonic_prost::prost::Message;
    use tonic_prost::ProstCodec;

    /// The four statements a write can be, which is what `statement_of` reports
    /// for the four [`RowWrite`](crate::visibility::RowWrite) shapes.
    const WRITE_STATEMENTS: [ActionStatement; 4] = [
        ActionStatement::Insert,
        ActionStatement::Update,
        ActionStatement::SelectForUpdate,
        ActionStatement::Delete,
    ];

    fn question(place: usize, correlation_id: &str) -> Question {
        Question {
            place,
            requirement: 0,
            item: BatchCheckItem {
                tuple_key: Some(CheckRequestTupleKey {
                    user: alloc::format!("user:{place}"),
                    relation: "can_select".to_string(),
                    object: "docs:1".to_string(),
                }),
                contextual_tuples: None,
                context: None,
                correlation_id: correlation_id.to_string(),
            },
        }
    }

    fn a_question() -> Question {
        question(0, "w0r0n0")
    }

    fn batch_response(results: impl IntoIterator<Item = (String, bool)>) -> BatchCheckResponse {
        BatchCheckResponse {
            result: results
                .into_iter()
                .map(|(correlation, allowed)| {
                    (
                        correlation,
                        BatchCheckSingleResult {
                            check_result: Some(CheckResult::Allowed(allowed)),
                        },
                    )
                })
                .collect(),
        }
    }

    /// A write is authorised once and never revisited, so it asks the
    /// authoritative path even where the caller chose the cheap one for reads.
    /// Answering a write from the server's cache accepts it against a permission
    /// that may already be gone.
    #[test]
    fn a_write_asks_authoritatively() {
        for statement in WRITE_STATEMENTS {
            assert_eq!(
                consistency_for(statement, ConsistencyPreference::MinimizeLatency),
                ConsistencyPreference::HigherConsistency,
                "{statement:?} is a write and must not be answered from cache"
            );
        }
    }

    /// The condition a tuple names comes off the record, which is the only thing
    /// that knows it. Looking it up by relation, as this used to, is a second
    /// copy of something rls2fga already states, and two copies can disagree.
    #[test]
    fn a_tuple_names_the_condition_its_record_carries() {
        let record = Record {
            object: "docs:1".to_string(),
            relation: test_names::relation("owner"),
            subject: "user:*".to_string(),
            context: Some(RecordContextValue {
                condition: ConditionName::canonicalized("when_row_owner"),
                values: BTreeMap::from([("row_owner".to_string(), "alice".to_string())]),
            }),
        };

        let condition = tuple_of(&record)
            .condition
            .expect("a record carrying a context yields a conditional tuple");
        assert_eq!(condition.name, "when_row_owner");
        let fields = condition
            .context
            .expect("the condition carries its context");
        assert_eq!(
            fields
                .fields
                .get("row_owner")
                .and_then(|value| match &value.kind {
                    Some(Kind::StringValue(text)) => Some(text.as_str()),
                    _ => None,
                }),
            Some("alice")
        );
    }

    /// An unconditional record yields an unconditional tuple. A condition
    /// invented for it would be refused by the server for naming nothing the
    /// model declares.
    #[test]
    fn a_record_without_a_context_yields_an_unconditional_tuple() {
        let record = Record {
            object: "docs:1".to_string(),
            relation: test_names::relation("owner"),
            subject: "user:alice".to_string(),
            context: None,
        };
        assert!(tuple_of(&record).condition.is_none());
    }

    /// The record shapes an owner change produces under the held-key arm: a
    /// conditional fact whose subject is the wildcard, and an unconditional one
    /// whose subject is the owner.
    fn owner_records(owner: &str) -> [Record; 2] {
        let (gate, condition) = test_names::gated_relation();
        [
            Record {
                object: "notes:1".to_string(),
                relation: gate,
                subject: "user:*".to_string(),
                context: Some(RecordContextValue {
                    condition,
                    values: BTreeMap::from([("owner".to_string(), owner.to_string())]),
                }),
            },
            Record {
                object: "notes:1".to_string(),
                relation: test_names::relation("owner"),
                subject: alloc::format!("user:{owner}"),
                context: None,
            },
        ]
    }

    fn without_condition(record: &Record) -> TupleKeyWithoutCondition {
        TupleKeyWithoutCondition {
            user: record.subject.clone(),
            relation: record.relation.clone().to_string(),
            object: record.object.clone(),
        }
    }

    /// A context is not part of the server's tuple key, so a change that moves
    /// only a context states one key on both sides, and the call carrying both
    /// is refused however small it is. The pair differing in subject alongside
    /// it is what says the test is about the key rather than about the sizes.
    #[test]
    fn a_change_of_only_a_context_cannot_travel_in_one_call() {
        let after = owner_records("carol");
        let before = owner_records("alice");
        let writes: Vec<_> = after.iter().map(tuple_of).collect();
        let deletes: Vec<_> = before.iter().map(without_condition).collect();

        assert!(
            !fits_one_call(&writes, &deletes),
            "the wildcard gate is one key on both sides"
        );
        assert!(
            fits_one_call(&writes[1..], &deletes[1..]),
            "and the owner records, which differ in their subject, are two keys"
        );
    }

    /// The size test still holds, and it is checked first so the scan for a
    /// shared key never runs over a list that is already too long.
    #[test]
    fn a_difference_larger_than_one_call_is_split() {
        let writes: Vec<_> = (0..=MAX_TUPLES_PER_WRITE)
            .map(|nth| Record {
                object: alloc::format!("notes:{nth}"),
                relation: test_names::relation("owner"),
                subject: "user:alice".to_string(),
                context: None,
            })
            .map(|record| tuple_of(&record))
            .collect();
        assert!(!fits_one_call(&writes, &[]));
        assert!(fits_one_call(&writes[1..], &[]));
    }

    /// A read takes the cheap path by default, which is what makes asking per
    /// watcher affordable. A stale answer there is re-asked on the next event.
    #[test]
    fn a_read_asks_cheaply_by_default() {
        assert_eq!(
            consistency_for(
                ActionStatement::Select,
                ConsistencyPreference::MinimizeLatency
            ),
            ConsistencyPreference::MinimizeLatency
        );
    }

    /// A deployment wanting every answer authoritative raises the read path, and
    /// the choice reaches the question rather than being overridden.
    #[test]
    fn a_raised_read_preference_reaches_the_question() {
        assert_eq!(
            consistency_for(
                ActionStatement::Select,
                ConsistencyPreference::HigherConsistency
            ),
            ConsistencyPreference::HigherConsistency
        );
    }

    /// The preference travels as itself. `Unspecified` is documented as behaving
    /// like the cheap path, so sending it asks for a cached answer while looking
    /// like no request at all, which is the one value a reader misreads.
    #[test]
    fn the_request_names_the_preference_it_was_given() {
        let questions = [a_question()];
        for preference in [
            ConsistencyPreference::MinimizeLatency,
            ConsistencyPreference::HigherConsistency,
        ] {
            let request = batch_request("store", "", &questions, preference);
            assert_eq!(request.consistency, preference as i32);
            assert_ne!(
                request.consistency,
                ConsistencyPreference::Unspecified as i32,
                "an unset preference is the cached path wearing a neutral name"
            );
        }
    }

    /// A watcher answering one parameter with whatever it was given.
    struct Holder {
        values: Vec<&'static str>,
    }

    impl Subject for Holder {
        fn subjects(&self) -> impl Iterator<Item = Cow<'_, str>> {
            core::iter::once(Cow::Borrowed("user:one"))
        }

        fn request_value(&self, parameter: &str, out: &mut RequestValues) -> bool {
            if parameter != "app_subjects" {
                return false;
            }
            for value in &self.values {
                out.push(value);
            }
            true
        }
    }

    fn required(list: bool) -> Vec<RequiredParameter> {
        vec![RequiredParameter {
            parameter: "app_subjects".to_string(),
            setting_key: Some("app.subjects".to_string()),
            list,
            row_fields: Vec::new(),
            normalization: None,
        }]
    }

    /// A set parameter travels as a list, so a condition testing membership sees
    /// every value the caller sent.
    #[test]
    fn a_set_parameter_travels_as_a_list() {
        let mut values = RequestValues::new();
        let context = context_for(
            &required(true),
            &Holder {
                values: vec!["a", "b"],
            },
            &mut values,
        )
        .expect("the watcher answered");

        let held = context.fields.get("app_subjects").expect("the parameter");
        let Some(Kind::ListValue(list)) = held.kind.as_ref() else {
            panic!("expected a list, got {held:?}");
        };
        assert_eq!(list.values.len(), 2);
    }

    /// A single-value parameter travels in the `settings` map, and a watcher
    /// that sent several has not answered it.
    #[test]
    fn a_single_value_parameter_travels_in_the_settings_map() {
        let mut values = RequestValues::new();
        let one = context_for(&required(false), &Holder { values: vec!["a"] }, &mut values)
            .expect("one value answers");
        assert!(
            !one.fields.contains_key("app_subjects"),
            "no top-level scalar"
        );
        let Some(Kind::StructValue(settings)) = one.fields.get("settings").unwrap().kind.as_ref()
        else {
            panic!("the scalar travels under settings");
        };
        assert!(matches!(
            settings.fields.get("app_subjects").unwrap().kind.as_ref(),
            Some(Kind::StringValue(value)) if value == "a"
        ));

        let many = context_for(
            &required(false),
            &Holder {
                values: vec!["a", "b"],
            },
            &mut values,
        );
        assert!(many.is_none(), "several values answer nothing here");
    }

    /// A parameter answered with no values keeps the `settings` map and drops
    /// its key, since the absent key is what reads as `NULL`.
    #[test]
    fn an_empty_scalar_answer_keeps_the_map_without_the_key() {
        let mut values = RequestValues::new();
        let empty = context_for(
            &required(false),
            &Holder { values: Vec::new() },
            &mut values,
        )
        .expect("the empty answer is an answer");
        let Some(Kind::StructValue(settings)) = empty.fields.get("settings").unwrap().kind.as_ref()
        else {
            panic!("the map stands even when the key does not");
        };
        assert!(!settings.fields.contains_key("app_subjects"));
    }

    /// A watcher answering whatever it is asked, which is what makes the test
    /// below about the skip rather than about the watcher refusing.
    struct Eager;

    impl Subject for Eager {
        fn subjects(&self) -> impl Iterator<Item = Cow<'_, str>> {
            core::iter::once(Cow::Borrowed("user:one"))
        }

        fn request_value(&self, _parameter: &str, out: &mut RequestValues) -> bool {
            out.push("whatever-it-was-asked");
            true
        }
    }

    /// A parameter no watcher owns is never asked of one, even when the watcher
    /// would happily answer.
    ///
    /// The clock is such a parameter: the report names it with no session
    /// setting behind it. Filling it from a watcher would put the watcher's own
    /// value where the condition expects a time, and the server would then
    /// compare against it.
    #[test]
    fn a_parameter_no_watcher_owns_is_not_asked_of_one() {
        let mut values = RequestValues::new();
        let context = context_for(
            &[RequiredParameter {
                parameter: "request_time".to_string(),
                setting_key: None,
                list: false,
                row_fields: Vec::new(),
                normalization: None,
            }],
            &Eager,
            &mut values,
        );
        assert!(
            context.is_none(),
            "the eager watcher was never asked, so nothing was filled"
        );
    }

    /// A policy over a table whose read reaches only the deployment's role.
    const ROLE_SCOPED: &str = "
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT);
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY p ON docs FOR SELECT TO app_user
  USING (owner_id = current_setting('app.user_id', true));
";

    fn role_policy<W>() -> OpenFgaPolicy<ParserDB, NeverAsked, W, Postgres> {
        let (shapes, model) = translation_over(ROLE_SCOPED);
        OpenFgaPolicy::new(
            shapes,
            OpenFgaServiceClient::new(NeverAsked),
            "store",
            &model,
        )
        .expect("a role-scoped read needs no request parameters")
    }

    /// The role the request acts as travels with each question, and a role no
    /// acting fact names stays out of them.
    #[test]
    fn a_known_role_travels_with_the_questions_that_ask_it() {
        fn tuples(question: &Question) -> Option<&[TupleKey]> {
            question
                .item
                .contextual_tuples
                .as_ref()
                .map(|held| held.tuple_keys.as_slice())
        }
        let policy = role_policy();
        assert_eq!(
            policy.shapes().acting_object("app_user"),
            Some("pg_role:app_user"),
            "the fact spells the object as rls2fga wrote it"
        );
        assert!(
            policy.shapes().acting_object("auditor").is_none(),
            "a role no branch admits is not in the map"
        );

        let docs = catalog_helpers::table_id::<crate::backend::Postgres, _>(
            policy.shapes().catalog(),
            "docs",
        )
        .unwrap();
        let event =
            TestEvent::<Postgres>::insert(docs, vec![Value::Int(4), Value::String("alice".into())])
                .with_pk_columns([0]);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let contextual = [TupleKey {
            user: "teams:1".to_owned(),
            relation: "teams".to_owned(),
            object: "docs:4".to_owned(),
            condition: None,
        }];
        let watchers = [
            Actor {
                name: "user:alice",
                role: Some("app_user"),
            },
            Actor {
                name: "user:alice",
                role: Some("auditor"),
            },
            Actor {
                name: "user:bob",
                role: None,
            },
        ];

        let object = policy.object_of(&row).unwrap();
        let questions = policy.questions(&object, "can_select", &watchers, &contextual);
        assert_eq!(questions.len(), 3, "one question per subject name");

        let [granted, refused, unstated] = questions.as_slice() else {
            panic!("three questions");
        };
        let [row_fact, role_fact] = tuples(granted).unwrap() else {
            panic!("the row fact and the request role");
        };
        assert_eq!(row_fact, &contextual[0]);
        assert_eq!(
            role_fact,
            &TupleKey {
                user: "user:alice".to_owned(),
                relation: "usage".to_owned(),
                object: "pg_role:app_user".to_owned(),
                condition: None,
            }
        );
        assert_eq!(tuples(refused), Some(contextual.as_slice()));
        assert_eq!(tuples(unstated), Some(contextual.as_slice()));
    }

    /// Whether `question` carries the tuple that states its watcher's role.
    fn carries_role_tuple(question: &Question) -> bool {
        question
            .item
            .contextual_tuples
            .as_ref()
            .is_some_and(|held| {
                held.tuple_keys
                    .iter()
                    .any(|tuple| tuple.relation == ROLE_USAGE)
            })
    }

    /// The direct-subject references the model states for the fixture's
    /// `pg_role` usage relation.
    fn usage_references(model: &mut AuthorizationModel) -> &mut Vec<RelationReference> {
        let definition = model
            .type_definitions
            .iter_mut()
            .find(|definition| definition.r#type == "pg_role")
            .unwrap();
        &mut definition
            .metadata
            .as_mut()
            .unwrap()
            .relations
            .get_mut("usage")
            .unwrap()
            .directly_related_user_types
    }

    /// The event a role-scoped read is asked about.
    fn role_scoped_event(
        policy: &OpenFgaPolicy<ParserDB, NeverAsked, Actor<&'static str>, Postgres>,
    ) -> TestEvent<Postgres> {
        let docs = catalog_helpers::table_id::<crate::backend::Postgres, _>(
            policy.shapes().catalog(),
            "docs",
        )
        .unwrap();
        TestEvent::<Postgres>::insert(docs, vec![Value::Int(4), Value::String("alice".into())])
            .with_pk_columns([0])
    }

    /// The model's direct-subject restrictions decide the role tuple, so the
    /// configured type's plain subject travels and a subject of another type,
    /// a userset, or a wildcard stands for nothing.
    #[test]
    fn inadmissible_subject_spellings_stand_for_no_role_tuple() {
        let policy = role_policy::<Actor<&str>>();
        let event = role_scoped_event(&policy);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let watchers = [
            Actor {
                name: "user:alice",
                role: Some("app_user"),
            },
            Actor {
                name: "team:alice",
                role: Some("app_user"),
            },
            Actor {
                name: "user:alice#member",
                role: Some("app_user"),
            },
            Actor {
                name: "user:*",
                role: Some("app_user"),
            },
            Actor {
                name: "alice",
                role: Some("app_user"),
            },
            Actor {
                name: "user:",
                role: Some("app_user"),
            },
        ];

        let object = policy.object_of(&row).unwrap();
        let questions = policy.questions(&object, "can_select", &watchers, &[]);
        let [plain, other_type, userset, wildcard, untyped, empty] = questions.as_slice() else {
            panic!("one question per subject name");
        };
        assert!(
            carries_role_tuple(plain),
            "the configured type's plain subject is admitted"
        );
        assert!(
            !carries_role_tuple(other_type),
            "a subject of another type is not"
        );
        assert!(!carries_role_tuple(userset), "a userset subject is not");
        assert!(!carries_role_tuple(wildcard), "a wildcard is not");
        assert!(!carries_role_tuple(untyped), "an untyped subject is not");
        assert!(!carries_role_tuple(empty), "an empty identity is not");
    }

    /// The admission reads the model's own typed relation metadata, so a model
    /// that also admits a userset and a wildcard subject admits exactly those
    /// role tuples.
    #[test]
    fn a_model_that_admits_the_spelling_admits_the_tuple() {
        let (shapes, mut model) = translation_over(ROLE_SCOPED);
        for reference in [
            RelationReference {
                r#type: "user".to_string(),
                condition: String::new(),
                relation_or_wildcard: Some(RelationOrWildcard::Relation("member".to_string())),
            },
            RelationReference {
                r#type: "user".to_string(),
                condition: String::new(),
                relation_or_wildcard: Some(RelationOrWildcard::Wildcard(Wildcard {})),
            },
        ] {
            usage_references(&mut model).push(reference);
        }
        let policy = OpenFgaPolicy::new(
            shapes,
            OpenFgaServiceClient::new(NeverAsked),
            "store",
            &model,
        )
        .expect("the widened model states its ID");
        let event = role_scoped_event(&policy);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let watchers = [
            Actor {
                name: "user:alice",
                role: Some("app_user"),
            },
            Actor {
                name: "user:alice#member",
                role: Some("app_user"),
            },
            Actor {
                name: "user:*",
                role: Some("app_user"),
            },
            Actor {
                name: "team:alice",
                role: Some("app_user"),
            },
        ];

        let object = policy.object_of(&row).unwrap();
        let questions = policy.questions(&object, "can_select", &watchers, &[]);
        let [plain, userset, wildcard, other_type] = questions.as_slice() else {
            panic!("one question per subject name");
        };
        assert!(
            carries_role_tuple(plain),
            "the direct subject stays admitted"
        );
        assert!(
            carries_role_tuple(userset),
            "the userset subject the model admits travels"
        );
        assert!(
            carries_role_tuple(wildcard),
            "the wildcard the model admits travels"
        );
        assert!(
            !carries_role_tuple(other_type),
            "a type the model never admits stands for nothing"
        );
    }

    /// A reference the model puts under a condition admits no tuple that
    /// carries no condition, so the role tuple stands for nothing.
    #[test]
    fn a_conditional_reference_admits_no_unconditional_tuple() {
        let (shapes, mut model) = translation_over(ROLE_SCOPED);
        for reference in usage_references(&mut model) {
            reference.condition = "when_role_granted".to_string();
        }
        let policy = OpenFgaPolicy::new(
            shapes,
            OpenFgaServiceClient::new(NeverAsked),
            "store",
            &model,
        )
        .expect("a conditional model still states its ID");
        let event = role_scoped_event(&policy);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let watcher = Actor {
            name: "user:alice",
            role: Some("app_user"),
        };

        let object = policy.object_of(&row).unwrap();
        let questions = policy.questions(&object, "can_select", &[watcher], &[]);
        let [question] = questions.as_slice() else {
            panic!("one subject name raises one question");
        };
        assert!(
            question.item.contextual_tuples.is_none(),
            "the condition refuses the unconditional tuple"
        );
    }

    /// A model that states no ID refuses to bind.
    #[test]
    fn a_model_with_no_id_refuses_to_bind() {
        let (shapes, mut model) = translation_over(ROLE_SCOPED);
        model.id.clear();
        let got = OpenFgaPolicy::<_, NeverAsked, String, Postgres>::new(
            shapes,
            OpenFgaServiceClient::new(NeverAsked),
            "store",
            &model,
        );
        assert!(
            matches!(got, Err(OpenFgaError::MissingAuthorizationModelId)),
            "a model without an ID refuses to bind"
        );
    }

    /// Every delegated check states the bound model's ID.
    #[test]
    fn the_bound_id_reaches_the_transport() {
        let transport = Scripted::new([ScriptedReply::message(batch_response([(
            "w0r0n0".to_string(),
            true,
        )]))]);
        let policy = scripted_policy_over(OWNED, transport.clone());
        let docs = catalog_helpers::table_id::<crate::backend::Postgres, _>(
            policy.shapes().catalog(),
            "docs",
        )
        .unwrap();
        let event =
            TestEvent::<Postgres>::insert(docs, vec![Value::Int(1), Value::String("0".into())])
                .with_pk_columns([0u16]);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let mut verdicts = [Verdict::Deny];

        block_on(policy.may_see(&row, &["user:0".to_string()], &mut verdicts)).unwrap();

        let calls = transport.calls();
        let [call] = calls.as_slice() else {
            panic!("one question travels in one call");
        };
        let request = decode_request::<BatchCheckRequest>(call);
        assert_eq!(request.authorization_model_id, TEST_MODEL_ID);
    }

    /// Two watchers sharing one subject name keep their roles apart, since the
    /// question is per subject name and the tuple is per question.
    #[test]
    fn a_shared_subject_name_keeps_each_watchers_role_apart() {
        let policy = role_policy();
        let docs = catalog_helpers::table_id::<crate::backend::Postgres, _>(
            policy.shapes().catalog(),
            "docs",
        )
        .unwrap();
        let event =
            TestEvent::<Postgres>::insert(docs, vec![Value::Int(4), Value::String("alice".into())])
                .with_pk_columns([0]);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let watchers = [
            Actor {
                name: "user:alice",
                role: Some("app_user"),
            },
            Actor {
                name: "user:alice",
                role: None,
            },
        ];

        let object = policy.object_of(&row).unwrap();
        let questions = policy.questions(&object, "can_select", &watchers, &[]);
        let role_tuples = |question: &Question| {
            question
                .item
                .contextual_tuples
                .as_ref()
                .is_some_and(|held| {
                    held.tuple_keys
                        .iter()
                        .any(|tuple| tuple.relation == "usage")
                })
        };
        assert!(role_tuples(&questions[0]));
        assert!(!role_tuples(&questions[1]));
    }

    /// A role name the DDL quotes travels with the question under the role type
    /// the deployment configured and the name `encode_part` spells, never under
    /// the DDL's spelling.
    #[test]
    fn a_quoted_role_travels_with_its_encoded_name() {
        let (shapes, model) = translation_over_quoted_role();
        let policy: OpenFgaPolicy<ParserDB, NeverAsked, Actor<&str>, Postgres> =
            OpenFgaPolicy::new(
                shapes,
                OpenFgaServiceClient::new(NeverAsked),
                "store",
                &model,
            )
            .expect("a role-scoped read needs no request parameters");
        assert_eq!(
            policy.shapes().acting_object("reader:west"),
            Some("database_role:~7265616465723a77657374"),
            "the configured type names the fact and the marker spells the name"
        );
        assert_eq!(
            policy.shapes().acting_object("reader west"),
            None,
            "a different unquoted name encodes differently and stands for nothing"
        );

        let docs = catalog_helpers::table_id::<crate::backend::Postgres, _>(
            policy.shapes().catalog(),
            "docs",
        )
        .unwrap();
        let event =
            TestEvent::<Postgres>::insert(docs, vec![Value::Int(4), Value::String("alice".into())])
                .with_pk_columns([0]);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let watcher = Actor {
            name: "user:alice",
            role: Some("reader:west"),
        };

        let object = policy.object_of(&row).unwrap();
        let questions = policy.questions(&object, "can_select", &[watcher], &[]);
        let [question] = questions.as_slice() else {
            panic!("one subject name raises one question");
        };
        let [tuple] = question
            .item
            .contextual_tuples
            .as_ref()
            .unwrap()
            .tuple_keys
            .as_slice()
        else {
            panic!("the question states its role and nothing else");
        };
        assert_eq!(tuple.user, "user:alice");
        assert_eq!(tuple.relation, "usage");
        assert_eq!(
            tuple.object, "database_role:~7265616465723a77657374",
            "the transport tuple is what the load stored under"
        );
    }

    /// A watcher holding two subject names states its own role on each of its
    /// questions, and no contextual tuple ever names another question's subject.
    #[test]
    fn an_aliasing_watcher_states_its_role_on_each_of_its_questions() {
        struct Aliased {
            first: &'static str,
            second: &'static str,
            role: Option<&'static str>,
        }

        impl Subject for Aliased {
            fn subjects(&self) -> impl Iterator<Item = Cow<'_, str>> {
                core::iter::once(Cow::Borrowed(self.first))
                    .chain(core::iter::once(Cow::Borrowed(self.second)))
            }

            fn acting_role(&self) -> Option<&str> {
                self.role
            }
        }

        let policy = role_policy();
        let docs = catalog_helpers::table_id::<crate::backend::Postgres, _>(
            policy.shapes().catalog(),
            "docs",
        )
        .unwrap();
        let event =
            TestEvent::<Postgres>::insert(docs, vec![Value::Int(4), Value::String("alice".into())])
                .with_pk_columns([0]);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let watchers = [
            Aliased {
                first: "user:alice",
                second: "user:alice-two",
                role: Some("app_user"),
            },
            Aliased {
                first: "user:alice",
                second: "user:alice-two",
                role: None,
            },
        ];

        let object = policy.object_of(&row).unwrap();
        let questions = policy.questions(&object, "can_select", &watchers, &[]);
        assert_eq!(questions.len(), 4, "two subject names per watcher");
        let role_tuples = |question: &Question| {
            question.item.contextual_tuples.as_ref().map(|held| {
                held.tuple_keys
                    .iter()
                    .filter(|tuple| tuple.relation == "usage")
                    .count()
            })
        };
        assert_eq!(role_tuples(&questions[0]), Some(1));
        assert_eq!(role_tuples(&questions[1]), Some(1));
        assert_eq!(role_tuples(&questions[2]), None);
        assert_eq!(role_tuples(&questions[3]), None);

        for question in &questions {
            let subject = question.item.tuple_key.as_ref().unwrap().user.clone();
            if let Some(held) = &question.item.contextual_tuples {
                for tuple in &held.tuple_keys {
                    assert_eq!(
                        tuple.user, subject,
                        "a question carries only its own subject's facts"
                    );
                }
            }
        }
    }

    /// Only a call that went unanswered is worth trying again. A question the
    /// server rejected gives the same answer however often it is asked, and
    /// retrying holds the change stream for nothing.
    ///
    /// tonic reports a call that outlives the channel's own timeout as
    /// `Cancelled`, so a slow answer is retried like `DeadlineExceeded`.
    #[test]
    fn only_unanswered_calls_are_retried() {
        assert!(OpenFgaError::is_transport(Code::Unavailable));
        assert!(OpenFgaError::is_transport(Code::DeadlineExceeded));
        assert!(OpenFgaError::is_transport(Code::Cancelled));
        assert!(!OpenFgaError::is_transport(Code::InvalidArgument));
        assert!(!OpenFgaError::is_transport(Code::PermissionDenied));
        assert!(!OpenFgaError::is_transport(Code::NotFound));
    }

    /// An index carrying a grant the caller's request completes, and no report of
    /// which parameters carry it, refuses to build.
    ///
    /// Every such question would be refused by the server, so saying so once at
    /// construction beats discovering it per event. The parameters arrive in a
    /// report whose type is `#[non_exhaustive]`, so a variant renamed upstream
    /// reads as "none required" rather than failing to compile, and this is the
    /// guard against that.
    #[test]
    fn a_request_gated_index_without_its_parameters_refuses_to_build() {
        let sql = "
CREATE TABLE notes(id INTEGER PRIMARY KEY, owner TEXT);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_p ON notes USING (
  owner = ANY(string_to_array(current_setting('app.subjects', true), ',')));
";
        let db = deployment::db(sql);
        let outputs =
            TranslatorBuilder::new(deployment::with_settings([deployment::set("app.subjects")]))
                .with_min_confidence(ConfidenceLevel::B)
                .build()
                .translate(&db)
                .unwrap()
                .outputs_accepting_gaps();
        let translation = outputs.translation();
        let notes = translation.notes().to_vec();
        let enumerations = enumerations_of(&outputs);

        let bare =
            Shapes::new::<crate::backend::Postgres>(db, translation.relations(), &enumerations);
        assert!(
            bare.has_request_gated_recipe(),
            "the recipe grants through the caller's own values"
        );
        assert!(
            bare.required_parameters().is_empty(),
            "built without notes the index reports no required parameters"
        );

        assert_eq!(
            usable_index(&bare),
            Err(OpenFgaError::MissingRequiredParameters),
            "so a policy over it refuses to build"
        );

        let told = Shapes::new::<crate::backend::Postgres>(
            deployment::db(sql),
            translation.relations(),
            &enumerations,
        )
        .with_required_parameters(&notes);
        assert_eq!(told.required_parameters().len(), 1);
        assert_eq!(
            usable_index(&told),
            Ok(()),
            "and one told which parameters carry it builds"
        );
    }

    /// The enumeration inputs one translation reports.
    ///
    /// A skipped query carries no description, so `filter_map` drops exactly
    /// the entries that enumerate nothing.
    fn enumerations_of(outputs: &rls2fga::translator::Outputs) -> Vec<Enumeration<'_>> {
        outputs
            .tuple_queries()
            .iter()
            .filter_map(Enumeration::of)
            .collect()
    }

    /// A transport that panics if anything is asked of it.
    ///
    /// The tests below are about questions that are never sent, so a real
    /// channel would prove less: this one turns a regression into a failure
    /// rather than into a call nobody notices.
    #[derive(Clone)]
    struct NeverAsked;

    impl GrpcService<Body> for NeverAsked {
        type ResponseBody = Body;
        type Error = Status;
        type Future = core::future::Ready<Result<Response<Body>, Status>>;

        fn poll_ready(&mut self, _: &mut CoreContext<'_>) -> Poll<Result<(), Status>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: Request<Body>) -> Self::Future {
            panic!("the model refused this statement, so nothing may be asked")
        }
    }

    enum ScriptedReply {
        Status(Status),
        Response(Response<Body>),
    }

    impl ScriptedReply {
        fn message<M>(message: M) -> Self
        where
            M: Message + Default + Send + 'static,
        {
            Self::Response(grpc_response(message))
        }
    }

    /// `message` framed as the service's successful reply.
    fn grpc_response<M>(message: M) -> Response<Body>
    where
        M: Message + Default + Send + 'static,
    {
        let mut codec = ProstCodec::<M, M>::default();
        let body = EncodeBody::new_server(
            codec.encoder(),
            futures_util::stream::once(async move { Ok::<_, Status>(message) }),
            None,
            SingleMessageCompressionOverride::default(),
            None,
        );
        Response::builder()
            .header("content-type", "application/grpc")
            .body(Body::new(body))
            .unwrap()
    }

    #[derive(Clone)]
    struct RecordedCall {
        path: String,
        body: Bytes,
    }

    struct ScriptedState {
        replies: VecDeque<ScriptedReply>,
        calls: Vec<RecordedCall>,
    }

    #[derive(Clone)]
    struct Scripted {
        state: Arc<Mutex<ScriptedState>>,
    }

    impl Scripted {
        fn new(replies: impl IntoIterator<Item = ScriptedReply>) -> Self {
            Self {
                state: Arc::new(Mutex::new(ScriptedState {
                    replies: replies.into_iter().collect(),
                    calls: Vec::new(),
                })),
            }
        }

        fn calls(&self) -> Vec<RecordedCall> {
            self.state.lock().calls.clone()
        }
    }

    async fn collect_body(body: Body) -> Result<Bytes, Status> {
        let mut body = Box::pin(body);
        let mut out = Vec::new();
        while let Some(frame) = core::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
            if let Ok(data) = frame?.into_data() {
                out.extend_from_slice(&data);
            }
        }
        Ok(Bytes::from(out))
    }

    impl GrpcService<Body> for Scripted {
        type ResponseBody = Body;
        type Error = Status;
        type Future =
            Pin<Box<dyn Future<Output = Result<Response<Body>, Status>> + Send + 'static>>;

        fn poll_ready(&mut self, _: &mut CoreContext<'_>) -> Poll<Result<(), Status>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request<Body>) -> Self::Future {
            let state = Arc::clone(&self.state);
            Box::pin(async move {
                let path = request.uri().path().to_string();
                let body = collect_body(request.into_body()).await?;
                let reply = {
                    let mut state = state.lock();
                    state.calls.push(RecordedCall { path, body });
                    state
                        .replies
                        .pop_front()
                        .expect("every scripted call has a reply")
                };
                match reply {
                    ScriptedReply::Status(status) => Err(status),
                    ScriptedReply::Response(response) => Ok(response),
                }
            })
        }
    }

    fn decode_request<M>(call: &RecordedCall) -> M
    where
        M: Message + Default,
    {
        assert_eq!(call.body.first(), Some(&0), "the frame is not compressed");
        let length = usize::try_from(u32::from_be_bytes(
            call.body[1..5].try_into().expect("the frame has a length"),
        ))
        .expect("a framed request fits in memory");
        assert_eq!(call.body.len(), length + 5);
        M::decode(&call.body[5..]).expect("decode the framed request")
    }

    /// The ID the fixture model is installed under.
    const TEST_MODEL_ID: &str = "model-1";

    /// The fixture's model in the client's wire form, installed under the
    /// tests' ID.
    fn installed_model(
        model: &rls2fga::generator::json_model::AuthorizationModel,
    ) -> AuthorizationModel {
        let mut model: AuthorizationModel =
            serde_json::from_value(serde_json::to_value(model).unwrap()).unwrap();
        model.id = TEST_MODEL_ID.to_string();
        model
    }

    /// One translation over `sql`, with the shapes the questions read and the
    /// model they ask against from the same output.
    fn translation_over(sql: &str) -> (Arc<Shapes<ParserDB>>, AuthorizationModel) {
        translation_reading_resulting_rows(sql, true)
    }

    /// One translation over `sql`, with the resulting-row report read into the
    /// shapes only when `resulting_rows` says so.
    fn translation_reading_resulting_rows(
        sql: &str,
        resulting_rows: bool,
    ) -> (Arc<Shapes<ParserDB>>, AuthorizationModel) {
        let db = deployment::db(sql);
        let outputs = TranslatorBuilder::new(deployment::callers())
            .with_min_confidence(ConfidenceLevel::B)
            .build()
            .translate(&db)
            .unwrap()
            .outputs_accepting_gaps();
        let model = installed_model(&outputs.json_model());
        let translation = outputs.translation();
        let naming = Cow::from(translation.row_naming()).into_owned();
        let answers = translation.action_relations().to_vec();
        let enumerations = enumerations_of(&outputs);
        let shapes =
            Shapes::new::<crate::backend::Postgres>(db, translation.relations(), &enumerations)
                .with_row_naming(&naming)
                .with_action_relations(&answers);
        let shapes = if resulting_rows {
            shapes.with_resulting_rows(translation.resulting_rows())
        } else {
            shapes
        };
        (Arc::new(shapes), model)
    }

    /// One translation over `sql` whose naming report the shapes do not read.
    fn translation_over_without_naming(sql: &str) -> (Arc<Shapes<ParserDB>>, AuthorizationModel) {
        let db = deployment::db(sql);
        let outputs = TranslatorBuilder::new(deployment::callers())
            .with_min_confidence(ConfidenceLevel::B)
            .build()
            .translate(&db)
            .unwrap()
            .outputs_accepting_gaps();
        let model = installed_model(&outputs.json_model());
        let translation = outputs.translation();
        let answers = translation.action_relations().to_vec();
        let enumerations = enumerations_of(&outputs);
        (
            Arc::new(
                Shapes::new::<crate::backend::Postgres>(db, translation.relations(), &enumerations)
                    .with_action_relations(&answers),
            ),
            model,
        )
    }

    /// One translation over a table readable only by a quoted role whose name
    /// must be encoded, under a role type the deployment configured itself.
    fn translation_over_quoted_role() -> (Arc<Shapes<ParserDB>>, AuthorizationModel) {
        const SQL: &str = "
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT);
GRANT SELECT ON docs TO \"reader:west\";
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY p ON docs FOR SELECT TO \"reader:west\"
  USING (owner_id = current_setting('app.user_id', true));
";
        let db = ParserDB::parse::<PostgreSqlDialect>(&format!(
            "CREATE ROLE \"reader:west\" LOGIN;\n{SQL}"
        ))
        .unwrap();
        let setting =
            SessionSetting::value("app.user_id", SettingValue::Caller(DataType::Text)).unwrap();
        let deployment = Deployment::new("reader:west", ["reader:west"], [setting]).unwrap();
        let outputs = TranslatorBuilder::new(deployment)
            .with_well_known_types(
                WellKnownTypes::new("user", "team", "database_role", "request_gate", "nobody")
                    .unwrap(),
            )
            .with_min_confidence(ConfidenceLevel::B)
            .build()
            .translate(&db)
            .unwrap()
            .outputs_accepting_gaps();
        let model = installed_model(&outputs.json_model());
        let translation = outputs.translation();
        let naming = Cow::from(translation.row_naming()).into_owned();
        let answers = translation.action_relations().to_vec();
        let enumerations = enumerations_of(&outputs);
        (
            Arc::new(
                Shapes::new::<crate::backend::Postgres>(db, translation.relations(), &enumerations)
                    .with_row_naming(&naming)
                    .with_action_relations(&answers),
            ),
            model,
        )
    }

    /// `docs` (`id`, `title`, `owner_id`) read by its owner, with `editor`
    /// holding every command on the whole table and `reader` and `writer`
    /// holding theirs on some columns only.
    const COLUMN_GRANTS: &str = "CREATE ROLE app_login LOGIN;
CREATE ROLE keeper NOLOGIN;
CREATE ROLE editor NOLOGIN;
CREATE ROLE reader NOLOGIN;
CREATE ROLE writer NOLOGIN;
CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, owner_id TEXT);
ALTER TABLE docs OWNER TO keeper;
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY docs_read ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
CREATE POLICY docs_insert ON docs FOR INSERT WITH CHECK (true);
CREATE POLICY docs_update ON docs FOR UPDATE USING (true);
CREATE POLICY docs_delete ON docs FOR DELETE USING (true);
GRANT ALL ON docs TO editor;
GRANT SELECT (id, title) ON docs TO reader;
GRANT INSERT (title) ON docs TO reader;
GRANT SELECT (id) ON docs TO writer;
GRANT INSERT (title) ON docs TO writer;
GRANT UPDATE (title) ON docs TO writer;
GRANT DELETE ON docs TO writer;";

    /// The policy over [`COLUMN_GRANTS`], asking through `transport`, and `docs`.
    fn column_policy<T, W>(transport: T) -> (OpenFgaPolicy<ParserDB, T, W, Postgres>, TableId)
    where
        T: GrpcService<Body, ResponseBody = Body>,
    {
        column_policy_over(COLUMN_GRANTS, &["editor", "reader", "writer"], transport)
    }

    /// The policy over `sql` acting as `acting`, asking through `transport`, and `docs`.
    fn column_policy_over<T, W>(
        sql: &str,
        acting: &[&str],
        transport: T,
    ) -> (OpenFgaPolicy<ParserDB, T, W, Postgres>, TableId)
    where
        T: GrpcService<Body, ResponseBody = Body>,
    {
        let db = ParserDB::parse::<PostgreSqlDialect>(sql).unwrap();
        let deployment = Deployment::new(
            "app_login",
            acting.iter().copied(),
            [deployment::caller("app.user_id")],
        )
        .unwrap();
        let outputs = TranslatorBuilder::new(deployment)
            .with_min_confidence(ConfidenceLevel::B)
            .build()
            .translate(&db)
            .unwrap()
            .outputs_accepting_gaps();
        let model = installed_model(&outputs.json_model());
        let translation = outputs.translation();
        let enumerations = enumerations_of(&outputs);
        let shapes = Arc::new(
            Shapes::new::<Postgres>(db, translation.relations(), &enumerations)
                .with_row_naming(translation.row_naming())
                .with_action_relations(translation.action_relations())
                .with_resulting_rows(translation.resulting_rows()),
        );
        let docs = catalog_helpers::table_id::<Postgres, _>(shapes.catalog(), "docs").unwrap();
        let policy = OpenFgaPolicy::new(
            shapes,
            OpenFgaServiceClient::new(transport),
            "store",
            &model,
        )
        .unwrap();
        (policy, docs)
    }

    /// The column answer `statement` gets on `docs`.
    fn by_column<T, W>(
        policy: &OpenFgaPolicy<ParserDB, T, W, Postgres>,
        docs: TableId,
        statement: ActionStatement,
    ) -> &ColumnAnswer {
        match policy.shapes().answer(docs, statement) {
            Some(ActionAnswer::ByColumn(columns)) => columns,
            other => panic!("{statement:?} is answered without columns: {other:?}"),
        }
    }

    /// The relation `command` asks for `column` under `answer`.
    fn column_relation<'a>(
        answer: &'a ColumnAnswer,
        command: ColumnCommand,
        column: &str,
    ) -> &'a str {
        let relations = answer
            .commands
            .iter()
            .find(|relations| relations.command == command)
            .unwrap_or_else(|| panic!("{command:?} is asked per column"));
        relations.relation(&test_names::column(column)).as_str()
    }

    /// One row of `docs`, owned by alice.
    fn column_row(docs: TableId) -> TestEvent<Postgres> {
        TestEvent::<Postgres>::insert(
            docs,
            vec![
                Value::Int(4),
                Value::String("t".into()),
                Value::String("alice".into()),
            ],
        )
        .with_pk_columns([0u16])
    }

    /// A watcher acting as `role`, known by `names`, reading `read` when it
    /// names columns.
    #[derive(Clone)]
    struct Reads {
        names: &'static [&'static str],
        role: &'static str,
        read: Option<&'static [u16]>,
    }

    impl Subject for Reads {
        fn subjects(&self) -> impl Iterator<Item = Cow<'_, str>> {
            self.names.iter().copied().map(Cow::Borrowed)
        }

        fn acting_role(&self) -> Option<&str> {
            Some(self.role)
        }

        fn columns_read(&self, _table: TableId) -> Option<&[u16]> {
            self.read
        }
    }

    /// The requirement and relation of each question asked on `gate`.
    fn gate_questions<'q>(questions: &'q [Question], gate: &str) -> Vec<(usize, &'q str)> {
        questions
            .iter()
            .filter_map(|question| {
                let key = question.item.tuple_key.as_ref()?;
                (key.object == gate).then_some((question.requirement, key.relation.as_str()))
            })
            .collect()
    }

    /// A read is asked each column it reads on the gate, each its own
    /// requirement beside the row's.
    #[test]
    fn a_read_asks_each_column_it_reads_as_its_own_requirement() {
        let (policy, docs) = column_policy::<NeverAsked, Reads>(NeverAsked);
        let event = column_row(docs);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let select = by_column(&policy, docs, ActionStatement::Select);
        let Asked::Ask(plan) = policy.read_plan(docs).unwrap() else {
            panic!("a granted read is asked");
        };
        let reader = Reads {
            names: &["user:alice"],
            role: "reader",
            read: Some(&[0, 1]),
        };

        let questions = policy
            .read_questions(&row, &plan, core::slice::from_ref(&reader))
            .unwrap();

        let rows = usize::from(plan.rows.is_some());
        assert_eq!(
            gate_questions(&questions, &select.gate),
            [
                (rows, column_relation(select, ColumnCommand::Select, "id")),
                (
                    rows + 1,
                    column_relation(select, ColumnCommand::Select, "title")
                ),
            ]
        );
    }

    /// A read of no column is granted on any column's grant, so every relation
    /// is one alternative of a single requirement, each under its own id.
    #[test]
    fn a_read_of_no_column_is_one_requirement_of_alternatives() {
        let (policy, docs) = column_policy::<NeverAsked, Reads>(NeverAsked);
        let event = column_row(docs);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let select = by_column(&policy, docs, ActionStatement::Select);
        let Asked::Ask(plan) = policy.read_plan(docs).unwrap() else {
            panic!("a granted read is asked");
        };
        let counter = Reads {
            names: &["user:alice"],
            role: "reader",
            read: Some(&[]),
        };

        let questions = policy
            .read_questions(&row, &plan, core::slice::from_ref(&counter))
            .unwrap();

        let gate = gate_questions(&questions, &select.gate);
        let mut relations: Vec<_> = gate.iter().map(|(_, relation)| *relation).collect();
        relations.sort_unstable();
        let mut expected = vec![
            column_relation(select, ColumnCommand::Select, "id"),
            column_relation(select, ColumnCommand::Select, "title"),
            column_relation(select, ColumnCommand::Select, "owner_id"),
        ];
        expected.sort_unstable();
        assert_eq!(
            relations, expected,
            "every column's relation and the table's"
        );
        assert!(
            gate.iter()
                .all(|(requirement, _)| *requirement == gate[0].0),
            "the alternatives share one requirement"
        );
        let ids: BTreeSet<_> = questions
            .iter()
            .map(|question| question.item.correlation_id.as_str())
            .collect();
        assert_eq!(
            ids.len(),
            questions.len(),
            "the service refuses a repeated id"
        );
    }

    /// A watcher that names no columns reads every one, so a column no grant
    /// names asks the relation held on the whole table.
    #[test]
    fn a_watcher_naming_no_columns_reads_every_column() {
        let (policy, docs) = column_policy::<NeverAsked, Actor<&str>>(NeverAsked);
        let event = column_row(docs);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let select = by_column(&policy, docs, ActionStatement::Select);
        let Asked::Ask(plan) = policy.read_plan(docs).unwrap() else {
            panic!("a granted read is asked");
        };
        let watcher = Actor {
            name: "user:alice",
            role: Some("reader"),
        };

        let questions = policy
            .read_questions(&row, &plan, core::slice::from_ref(&watcher))
            .unwrap();

        let relations: BTreeSet<_> = gate_questions(&questions, &select.gate)
            .into_iter()
            .map(|(_, relation)| relation)
            .collect();
        assert!(relations.contains(&column_relation(select, ColumnCommand::Select, "owner_id")));
        assert_eq!(relations.len(), 3, "one relation per column of `docs`");
    }

    /// Every requirement has to grant, and any alternative of one grants it.
    #[test]
    fn a_watcher_is_granted_only_when_every_requirement_grants() {
        let ask = |granted: &[&str], questions: Vec<Question>| {
            let transport = Scripted::new([ScriptedReply::message(batch_response(
                questions.iter().map(|question| {
                    let id = question.item.correlation_id.clone();
                    let allowed = granted.contains(&id.as_str());
                    (id, allowed)
                }),
            ))]);
            let (policy, _) = column_policy::<Scripted, Reads>(transport);
            let mut verdicts = [Verdict::Deny];
            block_on(policy.ask(
                questions,
                &mut verdicts,
                ConsistencyPreference::MinimizeLatency,
            ))
            .unwrap();
            verdicts[0]
        };
        let needs = |requirement, alternative| Question {
            requirement,
            ..question(0, &alloc::format!("w0r{requirement}n{alternative}"))
        };

        assert_eq!(
            ask(&["w0r0n0"], vec![needs(0, 0), needs(1, 0)]),
            Verdict::Deny,
            "the second requirement refused"
        );
        assert_eq!(
            ask(&["w0r0n0", "w0r1n0"], vec![needs(0, 0), needs(1, 0)]),
            Verdict::Allow
        );
        assert_eq!(
            ask(&["w0r0n1"], vec![needs(0, 0), needs(0, 1)]),
            Verdict::Allow,
            "one alternative grants its requirement"
        );
    }

    /// A write is asked the columns it assigns under the assigning command and
    /// the columns it reads under `Select`, each its own requirement.
    #[test]
    fn a_write_asks_what_it_assigns_and_what_it_reads() {
        let (policy, docs) = column_policy::<NeverAsked, Reads>(NeverAsked);
        let stored = column_row(docs);
        let row = EventRow::current(&stored, policy.shapes().catalog()).unwrap();
        let writer = Reads {
            names: &["user:alice"],
            role: "writer",
            read: None,
        };
        let gate_of = |write: RowWrite<'_, _>, statement| {
            let Asked::Ask(groups) = policy.write_plan(write, &writer).unwrap() else {
                panic!("{statement:?} is asked");
            };
            let answer = by_column(&policy, docs, statement);
            // `groups` ends here, so the relations leave it owned.
            let mut asked: Vec<String> = gate_questions(groups.last().unwrap(), &answer.gate)
                .into_iter()
                .map(|(_, relation)| relation.to_owned())
                .collect();
            asked.sort();
            (answer, asked)
        };

        let update = RowWrite::Update {
            old: &row,
            new: &row,
            assigned: &[1],
            read: &[0],
        };
        let (answer, asked) = gate_of(update, ActionStatement::Update);
        let mut expected = vec![
            column_relation(answer, ColumnCommand::Update, "title"),
            column_relation(answer, ColumnCommand::Select, "id"),
        ];
        expected.sort_unstable();
        assert_eq!(asked, expected);

        let insert = RowWrite::Insert {
            new: &row,
            assigned: &[1],
        };
        let (answer, asked) = gate_of(insert, ActionStatement::Insert);
        assert_eq!(
            asked,
            [column_relation(answer, ColumnCommand::Insert, "title")]
        );

        for (write, statement) in [
            (
                RowWrite::Delete {
                    old: &row,
                    read: &[2],
                },
                ActionStatement::Delete,
            ),
            (
                RowWrite::UpdateUsing {
                    old: &row,
                    read: &[2],
                },
                ActionStatement::SelectForUpdate,
            ),
        ] {
            let (answer, asked) = gate_of(write, statement);
            assert_eq!(
                asked,
                [column_relation(answer, ColumnCommand::Select, "owner_id")],
                "{statement:?} reads the column its WHERE names"
            );
        }
    }

    /// An insert by a watcher with no name to ask the column with is refused,
    /// though nothing restricts its rows.
    #[test]
    fn a_column_insert_by_a_nameless_watcher_is_refused() {
        let (policy, docs) = column_policy::<NeverAsked, Reads>(NeverAsked);
        assert_eq!(
            *by_column(&policy, docs, ActionStatement::Insert).rows,
            ActionAnswer::Unrestricted,
            "nothing restricts the rows an insert writes"
        );
        let event = column_row(docs);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let nameless = Reads {
            names: &[],
            role: "writer",
            read: None,
        };

        let got = block_on(policy.may_write(
            RowWrite::Insert {
                new: &row,
                assigned: &[1],
            },
            &nameless,
        ));

        assert_eq!(got, Ok(Verdict::Deny), "no name holds the column");
    }

    /// A row the read's own rule refuses is refused locally, whatever the
    /// columns would answer.
    #[test]
    fn a_row_refused_locally_is_not_asked_about_its_columns() {
        let (backend, docs) = column_policy::<NeverAsked, Actor<&str>>(NeverAsked);
        let policy = RowPolicy::new(Arc::clone(backend.shapes()), backend);
        let event = column_row(docs);
        let row = EventRow::current(&event, policy.catalog()).unwrap();
        assert!(!policy.answers_locally(docs, ActionStatement::Select));
        let watchers = [Actor {
            name: "user:bob",
            role: Some("reader"),
        }];
        let mut verdicts = vec![Verdict::Deny];

        block_on(policy.may_see(&row, &watchers, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Deny], "bob does not own the row");
    }

    /// A store granting every check on `gate` and refusing every other, as one
    /// holding a row that has left the watcher answers the row's relation,
    /// and keeping each check it was asked.
    #[derive(Clone)]
    struct GateOnly {
        gate: String,
        asked: Arc<Mutex<Vec<CheckRequestTupleKey>>>,
    }

    impl GateOnly {
        fn new(gate: String) -> Self {
            Self {
                gate,
                asked: Arc::default(),
            }
        }

        fn asked(&self) -> Vec<CheckRequestTupleKey> {
            self.asked.lock().clone()
        }
    }

    impl GrpcService<Body> for GateOnly {
        type ResponseBody = Body;
        type Error = Status;
        type Future =
            Pin<Box<dyn Future<Output = Result<Response<Body>, Status>> + Send + 'static>>;

        fn poll_ready(&mut self, _: &mut CoreContext<'_>) -> Poll<Result<(), Status>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request<Body>) -> Self::Future {
            let store = self.clone();
            Box::pin(async move {
                let body = collect_body(request.into_body())
                    .await
                    .expect("the request body reads");
                let request: BatchCheckRequest = decode_request(&RecordedCall {
                    path: String::new(),
                    body,
                });
                let mut answers = Vec::new();
                for check in request.checks {
                    let key = check.tuple_key.expect("every check names its tuple");
                    answers.push((check.correlation_id, key.object == store.gate));
                    store.asked.lock().push(key);
                }
                Ok(grpc_response(batch_response(answers)))
            })
        }
    }

    /// Each version of an update a column reader watches is judged on its own
    /// image where the row rule is settled locally, so a row leaving the
    /// reader's view is withdrawn though the store refuses it as it stands
    /// now, and only the columns are asked of the store.
    #[test]
    fn a_column_reader_judges_each_version_of_an_update_on_its_image() {
        let (named, docs) = column_policy::<NeverAsked, Reads>(NeverAsked);
        let gate = by_column(&named, docs, ActionStatement::Select)
            .gate
            .clone();
        let doc = |title: &str, owner: &str| {
            vec![
                Value::Int(4),
                Value::String(title.into()),
                Value::String(owner.into()),
            ]
        };
        let reader = Reads {
            names: &["user:alice"],
            role: "reader",
            read: Some(&[0, 1]),
        };
        let watch = |before: &str, after: &str| {
            let transport = GateOnly::new(gate.clone());
            let (backend, docs) = column_policy::<GateOnly, Reads>(transport.clone());
            let policy = RowPolicy::new(Arc::clone(backend.shapes()), backend);
            let event = TestEvent::<Postgres>::update(docs, doc("t", before), doc("u", after))
                .with_pk_columns([0u16]);
            let mut buffers = Transitions::<Entry>::default();
            block_on(transitions(
                &policy,
                &event,
                policy.catalog(),
                core::slice::from_ref(&reader),
                &mut buffers,
            ))
            .unwrap();
            (buffers.get()[0], transport.asked())
        };

        let (left, asked) = watch("alice", "bob");
        assert_eq!(left, Entry::Withdraw, "alice owned the row before bob");
        assert!(!asked.is_empty(), "the columns are asked");
        assert!(
            asked.iter().all(|key| key.object == gate),
            "only the gate is asked: {asked:?}"
        );

        let (kept, _) = watch("alice", "alice");
        assert_eq!(kept, Entry::Keep, "alice owns both versions");
    }

    /// Asked the columns of a read the model asks no columns of, the policy
    /// asks the row's relation, since asking nothing would refuse the read.
    #[test]
    fn a_column_question_on_a_read_without_columns_asks_the_row() {
        let transport = Scripted::new([ScriptedReply::message(batch_response([(
            "w0r0n0".to_string(),
            true,
        )]))]);
        let policy = scripted_policy_over(OWNED, transport.clone());
        let docs =
            catalog_helpers::table_id::<Postgres, _>(policy.shapes().catalog(), "docs").unwrap();
        let event =
            TestEvent::<Postgres>::insert(docs, vec![Value::Int(4), Value::String("alice".into())])
                .with_pk_columns([0u16]);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let mut verdicts = vec![Verdict::Deny];

        block_on(policy.may_see_columns(&row, &["user:alice".to_string()], &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow]);
        let request: BatchCheckRequest = decode_request(&transport.calls()[0]);
        let objects: Vec<_> = request
            .checks
            .iter()
            .map(|check| check.tuple_key.as_ref().map(|key| key.object.clone()))
            .collect();
        assert_eq!(objects, [Some(policy.object_of(&row).unwrap())]);
    }

    /// A column the table lacks names no relation, so the question is not put
    /// rather than asked about some other column.
    #[test]
    fn a_column_the_table_lacks_is_not_answered() {
        let (policy, docs) = column_policy::<NeverAsked, Reads>(NeverAsked);
        let event = column_row(docs);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let Asked::Ask(plan) = policy.read_plan(docs).unwrap() else {
            panic!("a granted read is asked");
        };
        let reader = Reads {
            names: &["user:alice"],
            role: "reader",
            read: Some(&[9]),
        };

        let read = policy.read_questions(&row, &plan, core::slice::from_ref(&reader));
        let write = policy.write_plan(
            RowWrite::Delete {
                old: &row,
                read: &[9],
            },
            &reader,
        );

        assert!(matches!(
            read,
            Err(OpenFgaError::StatementNotAnswered { .. })
        ));
        assert!(matches!(
            write,
            Err(OpenFgaError::StatementNotAnswered { .. })
        ));
    }

    /// Rows every acting role may read leave a read with its columns alone to
    /// ask, so no question names the row.
    #[test]
    fn a_read_over_unrestricted_rows_asks_only_its_columns() {
        let (policy, docs) = column_policy_over::<NeverAsked, Reads>(
            "CREATE ROLE app_login LOGIN;
             CREATE ROLE keeper NOLOGIN;
             CREATE ROLE reader NOLOGIN;
             CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, owner_id TEXT);
             ALTER TABLE docs OWNER TO keeper;
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY docs_read ON docs FOR SELECT USING (true);
             GRANT SELECT (title) ON docs TO reader;",
            &["reader"],
            NeverAsked,
        );
        let event = column_row(docs);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let select = by_column(&policy, docs, ActionStatement::Select);
        let Asked::Ask(plan) = policy.read_plan(docs).unwrap() else {
            panic!("a granted read is asked");
        };
        let reader = Reads {
            names: &["user:alice"],
            role: "reader",
            read: Some(&[1]),
        };

        let questions = policy
            .read_questions(&row, &plan, core::slice::from_ref(&reader))
            .unwrap();

        assert!(plan.rows.is_none(), "nothing restricts the rows");
        assert_eq!(
            gate_questions(&questions, &select.gate),
            [(0, column_relation(select, ColumnCommand::Select, "title"))]
        );
        assert_eq!(questions.len(), 1, "the row is not asked about");
    }

    /// A column granted on its own is asked under its own relation when the
    /// catalog wrote it unquoted in mixed case, since the model names it as
    /// PostgreSQL stores it.
    #[test]
    fn an_unquoted_mixed_case_granted_column_asks_its_own_relation() {
        let (policy, docs) = column_policy_over::<NeverAsked, Reads>(
            "CREATE ROLE app_login LOGIN;
             CREATE ROLE keeper NOLOGIN;
             CREATE ROLE reader NOLOGIN;
             CREATE TABLE docs (id INTEGER PRIMARY KEY, Title TEXT, owner_id TEXT);
             ALTER TABLE docs OWNER TO keeper;
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY docs_read ON docs FOR SELECT USING (true);
             GRANT SELECT (Title) ON docs TO reader;",
            &["reader"],
            NeverAsked,
        );
        let event = column_row(docs);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let select = by_column(&policy, docs, ActionStatement::Select);
        let Asked::Ask(plan) = policy.read_plan(docs).unwrap() else {
            panic!("a granted read is asked");
        };
        let reader = Reads {
            names: &["user:alice"],
            role: "reader",
            read: Some(&[1]),
        };

        let questions = policy
            .read_questions(&row, &plan, core::slice::from_ref(&reader))
            .unwrap();

        assert_eq!(
            gate_questions(&questions, &select.gate),
            [(0, column_relation(select, ColumnCommand::Select, "title"))]
        );
    }

    /// A `DELETE` without a `WHERE` reads no column, so it asks no column.
    #[test]
    fn a_write_reading_no_column_asks_no_column() {
        let (policy, docs) = column_policy::<NeverAsked, Reads>(NeverAsked);
        let event = column_row(docs);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let gate = &by_column(&policy, docs, ActionStatement::Delete).gate;
        let writer = Reads {
            names: &["user:alice"],
            role: "writer",
            read: None,
        };

        let Asked::Ask(groups) = policy
            .write_plan(
                RowWrite::Delete {
                    old: &row,
                    read: &[],
                },
                &writer,
            )
            .unwrap()
        else {
            panic!("a granted delete is asked");
        };

        assert!(groups
            .iter()
            .all(|group| gate_questions(group, gate).is_empty()));
    }

    /// Rows nothing restricts settle nothing locally where the columns are asked
    /// as well, so the write reaches the service, which refuses a nameless one.
    #[test]
    fn unrestricted_rows_do_not_grant_a_column_write_locally() {
        let (backend, docs) = column_policy::<NeverAsked, Reads>(NeverAsked);
        let policy = RowPolicy::new(Arc::clone(backend.shapes()), backend);
        let event = column_row(docs);
        let row = EventRow::current(&event, policy.catalog()).unwrap();
        let nameless = Reads {
            names: &[],
            role: "writer",
            read: None,
        };

        let got = block_on(policy.may_write(
            RowWrite::Insert {
                new: &row,
                assigned: &[1],
            },
            &nameless,
        ));

        assert_eq!(got, Ok(Verdict::Deny));
    }

    fn policy_over(sql: &str) -> OpenFgaPolicy<ParserDB, NeverAsked, String, Postgres> {
        let (shapes, model) = translation_over(sql);
        OpenFgaPolicy::new(
            shapes,
            OpenFgaServiceClient::new(NeverAsked),
            "store",
            &model,
        )
        .unwrap()
    }

    fn scripted_policy_over(
        sql: &str,
        transport: Scripted,
    ) -> OpenFgaPolicy<ParserDB, Scripted, String, Postgres> {
        let (shapes, model) = translation_over(sql);
        OpenFgaPolicy::new(
            shapes,
            OpenFgaServiceClient::new(transport),
            "store",
            &model,
        )
        .unwrap()
    }

    /// Row-level security on with no policy: the model refuses every statement.
    const CLOSED: &str = "
CREATE TABLE ledger(id INTEGER PRIMARY KEY, amount INTEGER);
ALTER TABLE ledger ENABLE ROW LEVEL SECURITY;
";

    const OWNED: &str = "
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT);
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY p ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
";

    const UPDATE_TWO_SIDED: &str = "
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, editor_id TEXT);
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY ps ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
CREATE POLICY pu ON docs FOR UPDATE
  USING (owner_id = current_setting('app.user_id', true)) WITH CHECK (editor_id = current_setting('app.user_id', true));
";

    const EXPIRING: &str = "
CREATE TABLE teams(id INTEGER PRIMARY KEY);
CREATE TABLE team_members(team_id INTEGER REFERENCES teams(id), user_id TEXT,
                          expires_at TIMESTAMPTZ);
CREATE TABLE docs(id INTEGER PRIMARY KEY, team_id INTEGER REFERENCES teams(id));
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY p ON docs FOR SELECT USING (
  EXISTS (SELECT 1 FROM team_members
          WHERE team_members.team_id = docs.team_id AND team_members.user_id = current_setting('app.user_id', true)
            AND team_members.expires_at > now()));
";

    fn expiring_diff(shapes: &Shapes<ParserDB>) -> (StoreDiff, Requeries<'_, Postgres>) {
        let members =
            catalog_helpers::table_id::<Postgres, _>(shapes.catalog(), "team_members").unwrap();
        let event = TestEvent::<Postgres>::delete(
            members,
            vec![
                Value::Int(3),
                Value::String("alice".into()),
                Value::String("2027-01-01T00:00:00Z".into()),
            ],
        );
        shapes.diff(&event).unwrap()
    }

    /// A generated reply is encoded and decoded by the upstream `tonic` codec.
    #[test]
    fn a_generated_reply_crosses_the_scripted_transport() {
        let mut response = BatchCheckResponse::default();
        response.result.insert(
            "w0r0n0".to_string(),
            BatchCheckSingleResult {
                check_result: Some(CheckResult::Allowed(true)),
            },
        );
        let transport = Scripted::new([ScriptedReply::message(response)]);
        let policy = scripted_policy_over(CLOSED, transport);

        let got = block_on(policy.batch_check(batch_request(
            "store",
            "",
            &[a_question()],
            ConsistencyPreference::MinimizeLatency,
        )))
        .unwrap();

        assert_eq!(got, BTreeMap::from([("w0r0n0".to_string(), true)]));
    }

    /// The retry setting counts retries after the first transport attempt.
    #[test]
    fn batch_check_stops_after_the_configured_transport_retries() {
        let transport = Scripted::new([
            ScriptedReply::Status(Status::unavailable("offline")),
            ScriptedReply::Status(Status::unavailable("offline")),
            ScriptedReply::Status(Status::unavailable("offline")),
        ]);
        let policy = scripted_policy_over(CLOSED, transport.clone()).connect_retries(2);

        let got = block_on(policy.batch_check(batch_request(
            "store",
            "",
            &[a_question()],
            ConsistencyPreference::MinimizeLatency,
        )));

        assert_eq!(
            got,
            Err(OpenFgaError::Transport {
                attempts: 3,
                message: "offline".to_string(),
            })
        );
        let calls = transport.calls();
        assert_eq!(calls.len(), 3);
        assert!(calls
            .iter()
            .all(|call| call.path == "/openfga.v1.OpenFGAService/BatchCheck"));
        assert!(calls.windows(2).all(|pair| pair[0].body == pair[1].body));
    }

    /// A call that ran past the channel's own timeout is asked again, and the
    /// answer the next attempt brings is the one used.
    ///
    /// tonic reports that timeout as `Cancelled` with the message
    /// `Timeout expired`, and reading it as a rejection would stop the change
    /// stream over one slow answer.
    #[test]
    fn batch_check_asks_again_after_the_call_timed_out() {
        let mut response = BatchCheckResponse::default();
        response.result.insert(
            "w0r0n0".to_string(),
            BatchCheckSingleResult {
                check_result: Some(CheckResult::Allowed(true)),
            },
        );
        let transport = Scripted::new([
            ScriptedReply::Status(Status::cancelled("Timeout expired")),
            ScriptedReply::message(response),
        ]);
        let policy = scripted_policy_over(CLOSED, transport.clone()).connect_retries(1);

        let got = block_on(policy.batch_check(batch_request(
            "store",
            "",
            &[a_question()],
            ConsistencyPreference::MinimizeLatency,
        )));

        assert_eq!(got, Ok(BTreeMap::from([("w0r0n0".to_string(), true)])));
        assert_eq!(transport.calls().len(), 2);
    }

    /// A permanent service status is rejected without retrying.
    #[test]
    fn batch_check_rejects_a_permanent_status_once() {
        let transport = Scripted::new([ScriptedReply::Status(Status::invalid_argument(
            "invalid check",
        ))]);
        let policy = scripted_policy_over(CLOSED, transport.clone());

        let got = block_on(policy.batch_check(batch_request(
            "store",
            "",
            &[a_question()],
            ConsistencyPreference::MinimizeLatency,
        )));

        assert_eq!(
            got,
            Err(OpenFgaError::Rejected {
                message: "invalid check".to_string(),
            })
        );
        assert_eq!(transport.calls().len(), 1);
    }

    /// An omitted correlation is incomplete and leaves its denial unchanged.
    #[test]
    fn an_omitted_batch_answer_stays_denied_and_is_incomplete() {
        let transport = Scripted::new([ScriptedReply::message(BatchCheckResponse::default())]);
        let policy = scripted_policy_over(CLOSED, transport.clone());
        let mut verdicts = [Verdict::Deny];

        let got = block_on(policy.ask(
            vec![a_question()],
            &mut verdicts,
            ConsistencyPreference::MinimizeLatency,
        ));

        assert_eq!(got, Err(OpenFgaError::Incomplete { questions: 1 }));
        assert_eq!(verdicts, [Verdict::Deny]);
        assert_eq!(transport.calls().len(), 1);
    }

    /// A correlation without an answer remains incomplete.
    #[test]
    fn a_malformed_batch_answer_is_incomplete() {
        let transport = Scripted::new([ScriptedReply::message(BatchCheckResponse {
            result: core::iter::once((
                "w0r0n0".to_string(),
                BatchCheckSingleResult { check_result: None },
            ))
            .collect(),
        })]);
        let policy = scripted_policy_over(CLOSED, transport.clone());
        let mut verdicts = [Verdict::Deny];

        let got = block_on(policy.ask(
            vec![a_question()],
            &mut verdicts,
            ConsistencyPreference::MinimizeLatency,
        ));

        assert_eq!(got, Err(OpenFgaError::Incomplete { questions: 1 }));
        assert_eq!(verdicts, [Verdict::Deny]);
        assert_eq!(transport.calls().len(), 1);
    }

    /// A zero batch cap is clamped to one without dropping either question.
    #[test]
    fn a_zero_batch_cap_sends_one_question_per_call() {
        let transport = Scripted::new([
            ScriptedReply::message(batch_response([("first".to_string(), true)])),
            ScriptedReply::message(batch_response([("second".to_string(), true)])),
        ]);
        let policy = scripted_policy_over(CLOSED, transport.clone()).max_checks_per_batch(0);
        let mut verdicts = [Verdict::Deny, Verdict::Deny];

        block_on(policy.ask(
            vec![question(0, "first"), question(1, "second")],
            &mut verdicts,
            ConsistencyPreference::MinimizeLatency,
        ))
        .unwrap();

        assert_eq!(verdicts, [Verdict::Allow, Verdict::Allow]);
        assert_eq!(transport.calls().len(), 2);
    }

    /// A row absent from the naming report causes no service call.
    #[test]
    fn a_row_without_naming_returns_before_the_transport() {
        let (shapes, model) = translation_over_without_naming(OWNED);
        let transport = Scripted::new([]);
        let policy = OpenFgaPolicy::<_, _, String, Postgres>::new(
            shapes,
            OpenFgaServiceClient::new(transport.clone()),
            "store",
            &model,
        )
        .unwrap();
        let docs =
            catalog_helpers::table_id::<Postgres, _>(policy.shapes().catalog(), "docs").unwrap();
        let event =
            TestEvent::<Postgres>::insert(docs, vec![Value::Int(1), Value::String("alice".into())])
                .with_pk_columns([0u16]);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let watchers = ["user:alice".to_string()];
        let mut verdicts = [Verdict::Deny];

        let got = block_on(policy.may_see(&row, &watchers, &mut verdicts));
        let columns = block_on(policy.may_see_columns(&row, &watchers, &mut verdicts));

        assert!(matches!(got, Err(OpenFgaError::RowCannotBeNamed)));
        assert!(matches!(columns, Err(OpenFgaError::RowCannotBeNamed)));
        assert_eq!(verdicts, [Verdict::Deny]);
        assert!(transport.calls().is_empty());
    }

    /// A replacement of a row `UPDATE_TWO_SIDED` judges, with `editor` as the
    /// new editor cell.
    fn two_sided_update(docs: TableId, editor: Value<Postgres>) -> TestEvent<Postgres> {
        TestEvent::<Postgres>::update(
            docs,
            vec![
                Value::Int(4),
                Value::String("alice".into()),
                Value::String("alice".into()),
            ],
            vec![Value::Int(4), Value::String("alice".into()), editor],
        )
        .with_pk_columns([0u16])
    }

    /// A write the model judges on its resulting row, against shapes that never
    /// read the resulting-row report, is refused before any service call
    /// rather than asked on the stored row's object.
    #[test]
    fn a_resulting_judgement_without_the_resulting_row_report_returns_before_the_transport() {
        let (shapes, model) = translation_reading_resulting_rows(UPDATE_TWO_SIDED, false);
        let transport = Scripted::new([]);
        let policy = OpenFgaPolicy::<_, _, String, Postgres>::new(
            shapes,
            OpenFgaServiceClient::new(transport.clone()),
            "store",
            &model,
        )
        .unwrap();
        let docs =
            catalog_helpers::table_id::<Postgres, _>(policy.shapes().catalog(), "docs").unwrap();
        let event = two_sided_update(docs, Value::String("alice".into()));
        let old = EventRow::previous(&event, policy.shapes().catalog()).unwrap();
        let new = EventRow::current(&event, policy.shapes().catalog()).unwrap();

        let got = block_on(policy.may_write(
            RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[],
                read: &[],
            },
            &"user:alice".to_string(),
        ));

        assert_eq!(got, Err(OpenFgaError::RowCannotBeNamed));
        assert!(transport.calls().is_empty());
    }

    /// A fact of the written row that cannot be read off it refuses the write
    /// before any service call, since a check missing that fact would judge a
    /// different row.
    #[test]
    fn an_undecodable_resulting_fact_returns_before_the_transport() {
        let transport = Scripted::new([]);
        let policy = scripted_policy_over(UPDATE_TWO_SIDED, transport.clone());
        let docs =
            catalog_helpers::table_id::<Postgres, _>(policy.shapes().catalog(), "docs").unwrap();
        let event = two_sided_update(docs, Value::Float(1.5));
        let old = EventRow::previous(&event, policy.shapes().catalog()).unwrap();
        let new = EventRow::current(&event, policy.shapes().catalog()).unwrap();

        let got = block_on(policy.may_write(
            RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[],
                read: &[],
            },
            &"user:alice".to_string(),
        ));

        assert!(
            matches!(got, Err(OpenFgaError::ResultingRowUnreadable(_))),
            "{got:?}"
        );
        assert!(transport.calls().is_empty());
    }

    /// A written row whose key cannot be read names no resulting object, so
    /// the write is refused before any service call.
    #[test]
    fn a_written_row_without_a_readable_key_returns_before_the_transport() {
        let transport = Scripted::new([]);
        let policy = scripted_policy_over(UPDATE_TWO_SIDED, transport.clone());
        let docs =
            catalog_helpers::table_id::<Postgres, _>(policy.shapes().catalog(), "docs").unwrap();
        let event = TestEvent::<Postgres>::update(
            docs,
            vec![
                Value::Int(4),
                Value::String("alice".into()),
                Value::String("alice".into()),
            ],
            vec![
                Value::Float(4.5),
                Value::String("alice".into()),
                Value::String("alice".into()),
            ],
        )
        .with_pk_columns([0u16]);
        let old = EventRow::previous(&event, policy.shapes().catalog()).unwrap();
        let new = EventRow::current(&event, policy.shapes().catalog()).unwrap();

        let got = block_on(policy.may_write(
            RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[],
                read: &[],
            },
            &"user:alice".to_string(),
        ));

        assert_eq!(got, Err(OpenFgaError::RowCannotBeNamed));
        assert!(transport.calls().is_empty());
    }

    /// A stored row whose key cannot be read names no object, so the write is
    /// refused before any service call, as a read of that row is.
    #[test]
    fn a_stored_row_without_a_readable_key_returns_before_the_transport() {
        let transport = Scripted::new([]);
        let policy = scripted_policy_over(UPDATE_TWO_SIDED, transport.clone());
        let docs =
            catalog_helpers::table_id::<Postgres, _>(policy.shapes().catalog(), "docs").unwrap();
        let event = TestEvent::<Postgres>::update(
            docs,
            vec![
                Value::Float(4.5),
                Value::String("alice".into()),
                Value::String("alice".into()),
            ],
            vec![
                Value::Int(4),
                Value::String("alice".into()),
                Value::String("alice".into()),
            ],
        )
        .with_pk_columns([0u16]);
        let old = EventRow::previous(&event, policy.shapes().catalog()).unwrap();
        let new = EventRow::current(&event, policy.shapes().catalog()).unwrap();

        let got = block_on(policy.may_write(
            RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[],
                read: &[],
            },
            &"user:alice".to_string(),
        ));

        assert_eq!(got, Err(OpenFgaError::RowCannotBeNamed));
        assert!(transport.calls().is_empty());
    }

    /// The asynchronous read answer remains movable between executor threads.
    #[test]
    fn may_see_returns_a_send_future() {
        fn assert_send<T: Send>(_: &T) {}

        let transport = Scripted::new([ScriptedReply::message(batch_response([(
            "w0r0n0".to_string(),
            true,
        )]))]);
        let policy = scripted_policy_over(OWNED, transport);
        let docs =
            catalog_helpers::table_id::<Postgres, _>(policy.shapes().catalog(), "docs").unwrap();
        let event =
            TestEvent::<Postgres>::insert(docs, vec![Value::Int(1), Value::String("0".into())])
                .with_pk_columns([0u16]);
        let row = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let watchers = ["user:0".to_string()];
        let mut verdicts = [Verdict::Deny];
        let future = policy.may_see(&row, &watchers, &mut verdicts);

        assert_send(&future);
        block_on(future).unwrap();
        assert_eq!(verdicts, [Verdict::Allow]);
    }

    /// A refused existing-row judge prevents a resulting-row request.
    #[test]
    fn a_replacement_stops_after_the_first_refused_judge() {
        let transport = Scripted::new([
            ScriptedReply::message(batch_response([("w0r0n0".to_string(), false)])),
            ScriptedReply::message(batch_response([("w0r0n0".to_string(), true)])),
        ]);
        let policy = scripted_policy_over(UPDATE_TWO_SIDED, transport.clone());
        let docs =
            catalog_helpers::table_id::<Postgres, _>(policy.shapes().catalog(), "docs").unwrap();
        let event = TestEvent::<Postgres>::update(
            docs,
            vec![
                Value::Int(4),
                Value::String("alice".into()),
                Value::String("bob".into()),
            ],
            vec![
                Value::Int(4),
                Value::String("alice".into()),
                Value::String("bob".into()),
            ],
        )
        .with_pk_columns([0u16]);
        let old = EventRow::previous(&event, policy.shapes().catalog()).unwrap();
        let new = EventRow::current(&event, policy.shapes().catalog()).unwrap();

        let got = block_on(policy.may_write(
            RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[],
                read: &[],
            },
            &"user:bob".to_string(),
        ));

        assert_eq!(got, Ok(Verdict::Deny));
        let calls = transport.calls();
        assert_eq!(calls.len(), 1);
        let request: BatchCheckRequest = decode_request(&calls[0]);
        assert_eq!(
            request.checks[0].tuple_key.as_ref().unwrap().relation,
            "can_update_using"
        );
    }

    /// The store read loop observes the configured transport attempt count.
    #[test]
    fn reconcile_records_stops_after_read_transport_retries() {
        let transport = Scripted::new([
            ScriptedReply::Status(Status::unavailable("read offline")),
            ScriptedReply::Status(Status::unavailable("read offline")),
            ScriptedReply::Status(Status::unavailable("read offline")),
        ]);
        let (shapes, model) = translation_over(EXPIRING);
        let (_, requeries) = expiring_diff(&shapes);
        let [Requery::Keyed(requery)] = requeries.as_slice() else {
            panic!("the fixture produces one keyed requery");
        };
        let policy = OpenFgaPolicy::<_, _, String, Postgres>::new(
            Arc::clone(&shapes),
            OpenFgaServiceClient::new(transport.clone()),
            "store",
            &model,
        )
        .unwrap()
        .connect_retries(2);

        let got = block_on(policy.reconcile_records(requery, &[]));

        assert!(matches!(
            got,
            Err(OpenFgaError::Transport {
                attempts: 3,
                ref message,
            }) if message == "read offline"
        ));
        let calls = transport.calls();
        assert_eq!(calls.len(), 3);
        assert!(calls
            .iter()
            .all(|call| call.path == "/openfga.v1.OpenFGAService/Read"));
        assert!(calls.windows(2).all(|pair| pair[0].body == pair[1].body));
    }

    /// The store read loop rejects a permanent status without retrying.
    #[test]
    fn reconcile_records_rejects_a_permanent_read_status_once() {
        let transport = Scripted::new([ScriptedReply::Status(Status::permission_denied(
            "read denied",
        ))]);
        let (shapes, model) = translation_over(EXPIRING);
        let (_, requeries) = expiring_diff(&shapes);
        let [Requery::Keyed(requery)] = requeries.as_slice() else {
            panic!("the fixture produces one keyed requery");
        };
        let policy = OpenFgaPolicy::<_, _, String, Postgres>::new(
            Arc::clone(&shapes),
            OpenFgaServiceClient::new(transport.clone()),
            "store",
            &model,
        )
        .unwrap();

        let got = block_on(policy.reconcile_records(requery, &[]));

        assert!(matches!(
            got,
            Err(OpenFgaError::Rejected { ref message }) if message == "read denied"
        ));
        assert_eq!(transport.calls().len(), 1);
    }

    /// The store write loop observes the configured transport attempt count.
    #[test]
    fn write_records_stops_after_write_transport_retries() {
        let transport = Scripted::new([
            ScriptedReply::Status(Status::unavailable("write offline")),
            ScriptedReply::Status(Status::unavailable("write offline")),
            ScriptedReply::Status(Status::unavailable("write offline")),
        ]);
        let policy = scripted_policy_over(CLOSED, transport.clone()).connect_retries(2);

        let got = block_on(policy.write_records(&[membership_record(None)]));

        assert_eq!(
            got,
            Err(OpenFgaError::Transport {
                attempts: 3,
                message: "write offline".to_string(),
            })
        );
        let calls = transport.calls();
        assert_eq!(calls.len(), 3);
        assert!(calls
            .iter()
            .all(|call| call.path == "/openfga.v1.OpenFGAService/Write"));
        assert!(calls.windows(2).all(|pair| pair[0].body == pair[1].body));
        assert!(calls.iter().all(|call| {
            let request: WriteRequest = decode_request(call);
            request.writes.unwrap().on_duplicate == "ignore"
        }));
    }

    /// The store write loop rejects a permanent status without retrying.
    #[test]
    fn write_records_rejects_a_permanent_write_status_once() {
        let transport = Scripted::new([ScriptedReply::Status(Status::permission_denied(
            "write denied",
        ))]);
        let policy = scripted_policy_over(CLOSED, transport.clone());

        let got = block_on(policy.write_records(&[membership_record(None)]));

        assert_eq!(
            got,
            Err(OpenFgaError::Rejected {
                message: "write denied".to_string(),
            })
        );
        assert_eq!(transport.calls().len(), 1);
    }

    /// A split difference removes first, then sends every write chunk.
    #[test]
    fn a_split_difference_sends_deletes_before_writes() {
        let transport = Scripted::new([
            ScriptedReply::message(WriteResponse {}),
            ScriptedReply::message(WriteResponse {}),
            ScriptedReply::message(WriteResponse {}),
        ]);
        let policy = scripted_policy_over(CLOSED, transport.clone());
        let added: Vec<Record> = (0..=MAX_TUPLES_PER_WRITE)
            .map(|nth| Record {
                object: alloc::format!("docs:{nth}"),
                relation: test_names::relation("owner"),
                subject: "user:alice".to_string(),
                context: None,
            })
            .collect();
        let diff = StoreDiff {
            added,
            removed: vec![membership_record(None)],
        };

        block_on(policy.apply(&diff)).unwrap();

        let calls = transport.calls();
        assert_eq!(calls.len(), 3);
        let first: WriteRequest = decode_request(&calls[0]);
        assert!(first.writes.is_none());
        let deletes = first.deletes.unwrap();
        assert_eq!(deletes.tuple_keys.len(), 1);
        assert_eq!(deletes.on_missing, "ignore");
        let second: WriteRequest = decode_request(&calls[1]);
        assert!(second.deletes.is_none());
        let writes = second.writes.unwrap();
        assert_eq!(writes.tuple_keys.len(), MAX_TUPLES_PER_WRITE);
        assert_eq!(writes.on_duplicate, "ignore");
        let third: WriteRequest = decode_request(&calls[2]);
        assert!(third.deletes.is_none());
        let final_writes = third.writes.unwrap();
        assert_eq!(final_writes.on_duplicate, "ignore");
        let boundary = final_writes.tuple_keys;
        assert_eq!(boundary.len(), 1);
        assert_eq!(boundary[0].object, "docs:100");
    }

    /// A refusal the model states is an answer, so it comes back as a denial
    /// rather than as [`OpenFgaError::StatementNotAnswered`]. The difference
    /// decides what a caller does with it: an unanswered statement is held and
    /// retried, and the retry fails identically, while a denial is final.
    #[test]
    fn a_write_the_model_refuses_is_denied_without_asking() {
        let policy = policy_over(CLOSED);
        let ledger = catalog_helpers::table_id::<crate::backend::Postgres, _>(
            policy.shapes().catalog(),
            "ledger",
        )
        .unwrap();
        let event = TestEvent::<Postgres>::insert(ledger, vec![Value::Int(4), Value::Int(7)])
            .with_pk_columns([0u16]);
        let view = EventRow::current(&event, policy.shapes().catalog()).unwrap();

        let got = block_on(policy.may_write(
            RowWrite::Insert {
                new: &view,
                assigned: &[],
            },
            &"user:alice".to_string(),
        ));

        assert_eq!(got, Ok(Verdict::Deny), "nobody may write this table");
    }

    /// The same for a read, which is a different path with the same rule. Every
    /// watcher is denied, and the buffer the caller pre-filled is what says so.
    #[test]
    fn a_read_the_model_refuses_denies_every_watcher_without_asking() {
        let policy = policy_over(CLOSED);
        let ledger = catalog_helpers::table_id::<crate::backend::Postgres, _>(
            policy.shapes().catalog(),
            "ledger",
        )
        .unwrap();
        let event = TestEvent::<Postgres>::insert(ledger, vec![Value::Int(4), Value::Int(7)])
            .with_pk_columns([0u16]);
        let view = EventRow::current(&event, policy.shapes().catalog()).unwrap();
        let watchers = ["user:alice".to_string(), "user:bob".to_string()];
        let mut verdicts = vec![Verdict::Deny; 2];

        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(
            verdicts,
            [Verdict::Deny, Verdict::Deny],
            "nobody reads this table"
        );
    }

    /// And a table the model does grant reads on still names the relation to
    /// ask, so the refusal above is read off the report rather than standing in
    /// for every table.
    #[test]
    fn a_read_the_model_grants_still_names_its_relation() {
        let policy = policy_over(
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT);
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));",
        );
        let docs = catalog_helpers::table_id::<crate::backend::Postgres, _>(
            policy.shapes().catalog(),
            "docs",
        )
        .unwrap();

        let asked = policy.read_plan(docs).unwrap();
        let Asked::Ask(plan) = asked else {
            panic!("a granted read names the relation that answers it");
        };
        assert_eq!(plan.rows.map(RelationName::as_str), Some("can_select"));
        assert!(plan.columns.is_none(), "no column grant narrows the read");
    }

    /// One fact stated twice with different conditions must not be deleted
    /// with nothing written back.
    ///
    /// The removal reads a map of what is wanted and the write walks the
    /// records, so the two have to collapse a duplicate the same way. Reading
    /// the last for one and the first for the other takes the tuple out and
    /// puts nothing in its place, which is a grant silently lost. The group
    /// path refuses such a union outright; this is the keyed path, which has
    /// one query and no group to refuse it.
    #[test]
    fn a_duplicate_fact_under_two_conditions_is_never_deleted_outright() {
        let held = membership_record(Some("when_one"));
        let stored = BTreeMap::from([(triple_of(&held), held.context.as_ref().map(condition_of))]);

        let moved = difference(&stored, [held, membership_record(Some("when_two"))].iter());

        assert!(
            moved.removed.is_empty(),
            "the fact is still stated, so nothing may be withdrawn: {moved:?}"
        );
        assert!(
            moved.added.is_empty(),
            "and it is already stored as the record the write would send: {moved:?}"
        );
    }

    /// A withdrawn fact names the bearer whose grant it withdrew.
    ///
    /// A conditional grant states the wildcard as its subject, so its triple
    /// says only that somebody lost access. The bearer is written in the
    /// context, and a consumer narrowing the withdrawal to it has nowhere else
    /// to read it, since the object id encodes the key under an encoding only
    /// rls2fga can spell.
    #[test]
    fn a_withdrawn_fact_carries_the_context_it_withdrew() {
        let (gate, condition) = test_names::gated_relation();
        let granted = |object: &str, bearer: &str| Record {
            object: String::from(object),
            relation: gate.clone(),
            subject: "user:*".to_string(),
            context: Some(RecordContextValue {
                condition: condition.clone(),
                values: BTreeMap::from([("viewer".to_string(), String::from(bearer))]),
            }),
        };
        let held = granted("shares:1|~6b65793a61", "key:r86k-a");
        let stated = granted("shares:1|~6b65793a62", "key:r86k-b");
        let stored = BTreeMap::from([(triple_of(&held), held.context.as_ref().map(condition_of))]);

        let moved = difference(&stored, core::slice::from_ref(&stated).iter());

        let [withdrawn] = moved.removed.as_slice() else {
            panic!("the fact the store held alone is withdrawn: {moved:?}");
        };
        assert_eq!(
            withdrawn.context, held.context,
            "the withdrawal carries the context it deleted, not the one it wrote"
        );
        assert_eq!(moved.added, vec![stated], "and the fresh grant is written");
    }

    /// A condition that moved on one triple withdraws the bearer that held it
    /// and grants the one that holds it now.
    ///
    /// The context is no part of the server's tuple key, so this key stands on
    /// both sides of the difference, and reading the withdrawal off the key
    /// alone would name the new bearer as the one that lost access. The two
    /// halves have to disagree about the context and agree about everything
    /// else.
    #[test]
    fn a_context_that_moved_on_one_triple_withdraws_the_bearer_that_held_it() {
        let (gate, condition) = test_names::gated_relation();
        let granted = |bearer: &str| Record {
            object: "shares:1|~6b65793a61".to_string(),
            relation: gate.clone(),
            subject: "user:*".to_string(),
            context: Some(RecordContextValue {
                condition: condition.clone(),
                values: BTreeMap::from([("viewer".to_string(), String::from(bearer))]),
            }),
        };
        let held = granted("key:r86k-a");
        let stated = granted("key:r86k-b");
        let stored = BTreeMap::from([(triple_of(&held), held.context.as_ref().map(condition_of))]);

        let moved = difference(&stored, core::slice::from_ref(&stated).iter());

        let [withdrawn] = moved.removed.as_slice() else {
            panic!("the key is withdrawn and written again: {moved:?}");
        };
        assert_eq!(
            withdrawn.context, held.context,
            "the withdrawal names the bearer that held the grant"
        );
        assert_eq!(
            moved.added,
            vec![stated],
            "and the grant is written under the bearer that holds it now"
        );
    }

    /// A stored context whose value is not a string reports no context at all.
    ///
    /// Every context this policy writes renders its values as the tuple SQL
    /// rendered them, so anything else is somebody else's tuple. A rendering
    /// invented for it would name a bearer nothing granted, and `1` against
    /// `1.00` is the same value under two names, so a consumer would narrow a
    /// withdrawal to the wrong holder and leave the row where it is.
    #[test]
    fn a_context_value_that_is_not_a_string_is_not_rendered() {
        let held = membership_record(Some("when_two"));
        let stored = BTreeMap::from([(
            triple_of(&held),
            Some(RelationshipCondition {
                name: "when_two".to_string(),
                context: Some(Struct {
                    fields: core::iter::once((
                        "expires_at".to_string(),
                        ProstValue {
                            kind: Some(Kind::NumberValue(1.0)),
                        },
                    ))
                    .collect(),
                }),
            }),
        )]);

        let moved = difference(&stored, core::iter::empty::<&Record>());

        let [withdrawn] = moved.removed.as_slice() else {
            panic!("an empty replay withdraws what the store held: {moved:?}");
        };
        assert!(
            withdrawn.context.is_none(),
            "a value this policy could not have written is not spelled: {withdrawn:?}"
        );
    }

    fn membership_record(condition: Option<&str>) -> Record {
        Record {
            object: "teams:3".to_string(),
            relation: test_names::relation("owner"),
            subject: "user:alice".to_string(),
            context: condition.map(|condition| RecordContextValue {
                condition: ConditionName::canonicalized(condition),
                values: BTreeMap::new(),
            }),
        }
    }

    /// Two membership sources beside a row-settled owner. Pooled onto one
    /// relation, a sweep has a group and a region the load owns.
    const SWEEP: &str = "
CREATE TABLE teams(id INTEGER PRIMARY KEY);
CREATE TABLE team_members(team_id INTEGER REFERENCES teams(id), user_id TEXT);
CREATE TABLE team_guests(team_id INTEGER REFERENCES teams(id), user_id TEXT,
                         expires_at TIMESTAMPTZ);
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT);
ALTER TABLE teams ENABLE ROW LEVEL SECURITY;
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY t ON teams FOR SELECT USING (
  EXISTS (SELECT 1 FROM team_members
          WHERE team_members.team_id = teams.id AND team_members.user_id = current_setting('app.user_id', true))
  OR EXISTS (SELECT 1 FROM team_guests
          WHERE team_guests.team_id = teams.id AND team_guests.user_id = current_setting('app.user_id', true)
            AND team_guests.expires_at > now()));
CREATE POLICY d ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
";

    /// `SWEEP` with its two membership sources stating one relation, so the region is shared.
    fn sweep_shapes() -> Arc<Shapes<ParserDB>> {
        Arc::new(test_pooling::shapes(
            SWEEP,
            "team_guests",
            "team_members",
            |shapes, translation| {
                let naming = Cow::from(translation.row_naming()).into_owned();
                shapes
                    .with_row_naming(&naming)
                    .with_action_relations(translation.action_relations())
            },
        ))
    }

    /// Canned replays, each recognised by the table its SQL reads.
    struct Canned(Vec<(&'static str, Vec<Record>)>);

    impl Replayer for Canned {
        type Error = core::convert::Infallible;

        fn replay(
            &self,
            member: &Replay,
        ) -> impl Future<Output = Result<Vec<Record>, Self::Error>> + Send {
            let (_, rows) = self
                .0
                .iter()
                .find(|(table, _)| member.sql().contains(table))
                .unwrap_or_else(|| panic!("no canned rows for {}", member.sql()));
            core::future::ready(Ok(rows.clone()))
        }
    }

    /// The model the sweep's reconcile tests ask against.
    fn sweep_model() -> AuthorizationModel {
        translation_over(SWEEP).1
    }

    fn fact(object: &str, relation: &RelationName, subject: &str) -> Record {
        Record {
            object: object.to_string(),
            relation: relation.clone(),
            subject: subject.to_string(),
            context: None,
        }
    }

    fn stored(records: &[&Record]) -> ReadResponse {
        ReadResponse {
            tuples: records
                .iter()
                .map(|record| Tuple {
                    key: Some(tuple_of(record)),
                    timestamp: None,
                })
                .collect(),
            continuation_token: String::new(),
        }
    }

    /// The owner the load states, the member the group replays, and a fact in a
    /// relation nothing declares.
    fn sweep_facts(shapes: &Shapes<ParserDB>) -> (Record, Record, Record) {
        let [group] = shapes.materialisations() else {
            panic!("one shared region: {:?}", shapes.materialisations());
        };
        let member = group.region().parts()[0].relation();
        (
            fact("docs:1", &test_names::relation("owner"), "user:alice"),
            fact("teams:3", member, "user:alice"),
            fact("docs:4", &RelationName::canonicalized("viewer"), "user:bob"),
        )
    }

    /// A store already equal to the load costs the one read and sends nothing.
    #[test]
    fn an_equal_store_costs_the_read_and_no_write() {
        let shapes = sweep_shapes();
        let (owner, member, stray) = sweep_facts(&shapes);
        let transport = Scripted::new([ScriptedReply::message(stored(&[&owner, &member, &stray]))]);
        let policy = OpenFgaPolicy::<_, _, String, Postgres>::new(
            Arc::clone(&shapes),
            OpenFgaServiceClient::new(transport.clone()),
            "store",
            &sweep_model(),
        )
        .unwrap();
        let replay = Canned(vec![
            ("team_members", vec![member]),
            ("team_guests", Vec::new()),
        ]);

        let reports = block_on(policy.reconcile_store(core::slice::from_ref(&owner), &replay));

        assert_eq!(reports, Ok(Vec::new()));
        let calls = transport.calls();
        assert_eq!(calls.len(), 1, "the read and nothing else");
        assert_eq!(calls[0].path, "/openfga.v1.OpenFGAService/Read");
    }

    /// One fact the load states under two conditions stops the pass after the
    /// read and before any write.
    #[test]
    fn an_ambiguous_load_is_refused_before_any_write() {
        let shapes = sweep_shapes();
        let (owner, member, _) = sweep_facts(&shapes);
        let transport = Scripted::new([ScriptedReply::message(stored(&[]))]);
        let policy = OpenFgaPolicy::<_, _, String, Postgres>::new(
            Arc::clone(&shapes),
            OpenFgaServiceClient::new(transport.clone()),
            "store",
            &sweep_model(),
        )
        .unwrap();
        let gated = Record {
            context: Some(RecordContextValue {
                condition: ConditionName::canonicalized("when_owner"),
                values: BTreeMap::new(),
            }),
            ..owner.clone()
        };
        let replay = Canned(vec![
            ("team_members", vec![member]),
            ("team_guests", Vec::new()),
        ]);

        let refused = block_on(policy.reconcile_store(&[owner, gated], &replay));

        assert!(
            matches!(&refused, Err(ReconcileError::Contradiction(fact)) if fact.contains("docs:1")),
            "{refused:?}"
        );
        assert_eq!(transport.calls().len(), 1, "the read and no write");
    }

    /// A replay the database could not run.
    struct Unreachable;

    impl Replayer for Unreachable {
        type Error = &'static str;

        fn replay(
            &self,
            _member: &Replay,
        ) -> impl Future<Output = Result<Vec<Record>, Self::Error>> + Send {
            core::future::ready(Err("the database is unreachable"))
        }
    }

    /// A group replay that fails stops the pass before the load's own region,
    /// whose difference is already known, is written.
    #[test]
    fn a_failing_replay_leaves_the_loads_difference_unsent() {
        let shapes = sweep_shapes();
        let (owner, _, _) = sweep_facts(&shapes);
        let transport = Scripted::new([ScriptedReply::message(stored(&[&owner]))]);
        let policy = OpenFgaPolicy::<_, _, String, Postgres>::new(
            Arc::clone(&shapes),
            OpenFgaServiceClient::new(transport.clone()),
            "store",
            &sweep_model(),
        )
        .unwrap();

        let refused = block_on(policy.reconcile_store(&[], &Unreachable));

        assert_eq!(
            refused,
            Err(ReconcileError::Replay("the database is unreachable"))
        );
        assert_eq!(transport.calls().len(), 1, "the read and no write");
    }

    /// A replay returning a fact outside its group's region is refused before
    /// anything is written, including the load's pending addition.
    #[test]
    fn a_replay_outside_its_region_is_refused_before_any_write() {
        let shapes = sweep_shapes();
        let (owner, _, _) = sweep_facts(&shapes);
        let transport = Scripted::new([ScriptedReply::message(stored(&[]))]);
        let policy = OpenFgaPolicy::<_, _, String, Postgres>::new(
            Arc::clone(&shapes),
            OpenFgaServiceClient::new(transport.clone()),
            "store",
            &sweep_model(),
        )
        .unwrap();
        let replay = Canned(vec![
            ("team_members", vec![owner.clone()]),
            ("team_guests", Vec::new()),
        ]);

        let refused = block_on(policy.reconcile_store(core::slice::from_ref(&owner), &replay));

        assert!(
            matches!(&refused, Err(ReconcileError::OutOfRegion(fact)) if fact.contains("docs:1")),
            "{refused:?}"
        );
        assert_eq!(transport.calls().len(), 1, "the read and no write");
    }
}
