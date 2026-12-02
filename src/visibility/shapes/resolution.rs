#[cfg(feature = "visibility-openfga")]
use alloc::collections::BTreeSet;
use alloc::string::{String, ToString};
use alloc::sync::Arc;
use alloc::vec::Vec;

use core::ops::Not;
use hashbrown::HashMap;
#[cfg(feature = "visibility-openfga")]
use rls2fga_types::identity::encode_part;
#[cfg(feature = "visibility-openfga")]
use rls2fga_types::ColumnRelations;
use rls2fga_types::TranslationNote;
use rls2fga_types::{ActionAnswer, ActionJudgement, ActionRelations, ActionStatement};
use rls2fga_types::{Record, RecordDerivation, RecordDescription};
use rls2fga_types::{RelationShapes, RequestPredicate, RowDecision};
use rls2fga_types::{ResultingRow, RowNaming};
#[cfg(feature = "visibility-openfga")]
use sql_traits::traits::{ColumnLike, TableLike};

use rls2fga_types::{ColumnName, RelationName, TableId as ContractTableId, TypeName};
use sql_traits::prelude::DatabaseLike;

use crate::visibility::records::{grants_everyone, is_evaluable};
use crate::visibility::store::{
    name_gap, Enumeration, Materialisation, Region, Replay, Uncovered, UncoveredReason,
};
use crate::{catalog_helpers, ColumnId, TableId};

use super::required_parameter::{RequiredParameter, TableShapes};

/// One translation's descriptions, indexed for every reader of them.
///
/// Build it from [`Translation`](rls2fga::translator::Translation) and the
/// catalog those relations were planned against, then share it.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use subql::backend::Postgres;
/// use rls2fga_types::ConfidenceLevel;
/// use rls2fga::translator::TranslatorBuilder;
/// use sqlparser::{ast::DataType, dialect::PostgreSqlDialect};
/// use sql_traits::structs::{Deployment, SessionSetting, SettingValue};
/// use rls2fga_types::ActionStatement;
/// use subql::visibility::shapes::Shapes;
/// use subql::visibility::store::Enumeration;
/// use subql::{catalog_helpers, ParserDB};
///
/// let db = ParserDB::parse::<PostgreSqlDialect>(
///     "CREATE ROLE app_user LOGIN;
///      CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT);
///      GRANT SELECT ON docs TO app_user;
///      ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
///      CREATE POLICY p ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));",
/// )?;
/// let docs = catalog_helpers::table_id::<subql::backend::Postgres, _>(&db, "docs").expect("docs is in the catalog");
///
/// let deployment = Deployment::new(
///     "app_user",
///     ["app_user"],
///     [SessionSetting::value("app.user_id", SettingValue::Caller(DataType::Text))?],
/// )?;
/// let translator = TranslatorBuilder::new(deployment)
///     .with_min_confidence(ConfidenceLevel::B)
///     .build();
/// let outputs = translator.translate(&db)?.outputs_accepting_gaps();
/// let translation = outputs.translation();
/// // A skipped query carries no description, so this drops exactly the
/// // entries that enumerate nothing.
/// let enumerations: Vec<Enumeration<'_>> = outputs
///     .tuple_queries()
///     .iter()
///     .filter_map(Enumeration::of)
///     .collect();
/// let naming = std::borrow::Cow::from(translation.row_naming()).into_owned();
/// let answers = translation.action_relations().to_vec();
///
/// let shapes = Arc::new(
///     Shapes::new::<Postgres>(db, translation.relations(), &enumerations)
///         .with_row_naming(&naming)
///         .with_action_relations(&answers)
///         .with_resulting_rows(translation.resulting_rows()),
/// );
///
/// assert!(shapes.answers_locally(docs, ActionStatement::Select));
/// // The model calls a row of `docs` by its own type and key.
/// let named = shapes.naming(docs).expect("docs names its rows");
/// assert_eq!(named.type_name, "docs");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct Shapes<DB> {
    db: DB,
    /// Only the recipes that can be evaluated from a row image, keyed by the
    /// table whose rows they judge, the type the relation is defined on and
    /// the relation they decide. Absent means delegate.
    ///
    /// Keyed by relation rather than by a fixed set of actions, because which
    /// relations answer a statement is the model's to say and varies with the
    /// clauses a policy wrote. Keyed by type as well, because the type judging
    /// a written row repeats the stored type's relation names and holds no
    /// record, so none of its relations is decided from a row.
    recipes: Recipes,
    /// What the model says answers each statement, by the type it is asked on.
    answers: HashMap<String, HashMap<ActionStatement, ActionAnswer>>,
    /// Every shape indexed by the table whose changes move it, which is a wider
    /// index than the answering one: a shape may describe one type from another
    /// table's rows.
    by_table: HashMap<TableId, TableShapes>,
    /// Shapes whose records nothing here can keep current.
    uncovered: Vec<Uncovered>,
    /// Every region reconciled as one unit, which a table's entry indexes into.
    groups: Vec<Materialisation>,
    /// Regions a full load is the whole truth for, one per shape that
    /// maintains itself.
    ///
    /// Only the placement above knows that a region holds exactly one
    /// producer's facts, which is what makes that producer's rows the whole
    /// truth for it and nothing else's.
    load: Vec<Region>,
    /// How the model names a row of each table it names rows of.
    naming: HashMap<TableId, RowNaming>,
    /// How a check names and states the row a write to each table produces.
    resulting: HashMap<TableId, ResultingRow>,
    /// Parameters every question's context has to carry.
    parameters: Vec<RequiredParameter>,
    /// Role objects for request-local OpenFGA tuples, keyed by encoded role.
    #[cfg(feature = "visibility-openfga")]
    acting: HashMap<String, String>,
}

impl<DB: DatabaseLike> Shapes<DB> {
    /// Index `relations` against the catalog `db`.
    ///
    /// A recipe is kept only when it is one of the actions consulted, one row
    /// decides it, every leaf shape is evaluable from a row image, and every
    /// leaf reads the one table the recipe is then keyed by. A leaf granting
    /// everyone is kept only when each of its shapes states an unconditional
    /// wildcard. Everything else is simply absent, and an absent recipe
    /// delegates.
    ///
    /// `can_update` is never one of them. It is
    /// `can_update_using and can_update_check`, an intersection across the row
    /// as it is and the row as it will be, so a replacement consults the two
    /// halves against the version each judges. Keying the conjunction and
    /// evaluating it against one image asks whether the **new** owner is the
    /// caller, which grants a caller who holds nothing and writes themselves in
    /// as owner and editor.
    ///
    /// A shape reading a table the catalog does not know is skipped rather than
    /// reported: that table produces no events here, so skipping it introduces
    /// no staleness and there would be no remedy to name.
    #[must_use]
    pub fn new<B: crate::backend::Backend>(
        db: DB,
        relations: &[RelationShapes],
        enumerations: &[Enumeration<'_>],
    ) -> Self {
        let mut recipes = HashMap::new();
        let mut by_table: HashMap<TableId, TableShapes> = HashMap::new();
        let mut uncovered = Vec::new();

        let producers = producers(relations);
        let plan = plan_groups(&producers, enumerations);

        for entry in relations {
            index_recipe::<B, DB>(&db, entry, &mut recipes);
        }
        #[cfg(feature = "visibility-openfga")]
        let acting = {
            let mut acting = HashMap::new();
            for enumeration in enumerations {
                let RecordDerivation::Constant { record } = &enumeration.description.derivation
                else {
                    continue;
                };
                // Other constant producers name wildcards instead of role usersets.
                let Some(object) = record.subject.strip_suffix("#usage") else {
                    continue;
                };
                let Some((_, encoded_role)) = object.split_once(':') else {
                    continue;
                };
                if !acting.contains_key(encoded_role) {
                    acting.insert(encoded_role.to_string(), object.to_string());
                }
            }
            acting
        };
        for (position, producer) in producers.iter().enumerate() {
            index_shape::<B, DB>(
                &db,
                producer,
                plan.of(position),
                &mut by_table,
                &mut uncovered,
            );
        }
        // A region is the load's only when one tuple query enumerates it, since
        // a load holding none of its rows would read as the region being empty.
        let load: Vec<Region> = producers
            .into_iter()
            .enumerate()
            .filter(|(position, producer)| {
                plan.of(*position) == Placement::Alone
                    && enumeration_of(producer.shape, enumerations).is_some()
            })
            .filter_map(|(_, producer)| producer.region)
            .collect();

        Self {
            db,
            recipes,
            by_table,
            uncovered,
            groups: plan.groups,
            load,
            answers: HashMap::new(),
            naming: HashMap::new(),
            resulting: HashMap::new(),
            parameters: Vec::new(),
            #[cfg(feature = "visibility-openfga")]
            acting,
        }
    }

    /// Take how the model names each table's rows, from
    /// [`Translation::row_naming`](rls2fga::translator::Translation::row_naming).
    ///
    /// A reader that has to name a row refuses without this rather than
    /// guessing a name, because a guessed name reaches another row.
    #[must_use]
    pub fn with_row_naming(mut self, naming: &[RowNaming]) -> Self {
        self.naming = naming
            .iter()
            .filter_map(|entry| {
                catalog_helpers::contract_table_id(&self.db, &entry.table)
                    .map(|id| (id, entry.clone()))
            })
            .collect();
        self
    }

    /// Take how a check names the row a write produces and which facts it
    /// carries, from
    /// [`Translation::resulting_rows`](rls2fga::translator::Translation::resulting_rows).
    ///
    /// A reader asking about such a row refuses without this, because the
    /// stored row's object already holds the stored row's facts, and a check
    /// there reads both versions at once.
    #[must_use]
    pub fn with_resulting_rows(mut self, rows: &[ResultingRow]) -> Self {
        self.resulting = rows
            .iter()
            .filter_map(|row| {
                catalog_helpers::contract_table_id(&self.db, &row.table).map(|id| (id, row.clone()))
            })
            .collect();
        self
    }

    /// Take the parameters every question's context has to carry, read out of
    /// [`Translation::notes`](rls2fga::translator::Translation::notes). The note's
    /// own list report carries `list`, because a JSON-array set names no separator.
    #[must_use]
    pub fn with_required_parameters(mut self, notes: &[TranslationNote]) -> Self {
        self.parameters = notes
            .iter()
            .filter_map(|note| match note {
                TranslationNote::CallerSuppliesConditionParameter {
                    parameter,
                    setting_key,
                    is_list,
                    row_fields,
                    normalization,
                    // The separator spells the Postgres join and the deployment owns it,
                    // so the index leaves it to the deployment and names the list by the
                    // report.
                    separator: _,
                } => Some(RequiredParameter {
                    parameter: parameter.clone(),
                    setting_key: setting_key.clone(),
                    list: *is_list,
                    row_fields: row_fields.clone(),
                    normalization: *normalization,
                }),
                _ => None,
            })
            .collect();
        self
    }

    /// The catalog every reader resolves tables against.
    pub const fn catalog(&self) -> &DB {
        &self.db
    }

    /// Take what the model says answers each statement, from
    /// [`Translation::action_relations`](rls2fga::translator::Translation::action_relations).
    ///
    /// Which relations answer a replacement depends on whether a policy spelled
    /// its two clauses separately, and only the model knows which shape a schema
    /// produced. Without this a reader has to guess, and a reader that guesses
    /// asks for relations the model does not define.
    #[must_use]
    pub fn with_action_relations(mut self, answers: &[ActionRelations]) -> Self {
        self.answers.clear();
        for entry in answers {
            // Keyed by the type name as text, because the naming report spells a
            // type name as a `String` while this one spells it as a `TypeName`,
            // and text is what the two share. Nested so a lookup borrows the
            // name rather than cloning it.
            self.answers
                .entry_ref(entry.type_name.as_str())
                .or_default()
                .insert(entry.statement, entry.answer.clone());
        }
        self
    }

    /// What answers `statement` on rows of `table`, or [`None`] when nothing
    /// said.
    ///
    /// [`None`] means the index was built without the naming or the action
    /// report, or neither covered the table, and either way a reader has to
    /// delegate rather than pick a relation itself.
    #[must_use]
    pub fn answer(&self, table: TableId, statement: ActionStatement) -> Option<&ActionAnswer> {
        self.naming
            .get(&table)
            .and_then(|named| self.answers.get(named.type_name.as_str()))
            .and_then(|answers| answers.get(&statement))
    }

    /// Whether a question about `statement` on a row of `table` can be answered
    /// without a round trip.
    ///
    /// Reports the recipes, not the row: a row whose cell fails to decode is
    /// still delegated, and so is a watcher that cannot supply a value a recipe
    /// compares against.
    ///
    /// A refusal counts, because it is knowledge rather than the absence of it,
    /// and it is the cheapest answer there is: nobody is granted, so no watcher
    /// needs a question.
    #[must_use]
    pub fn answers_locally(&self, table: TableId, statement: ActionStatement) -> bool {
        match self.answer(table, statement) {
            // Everybody or nobody. Which of the two is the verdict's business,
            // and either way the report answered and no watcher needs a
            // question.
            Some(ActionAnswer::Unrestricted | ActionAnswer::Denied) => true,
            Some(ActionAnswer::Judged(judges)) => {
                // Nothing to require is not a grant, so an empty list is not an
                // answer.
                judges.is_empty().not()
                    && judges
                        .iter()
                        .all(|judge| self.recipe(table, judge).is_some())
            }
            // A relation fusing both versions answers from neither image, and a
            // column answer is asked for the caller's acting role, which no row holds.
            _ => false,
        }
    }

    /// The relation `relations` asks on its gate for each of `columns` of
    /// `table`, each once, or [`None`] for a column `table` lacks.
    ///
    /// A column granted on its own is keyed by the name PostgreSQL stores,
    /// which is how `rls2fga` names it.
    #[cfg(feature = "visibility-openfga")]
    pub(crate) fn column_relations<'r>(
        &self,
        table: TableId,
        relations: &'r ColumnRelations,
        columns: &[ColumnId],
    ) -> Option<BTreeSet<&'r RelationName>> {
        let entry = self.db.table_by_id(usize::try_from(table).ok()?)?;
        columns
            .iter()
            .map(|&column| {
                let name = entry
                    .column_by_id(usize::from(column), &self.db)
                    .ok()??
                    .stored_column_name();
                Some(
                    relations
                        .columns
                        .get(name.as_ref())
                        .unwrap_or(&relations.on_table),
                )
            })
            .collect()
    }

    /// The recipe deciding `judgement` on a row of `table`, or [`None`] to
    /// delegate.
    #[must_use]
    pub fn recipe(&self, table: TableId, judgement: &ActionJudgement) -> Option<&RowDecision> {
        self.recipes
            .get(&table)?
            .get(&judgement.type_name)?
            .get(&judgement.relation)
    }

    /// How the model names a row of `table`, or [`None`] when it names none.
    #[must_use]
    pub fn naming(&self, table: TableId) -> Option<&RowNaming> {
        self.naming.get(&table)
    }

    /// How a check names and states the row a write to `table` produces, or
    /// [`None`] when the model judges no such row.
    #[must_use]
    pub fn resulting_row(&self, table: TableId) -> Option<&ResultingRow> {
        self.resulting.get(&table)
    }

    /// The parameters every question's context has to carry.
    #[must_use]
    pub fn required_parameters(&self) -> &[RequiredParameter] {
        &self.parameters
    }

    /// The configured role object for a request-local OpenFGA tuple.
    #[cfg(feature = "visibility-openfga")]
    #[must_use]
    pub(crate) fn acting_object(&self, role: &str) -> Option<&str> {
        let encoded = encode_part(role);
        self.acting.get(encoded.as_ref()).map(String::as_str)
    }

    /// Whether any recipe needs a condition parameter the caller's context must
    /// carry. A recipe the request decides by its acting role alone asks the
    /// caller nothing, since the check states the kind in every call.
    ///
    /// A reader that finds this true and
    /// [`required_parameters`](Self::required_parameters) empty was built
    /// without the report and refuses rather than sending contexts that are
    /// silently incomplete.
    #[must_use]
    pub fn has_request_gated_recipe(&self) -> bool {
        self.recipes
            .values()
            .flat_map(HashMap::values)
            .flat_map(HashMap::values)
            .any(is_request_gated)
    }

    /// Shapes whose records this cannot keep current, settled once at
    /// construction because it depends on the schema rather than on any row.
    #[must_use]
    pub fn uncovered(&self) -> &[Uncovered] {
        &self.uncovered
    }

    /// Every region reconciled as one unit, which the load runs in full.
    ///
    /// The load and an event run the same operation: the load runs all of
    /// these, an event runs the ones its own change obliged. That is what makes
    /// the load self-healing, and it is why the replay path is exercised by
    /// every fixture at startup rather than only by a change that happens to
    /// arrive.
    #[must_use]
    pub fn materialisations(&self) -> &[Materialisation] {
        &self.groups
    }

    /// Every region a full load is the whole truth for, one per shape that
    /// maintains itself.
    ///
    /// A shape maintains itself when it is the only producer stating facts in
    /// its region, so the region is that shape's whole family and the rows a
    /// load returns for it are neither more nor less than the facts it holds.
    /// That pair is what earns a delete, and it is why a region under a
    /// [`Materialisation`]'s authority is absent here, since the union of that
    /// group's replays is its whole truth rather than the caller's rows.
    ///
    /// Regions here overlap neither one another nor any
    /// [`materialisations`](Self::materialisations) region, because overlap is
    /// what gathers producers into a group and what is left alone overlaps
    /// nothing. A region nothing can place is absent from both lists and
    /// nothing may delete over it, which [`uncovered`](Self::uncovered) names.
    /// A shape no tuple query enumerates, or two enumerate differently, is
    /// absent too, since the load would hold none of its rows or two
    /// disagreeing sets of them.
    #[must_use]
    pub fn load_regions(&self) -> &[Region] {
        &self.load
    }

    /// Shapes reaching rows of `table`, for the store difference.
    pub(crate) fn table_shapes(&self, table: TableId) -> Option<&TableShapes> {
        self.by_table.get(&table)
    }
}

/// Whether `decision` needs a condition parameter the caller's context must
/// carry. The acting role does not count, since the check states it in every
/// call and no parameter rides with it.
fn is_request_gated(decision: &RowDecision) -> bool {
    match decision {
        // The row settles one side of a comparison the caller's value completes.
        RowDecision::RequestGated { .. } => true,
        // The request alone decides the predicate, which may test a value the
        // caller supplies or only the role it acts as.
        RowDecision::Request { predicate, .. } => predicate_needs_a_parameter(predicate),
        RowDecision::Any(children) | RowDecision::All(children) => {
            children.iter().any(is_request_gated)
        }
        // A leaf grants names and the everyone arm every user, neither through
        // a parameter.
        RowDecision::Leaf { .. } | RowDecision::Everyone { .. } => false,
    }
}

/// Whether `predicate` tests a value the caller supplies in every check
/// context. The acting role does not count, since the service states the
/// check's kind rather than the caller supplying it.
fn predicate_needs_a_parameter(predicate: &RequestPredicate) -> bool {
    match predicate {
        // A value the caller supplies, tested against a constant the policy
        // names or for whether the request carries it at all.
        RequestPredicate::Holds(_)
        | RequestPredicate::Carries { .. }
        | RequestPredicate::Omits { .. } => true,
        // The role the request acts as, stated by the check's kind.
        RequestPredicate::ActsAs { .. } => false,
        RequestPredicate::Any(children) | RequestPredicate::All(children) => {
            children.iter().any(predicate_needs_a_parameter)
        }
    }
}

/// Recipes by the table whose rows they judge, the type their relation is
/// defined on and that relation.
type Recipes = HashMap<TableId, HashMap<TypeName, HashMap<RelationName, RowDecision>>>;

/// Key `entry`'s recipe by the table whose rows it judges, the type it is
/// defined on and the relation it decides, when every leaf can be read from
/// that table's row image.
///
/// Every relation is indexed, not a chosen few: which of them answers a
/// statement is what the model reports, and a reader that filtered here would
/// be deciding that question in the wrong place.
fn index_recipe<B: crate::backend::Backend, DB: DatabaseLike>(
    db: &DB,
    entry: &RelationShapes,
    recipes: &mut Recipes,
) {
    let Some(decision) = entry.decision.as_ref() else {
        return;
    };
    let Some(table) = usable_table::<B, DB>(decision, db)
        .and_then(|name| catalog_helpers::contract_table_id(db, name))
    else {
        return;
    };
    recipes
        .entry(table)
        .or_default()
        .entry(entry.type_name.clone())
        .or_default()
        .insert(entry.relation.clone(), decision.clone());
}

/// One description, with the region it states facts in.
struct Producer<'a> {
    entry: &'a RelationShapes,
    shape: &'a RecordDescription,
    /// Absent for a producer that declares no region here: a constant, or a
    /// derivation this version does not understand, or a joining shape
    /// carrying no query at all.
    region: Option<Region>,
}

/// Every distinct description across `relations`, deduplicated by value.
///
/// By value rather than by entry, because one source feeding two relations
/// appears under both and is still one producer. Counting it twice would make
/// a region look shared and force a group where a lone producer's cheaper
/// path is correct.
fn producers(relations: &[RelationShapes]) -> Vec<Producer<'_>> {
    let mut out: Vec<Producer<'_>> = Vec::new();
    for entry in relations {
        for shape in &entry.shapes {
            if out.iter().any(|seen| seen.shape == shape) {
                continue;
            }
            out.push(Producer {
                entry,
                shape,
                region: region_of(shape),
            });
        }
    }
    out
}

/// Whether `shape` states facts whose region nothing here can bound.
///
/// A joining shape carrying no query at all is the reachable case: `rls2fga`
/// reports the shape and the scope lives inside the query, so there is nothing
/// to read the region off. A derivation this version does not understand is
/// the same problem by another route.
///
/// It matters because a group deletes over its whole region, and a producer
/// whose facts cannot be placed can neither be gathered into that group nor
/// proven to lie outside it.
const fn bounds_no_region(shape: &RecordDescription) -> bool {
    match &shape.derivation {
        RecordDerivation::FromRow { .. }
        | RecordDerivation::Constant { .. }
        | RecordDerivation::WholeShape { .. } => false,
        RecordDerivation::Joined { queries, .. } => queries.is_empty(),
        _ => true,
    }
}

/// The region `shape` states facts in, unnarrowed.
///
/// A joining shape's queries are folded, all of them: the contract holds a
/// list because one producer can be replayed from several tables, and taking
/// one scope would leave the rest of its facts outside the region that
/// reconciles them.
fn region_of(shape: &RecordDescription) -> Option<Region> {
    match &shape.derivation {
        RecordDerivation::FromRow { template, .. } => Some(Region::of_template(
            template.object_type.as_str(),
            &template.relation,
            template.subject_type.as_str(),
        )),
        RecordDerivation::Joined { queries, .. } => {
            let mut region: Option<Region> = None;
            for query in queries {
                let next = Region::of(query.scope());
                match region.as_mut() {
                    Some(held) => held.absorb(&next),
                    None => region = Some(next),
                }
            }
            region
        }
        RecordDerivation::WholeShape { scope, .. } => Some(Region::of(scope)),
        // A constant is authoritative over its one fact and nothing more, so it
        // holds no region: a region would be a type and a relation wide, and two
        // constants alone would then form a group claiming the authority to
        // delete every other fact in it. It joins a group as a donor instead,
        // and its presence is what makes that group necessary.
        //
        // `RecordDerivation` is `#[non_exhaustive]`, and a derivation this does
        // not understand states nothing here either.
        _ => None,
    }
}

/// The fact a constant producer states, if that is what it is.
const fn constant_of(shape: &RecordDescription) -> Option<&Record> {
    match &shape.derivation {
        RecordDerivation::Constant { record } => Some(record),
        _ => None,
    }
}

/// Where one producer's records come from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Placement {
    /// Maintained on its own, by differencing or by its own keyed replay.
    Alone,
    /// Maintained by the group at this position.
    Grouped(usize),
    /// Shares a region needing one authoritative reconcile with a producer
    /// whose facts nothing here enumerates.
    Refused,
}

/// Which group each producer belongs to, and the groups themselves.
struct GroupPlan {
    groups: Vec<Materialisation>,
    /// One entry per producer, in the order [`producers`] returned them.
    placed: Vec<Placement>,
}

impl GroupPlan {
    fn of(&self, producer: usize) -> Placement {
        self.placed[producer]
    }
}

/// Gather producers whose regions overlap into groups, and decide which
/// regions need one.
///
/// A region needs a group when a whole shape states facts in it, since nothing
/// narrower can maintain one, when more than one producer states facts in it,
/// since then no producer alone may delete over the region, or when a constant
/// states a fact inside it, since differencing a sibling would delete what the
/// constant still states.
///
/// The region and its constants are settled before that decision, because two
/// of the three reasons cannot be read off the members alone.
///
/// # A producer nothing can place refuses every removal
///
/// Every removal here deletes over some region: a group over its whole one, a
/// keyed replay over the slice its key names, and a difference over whatever
/// the changed row stopped stating. A producer whose facts cannot be placed
/// could hold facts in any of them, so while one exists nothing may delete at
/// all, and every producer that states a region is refused rather than left to
/// maintain itself. Refusing only the groups would leave a row-settled
/// producer differencing, and a difference deletes.
///
/// That is what this path did before groups existed, by reconciling nothing,
/// and it was safe for the same reason. The unplaceable producer keeps its own
/// placement so that the gap it raises names its own cause, and every refusal
/// is reported through [`Shapes::uncovered`](Shapes::uncovered) rather than
/// being silent.
fn plan_groups(producers: &[Producer<'_>], enumerations: &[Enumeration<'_>]) -> GroupPlan {
    let mut placed = alloc::vec![Placement::Alone; producers.len()];
    if producers
        .iter()
        .any(|producer| bounds_no_region(producer.shape))
    {
        for (position, producer) in producers.iter().enumerate() {
            if producer.region.is_some() {
                placed[position] = Placement::Refused;
            }
        }
        return GroupPlan {
            groups: Vec::new(),
            placed,
        };
    }

    let mut groups = Vec::new();
    for members in components(producers) {
        let outcome = plan_component(producers, &members, enumerations);
        let placement = match outcome {
            Planned::Alone => continue,
            Planned::Refused => Placement::Refused,
            Planned::Grouped(group) => {
                groups.push(group);
                Placement::Grouped(groups.len() - 1)
            }
        };
        for position in &members {
            placed[*position] = placement;
        }
    }

    GroupPlan { groups, placed }
}

/// What one component of overlapping producers turned out to need.
enum Planned {
    /// No group: each member maintains itself.
    Alone,
    /// A group is needed and a member's facts are enumerated by nothing.
    Refused,
    /// The group, ready to reconcile.
    Grouped(Materialisation),
}

/// Decide what `members` need, and build the group where they need one.
fn plan_component(
    producers: &[Producer<'_>],
    members: &[usize],
    enumerations: &[Enumeration<'_>],
) -> Planned {
    let Some(region) = union_region(producers, members) else {
        return Planned::Alone;
    };
    let constants = constants_within(producers, &region);
    if !needs_group(producers, members, &constants) {
        return Planned::Alone;
    }
    let mut replays = Vec::with_capacity(members.len());
    for position in members {
        let producer = &producers[*position];
        let Some(own) = producer.region.as_ref() else {
            continue;
        };
        match replay_of(producer, own, enumerations) {
            Some(replay) => replays.push(replay),
            None => return Planned::Refused,
        }
    }
    Planned::Grouped(Materialisation::new(region, replays, constants))
}

/// The union of every region `members` state facts in.
fn union_region(producers: &[Producer<'_>], members: &[usize]) -> Option<Region> {
    let mut region: Option<Region> = None;
    for position in members {
        if let Some(own) = producers[*position].region.as_ref() {
            match region.as_mut() {
                Some(held) => held.absorb(own),
                None => region = Some(own.clone()),
            }
        }
    }
    region
}

/// Every constant fact lying inside `region`.
///
/// Gathered by the fact each one states, since a constant holds no region to
/// overlap with.
fn constants_within(producers: &[Producer<'_>], region: &Region) -> Vec<Record> {
    producers
        .iter()
        .filter_map(|producer| constant_of(producer.shape))
        .filter(|record| region.holds_record(record))
        .cloned()
        .collect()
}

/// The unnarrowed query for one producer, or [`None`] where nothing enumerates
/// its facts.
fn replay_of(
    producer: &Producer<'_>,
    region: &Region,
    enumerations: &[Enumeration<'_>],
) -> Option<Replay> {
    if let RecordDerivation::WholeShape {
        query, condition, ..
    } = &producer.shape.derivation
    {
        return Some(Replay::new(
            query.clone(),
            condition.as_ref().map(ToString::to_string),
            region.clone(),
        ));
    }
    let enumeration = enumeration_of(producer.shape, enumerations)?;
    Some(Replay::new(
        enumeration.sql.to_string(),
        enumeration.condition.map(ToString::to_string),
        region.clone(),
    ))
}

/// The one enumeration stating `shape`'s facts, or [`None`] where nothing
/// enumerates them or two enumerations disagree.
///
/// One description reported twice is an ambiguity nothing here can settle, so
/// it is refused rather than reconciled from a guess. The condition counts as
/// much as the text, because it decides whether the rows carry a condition and
/// which one, so taking either of two would grant on terms the other did not
/// state.
fn enumeration_of<'e, 'a>(
    shape: &RecordDescription,
    enumerations: &'e [Enumeration<'a>],
) -> Option<&'e Enumeration<'a>> {
    let mut found: Option<&Enumeration<'_>> = None;
    for candidate in enumerations {
        if candidate.description != shape {
            continue;
        }
        if found
            .is_some_and(|held| held.sql != candidate.sql || held.condition != candidate.condition)
        {
            return None;
        }
        found = Some(candidate);
    }
    found
}

/// Whether the region these producers share has to be reconciled as one unit.
fn needs_group(producers: &[Producer<'_>], members: &[usize], constants: &[Record]) -> bool {
    members.len() > 1
        || !constants.is_empty()
        || members.iter().any(|position| {
            matches!(
                producers[*position].shape.derivation,
                RecordDerivation::WholeShape { .. }
            )
        })
}

/// Producers grouped into components by region overlap, transitively.
///
/// Transitive because overlap is not transitive on its own: two regions that
/// miss each other can both meet a third, and reconciling either without the
/// other would delete over facts the third states.
fn components(producers: &[Producer<'_>]) -> Vec<Vec<usize>> {
    let mut parent: Vec<usize> = (0..producers.len()).collect();
    for (left, one) in producers.iter().enumerate() {
        let Some(one) = one.region.as_ref() else {
            continue;
        };
        for (right, two) in producers.iter().enumerate().skip(left + 1) {
            if two.region.as_ref().is_some_and(|two| one.overlaps(two)) {
                union(&mut parent, left, right);
            }
        }
    }

    let mut out: Vec<Vec<usize>> = Vec::new();
    let mut roots: Vec<(usize, usize)> = Vec::new();
    for (position, producer) in producers.iter().enumerate() {
        if producer.region.is_none() {
            continue;
        }
        let root = find(&mut parent, position);
        if let Some((_, bucket)) = roots.iter().find(|(seen, _)| *seen == root) {
            out[*bucket].push(position);
        } else {
            roots.push((root, out.len()));
            out.push(alloc::vec![position]);
        }
    }
    out
}

/// The representative of `position`'s component, halving the path on the way.
const fn find(parent: &mut [usize], mut position: usize) -> usize {
    while parent[position] != position {
        let grandparent = parent[parent[position]];
        parent[position] = grandparent;
        position = grandparent;
    }
    position
}

/// Put both components under one representative.
const fn union(parent: &mut [usize], left: usize, right: usize) {
    let left = find(parent, left);
    let right = find(parent, right);
    if left != right {
        parent[right] = left;
    }
}

/// Index one producer by the table whose changes move it, naming it uncovered
/// when nothing here can keep its records current.
fn index_shape<B: crate::backend::Backend, DB: DatabaseLike>(
    db: &DB,
    producer: &Producer<'_>,
    placement: Placement,
    by_table: &mut HashMap<TableId, TableShapes>,
    uncovered: &mut Vec<Uncovered>,
) {
    let Producer { entry, shape, .. } = producer;
    match placement {
        Placement::Refused => {
            uncovered.extend(
                shape.tables.iter().map(|table| {
                    name_gap(entry, shape, table, UncoveredReason::MissingEnumeration)
                }),
            );
            return;
        }
        Placement::Grouped(group) => {
            index_grouped(db, shape, group, by_table);
            return;
        }
        Placement::Alone => {}
    }

    match &shape.derivation {
        RecordDerivation::FromRow { table, .. } => {
            if !is_evaluable::<B, DB>(shape, db) {
                uncovered.push(name_gap(
                    entry,
                    shape,
                    table,
                    UncoveredReason::UnreadableColumn,
                ));
                return;
            }
            if let Some(id) = catalog_helpers::contract_table_id(db, table) {
                by_table
                    .entry(id)
                    .or_default()
                    .differenced
                    .push((*shape).clone());
            }
        }
        RecordDerivation::Joined { queries, .. } => {
            let mut bound: Vec<&ContractTableId> = Vec::with_capacity(queries.len());
            for query in queries {
                let Some(id) = catalog_helpers::contract_table_id(db, query.table()) else {
                    continue;
                };
                let Some(key) = resolve_key::<B, _>(db, id, query.key_columns()) else {
                    continue;
                };
                bound.push(query.table());
                by_table
                    .entry(id)
                    .or_default()
                    .requeries
                    .push((key, query.clone()));
            }
            // A table the shape reads with no query this catalog can bind has
            // nothing to replay when a change arrives there. Asked of the
            // queries that were indexed rather than of the ones present, so a
            // query dropped for a column this catalog does not have is a named
            // gap instead of a silent one.
            for table in &shape.tables {
                if !bound.contains(&table) {
                    uncovered.push(name_gap(entry, shape, table, UncoveredReason::NoBoundQuery));
                }
            }
        }
        // A constant needs no table and no query: the load writes it and no
        // event moves it.
        RecordDerivation::Constant { .. } => {}
        // A whole shape only ever reaches here when its region was refused a
        // group, since nothing narrower can maintain one. Naming it as a
        // derivation this does not understand would be the same false report
        // this arm exists to stop making.
        RecordDerivation::WholeShape { .. } => uncovered.extend(
            shape
                .tables
                .iter()
                .map(|table| name_gap(entry, shape, table, UncoveredReason::MissingEnumeration)),
        ),
        // `RecordDerivation` is `#[non_exhaustive]`: a shape this does not
        // understand is named rather than assumed covered.
        _ => uncovered.extend(
            shape
                .tables
                .iter()
                .map(|table| name_gap(entry, shape, table, UncoveredReason::UnknownDerivation)),
        ),
    }
}

/// Index a producer whose region a group maintains.
///
/// The group covers every table the shape reads, so no gap is named, and
/// neither differencing nor a keyed replay is indexed beside it: the group's
/// reconcile is the one authoritative operation over that region.
fn index_grouped<DB: DatabaseLike>(
    db: &DB,
    shape: &RecordDescription,
    group: usize,
    by_table: &mut HashMap<TableId, TableShapes>,
) {
    for table in &shape.tables {
        let Some(id) = catalog_helpers::contract_table_id(db, table) else {
            continue;
        };
        let held = by_table.entry(id).or_default();
        if !held.groups.contains(&group) {
            held.groups.push(group);
        }
    }
}

/// Every column of `columns` resolved against `table`, in that order.
///
/// All of them or none, since the query binds one placeholder per column: a
/// key short of a column cannot be run at all, and were it run it would name
/// every row sharing the columns that remain. An empty list is refused for the
/// same reason, a query bound to nothing naming the whole table.
fn resolve_key<B: crate::backend::Backend, DB: DatabaseLike>(
    db: &DB,
    table: TableId,
    columns: &[ColumnName],
) -> Option<Vec<ColumnId>> {
    if columns.is_empty() {
        return None;
    }
    columns
        .iter()
        .map(|column| catalog_helpers::contract_column_id::<B, _>(db, table, column.as_str()))
        .collect()
}

/// The one table every leaf of `decision` reads, or [`None`] when the recipe
/// cannot be answered from a row image at all.
///
/// Refuses a composition over no children, because folding an intersection of
/// nothing yields every subject, which is the one error direction that matters.
/// It names no table either, so both fall out of the same walk rather than
/// needing a guard that says so twice.
///
/// Every variant is matched, so a composition a later rls2fga adds fails to
/// compile here until it is either evaluated or refused.
fn usable_table<'a, B: crate::backend::Backend, DB: DatabaseLike>(
    decision: &'a RowDecision,
    db: &DB,
) -> Option<&'a ContractTableId> {
    match decision {
        RowDecision::Leaf { shapes, .. }
        | RowDecision::RequestGated { shapes, .. }
        | RowDecision::Request { shapes, .. } => shapes_table::<B, DB>(shapes, db),
        // A shape naming a subject would be read as granting every user.
        RowDecision::Everyone { shapes, .. } => {
            if shapes.iter().all(|shape| grants_everyone(shape).is_some()) {
                shapes_table::<B, DB>(shapes, db)
            } else {
                None
            }
        }
        RowDecision::Any(children) | RowDecision::All(children) => {
            let mut table: Option<&ContractTableId> = None;
            for child in children {
                let name = usable_table::<B, DB>(child, db)?;
                if *table.get_or_insert(name) != name {
                    return None;
                }
            }
            table
        }
    }
}

/// The one table every shape reads from its own row, or [`None`] when one
/// cannot be evaluated from a row image or two read different tables.
fn shapes_table<'a, B: crate::backend::Backend, DB: DatabaseLike>(
    shapes: &'a [RecordDescription],
    db: &DB,
) -> Option<&'a ContractTableId> {
    let mut table: Option<&ContractTableId> = None;
    for shape in shapes {
        if !is_evaluable::<B, DB>(shape, db) {
            return None;
        }
        let RecordDerivation::FromRow { table: name, .. } = &shape.derivation else {
            return None;
        };
        if *table.get_or_insert(name) != name {
            return None;
        }
    }
    table
}

/// A handle several readers share.
pub type SharedShapes<DB> = Arc<Shapes<DB>>;

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use crate::backend::Postgres;
    use alloc::vec::Vec;

    use core::ops::Not;

    use rls2fga::translator::{Outputs, TranslatorBuilder};
    use rls2fga_types::ConfidenceLevel;
    use rls2fga_types::TranslationNote;
    use rls2fga_types::TypeName;
    use rls2fga_types::{ActionAnswer, ActionJudgement, ActionStatement};
    use rls2fga_types::{
        RecordDerivation, RecordDescription, RelationName, RelationShapes, RequestNormalization,
        RequestPredicate, RowDecision,
    };
    use sql_traits::structs::{Deployment, RowField, SessionSetting, SetPacking, SettingValue};
    use sqlparser::ast::DataType;

    use super::{Enumeration, Materialisation, Region, RequiredParameter, Shapes};
    use crate::testing::deployment;
    use crate::visibility::{test_names, test_pooling};
    use crate::{catalog_helpers, ParserDB, TableId};

    /// Every statement a table can be asked about, so a test says "every" rather
    /// than "the one I remembered".
    const EVERY_STATEMENT: [ActionStatement; 8] = [
        ActionStatement::Select,
        ActionStatement::Insert,
        ActionStatement::Update,
        ActionStatement::Delete,
        ActionStatement::SelectForUpdate,
        ActionStatement::InsertOnConflictUpdate,
        ActionStatement::InsertReturning,
        ActionStatement::UpdateWithoutWhere,
    ];

    fn translated(sql: &str) -> (ParserDB, Outputs) {
        translated_declaring(sql, deployment::callers())
    }

    fn translated_declaring(sql: &str, declared: Deployment) -> (ParserDB, Outputs) {
        let db = deployment::db(sql);
        let outputs = TranslatorBuilder::new(declared)
            .with_min_confidence(ConfidenceLevel::B)
            .build()
            .translate(&db)
            .unwrap()
            .outputs_accepting_gaps();
        (db, outputs)
    }

    /// A skipped query carries no description, so `filter_map` drops exactly
    /// the entries that enumerate nothing.
    fn enumerations(outputs: &Outputs) -> Vec<Enumeration<'_>> {
        outputs
            .tuple_queries()
            .iter()
            .filter_map(Enumeration::of)
            .collect()
    }

    /// Build the index the way a real caller does, from every report it takes.
    fn shapes(sql: &str) -> Shapes<ParserDB> {
        shapes_declaring(sql, deployment::callers())
    }

    fn shapes_declaring(sql: &str, declared: Deployment) -> Shapes<ParserDB> {
        let (db, outputs) = translated_declaring(sql, declared);
        let translation = outputs.translation();
        let enumerations = enumerations(&outputs);
        let naming = alloc::borrow::Cow::from(translation.row_naming()).into_owned();
        let answers = translation.action_relations().to_vec();
        Shapes::new::<Postgres>(db, translation.relations(), &enumerations)
            .with_row_naming(&naming)
            .with_action_relations(&answers)
            .with_required_parameters(translation.notes())
    }

    fn table(shapes: &Shapes<ParserDB>, name: &str) -> TableId {
        catalog_helpers::table_id::<crate::backend::Postgres, _>(shapes.catalog(), name).unwrap()
    }

    /// No policy anywhere reaches `orders`, and the model still types it and
    /// answers every statement on it, so the action report alone grants it.
    #[test]
    fn an_open_table_no_policy_reaches_is_granted_without_asking() {
        let shapes = shapes("CREATE TABLE orders (id INT PRIMARY KEY, quantity BIGINT NOT NULL);");
        let orders = table(&shapes, "orders");
        assert!(
            shapes.naming(orders).is_some(),
            "the model types every table, the ones no policy reaches included"
        );
        for statement in EVERY_STATEMENT {
            assert_eq!(
                shapes.answer(orders, statement),
                Some(&ActionAnswer::Unrestricted),
                "row-level security is off, so the database restricts nothing on {statement:?}"
            );
            assert!(shapes.answers_locally(orders, statement));
        }
    }

    /// The report grants the open table and nothing beside it. A reader that
    /// swept the whole schema in would grant every row of the guarded one.
    #[test]
    fn a_guarded_table_beside_an_open_one_is_not_swept_up() {
        let shapes = shapes(
            "CREATE TABLE orders (id INT PRIMARY KEY, quantity BIGINT NOT NULL);
             CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT);
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY d ON docs USING (owner = current_setting('app.user_id', true));",
        );
        let docs = table(&shapes, "docs");
        assert_ne!(
            shapes.answer(docs, ActionStatement::Delete),
            Some(&ActionAnswer::Unrestricted),
            "a policy filters this table's rows, so nothing may call it open"
        );
        assert_eq!(
            shapes.answer(table(&shapes, "orders"), ActionStatement::Select),
            Some(&ActionAnswer::Unrestricted)
        );
    }

    /// Absent from the action report means uncovered, and uncovered still
    /// delegates. Row-level security is on here, so the table is not open, and
    /// nothing can name a row of it, so the model gives it no type either.
    #[test]
    fn a_table_the_action_report_leaves_out_stays_unanswered() {
        let shapes = shapes(
            "CREATE TABLE audit (message TEXT);
             ALTER TABLE audit ENABLE ROW LEVEL SECURITY;",
        );
        let audit = table(&shapes, "audit");
        for statement in EVERY_STATEMENT {
            assert_eq!(
                shapes.answer(audit, statement),
                None,
                "not being covered says nothing about what the database allows"
            );
            assert!(shapes.answers_locally(audit, statement).not());
        }
    }

    /// Row-level security on with no policy grants nobody, which must not
    /// collapse into the state where it is off and grants everybody, and which
    /// is an answer rather than the absence of one.
    #[test]
    fn row_level_security_with_no_policy_is_not_open_and_is_still_answered() {
        let shapes = shapes(
            "CREATE TABLE orders (id INT PRIMARY KEY, quantity BIGINT NOT NULL);
             ALTER TABLE orders ENABLE ROW LEVEL SECURITY;",
        );
        let orders = table(&shapes, "orders");
        for statement in EVERY_STATEMENT {
            assert_eq!(
                shapes.answer(orders, statement),
                Some(&ActionAnswer::Denied),
                "the database shows nobody anything here"
            );
            assert!(
                shapes.answers_locally(orders, statement),
                "nobody is granted {statement:?}, which is knowledge and needs no round trip"
            );
        }
    }

    /// A refusal is reported per statement, so a table that refuses writes and
    /// still grants reads is answered locally on both, by two different routes.
    #[test]
    fn a_table_that_refuses_writes_and_grants_reads_answers_both_locally() {
        let shapes = shapes(
            "CREATE TABLE docs (id INT PRIMARY KEY, owner_id TEXT);
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));",
        );
        let docs = table(&shapes, "docs");
        assert!(
            matches!(
                shapes.answer(docs, ActionStatement::Select),
                Some(ActionAnswer::Judged(_))
            ),
            "the policy names who reads, so the read is a rule to satisfy"
        );
        assert!(shapes.answers_locally(docs, ActionStatement::Select));
        for statement in [
            ActionStatement::Insert,
            ActionStatement::Update,
            ActionStatement::Delete,
            ActionStatement::SelectForUpdate,
        ] {
            assert_eq!(
                shapes.answer(docs, statement),
                Some(&ActionAnswer::Denied),
                "no policy admits {statement:?} here"
            );
            assert!(shapes.answers_locally(docs, statement));
        }
    }

    /// The four restrictive policies that hold a bot to its declared list, one
    /// per command, each admitting the table's own `table:verb` entry or `*`.
    fn bot_gates(table: &str) -> alloc::string::String {
        let listed = |verb: &str| {
            alloc::format!(
                "'{table}:{verb}' = ANY(string_to_array(current_setting('app.bot_list', true), ',')) \
                 OR '*' = ANY(string_to_array(current_setting('app.bot_list', true), ','))"
            )
        };
        alloc::format!(
            "CREATE POLICY {table}_cap_read ON {table} AS RESTRICTIVE FOR SELECT USING ({read});
             CREATE POLICY {table}_cap_insert ON {table} AS RESTRICTIVE FOR INSERT WITH CHECK ({insert});
             CREATE POLICY {table}_cap_update ON {table} AS RESTRICTIVE FOR UPDATE
               USING ({update}) WITH CHECK ({update});
             CREATE POLICY {table}_cap_delete ON {table} AS RESTRICTIVE FOR DELETE USING ({delete});",
            read = listed("read"),
            insert = listed("insert"),
            update = listed("update"),
            delete = listed("delete"),
        )
    }

    /// `table` behind `grant` and the bot gates, translated with the caller and
    /// the bot list declared as the request carries them.
    fn gated(table: &str, grant: &str) -> Shapes<ParserDB> {
        let sql = alloc::format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, owner TEXT);
             ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
             CREATE POLICY {table}_p ON {table} FOR ALL USING ({grant}) WITH CHECK ({grant});
             {gates}",
            gates = bot_gates(table),
        );
        shapes_declaring(
            &sql,
            deployment::with_settings([deployment::set("app.bot_list")]),
        )
    }

    /// Whether `statement` on `table` judges the row a write produces.
    fn judges_a_resulting_row(
        shapes: &Shapes<ParserDB>,
        table: TableId,
        statement: ActionStatement,
    ) -> bool {
        matches!(
            shapes.answer(table, statement),
            Some(ActionAnswer::Judged(judgements))
                if judgements
                    .iter()
                    .any(|judgement| judgement.version == rls2fga_types::RowVersion::Resulting)
        )
    }

    /// The gate reads only the request, which every question carries, so a
    /// row its own columns decide, the row a write produces included, is
    /// answered without a round trip.
    #[test]
    fn a_bot_gate_on_an_owned_table_is_answered_locally() {
        let shapes = gated("notes", "owner = current_setting('app.user_id', true)");
        let notes = table(&shapes, "notes");
        assert!(judges_a_resulting_row(
            &shapes,
            notes,
            ActionStatement::Insert
        ));
        for statement in EVERY_STATEMENT {
            assert!(
                shapes.answers_locally(notes, statement),
                "the owner is in the row and the bot list is in the request, \
                 so {statement:?} needs nobody else: {:?}",
                shapes.answer(notes, statement)
            );
        }
    }

    /// A table every caller may use, capped by the gate alone, which the
    /// request settles for every row.
    #[test]
    fn a_bot_gate_on_an_open_table_is_answered_locally() {
        let shapes = gated("orders", "true");
        let orders = table(&shapes, "orders");
        for statement in EVERY_STATEMENT {
            assert!(
                shapes.answers_locally(orders, statement),
                "the policy admits every caller and the bot list is in the \
                 request, so {statement:?} needs nobody else: {:?}",
                shapes.answer(orders, statement)
            );
        }
    }

    /// A read policy the bot list alone decides, and one the list or the
    /// owner column decides, both settled by the request and the row.
    #[test]
    fn a_read_policy_on_the_request_alone_is_answered_locally() {
        let listed = "'*' = ANY(string_to_array(current_setting('app.bot_list', true), ','))";
        for (name, using) in [
            ("pages", alloc::string::String::from(listed)),
            (
                "posts",
                alloc::format!("{listed} OR owner = current_setting('app.user_id', true)"),
            ),
        ] {
            let shapes = shapes_declaring(
                &alloc::format!(
                    "CREATE TABLE {name} (id INTEGER PRIMARY KEY, owner TEXT);
                     ALTER TABLE {name} ENABLE ROW LEVEL SECURITY;
                     CREATE POLICY {name}_p ON {name} FOR SELECT USING ({using});"
                ),
                deployment::with_settings([deployment::set("app.bot_list")]),
            );
            let id = table(&shapes, name);
            assert!(
                shapes.answers_locally(id, ActionStatement::Select),
                "{name}: {:?}",
                shapes.answer(id, ActionStatement::Select)
            );
            assert!(shapes.has_request_gated_recipe(), "{name}");
        }
    }

    /// The role the request acts as asks the caller nothing. A recipe the
    /// request decides by its role alone needs no condition parameter, while
    /// one the caller's own value completes needs exactly the values it reads,
    /// and the index says so for each.
    #[test]
    fn a_role_only_recipe_needs_no_parameter_and_a_value_gate_does() {
        let role_only = shapes(
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, status TEXT);
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY d ON docs FOR SELECT USING (status = 'active');",
        );
        let docs = table(&role_only, "docs");
        let can_select = ActionJudgement::new(
            test_names::relation("can_select"),
            rls2fga_types::RowVersion::Existing,
            test_names::docs_type(),
        );
        assert!(
            role_only.recipe(docs, &can_select).is_some(),
            "missing role-only recipe {role_only:?}"
        );
        assert!(
            !role_only.has_request_gated_recipe(),
            "role-only recipe requests a value {role_only:?}"
        );
        assert!(
            role_only.required_parameters().is_empty(),
            "role-only recipe declares parameters {role_only:?}"
        );

        let value_gated = shapes_declaring(
            "CREATE TABLE notes(id INTEGER PRIMARY KEY, department TEXT);
             ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
             CREATE POLICY n ON notes FOR SELECT USING (department = current_setting('app.department', true));",
            deployment::with_settings([deployment::scalar("app.department")]),
        );
        assert!(
            value_gated.has_request_gated_recipe(),
            "missing caller value gate {value_gated:?}"
        );
        let [parameter] = value_gated.required_parameters() else {
            panic!("missing caller parameter {value_gated:?}");
        };
        assert_eq!(parameter.parameter, "app_department");
        assert_eq!(parameter.setting_key.as_deref(), Some("app.department"));
        assert!(!parameter.list, "one value, not a set");
    }

    #[test]
    fn row_set_parameters_preserve_the_ordered_key_fields() {
        let shapes =
            shapes("CREATE TABLE docs(id INTEGER PRIMARY KEY);").with_required_parameters(&[
                TranslationNote::CallerSuppliesConditionParameter {
                    parameter: "app_rows".to_string(),
                    setting_key: Some("app.rows".to_string()),
                    separator: None,
                    is_list: true,
                    row_fields: vec!["tenant".to_string(), "id".to_string()],
                    normalization: None,
                },
            ]);
        assert_eq!(
            shapes.required_parameters(),
            [RequiredParameter {
                parameter: "app_rows".to_string(),
                setting_key: Some("app.rows".to_string()),
                list: true,
                row_fields: vec!["tenant".to_string(), "id".to_string()],
                normalization: None,
            }]
        );
    }

    /// A gate on whether the request carries a may-be-unset value asks the
    /// caller for that value, and a lowered read names the function the value
    /// the caller sends has been through.
    #[test]
    fn a_presence_gate_and_a_lowered_read_tell_the_caller_what_to_send() {
        let presence = shapes_declaring(
            "CREATE TABLE docs(id INTEGER PRIMARY KEY);
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY d ON docs FOR SELECT
               USING (NULLIF(current_setting('app.installation', true), '') IS NOT NULL);",
            deployment::with_settings([deployment::scalar("app.installation").may_be_unset()]),
        );
        assert!(presence.has_request_gated_recipe(), "{presence:?}");
        assert_eq!(
            presence.required_parameters(),
            [RequiredParameter {
                parameter: "app_installation".to_string(),
                setting_key: Some("app.installation".to_string()),
                list: false,
                row_fields: Vec::new(),
                normalization: None,
            }]
        );

        let lowered = shapes_declaring(
            "CREATE TABLE objects(id INTEGER PRIMARY KEY, email TEXT NOT NULL CHECK (email = lower(email)));
             ALTER TABLE objects ENABLE ROW LEVEL SECURITY;
             CREATE POLICY o ON objects FOR SELECT
               USING (email = lower(NULLIF(current_setting('app.verified_email', true), '')));",
            deployment::with_settings([deployment::scalar("app.verified_email").may_be_unset()]),
        );
        assert_eq!(
            lowered.required_parameters(),
            [RequiredParameter {
                parameter: "app_verified_email_lower".to_string(),
                setting_key: Some("app.verified_email".to_string()),
                list: false,
                row_fields: Vec::new(),
                normalization: Some(RequestNormalization::Lower),
            }]
        );
    }

    /// Nested request predicates require parameters exactly when a leaf reads a caller value.
    #[test]
    fn nested_request_predicates_distinguish_roles_from_values() {
        for value_bearing in [false, true] {
            for any_first in [false, true] {
                let (db, outputs) = translated_declaring(
                    "CREATE TABLE docs(id INTEGER PRIMARY KEY);
                     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
                     CREATE POLICY d ON docs FOR SELECT USING (
                       '*' = ANY(string_to_array(current_setting('app.bot_list', true), ',')));",
                    deployment::with_settings([deployment::set("app.bot_list")]),
                );
                let translation = outputs.translation();
                let mut entry = translation
                    .relations()
                    .iter()
                    .find(|entry| entry.relation == test_names::relation("can_select"))
                    .expect("the select relation")
                    .clone();
                let Some(RowDecision::All(parts)) = entry.decision.as_mut() else {
                    panic!("the request gate includes the acting role");
                };
                let predicate = parts
                    .iter_mut()
                    .find_map(|part| match part {
                        RowDecision::Request {
                            predicate: predicate @ RequestPredicate::Holds(_),
                            ..
                        } => Some(predicate),
                        _ => None,
                    })
                    .expect("the caller value predicate");
                let role = || RequestPredicate::ActsAs {
                    role: deployment::ROLE.into(),
                };
                let leaf = if value_bearing {
                    core::mem::replace(predicate, role())
                } else {
                    role()
                };
                *predicate = if any_first {
                    RequestPredicate::Any(alloc::vec![
                        role(),
                        RequestPredicate::All(alloc::vec![role(), leaf]),
                    ])
                } else {
                    RequestPredicate::All(alloc::vec![
                        role(),
                        RequestPredicate::Any(alloc::vec![role(), leaf]),
                    ])
                };
                let naming = alloc::borrow::Cow::from(translation.row_naming()).into_owned();
                let shapes = Shapes::new::<Postgres>(
                    db,
                    core::slice::from_ref(&entry),
                    &enumerations(&outputs),
                )
                .with_row_naming(&naming)
                .with_action_relations(translation.action_relations());
                let docs = table(&shapes, "docs");

                assert!(shapes.answers_locally(docs, ActionStatement::Select));
                assert_eq!(
                    shapes.has_request_gated_recipe(),
                    value_bearing,
                    "value_bearing={value_bearing}, any_first={any_first}"
                );
            }
        }
    }

    /// A set the deployment packs as a JSON array names no separator, and the
    /// note's own list report is what names it a list, so the index carries it
    /// as one.
    #[test]
    fn a_json_array_setting_is_a_list_with_no_separator() {
        let subjects = SessionSetting::value(
            "app.subjects",
            SettingValue::Set {
                element: DataType::Text,
                packing: SetPacking::JsonArray,
            },
        )
        .expect("a set declaration");
        let (db, outputs) = translated_declaring(
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, owner TEXT);
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY d ON docs FOR SELECT USING (
               owner IN (SELECT jsonb_array_elements_text(current_setting('app.subjects')::jsonb)))",
            deployment::with_settings([subjects]),
        );
        // The emitted note says the list with no separator, which is what the
        // index reads off it.
        let note = outputs
            .translation()
            .notes()
            .iter()
            .find_map(|note| match note {
                TranslationNote::CallerSuppliesConditionParameter {
                    parameter,
                    setting_key,
                    separator,
                    is_list,
                    row_fields,
                    normalization: _,
                } => Some((parameter, setting_key, separator, *is_list, row_fields)),
                _ => None,
            })
            .expect("the set is a caller contract");
        assert_eq!(note.0, "app_subjects");
        assert_eq!(note.1.as_deref(), Some("app.subjects"));
        assert!(note.2.is_none(), "the array names no separator: {note:?}");
        assert!(note.3, "the note still reports the list");
        assert_eq!(note.4.as_slice(), &[] as &[String]);

        let shapes = Shapes::new::<Postgres>(
            db,
            outputs.translation().relations(),
            &enumerations(&outputs),
        )
        .with_required_parameters(outputs.translation().notes());
        let [parameter] = shapes.required_parameters() else {
            panic!("missing caller set parameter {shapes:?}");
        };
        assert!(
            parameter.list,
            "the index names the list by the report, and the separator is none"
        );
    }

    /// A set of rows the request carries travels as a list of row keys, and the
    /// index names the fields each key joins, in order, so a watcher knows what
    /// to send for each row.
    #[test]
    fn a_row_set_setting_names_the_fields_each_listed_key_joins() {
        let link_rows = SessionSetting::value(
            "app.link_rows",
            SettingValue::RowSet {
                fields: ["namespace_id", "id"]
                    .into_iter()
                    .map(|name| RowField {
                        name: name.to_string(),
                        data_type: DataType::Text,
                    })
                    .collect(),
            },
        )
        .expect("a row set declaration");
        let db = deployment::db(
            "CREATE ROLE authz_owner NOLOGIN BYPASSRLS;
             CREATE SCHEMA authz;
             GRANT USAGE ON SCHEMA authz TO authz_owner;
             CREATE TABLE share_links (namespace_id TEXT NOT NULL, id TEXT PRIMARY KEY,
               revoked BOOLEAN NOT NULL DEFAULT FALSE);
             GRANT SELECT ON share_links TO authz_owner;
             CREATE FUNCTION authz.presented_links() RETURNS SETOF TEXT
             LANGUAGE sql STABLE SECURITY DEFINER SET search_path = '' AS $$
               SELECT link.id FROM public.share_links link
               WHERE (link.namespace_id, link.id) IN (SELECT * FROM
                 jsonb_to_recordset(NULLIF(current_setting('app.link_rows', true), '')::jsonb)
                 AS presented(namespace_id text, id text))
                 AND link.revoked = FALSE
             $$;
             ALTER FUNCTION authz.presented_links() OWNER TO authz_owner;
             CREATE TABLE docs (id TEXT PRIMARY KEY, link_id TEXT NOT NULL REFERENCES share_links (id));
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY docs_by_link ON docs FOR SELECT
               USING (link_id = ANY (ARRAY(SELECT authz.presented_links())));",
        );
        let outputs = TranslatorBuilder::new(deployment::with_settings([link_rows]))
            .with_min_confidence(ConfidenceLevel::A)
            .with_declared_helpers(["authz.presented_links"])
            .build()
            .translate(&db)
            .unwrap()
            .outputs_accepting_gaps();
        let shapes = Shapes::new::<Postgres>(
            db,
            outputs.translation().relations(),
            &enumerations(&outputs),
        )
        .with_required_parameters(outputs.translation().notes());
        assert_eq!(
            shapes.required_parameters(),
            [RequiredParameter {
                parameter: "app_link_rows".to_string(),
                setting_key: Some("app.link_rows".to_string()),
                list: true,
                row_fields: vec!["namespace_id".to_string(), "id".to_string()],
                normalization: None,
            }]
        );
    }

    /// The acting kind the check states is read off the constant facts, named
    /// by the role the deployment spells it as.
    #[cfg(feature = "visibility-openfga")]
    #[test]
    fn the_acting_kind_is_named_by_the_role_it_states() {
        let shapes = shapes(
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, status TEXT);
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY d ON docs FOR SELECT USING (status = 'active');",
        );
        assert_eq!(
            shapes.acting_object(deployment::ROLE),
            Some("pg_role:app_user"),
            "the fact names the role's usage object"
        );
        assert_eq!(
            shapes.acting_object("nobody"),
            None,
            "a role the model admits no branch for maps nothing"
        );
    }

    /// A constant subject without a type separator cannot name an acting role.
    #[cfg(feature = "visibility-openfga")]
    #[test]
    fn an_untyped_constant_subject_does_not_name_an_acting_role() {
        let (db, outputs) = translated(
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, status TEXT);
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY d ON docs FOR SELECT USING (status = 'active');",
        );
        let mut enumerations = enumerations(&outputs);
        let (record, sql) = enumerations
            .iter()
            .find_map(|entry| match &entry.description.derivation {
                RecordDerivation::Constant { record } if record.subject.ends_with("#usage") => {
                    Some((record.clone(), entry.sql))
                }
                _ => None,
            })
            .expect("a constant role grant");
        let malformed = RecordDescription {
            tables: Vec::new(),
            derivation: RecordDerivation::Constant {
                record: rls2fga_types::Record {
                    subject: "nobody#usage".into(),
                    ..record
                },
            },
        };
        enumerations.push(Enumeration {
            description: &malformed,
            sql,
            condition: None,
        });

        let shapes = Shapes::new::<Postgres>(db, outputs.translation().relations(), &enumerations);

        assert_eq!(shapes.acting_object("nobody"), None);
        assert_eq!(
            shapes.acting_object(deployment::ROLE),
            Some("pg_role:app_user")
        );
    }

    /// Two tables a guarded policy reaches, which the database itself filters
    /// nothing on. The action report answers them as it answers a table no
    /// policy reaches.
    #[test]
    fn a_table_a_policy_reaches_is_still_open_if_the_database_leaves_it_open() {
        let shapes = shapes(
            "CREATE TABLE projects(id INTEGER PRIMARY KEY);
             CREATE TABLE docs(id INTEGER PRIMARY KEY, project_id INTEGER REFERENCES projects(id));
             CREATE TABLE project_members(project_id INTEGER REFERENCES projects(id), user_id TEXT);
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY d ON docs USING (project_id IN (
               SELECT project_id FROM project_members
               WHERE user_id = current_setting('app.user_id', true)));",
        );
        let listed: Vec<TableId> = ["projects", "project_members"]
            .into_iter()
            .map(|name| table(&shapes, name))
            .collect();
        for open in listed {
            assert_eq!(
                shapes.answer(open, ActionStatement::Select),
                Some(&ActionAnswer::Unrestricted),
                "the database filters none of these rows"
            );
        }
    }

    #[test]
    fn a_shape_keyed_on_an_unsupported_kind_is_uncovered() {
        use crate::visibility::store::UncoveredReason;

        let shapes = shapes(
            "CREATE TABLE snaps (score DOUBLE PRECISION PRIMARY KEY, owner TEXT);
             ALTER TABLE snaps ENABLE ROW LEVEL SECURITY;
             CREATE POLICY s ON snaps USING (owner = current_setting('app.user_id', true));",
        );
        assert!(
            shapes
                .uncovered()
                .iter()
                .any(|gap| gap.table == "public.snaps"
                    && gap.reason == UncoveredReason::UnreadableColumn),
            "the unsupported key must be named: {:?}",
            shapes.uncovered()
        );
    }

    #[test]
    fn a_time_keyed_table_is_served() {
        use crate::visibility::store::UncoveredReason;

        let shapes = shapes(
            "CREATE TABLE readings (device_id INT, recorded_at TIMESTAMPTZ, owner TEXT, \
             PRIMARY KEY (device_id, recorded_at));
             ALTER TABLE readings ENABLE ROW LEVEL SECURITY;
             CREATE POLICY r ON readings USING (owner = current_setting('app.user_id', true));",
        );
        assert!(
            !shapes
                .uncovered()
                .iter()
                .any(|gap| gap.table == "readings"
                    && gap.reason == UncoveredReason::UnreadableColumn),
            "a time part now has an identity spelling: {:?}",
            shapes.uncovered()
        );
    }

    /// A row-settled owner and a membership only a replay reaches, each alone in
    /// its region.
    const TWO_ALONE: &str = "
        CREATE TABLE teams(id INTEGER PRIMARY KEY);
        CREATE TABLE team_members(team_id INTEGER REFERENCES teams(id), user_id TEXT,
                                  expires_at TIMESTAMPTZ);
        CREATE TABLE docs(id INTEGER PRIMARY KEY, team_id INTEGER REFERENCES teams(id));
        ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
        CREATE POLICY p ON docs FOR SELECT USING (
          EXISTS (SELECT 1 FROM team_members
                  WHERE team_members.team_id = docs.team_id
                    AND team_members.user_id = current_setting('app.user_id', true)
                    AND team_members.expires_at > now()));";

    /// The load owns the regions of row-settled and keyed shapes alike, and no
    /// two of them share a fact.
    #[test]
    fn the_load_owns_row_settled_and_keyed_regions_alike() {
        let shapes = shapes(TWO_ALONE);
        assert_eq!(shapes.materialisations(), Vec::<Materialisation>::new());

        let owns = |object: &str, relation: &str, subject: &str| {
            shapes
                .load_regions()
                .iter()
                .filter(|region| region.holds(object, relation, subject))
                .count()
        };
        assert_eq!(
            owns("docs:1", "teams", "teams:3"),
            1,
            "the row-settled link"
        );
        assert_eq!(
            owns(
                "teams:3",
                test_names::membership_relation(TWO_ALONE, "team_members").as_str(),
                "user:alice"
            ),
            1,
            "the keyed membership"
        );
        assert_eq!(
            owns("teams:3", "owner", "user:alice"),
            0,
            "a relation nothing states"
        );
    }

    /// A region several producers share is its group's, so the load owns none
    /// of it and owns everything alone beside it.
    #[test]
    fn a_group_region_is_left_to_its_members() {
        let sql = "CREATE TABLE teams(id INTEGER PRIMARY KEY);
             CREATE TABLE team_members(team_id INTEGER REFERENCES teams(id), user_id TEXT);
             CREATE TABLE team_guests(team_id INTEGER REFERENCES teams(id), user_id TEXT,
                                      expires_at TIMESTAMPTZ);
             CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT);
             ALTER TABLE teams ENABLE ROW LEVEL SECURITY;
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY t ON teams FOR SELECT USING (
               EXISTS (SELECT 1 FROM team_members
                       WHERE team_members.team_id = teams.id
                         AND team_members.user_id = current_setting('app.user_id', true))
               OR EXISTS (SELECT 1 FROM team_guests
                       WHERE team_guests.team_id = teams.id
                         AND team_guests.user_id = current_setting('app.user_id', true)
                         AND team_guests.expires_at > now()));
             CREATE POLICY d ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));";
        let shapes =
            test_pooling::shapes(sql, "team_guests", "team_members", |shapes, translation| {
                let naming = alloc::borrow::Cow::from(translation.row_naming()).into_owned();
                shapes
                    .with_row_naming(&naming)
                    .with_action_relations(translation.action_relations())
            });
        let [group] = shapes.materialisations() else {
            panic!("one shared region: {:?}", shapes.materialisations());
        };
        assert!(group.region().holds(
            "teams:3",
            test_names::membership_relation(sql, "team_members").as_str(),
            "user:alice"
        ));
        assert!(
            shapes
                .load_regions()
                .iter()
                .all(|region| region.overlaps(group.region()).not()),
            "{:?}",
            shapes.load_regions()
        );
        assert!(shapes.load_regions().iter().any(|region| region.holds(
            "docs:1",
            "owner",
            "user:alice"
        )));
    }

    /// One shape nothing can place leaves the load owning nothing, since its
    /// facts could lie in any region.
    #[test]
    fn an_unplaceable_shape_leaves_the_load_owning_nothing() {
        let (db, outputs) = translated(TWO_ALONE);
        let enumerations = enumerations(&outputs);
        let mut relations = outputs.translation().relations().to_vec();
        relations.push(RelationShapes {
            type_name: TypeName::canonicalized("probe"),
            relation: RelationName::canonicalized("probe"),
            from_one_row: false,
            decision: None,
            grants_nobody: false,
            caller_gates: Vec::new(),
            shapes: alloc::vec![RecordDescription {
                tables: Vec::new(),
                derivation: RecordDerivation::Joined {
                    queries: Vec::new(),
                    reason: "a joining shape carrying no query".into(),
                },
            }],
        });

        let shapes = Shapes::new::<Postgres>(db, &relations, &enumerations);

        assert_eq!(shapes.load_regions(), Vec::<Region>::new());
        assert_eq!(shapes.materialisations(), Vec::<Materialisation>::new());
    }

    /// A shape no tuple query enumerates is not the load's, since the load holds
    /// none of its rows and would read as the region being empty.
    #[test]
    fn a_shape_the_load_does_not_enumerate_is_not_the_loads() {
        let (db, outputs) = translated(TWO_ALONE);
        let translation = outputs.translation();

        let shapes = Shapes::new::<Postgres>(db, translation.relations(), &[]);

        assert_eq!(shapes.load_regions(), Vec::<Region>::new());
    }

    /// A shape two tuple queries enumerate differently is not the load's, since
    /// nothing here can say which of the two is its truth.
    #[test]
    fn a_shape_enumerated_two_ways_is_not_the_loads() {
        let (db, outputs) = translated(TWO_ALONE);
        let translation = outputs.translation();
        let once = enumerations(&outputs);
        let mut twice = once.clone();
        twice.extend(once.iter().map(|enumeration| Enumeration {
            sql: "SELECT 'another enumeration'",
            ..*enumeration
        }));

        let shapes = Shapes::new::<Postgres>(db, translation.relations(), &twice);

        assert_eq!(shapes.load_regions(), Vec::<Region>::new());
    }
}
