//! A [`crate::visibility::VisibilityPolicy`] that answers from the changed row where the
//! schema allows, and delegates the rest.
//!
//! `rls2fga` reports, per relation of the model it emits, whether one row
//! decides who the relation grants to and how those subjects compose. Where
//! it does, this answers with no round trip: evaluate the recipe against the
//! row image and test the resulting subjects against the watcher list.
//! Where it does not, the question goes to another [`crate::visibility::VisibilityPolicy`] the
//! caller supplies.
//!
//! # The delegate is the seam, and it is the one already here
//!
//! subql names no authorization protocol. Everything it cannot answer is
//! handed to an inner [`crate::visibility::VisibilityPolicy`], which a separate crate
//! implements against whatever service the caller runs.
//!
//! That reuse is what makes the cost measurable in the only place it counts.
//! [`crate::visibility::VisibilityPolicy::may_see`] takes every watcher at once, so a delegated
//! event is one call to the backend however large the audience, and a
//! counter on the delegate reads the round trips rather than the questions.
//! A counter on [`RowPolicy`] itself would read one per event from the day
//! it landed and prove nothing. Watchers whose row the row settles while
//! columns are asked go through
//! [`crate::visibility::VisibilityPolicy::may_see_columns`] instead, so an
//! event mixing them with watchers the row leaves unresolved costs two.
//!
//! # Refusing is delegating, never answering empty
//!
//! A recipe subql cannot evaluate is not indexed at all, so its rows are
//! delegated rather than answered from an empty subject set, which would
//! read as "this row grants nobody". [`RowPolicy::new`] settles that once
//! per relation instead of per row. What it cannot settle in advance is a
//! cell that fails to decode, so that falls back to the delegate too.

pub(crate) mod evaluate;
pub(crate) mod request_values;
pub(crate) mod row_policy;
pub(crate) mod subject;
pub(crate) mod write_statement;

pub use request_values::RequestValues;
pub use row_policy::RowPolicy;
pub use subject::Subject;
pub(crate) use write_statement::{image_of, statement_of, table_of};

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use crate::visibility::test_names;
    use alloc::borrow::Cow;
    use alloc::string::{String, ToString};
    use alloc::sync::Arc;
    use alloc::vec;
    use alloc::vec::Vec;
    use core::future::Future;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::LazyLock;

    use rls2fga::generator::well_known::can_select_relation;
    use rls2fga::translator::TranslatorBuilder;
    use rls2fga_types::ConfidenceLevel;
    use rls2fga_types::TypeName;
    use rls2fga_types::{
        ColumnKind, ConditionName, ContextRendering, ContextSource, Guard, ObjectKey,
        RecordContext, RecordContextEntry, RecordDerivation, RecordDescription, RecordTemplate,
        SubjectKey, ValueSource,
    };
    use rls2fga_types::{RelationShapes, RowDecision};
    use sql_traits::structs::{Deployment, SessionSetting};

    use super::{image_of, RequestValues, RowPolicy, Subject};
    use crate::backend::{Postgres, Value};
    use crate::testing::{block_on, deployment as deployments, TestEvent, YieldOnce};
    use crate::visibility::shapes::{Shapes, SharedShapes};
    use crate::visibility::{EventRow, RowView, RowWrite, Verdict, VisibilityPolicy};
    use crate::{catalog_helpers, ColumnId, ParserDB, TableId, ValueError};
    use rls2fga_types::{ActionAnswer, ActionStatement, RowVersion};
    use rls2fga_types::{CallerGate, RequestAtom, RequestComparison, RequestPredicate};

    #[derive(Debug, PartialEq, Eq)]
    struct Unreachable;

    /// The backend. Counts its own calls, which is where requirement 4's
    /// criterion has to be measured: a counter on [`RowPolicy`] itself reads
    /// one per event from the day it lands and proves nothing.
    #[derive(Default)]
    struct Delegate {
        see_calls: AtomicUsize,
        write_calls: AtomicUsize,
        grant: Option<String>,
        fail: bool,
    }

    impl Delegate {
        fn granting(subject: &str) -> Self {
            Self {
                grant: Some(subject.to_string()),
                ..Self::default()
            }
        }

        fn failing() -> Self {
            Self {
                fail: true,
                ..Self::default()
            }
        }

        fn see_calls(&self) -> usize {
            self.see_calls.load(Ordering::Relaxed)
        }

        fn write_calls(&self) -> usize {
            self.write_calls.load(Ordering::Relaxed)
        }
    }

    impl VisibilityPolicy for Delegate {
        type Watcher = String;
        type Error = Unreachable;
        type Backend = Postgres;

        fn may_see<R>(
            &self,
            _row: &R,
            watchers: &[String],
            verdicts: &mut [Verdict],
        ) -> impl Future<Output = Result<(), Unreachable>> + Send
        where
            R: RowView<Backend = Postgres> + Sync + ?Sized,
        {
            self.see_calls.fetch_add(1, Ordering::Relaxed);
            let fail = self.fail;
            let grant = self.grant.clone();
            async move {
                YieldOnce(false).await;
                if fail {
                    return Err(Unreachable);
                }
                for (watcher, verdict) in watchers.iter().zip(verdicts.iter_mut()) {
                    if grant.as_deref() == Some(watcher.as_str()) {
                        *verdict = Verdict::Allow;
                    }
                }
                Ok(())
            }
        }

        fn may_write<R>(
            &self,
            _write: RowWrite<'_, R>,
            watcher: &String,
        ) -> impl Future<Output = Result<Verdict, Unreachable>> + Send
        where
            R: RowView<Backend = Postgres> + Sync + ?Sized,
        {
            self.write_calls.fetch_add(1, Ordering::Relaxed);
            let allowed = self.grant.as_deref() == Some(watcher.as_str());
            let fail = self.fail;
            async move {
                YieldOnce(false).await;
                if fail {
                    return Err(Unreachable);
                }
                Ok(if allowed {
                    Verdict::Allow
                } else {
                    Verdict::Deny
                })
            }
        }
    }

    /// Counts its calls and the watchers they named, generic over the watcher,
    /// so a test about a watcher shape writes only that shape.
    ///
    /// The watcher count is what decision 4's criterion reads: it says the
    /// backend was asked about the leftovers alone rather than about everybody.
    struct Named<W> {
        calls: AtomicUsize,
        seen: AtomicUsize,
        grant: Option<String>,
        watcher: core::marker::PhantomData<fn(W)>,
    }

    impl<W> Default for Named<W> {
        fn default() -> Self {
            Self {
                calls: AtomicUsize::new(0),
                seen: AtomicUsize::new(0),
                grant: None,
                watcher: core::marker::PhantomData,
            }
        }
    }

    impl<W> Named<W> {
        fn calls(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }

        fn seen(&self) -> usize {
            self.seen.load(Ordering::Relaxed)
        }
    }

    /// A backend granting exactly one name, to prove a delegated verdict lands
    /// on the watcher it was asked about.
    type Granting<W> = Named<W>;

    impl<W: Subject> Named<W> {
        fn to(name: &str) -> Self {
            Self {
                grant: Some(name.to_string()),
                ..Self::default()
            }
        }
    }

    impl<W: Subject + Send + Sync> VisibilityPolicy for Named<W> {
        type Watcher = W;
        type Error = Unreachable;
        type Backend = Postgres;

        fn may_see<R>(
            &self,
            _row: &R,
            watchers: &[W],
            verdicts: &mut [Verdict],
        ) -> impl Future<Output = Result<(), Unreachable>> + Send
        where
            R: RowView<Backend = Postgres> + Sync + ?Sized,
        {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.seen.fetch_add(watchers.len(), Ordering::Relaxed);
            let granted: Vec<bool> = watchers
                .iter()
                .map(|watcher| {
                    self.grant.as_ref().is_some_and(|name| {
                        watcher
                            .subjects()
                            .any(|held| held.as_ref() == name.as_str())
                    })
                })
                .collect();
            async move {
                YieldOnce(false).await;
                for (allow, verdict) in granted.into_iter().zip(verdicts.iter_mut()) {
                    if allow {
                        *verdict = Verdict::Allow;
                    }
                }
                Ok(())
            }
        }

        fn may_write<R>(
            &self,
            _write: RowWrite<'_, R>,
            watcher: &W,
        ) -> impl Future<Output = Result<Verdict, Unreachable>> + Send
        where
            R: RowView<Backend = Postgres> + Sync + ?Sized,
        {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.seen.fetch_add(1, Ordering::Relaxed);
            let allowed = self.grant.as_ref().is_some_and(|name| {
                watcher
                    .subjects()
                    .any(|held| held.as_ref() == name.as_str())
            });
            async move {
                YieldOnce(false).await;
                Ok(if allowed {
                    Verdict::Allow
                } else {
                    Verdict::Deny
                })
            }
        }
    }

    // Schemas, translated by the real producer

    /// `can_select: owner`, one leaf. `can_delete: no_access`, no recipe.
    const OWNERSHIP: &str = "
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, editor_id TEXT);
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY p ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
";

    /// `can_select: owner or editor`.
    const UNION: &str = "
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, editor_id TEXT);
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY p ON docs FOR SELECT USING (
  owner_id = current_setting('app.user_id', true)
  OR editor_id = current_setting('app.user_id', true));
";

    /// `can_select: owner and editor`, through a restrictive barrier.
    const INTERSECTION: &str = "
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, editor_id TEXT);
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY p1 ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
CREATE POLICY p2 ON docs AS RESTRICTIVE FOR SELECT USING (editor_id = current_setting('app.user_id', true));
";

    /// `can_select: member from teams`, a tuple-to-userset, never decidable.
    const TEAM: &str = "
CREATE TABLE teams(id INTEGER PRIMARY KEY);
CREATE TABLE team_members(team_id INTEGER REFERENCES teams(id), user_id TEXT);
CREATE TABLE docs(id INTEGER PRIMARY KEY, team_id INTEGER REFERENCES teams(id));
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY p ON docs FOR SELECT USING (
  EXISTS (SELECT 1 FROM team_members
          WHERE team_members.team_id = docs.team_id
            AND team_members.user_id = current_setting('app.user_id', true)));
";

    /// Row-level security on with no policy at all, which `PostgreSQL` reads as
    /// showing nobody anything, and the model reports refused for every
    /// statement.
    const CLOSED: &str = "
CREATE TABLE ledger(id INTEGER PRIMARY KEY, amount INTEGER);
ALTER TABLE ledger ENABLE ROW LEVEL SECURITY;
";

    fn translated(sql: &str) -> (ParserDB, Vec<RelationShapes>) {
        translated_for(sql, deployments::callers())
    }

    /// The same, read for `deployment`, so a fixture whose policies read a
    /// setting the default deployment does not carry names it explicitly.
    fn translated_for(sql: &str, deployment: Deployment) -> (ParserDB, Vec<RelationShapes>) {
        let db = deployments::db(sql);
        let relations = TranslatorBuilder::new(deployment)
            .with_min_confidence(ConfidenceLevel::B)
            .build()
            .translate(&db)
            .unwrap()
            .relations()
            .to_vec();
        (db, relations)
    }

    /// The index both readers share, built the way a real caller builds it.
    ///
    /// The naming and the statement answers come from translating the catalog,
    /// not from `relations`, because several tests hand-build a recipe to reach a
    /// shape a real schema does not produce. Which relation answers a statement
    /// is the model's either way.
    fn shared(db: ParserDB, relations: &[RelationShapes]) -> SharedShapes<ParserDB> {
        shared_for(db, relations, deployments::callers())
    }

    /// The same, read for `deployment`, for a fixture whose policies read a
    /// setting the default deployment does not carry.
    ///
    /// **The answers have to come from a translator that reads the policy the
    /// same way the recipes did.** One that cannot read it drops the policy, and
    /// a table with row-level security on and no policy left grants nobody, so
    /// the report says the statement is refused rather than describing the rule
    /// the fixture actually wrote.
    fn shared_for(
        db: ParserDB,
        relations: &[RelationShapes],
        deployment: Deployment,
    ) -> SharedShapes<ParserDB> {
        let translator = TranslatorBuilder::new(deployment)
            .with_min_confidence(ConfidenceLevel::B)
            .build();
        let (naming, answers, notes) = {
            let translation = translator.translate(&db).unwrap();
            (
                Cow::from(translation.row_naming()).into_owned(),
                translation.action_relations().to_vec(),
                translation.notes().to_vec(),
            )
        };
        // No enumerations: every fixture here passes its own relations, so a
        // translation's queries would not describe them. Each producer is then
        // alone in its region, which needs none.
        Arc::new(
            Shapes::new::<Postgres>(db, relations, &[])
                .with_row_naming(&naming)
                .with_action_relations(&answers)
                .with_required_parameters(&notes),
        )
    }

    fn docs_id(db: &ParserDB) -> TableId {
        catalog_helpers::table_id::<crate::backend::Postgres, _>(db, "docs").unwrap()
    }

    /// A `docs` insert: id 4, the named owner and editor.
    fn docs_row(owner: Value<Postgres>, editor: Value<Postgres>) -> Vec<Value<Postgres>> {
        vec![Value::Int(4), owner, editor]
    }

    fn insert(table: TableId, row: Vec<Value<Postgres>>) -> TestEvent<Postgres> {
        TestEvent::insert(table, row).with_pk_columns([0u16])
    }

    fn text(value: &str) -> Value<Postgres> {
        Value::String(value.into())
    }

    /// Ask `policy` about `event`'s post-image and read the verdicts back.
    fn see<B, W>(
        policy: &RowPolicy<ParserDB, B>,
        event: &TestEvent<Postgres>,
        watchers: &[W],
    ) -> Result<Vec<Verdict>, B::Error>
    where
        B: VisibilityPolicy<Watcher = W, Backend = Postgres>,
        W: Subject + Clone,
    {
        let view = EventRow::current(event, policy.catalog()).unwrap();
        let mut verdicts = Vec::new();
        Verdict::reset(&mut verdicts, watchers.len());
        block_on(policy.may_see(&view, watchers, &mut verdicts))?;
        Ok(verdicts)
    }

    fn watchers(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    // Requirement 3: answered from the row, no round trip

    /// The whole point. The row names alice, so alice is allowed and the
    /// backend is never asked.
    #[test]
    fn a_row_naming_the_watcher_is_allowed_without_a_round_trip() {
        let (db, relations) = translated(OWNERSHIP);
        let event = insert(docs_id(&db), docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());

        let got = see(&policy, &event, &[Principal::identity("user:alice")]).unwrap();

        assert_eq!(got, [Verdict::Allow]);
        assert_eq!(policy.inner().calls(), 0, "answered from the row");
    }

    /// A watcher the row does not name is denied locally, not delegated.
    /// Delegating here would make every event a round trip.
    #[test]
    fn a_row_naming_somebody_else_is_denied_without_a_round_trip() {
        let (db, relations) = translated(OWNERSHIP);
        let event = insert(docs_id(&db), docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:bob"),
        );

        let got = see(&policy, &event, &[Principal::identity("user:bob")]).unwrap();

        assert_eq!(got, [Verdict::Deny]);
        assert_eq!(policy.inner().calls(), 0);
    }

    /// The half that matters: a relation the schema does not decide from one
    /// row is never answered locally. Answering it would be a wrong allow.
    #[test]
    fn a_relation_with_no_recipe_is_never_answered_locally() {
        let (db, relations) = translated(TEAM);
        let docs = docs_id(&db);
        let event = insert(docs, vec![Value::Int(4), Value::Int(3)]);
        let policy = RowPolicy::new(shared(db, &relations), Delegate::granting("user:alice"));

        assert!(!policy.answers_locally(docs, ActionStatement::Select));
        let got = see(&policy, &event, &watchers(&["user:alice"])).unwrap();

        assert_eq!(got, [Verdict::Allow], "the backend answered");
        assert_eq!(policy.inner().see_calls(), 1);
    }

    /// A table the model refuses shows nobody anything, which is an answer and
    /// the cheapest one there is. Delegating it costs a round trip whose answer
    /// is always no, and a caller that fails closed on a failure to answer holds
    /// the event forever.
    #[test]
    fn a_table_the_model_refuses_denies_every_watcher_without_asking() {
        let (db, relations) = translated(CLOSED);
        let ledger =
            catalog_helpers::table_id::<crate::backend::Postgres, _>(&db, "ledger").unwrap();
        let event = insert(ledger, vec![Value::Int(4), Value::Int(7)]);
        let policy = RowPolicy::new(shared(db, &relations), Delegate::granting("user:alice"));

        assert!(policy.answers_locally(ledger, ActionStatement::Select));
        let got = see(&policy, &event, &watchers(&["user:alice", "user:bob"])).unwrap();

        assert_eq!(
            got,
            [Verdict::Deny, Verdict::Deny],
            "nobody reads this table, and the delegate would have granted alice"
        );
        assert_eq!(
            policy.inner().see_calls(),
            0,
            "and the refusal cost no round trip"
        );
    }

    /// The same refusal answers a write, which is the question asked before a
    /// change is delivered at all.
    #[test]
    fn a_write_the_model_refuses_is_denied_without_asking() {
        let (db, relations) = translated(CLOSED);
        let ledger =
            catalog_helpers::table_id::<crate::backend::Postgres, _>(&db, "ledger").unwrap();
        let event = insert(ledger, vec![Value::Int(4), Value::Int(7)]);
        let policy = RowPolicy::new(shared(db, &relations), Delegate::granting("user:alice"));
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        assert!(policy.answers_locally(ledger, ActionStatement::Insert));
        let got = block_on(policy.may_write(
            RowWrite::Insert {
                new: &view,
                assigned: &[],
            },
            &"user:alice".to_string(),
        ));

        assert_eq!(got, Ok(Verdict::Deny));
        assert_eq!(policy.inner().write_calls(), 0);
    }

    /// A refusal is reported per statement, so one table can be answered locally
    /// twice over with opposite verdicts: the owner reads her row and still
    /// deletes nothing.
    #[test]
    fn a_table_that_refuses_writes_still_answers_reads_from_the_row() {
        let (db, relations) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:alice"),
        );
        let view = EventRow::current(&event, policy.catalog()).unwrap();
        let watcher = Principal::identity("user:alice");

        let removal = block_on(policy.may_write(
            RowWrite::Delete {
                old: &view,
                read: &[],
            },
            &watcher,
        ));
        let read = see(&policy, &event, &[watcher]).unwrap();

        assert_eq!(
            read,
            [Verdict::Allow],
            "the policy names alice as the owner"
        );
        assert_eq!(
            removal,
            Ok(Verdict::Deny),
            "and no policy admits a delete, whoever asks"
        );
        assert_eq!(
            policy.inner().calls(),
            0,
            "neither answer needed the service"
        );
    }

    /// A guard that fails yields no subject, which is a local deny rather
    /// than a question.
    #[test]
    fn a_row_whose_grant_column_is_null_is_denied_without_a_round_trip() {
        let (db, relations) = translated(OWNERSHIP);
        let event = insert(docs_id(&db), docs_row(Value::Null, Value::Null));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:alice"),
        );

        let got = see(&policy, &event, &[Principal::identity("user:alice")]).unwrap();

        assert_eq!(got, [Verdict::Deny]);
        assert_eq!(policy.inner().calls(), 0);
    }

    // Composition

    /// `owner or editor`: either leaf grants.
    #[test]
    fn a_union_recipe_allows_a_watcher_named_by_either_leaf() {
        let (db, relations) = translated(UNION);
        let event = insert(docs_id(&db), docs_row(text("alice"), text("bob")));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());

        let got = see(
            &policy,
            &event,
            &[
                Principal::identity("user:alice"),
                Principal::identity("user:bob"),
                Principal::identity("user:carol"),
            ],
        )
        .unwrap();

        assert_eq!(got, [Verdict::Allow, Verdict::Allow, Verdict::Deny]);
        assert_eq!(policy.inner().calls(), 0);
    }

    /// `owner and editor`: naming only one side grants nothing. Flattening
    /// the recipe into one list would allow both of the first two, which is
    /// the wrong allow this whole design exists to remove.
    #[test]
    fn an_intersection_recipe_denies_a_watcher_named_by_only_one_leaf() {
        let (db, relations) = translated(INTERSECTION);
        let event = insert(docs_id(&db), docs_row(text("alice"), text("bob")));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());

        let got = see(
            &policy,
            &event,
            &[
                Principal::identity("user:alice"),
                Principal::identity("user:bob"),
            ],
        )
        .unwrap();

        assert_eq!(got, [Verdict::Deny, Verdict::Deny]);
        assert_eq!(policy.inner().calls(), 0);
    }

    /// The same row naming one user on both sides satisfies the intersection.
    #[test]
    fn an_intersection_recipe_allows_a_watcher_named_by_every_leaf() {
        let (db, relations) = translated(INTERSECTION);
        let event = insert(docs_id(&db), docs_row(text("alice"), text("alice")));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());

        let got = see(&policy, &event, &[Principal::identity("user:alice")]).unwrap();

        assert_eq!(got, [Verdict::Allow]);
        assert_eq!(policy.inner().calls(), 0);
    }

    /// An intersection over nothing is "everybody" if you fold it, so it is
    /// refused instead. The producer does not emit one today, and a
    /// fail-open answer must not wait on that staying true.
    #[test]
    fn an_intersection_over_no_children_is_refused_rather_than_granting_everyone() {
        let (db, _) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let relations = vec![RelationShapes {
            type_name: test_names::docs_type(),
            relation: can_select_relation(),
            from_one_row: true,
            shapes: Vec::new(),
            decision: Some(RowDecision::All(Vec::new())),
            grants_nobody: false,
            caller_gates: Vec::new(),
        }];
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Delegate::granting("user:alice"));

        assert!(!policy.answers_locally(docs, ActionStatement::Select));
        let got = see(&policy, &event, &watchers(&["user:alice"])).unwrap();

        assert_eq!(got, [Verdict::Allow], "the backend answered");
        assert_eq!(policy.inner().see_calls(), 1);
    }

    // Requirement 4: round trips do not grow with the audience

    /// Measured at the backend, at two counts an order of magnitude apart.
    #[test]
    fn delegated_round_trips_do_not_grow_with_the_watcher_count() {
        let mut counts = Vec::new();
        for size in [10usize, 1000] {
            let (db, relations) = translated(TEAM);
            let event = insert(docs_id(&db), vec![Value::Int(4), Value::Int(3)]);
            let policy = RowPolicy::new(shared(db, &relations), Delegate::granting("user:7"));
            let audience: Vec<String> = (0..size).map(|i| alloc::format!("user:{i}")).collect();

            let got = see(&policy, &event, &audience).unwrap();

            assert_eq!(got.len(), size);
            assert_eq!(got[7], Verdict::Allow);
            counts.push(policy.inner().see_calls());
        }
        assert_eq!(counts, [1, 1], "one call per event, whatever the audience");
    }

    /// And a decidable relation costs none at either count.
    #[test]
    fn a_locally_answered_event_makes_no_round_trip_at_any_watcher_count() {
        let mut counts = Vec::new();
        for size in [10usize, 1000] {
            let (db, relations) = translated(OWNERSHIP);
            let event = insert(docs_id(&db), docs_row(text("7"), Value::Null));
            let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
            let audience: Vec<Principal> = (0..size)
                .map(|i| {
                    let name = alloc::format!("user:{i}");
                    Principal::identity(&name)
                })
                .collect();

            let got = see(&policy, &event, &audience).unwrap();

            assert_eq!(got[7], Verdict::Allow);
            assert_eq!(got[8], Verdict::Deny);
            counts.push(policy.inner().calls());
        }
        assert_eq!(counts, [0, 0]);
    }

    // Routing

    /// A write question reads the write relation. `can_select` grants the owner
    /// here and no policy admits a delete, so answering a delete from the read
    /// recipe would grant a delete the model denies.
    #[test]
    fn a_write_question_reads_the_write_relation_not_the_read_one() {
        let (db, relations) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:alice"),
        );

        assert!(policy.answers_locally(docs, ActionStatement::Select));
        assert!(policy.answers_locally(docs, ActionStatement::Delete));

        let view = EventRow::current(&event, policy.catalog()).unwrap();
        let got = block_on(policy.may_write(
            RowWrite::Delete {
                old: &view,
                read: &[],
            },
            &Principal::identity("user:alice"),
        ))
        .unwrap();

        assert_eq!(
            got,
            Verdict::Deny,
            "alice reads the row she owns and still deletes nothing"
        );
        assert_eq!(policy.inner().calls(), 0);
    }

    /// A guarded table no recipe covers is delegated whole.
    #[test]
    fn a_table_outside_every_recipe_is_delegated() {
        let (_, relations) = translated(OWNERSHIP);
        let catalog = deployments::db(
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, editor_id TEXT);
             CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT);
             ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
             CREATE POLICY n ON notes USING (body = current_setting('app.user_id', true));",
        );
        let notes =
            catalog_helpers::table_id::<crate::backend::Postgres, _>(&catalog, "notes").unwrap();
        let event = insert(notes, vec![Value::Int(1), text("hi")]);
        let policy = RowPolicy::new(
            shared(catalog, &relations),
            Delegate::granting("user:alice"),
        );

        assert!(!policy.answers_locally(notes, ActionStatement::Select));
        let got = see(&policy, &event, &watchers(&["user:alice"])).unwrap();

        assert_eq!(got, [Verdict::Allow]);
        assert_eq!(policy.inner().see_calls(), 1);
    }

    // Refusing, never answering empty

    /// `can_select: editor`, read from the elements of an array column.
    const EDITORS: &str = "
CREATE TABLE notes(id INTEGER PRIMARY KEY, editors TEXT[]);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY p ON notes FOR SELECT USING (current_setting('app.user_id', true) = ANY (editors));
";

    /// A `notes` insert whose `editors` cell travels on a text pgoutput
    /// stream as `editors`.
    fn notes_insert(editors: &str) -> crate::PgChangeEvent {
        crate::PgChangeEvent::new(
            pg_walstream::ChangeEvent {
                event_type: pg_walstream::EventType::Insert {
                    schema: "public".into(),
                    table: "notes".into(),
                    relation_oid: 1,
                    data: pg_walstream::RowData::from_pairs(vec![
                        ("id", pg_walstream::ColumnValue::text("4")),
                        ("editors", pg_walstream::ColumnValue::text(editors)),
                    ]),
                },
                lsn: pg_walstream::Lsn::new(0x10),
                metadata: None,
                xid: None,
            },
            crate::PgCommitPosition::new(crate::PgLsn(0x10), crate::PgXid(3), 1),
        )
    }

    /// What a policy over [`EDITORS`] tells alice about a note whose
    /// `editors` cell reads `editors`, and how often it asked the backend.
    fn alice_sees_note(editors: &str) -> (Vec<Verdict>, usize) {
        let (db, relations) = translated(EDITORS);
        let notes = catalog_helpers::table_id::<Postgres, _>(&db, "notes").unwrap();
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:alice"),
        );
        assert!(policy.answers_locally(notes, ActionStatement::Select));

        let event = notes_insert(editors);
        let view = EventRow::current(&event, policy.catalog()).unwrap();
        let mut verdicts = Vec::new();
        Verdict::reset(&mut verdicts, 1);
        block_on(policy.may_see(&view, &[Principal::identity("user:alice")], &mut verdicts))
            .unwrap();
        (verdicts, policy.inner().calls())
    }

    #[test]
    fn an_array_naming_the_watcher_grants_from_the_row() {
        assert_eq!(alice_sees_note("{bob,alice}"), (vec![Verdict::Allow], 0));
    }

    #[test]
    fn an_array_lacking_the_watcher_denies_from_the_row() {
        assert_eq!(alice_sees_note("{bob,NULL}"), (vec![Verdict::Deny], 0));
    }

    /// An array the row carried but subql could not read is not an empty
    /// one. Denying from it would silently withdraw access.
    #[test]
    fn an_undecodable_array_is_delegated_rather_than_answered_empty() {
        assert_eq!(alice_sees_note("{alice"), (vec![Verdict::Allow], 1));
    }

    /// A cell the row carried but could not be decoded is not a row that
    /// grants nobody. Denying from it would silently withdraw access.
    #[test]
    fn an_undecodable_cell_is_delegated_rather_than_denied() {
        struct Corrupt(TableId);
        impl RowView for Corrupt {
            type Backend = Postgres;
            fn table_id(&self) -> TableId {
                self.0
            }
            fn value_at(&self, col: ColumnId) -> Result<Value<Postgres>, ValueError> {
                if col == 0 {
                    return Ok(Value::Int(4));
                }
                Err(ValueError::Builtin {
                    column: col,
                    kind: crate::backend::ScalarFamily::String,
                })
            }
            fn list_at(
                &self,
                col: ColumnId,
            ) -> Result<crate::backend::ArrayCell<Postgres>, ValueError> {
                Err(ValueError::Array { column: col })
            }
        }

        let (db, relations) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let policy = RowPolicy::new(shared(db, &relations), Delegate::granting("user:alice"));
        let row = Corrupt(docs);
        let audience = watchers(&["user:alice"]);
        let mut verdicts = Vec::new();
        Verdict::reset(&mut verdicts, 1);

        block_on(policy.may_see(&row, &audience, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow], "the backend answered");
        assert_eq!(policy.inner().see_calls(), 1);
    }

    // Plumbing the trait already promises

    /// Verdicts are positional, so one client with two subscriptions is two
    /// watchers and gets two answers.
    #[test]
    fn the_same_watcher_twice_gets_the_same_answer_twice() {
        let (db, relations) = translated(OWNERSHIP);
        let event = insert(docs_id(&db), docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());

        let got = see(
            &policy,
            &event,
            &[
                Principal::identity("user:alice"),
                Principal::identity("user:bob"),
                Principal::identity("user:alice"),
            ],
        )
        .unwrap();

        assert_eq!(got, [Verdict::Allow, Verdict::Deny, Verdict::Allow]);
    }

    /// A backend that cannot answer leaves every watcher at the caller's
    /// pre-filled denial, and says so rather than reporting a decision.
    #[test]
    fn a_delegated_failure_leaves_every_watcher_denied() {
        let (db, relations) = translated(TEAM);
        let event = insert(docs_id(&db), vec![Value::Int(4), Value::Int(3)]);
        let policy = RowPolicy::new(shared(db, &relations), Delegate::failing());
        let audience = watchers(&["user:alice", "user:bob"]);
        let mut verdicts = Vec::new();
        Verdict::reset(&mut verdicts, audience.len());

        let got = block_on(policy.may_see(&event_view(&policy, &event), &audience, &mut verdicts));

        assert_eq!(got, Err(Unreachable));
        assert_eq!(verdicts, [Verdict::Deny, Verdict::Deny]);
    }

    fn event_view<'a, B>(
        policy: &'a RowPolicy<ParserDB, B>,
        event: &'a TestEvent<Postgres>,
    ) -> EventRow<'a, TestEvent<Postgres>, ParserDB> {
        EventRow::current(event, policy.catalog()).unwrap()
    }

    /// A buffer shorter than the watcher list answers what it can rather
    /// than panicking on the caller's behalf.
    #[test]
    fn a_short_verdict_buffer_answers_what_it_can() {
        let (db, relations) = translated(OWNERSHIP);
        let event = insert(docs_id(&db), docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Delegate::default());
        let audience = watchers(&["user:bob", "user:alice"]);
        let mut verdicts = vec![Verdict::Deny];

        block_on(policy.may_see(&event_view(&policy, &event), &audience, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Deny]);
    }

    /// A table the model gives no answer for is delegated whole, and a buffer
    /// shorter than the watcher list keeps the answers it has room for.
    #[test]
    fn a_table_without_an_answer_is_delegated_into_a_short_buffer() {
        let (db, relations) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let shapes: SharedShapes<ParserDB> = Arc::new(Shapes::new::<Postgres>(db, &relations, &[]));
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shapes, Delegate::granting("user:alice"));
        let audience = watchers(&["user:alice", "user:bob"]);
        let mut verdicts = vec![Verdict::Deny];

        block_on(policy.may_see(&event_view(&policy, &event), &audience, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow]);
        assert_eq!(policy.inner().see_calls(), 1);
    }

    const COLUMN_READ: &str = "
CREATE ROLE reader NOLOGIN;
CREATE TABLE docs(id INTEGER PRIMARY KEY, title TEXT, owner_id TEXT);
GRANT SELECT (title) ON docs TO reader;
";

    /// A delegate keeping `may_see_columns` as it comes is asked the whole
    /// read where only the columns are left, and its failure is the call's.
    #[test]
    fn columns_reach_a_delegate_without_a_column_answer_through_may_see() {
        let deployment = || {
            Deployment::new(
                deployments::ROLE,
                [deployments::ROLE, "reader"],
                Vec::<SessionSetting>::new(),
            )
            .unwrap()
        };
        let (db, relations) = translated_for(COLUMN_READ, deployment());
        let docs = docs_id(&db);
        let shapes = shared_for(db, &relations, deployment());
        assert!(matches!(
            shapes.answer(docs, ActionStatement::Select),
            Some(ActionAnswer::ByColumn(_))
        ));
        let event = insert(docs, vec![Value::Int(4), text("t"), text("alice")]);
        let audience = watchers(&["user:alice", "user:bob"]);

        let granting = RowPolicy::new(Arc::clone(&shapes), Delegate::granting("user:alice"));
        let failing = RowPolicy::new(shapes, Delegate::failing());

        assert_eq!(
            see(&granting, &event, &audience).unwrap(),
            [Verdict::Allow, Verdict::Deny]
        );
        assert_eq!(granting.inner().see_calls(), 1);
        assert_eq!(see(&failing, &event, &audience), Err(Unreachable));
    }

    // The write path

    /// `can_delete: editor and can_select` over `can_select: owner`, so the
    /// delete recipe is an intersection the row decides.
    const DELETE_GATED: &str = "
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, editor_id TEXT);
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY ps ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
CREATE POLICY pd ON docs FOR DELETE USING (editor_id = current_setting('app.user_id', true));
";

    /// A write the schema decides costs no round trip either, and it is the
    /// write recipe that decides it.
    #[test]
    fn a_decidable_write_relation_is_answered_without_a_round_trip() {
        let (db, relations) = translated(DELETE_GATED);
        let docs = docs_id(&db);
        let event = insert(docs, docs_row(text("alice"), text("alice")));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:bob"),
        );

        assert!(policy.answers_locally(docs, ActionStatement::Delete));
        let view = event_view(&policy, &event);

        let allowed = block_on(policy.may_write(
            RowWrite::Delete {
                old: &view,
                read: &[],
            },
            &Principal::identity("user:alice"),
        ));
        let denied = block_on(policy.may_write(
            RowWrite::Delete {
                old: &view,
                read: &[],
            },
            &Principal::identity("user:bob"),
        ));

        assert_eq!(allowed, Ok(Verdict::Allow));
        assert_eq!(
            denied,
            Ok(Verdict::Deny),
            "the delegate would have allowed bob"
        );
        assert_eq!(policy.inner().calls(), 0);
    }

    /// Only the editor may delete, even though the owner may read. Reading
    /// the wrong recipe would grant a delete the model denies.
    #[test]
    fn a_delete_recipe_denies_a_watcher_the_read_recipe_allows() {
        let (db, relations) = translated(DELETE_GATED);
        let docs = docs_id(&db);
        let event = insert(docs, docs_row(text("alice"), text("bob")));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let view = event_view(&policy, &event);

        let watcher = Principal::identity("user:alice");
        let removal = block_on(policy.may_write(
            RowWrite::Delete {
                old: &view,
                read: &[],
            },
            &watcher,
        ));
        let mut verdicts = vec![Verdict::Deny];
        block_on(policy.may_see(&view, &[watcher], &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow], "alice owns it, so she reads it");
        assert_eq!(
            removal,
            Ok(Verdict::Deny),
            "she is not the editor, so she does not delete it"
        );
    }

    /// `can_update` is an intersection across two row versions:
    /// `can_update_using` judges the row as it is and `can_update_check` the
    /// row as it will be. The `SELECT` policy is what makes it decidable:
    /// Postgres reads a row before updating it, so rls2fga folds `can_select`
    /// into `can_update_using`, and without it the whole recipe delegates.
    const UPDATE_TWO_SIDED: &str = "
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, editor_id TEXT);
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY ps ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
CREATE POLICY pu ON docs FOR UPDATE
  USING (owner_id = current_setting('app.user_id', true))
  WITH CHECK (editor_id = current_setting('app.user_id', true));
";

    /// Only `can_update_using` is decidable. The `SELECT` policy is what makes
    /// it so, and the `WITH CHECK` clause reaching team membership is what
    /// leaves the other half undecidable: it grants whoever shares the team,
    /// which no single row names.
    const UPDATE_USING_ONLY: &str = "
CREATE TABLE teams(id INTEGER PRIMARY KEY);
CREATE TABLE team_members(team_id INTEGER REFERENCES teams(id), user_id TEXT);
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, editor_id TEXT,
                  team_id INTEGER REFERENCES teams(id));
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY ps ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
CREATE POLICY pu ON docs FOR UPDATE USING (owner_id = current_setting('app.user_id', true))
  WITH CHECK (EXISTS (SELECT 1 FROM team_members
    WHERE team_members.team_id = docs.team_id
      AND team_members.user_id = current_setting('app.user_id', true)));
";

    /// The mirror: only `can_update_check` is decidable, because the clause
    /// choosing which rows may be touched reaches team membership.
    const UPDATE_CHECK_ONLY: &str = "
CREATE TABLE teams(id INTEGER PRIMARY KEY);
CREATE TABLE team_members(team_id INTEGER REFERENCES teams(id), user_id TEXT);
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, editor_id TEXT,
                  team_id INTEGER REFERENCES teams(id));
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY ps ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
CREATE POLICY pu ON docs FOR UPDATE USING (EXISTS (SELECT 1 FROM team_members
    WHERE team_members.team_id = docs.team_id
      AND team_members.user_id = current_setting('app.user_id', true)))
  WITH CHECK (editor_id = current_setting('app.user_id', true));
";

    /// A `docs` row of the two fixtures above: id 4, in team 3.
    fn docs_team_row(owner: Value<Postgres>, editor: Value<Postgres>) -> Vec<Value<Postgres>> {
        vec![Value::Int(4), owner, editor, Value::Int(3)]
    }

    /// A replacement is answered from both versions, and the caller who
    /// writes themselves in is refused by the version they do not hold.
    ///
    /// This is the wrong allow the shape invites. Judged on the new image
    /// alone, bob names himself owner and editor and is granted a row alice
    /// holds.
    #[test]
    fn a_replacement_is_answered_from_both_versions() {
        let (db, relations) = translated(UPDATE_TWO_SIDED);
        let docs = docs_id(&db);
        // alice owns it, and bob rewrites it naming himself owner and editor.
        let event: TestEvent<_> = TestEvent::update(
            docs,
            docs_row(text("alice"), Value::Null),
            docs_row(text("bob"), text("bob")),
        )
        .with_pk_columns([0u16]);
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:bob"),
        );

        assert!(policy.answers_locally(docs, ActionStatement::SelectForUpdate));

        let old = EventRow::previous(&event, policy.catalog()).unwrap();
        let new = EventRow::current(&event, policy.catalog()).unwrap();

        let got = block_on(policy.may_write(
            RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[],
                read: &[],
            },
            &Principal::identity("user:bob"),
        ));

        assert_eq!(
            got,
            Ok(Verdict::Deny),
            "bob does not hold the row as it is, so he cannot replace it"
        );
        assert_eq!(
            policy.inner().calls(),
            0,
            "and the schema settled it with no round trip, though the \
             delegate would have granted bob"
        );
    }

    /// The row as it is grants, and the result is judged from its own columns,
    /// so the replacement is settled with no round trip.
    ///
    /// alice holds the row. Handing the editorship to bob fails the `WITH
    /// CHECK` the result must pass, which PostgreSQL refuses, and keeping it
    /// passes, though the delegate here would grant alice either way.
    #[test]
    fn a_replacement_the_stored_row_grants_is_judged_on_its_result_locally() {
        let (db, relations) = translated(UPDATE_TWO_SIDED);
        let docs = docs_id(&db);
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:alice"),
        );
        let alice = Principal::identity("user:alice");
        let replace = |editor: &str| {
            let event: TestEvent<_> = TestEvent::update(
                docs,
                docs_row(text("alice"), text("alice")),
                docs_row(text("alice"), text(editor)),
            )
            .with_pk_columns([0u16]);
            let old = EventRow::previous(&event, policy.catalog()).unwrap();
            let new = EventRow::current(&event, policy.catalog()).unwrap();
            block_on(policy.may_write(
                RowWrite::Update {
                    old: &old,
                    new: &new,
                    assigned: &[],
                    read: &[],
                },
                &alice,
            ))
        };

        assert!(policy.answers_locally(docs, ActionStatement::Update));
        assert_eq!(
            replace("bob"),
            Ok(Verdict::Deny),
            "the result names bob as editor, which alice's check refuses"
        );
        assert_eq!(
            replace("alice"),
            Ok(Verdict::Allow),
            "the result keeps alice as editor"
        );
        assert_eq!(policy.inner().calls(), 0, "and the service is never asked");
    }

    /// `WITH CHECK` through a helper that looks `docs` up at the row's own key,
    /// which `PostgreSQL` evaluates against the statement's snapshot.
    const UPDATE_CHECKED_BY_STORED_ARCHIVE: &str = "
CREATE ROLE authz_owner NOLOGIN BYPASSRLS;
CREATE SCHEMA authz;
GRANT USAGE ON SCHEMA authz TO authz_owner;
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, archived_at TEXT);
GRANT SELECT ON docs TO authz_owner;
CREATE FUNCTION authz.is_archived(doc INTEGER) RETURNS BOOLEAN
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = '' AS $$
  SELECT EXISTS (SELECT 1 FROM public.docs archived
                 WHERE archived.id = doc AND archived.archived_at IS NOT NULL)
$$;
ALTER FUNCTION authz.is_archived(INTEGER) OWNER TO authz_owner;
GRANT USAGE ON SCHEMA authz TO app_user;
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA authz FROM PUBLIC;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA authz TO app_user;
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
CREATE POLICY ps ON docs FOR SELECT USING (owner_id = current_setting('app.user_id', true));
CREATE POLICY pu ON docs FOR UPDATE
  USING (owner_id = current_setting('app.user_id', true))
  WITH CHECK (NOT authz.is_archived(id));
";

    /// A check reading the row's own key through a helper reads the stored row,
    /// which the row being written does not hold, so the local half leaves the
    /// judgement on the written row to the service.
    ///
    /// alice owns an archived row and unarchives it. Read off the new values,
    /// the helper would find the row open and grant her, so the refusal the
    /// service gives here is what proves the new values decided nothing.
    #[test]
    fn a_helper_reading_its_own_key_judges_the_stored_row() {
        let (db, relations) = translated(UPDATE_CHECKED_BY_STORED_ARCHIVE);
        let docs = docs_id(&db);
        let event: TestEvent<_> = TestEvent::update(
            docs,
            docs_row(text("alice"), text("2026-01-01")),
            docs_row(text("alice"), Value::Null),
        )
        .with_pk_columns([0u16]);
        let policy = RowPolicy::new(shared(db, &relations), Granting::<Principal>::default());

        let old = EventRow::previous(&event, policy.catalog()).unwrap();
        let new = EventRow::current(&event, policy.catalog()).unwrap();
        let got = block_on(policy.may_write(
            RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[],
                read: &[],
            },
            &Principal::identity("user:alice"),
        ));

        assert_eq!(
            got,
            Ok(Verdict::Deny),
            "the service refuses, and its answer is the one returned"
        );
        assert_eq!(
            policy.inner().calls(),
            1,
            "the new values never decide the check, so the service is asked"
        );
    }

    /// The half that judges the row as it stands answers on its own, which is
    /// what a caller holding only that version asks.
    #[test]
    fn the_row_as_it_stands_answers_a_replacement_question_alone() {
        let (db, relations) = translated(UPDATE_TWO_SIDED);
        let event = insert(docs_id(&db), docs_row(text("alice"), text("bob")));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:bob"),
        );
        let view = event_view(&policy, &event);

        let alice = block_on(policy.may_write(
            RowWrite::UpdateUsing {
                old: &view,
                read: &[],
            },
            &Principal::identity("user:alice"),
        ));
        let bob = block_on(policy.may_write(
            RowWrite::UpdateUsing {
                old: &view,
                read: &[],
            },
            &Principal::identity("user:bob"),
        ));

        assert_eq!(alice, Ok(Verdict::Allow), "alice owns it");
        assert_eq!(
            bob,
            Ok(Verdict::Deny),
            "bob is only the editor, and the delegate would have granted him"
        );
        assert_eq!(policy.inner().calls(), 0);
    }

    /// A replacement whose first half refuses is a definite refusal, so the
    /// second half is never consulted and nothing is delegated.
    ///
    /// Both halves are readable here, and the half admitting the result would
    /// have granted bob, who writes himself in as editor. Consulting it after a
    /// refusal is the wrong allow this defends.
    #[test]
    fn a_refusal_on_the_row_as_it_is_needs_no_second_half() {
        let (db, relations) = translated(UPDATE_TWO_SIDED);
        let docs = docs_id(&db);
        let event: TestEvent<_> = TestEvent::update(
            docs,
            docs_row(text("alice"), Value::Null),
            docs_row(text("alice"), text("bob")),
        )
        .with_pk_columns([0u16]);
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:bob"),
        );

        assert!(policy.answers_locally(docs, ActionStatement::SelectForUpdate));

        let old = EventRow::previous(&event, policy.catalog()).unwrap();
        let new = EventRow::current(&event, policy.catalog()).unwrap();
        let got = block_on(policy.may_write(
            RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[],
                read: &[],
            },
            &Principal::identity("user:bob"),
        ));

        assert_eq!(
            got,
            Ok(Verdict::Deny),
            "bob does not own the row as it stands, whatever he writes into it"
        );
        assert_eq!(
            policy.inner().calls(),
            0,
            "a refused first half settles the conjunction"
        );
    }

    /// A replacement whose first half grants and whose second half is not
    /// decidable is not an answer, so it delegates.
    #[test]
    fn a_grant_on_the_row_as_it_is_still_needs_the_second_half() {
        let (db, relations) = translated(UPDATE_USING_ONLY);
        let docs = docs_id(&db);
        let event: TestEvent<_> = TestEvent::update(
            docs,
            docs_team_row(text("alice"), Value::Null),
            docs_team_row(text("alice"), text("alice")),
        )
        .with_pk_columns([0u16]);
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:alice"),
        );

        assert!(
            policy.answers_locally(docs, ActionStatement::SelectForUpdate),
            "the half judging the row as it stands is readable"
        );
        assert!(
            !policy.answers_locally(docs, ActionStatement::Update),
            "and the half admitting the result reaches team membership"
        );

        let old = EventRow::previous(&event, policy.catalog()).unwrap();
        let new = EventRow::current(&event, policy.catalog()).unwrap();
        let got = block_on(policy.may_write(
            RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[],
                read: &[],
            },
            &Principal::identity("user:alice"),
        ));

        assert_eq!(got, Ok(Verdict::Allow), "the delegate answered");
        assert_eq!(policy.inner().calls(), 1);
    }

    /// A replacement whose first half is undecidable delegates, even though the
    /// second half is decidable and would have granted.
    ///
    /// This is the wrong allow in the other direction. The row as it will be
    /// names bob as editor, so answering from the half that is readable grants
    /// bob a row alice holds.
    #[test]
    fn an_undecidable_first_half_delegates_the_whole_replacement() {
        let (db, relations) = translated(UPDATE_CHECK_ONLY);
        let docs = docs_id(&db);
        let event: TestEvent<_> = TestEvent::update(
            docs,
            docs_team_row(text("alice"), Value::Null),
            docs_team_row(text("alice"), text("bob")),
        )
        .with_pk_columns([0u16]);
        let policy = RowPolicy::new(shared(db, &relations), Delegate::default());

        assert!(
            !policy.answers_locally(docs, ActionStatement::SelectForUpdate),
            "the half judging the row as it is delegates here"
        );
        assert!(
            !policy.answers_locally(docs, ActionStatement::Update),
            "so the replacement as a whole is not answerable either, even though \
             the half admitting the result is readable and would have granted bob"
        );

        let old = EventRow::previous(&event, policy.catalog()).unwrap();
        let new = EventRow::current(&event, policy.catalog()).unwrap();
        let got = block_on(policy.may_write(
            RowWrite::Update {
                old: &old,
                new: &new,
                assigned: &[],
                read: &[],
            },
            &"user:bob".to_string(),
        ));

        assert_eq!(got, Ok(Verdict::Deny), "the delegate refused bob");
        assert_eq!(
            policy.inner().write_calls(),
            1,
            "the readable half alone is not an answer"
        );
    }

    // Watchers that are not owned strings

    /// A watcher held by reference is named the same way an owned one is,
    /// so a caller keeping its subject strings elsewhere pays no clone.
    #[test]
    fn a_borrowed_watcher_is_named_the_same_way() {
        /// Counts, like [`Delegate`], so the assertion below is that a
        /// borrowed watcher took the local path rather than this one.
        #[derive(Default)]
        struct Borrowed(AtomicUsize);

        impl VisibilityPolicy for Borrowed {
            type Watcher = &'static Principal;
            type Error = Unreachable;
            type Backend = Postgres;

            fn may_see<R>(
                &self,
                _row: &R,
                _watchers: &[&'static Principal],
                _verdicts: &mut [Verdict],
            ) -> impl Future<Output = Result<(), Unreachable>> + Send
            where
                R: RowView<Backend = Postgres> + Sync + ?Sized,
            {
                self.0.fetch_add(1, Ordering::Relaxed);
                async { Ok(()) }
            }

            fn may_write<R>(
                &self,
                _write: RowWrite<'_, R>,
                _watcher: &&'static Principal,
            ) -> impl Future<Output = Result<Verdict, Unreachable>> + Send
            where
                R: RowView<Backend = Postgres> + Sync + ?Sized,
            {
                self.0.fetch_add(1, Ordering::Relaxed);
                async { Ok(Verdict::Deny) }
            }
        }

        // The backend demands a `'static` watcher, so the two names live in
        // statics rather than on the stack.
        static ALICE: LazyLock<Principal> = LazyLock::new(|| Principal::identity("user:alice"));
        static BOB: LazyLock<Principal> = LazyLock::new(|| Principal::identity("user:bob"));

        let (db, relations) = translated(OWNERSHIP);
        let event = insert(docs_id(&db), docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Borrowed::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();
        let mut verdicts = vec![Verdict::Deny; 2];

        block_on(policy.may_see(&view, &[&*ALICE, &*BOB], &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow, Verdict::Deny]);
        assert_eq!(policy.inner().0.load(Ordering::Relaxed), 0);
    }

    /// A watcher that holds no text at all is still answerable.
    ///
    /// This is the shape a real consumer has: an identity is a typed id, and
    /// text belongs at the edges, so the subject is rendered rather than
    /// stored. Returning `&str` would force every such consumer to keep a
    /// rendered copy on its own type whether it wanted one or not.
    #[test]
    fn a_watcher_that_renders_its_subject_on_demand_is_answered() {
        #[derive(Clone)]
        struct Typed(u64);

        impl Subject for Typed {
            fn subjects(&self) -> impl Iterator<Item = Cow<'_, str>> {
                core::iter::once(Cow::Owned(alloc::format!("user:{}", self.0)))
            }

            fn acting_role(&self) -> Option<&str> {
                Some(deployments::ROLE)
            }
        }

        #[derive(Default)]
        struct Backend(AtomicUsize);

        impl VisibilityPolicy for Backend {
            type Watcher = Typed;
            type Error = Unreachable;
            type Backend = Postgres;

            fn may_see<R>(
                &self,
                _row: &R,
                _watchers: &[Typed],
                _verdicts: &mut [Verdict],
            ) -> impl Future<Output = Result<(), Unreachable>> + Send
            where
                R: RowView<Backend = Postgres> + Sync + ?Sized,
            {
                self.0.fetch_add(1, Ordering::Relaxed);
                async { Ok(()) }
            }

            fn may_write<R>(
                &self,
                _write: RowWrite<'_, R>,
                _watcher: &Typed,
            ) -> impl Future<Output = Result<Verdict, Unreachable>> + Send
            where
                R: RowView<Backend = Postgres> + Sync + ?Sized,
            {
                self.0.fetch_add(1, Ordering::Relaxed);
                async { Ok(Verdict::Deny) }
            }
        }

        let (db, relations) = translated(OWNERSHIP);
        // The row grants the user whose rendered subject is `user:7`.
        let event = insert(docs_id(&db), docs_row(text("7"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Backend::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();
        let mut verdicts = vec![Verdict::Deny; 2];

        block_on(policy.may_see(&view, &[Typed(7), Typed(8)], &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow, Verdict::Deny]);
        assert_eq!(policy.inner().0.load(Ordering::Relaxed), 0);
    }

    /// A watcher held behind a shared handle is named the same way too.
    ///
    /// This is not symmetry for its own sake. A consumer whose watcher is
    /// `Arc<ItsOwnType>` cannot write the impl itself: `Arc` is not
    /// `#[fundamental]`, so `Arc<Local>` is not a local type and the orphan
    /// rule refuses a foreign trait on it. Without this the consumer needs
    /// a newtype at every site that names the watcher.
    #[test]
    fn a_watcher_behind_a_shared_handle_is_named_the_same_way() {
        #[derive(Default)]
        struct Shared(AtomicUsize);

        impl VisibilityPolicy for Shared {
            type Watcher = Arc<Principal>;
            type Error = Unreachable;
            type Backend = Postgres;

            fn may_see<R>(
                &self,
                _row: &R,
                _watchers: &[Arc<Principal>],
                _verdicts: &mut [Verdict],
            ) -> impl Future<Output = Result<(), Unreachable>> + Send
            where
                R: RowView<Backend = Postgres> + Sync + ?Sized,
            {
                self.0.fetch_add(1, Ordering::Relaxed);
                async { Ok(()) }
            }

            fn may_write<R>(
                &self,
                _write: RowWrite<'_, R>,
                _watcher: &Arc<Principal>,
            ) -> impl Future<Output = Result<Verdict, Unreachable>> + Send
            where
                R: RowView<Backend = Postgres> + Sync + ?Sized,
            {
                self.0.fetch_add(1, Ordering::Relaxed);
                async { Ok(Verdict::Deny) }
            }
        }

        let (db, relations) = translated(OWNERSHIP);
        let event = insert(docs_id(&db), docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Shared::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();
        let audience = [
            Arc::new(Principal::identity("user:alice")),
            Arc::new(Principal::identity("user:bob")),
        ];
        let mut verdicts = vec![Verdict::Deny; 2];

        block_on(policy.may_see(&view, &audience, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow, Verdict::Deny]);
        assert_eq!(policy.inner().0.load(Ordering::Relaxed), 0);
    }

    // What a watcher exposes: names, and the values it sent

    /// A watcher authenticating as several names is admitted when the row
    /// names any one of them.
    ///
    /// A real consumer's principal carries an identity and zero or more
    /// further subjects, so naming only the identity would deny a holder the
    /// model admits.
    #[test]
    fn a_watcher_with_several_names_is_admitted_by_any_of_them() {
        #[derive(Clone)]
        struct Several {
            names: Vec<String>,
        }

        impl Subject for Several {
            fn subjects(&self) -> impl Iterator<Item = Cow<'_, str>> {
                self.names.iter().map(|name| Cow::Borrowed(name.as_str()))
            }

            fn acting_role(&self) -> Option<&str> {
                Some(deployments::ROLE)
            }
        }

        let (db, relations) = translated(OWNERSHIP);
        let event = insert(docs_id(&db), docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Several>::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();
        let watchers = [
            Several {
                names: vec!["group:g#member".to_string(), "user:alice".to_string()],
            },
            Several {
                names: vec!["user:bob".to_string()],
            },
        ];
        let mut verdicts = vec![Verdict::Deny; 2];

        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(
            verdicts,
            [Verdict::Allow, Verdict::Deny],
            "the second name is what admits the first watcher"
        );
        assert_eq!(policy.inner().calls(), 0);
    }

    /// A watcher that cannot answer for a parameter is distinguishable from
    /// one that answers with nothing.
    ///
    /// The first delegates, because the row settles only one side of the
    /// comparison and nothing completed the other. The second is an answer:
    /// a caller holding no keys is granted by no key.
    #[test]
    fn answering_nothing_and_being_unable_to_answer_are_different() {
        struct Holder(Option<Vec<String>>);

        impl Subject for Holder {
            fn subjects(&self) -> impl Iterator<Item = Cow<'_, str>> {
                core::iter::empty()
            }

            fn request_value(&self, parameter: &str, out: &mut RequestValues) -> bool {
                assert_eq!(parameter, "app_subjects");
                let Some(held) = self.0.as_ref() else {
                    return false;
                };
                for key in held {
                    out.push(key);
                }
                true
            }
        }

        let mut values = RequestValues::new();

        assert!(
            !Holder(None).request_value("app_subjects", &mut values),
            "a watcher that cannot answer says so"
        );

        values.reset();
        assert!(Holder(Some(Vec::new())).request_value("app_subjects", &mut values));
        assert!(!values.holds("abc"), "it holds nothing, which is an answer");

        values.reset();
        assert!(Holder(Some(vec!["abc".to_string()])).request_value("app_subjects", &mut values));
        assert!(values.holds("abc"));
        assert!(!values.holds("def"));
    }

    /// The buffer carries nothing from one parameter into the next.
    ///
    /// It is reused across every watcher of one event, so a stale value left
    /// behind would grant the next watcher what the previous one held.
    #[test]
    fn the_buffer_keeps_nothing_from_the_previous_watcher() {
        let mut values = RequestValues::new();
        values.push("abc");
        assert!(values.holds("abc"));

        values.reset();

        assert!(!values.holds("abc"));
        assert_eq!(values.values().count(), 0);
    }

    /// Reuse costs no allocation after the first fill, which is the whole
    /// reason the watcher writes into a buffer rather than returning one.
    #[test]
    fn reuse_reallocates_nothing() {
        let mut values = RequestValues::new();
        values.push("a-key-long-enough-to-have-a-heap-buffer");
        let capacity = values.capacity();

        for _ in 0..8 {
            values.reset();
            values.push("a-key-long-enough-to-have-a-heap-buffer");
        }

        assert_eq!(values.capacity(), capacity, "the buffer was reused");
    }

    // Recipes this does not recognise

    /// The shape every connetto table has: one policy whose `USING` is an `OR`
    /// of the caller's identity and the keys it holds.
    ///
    /// Verified against connetto's own fixtures rather than invented, at
    /// `connetto-server/tests/rls_write_filter.rs:58-60`.
    const HELD_KEYS: &str = "
CREATE TABLE notes(id INTEGER PRIMARY KEY, owner TEXT, body TEXT);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_p ON notes USING (
  owner = current_setting('app.user_id', true)
  OR owner = ANY(string_to_array(current_setting('app.subjects', true), ',')));
";

    /// Translate with the held keys declared, which is what makes the
    /// held-keys arm classify at all. Without the declaration rls2fga refuses
    /// that arm and the model keeps only the owner.
    fn translated_with_keys(sql: &str) -> (ParserDB, Vec<RelationShapes>) {
        translated_for(
            sql,
            deployments::with_settings([deployments::set("app.subjects")]),
        )
    }

    /// A watcher with a name, the values it sent for the parameters it can
    /// state, and the role the request acts as.
    #[derive(Clone)]
    struct Principal {
        name: String,
        values: Vec<(&'static str, Vec<String>)>,
        role: Option<&'static str>,
    }

    impl Principal {
        /// Authenticates as the role the fixture acts as, with the identity
        /// its name carries.
        fn identity(name: &str) -> Self {
            let key = name.split_once(':').map_or(name, |(_, key)| key);
            Self {
                name: name.to_string(),
                values: vec![("app_user_id", vec![key.to_string()])],
                role: Some(deployments::ROLE),
            }
        }

        /// The same, also holding the keys it sent under `app.subjects`.
        fn holding(name: &str, keys: &[&str]) -> Self {
            let mut principal = Self::identity(name);
            principal.values.push((
                "app_subjects",
                keys.iter().map(|key| (*key).to_string()).collect(),
            ));
            principal
        }

        /// States the values it sent for `parameter` too. An empty list is
        /// still an answer: it states that nothing was sent, and a caller
        /// sending nothing is granted by nothing.
        fn answering(mut self, parameter: &'static str, sent: &[&str]) -> Self {
            self.values.push((
                parameter,
                sent.iter().map(|value| (*value).to_string()).collect(),
            ));
            self
        }

        /// Acts as `role` instead of the fixture's.
        fn acting(mut self, role: Option<&'static str>) -> Self {
            self.role = role;
            self
        }
    }

    impl Subject for Principal {
        fn subjects(&self) -> impl Iterator<Item = Cow<'_, str>> {
            core::iter::once(Cow::Borrowed(self.name.as_str()))
        }

        fn request_value(&self, parameter: &str, out: &mut RequestValues) -> bool {
            let Some(sent) = self
                .values
                .iter()
                .find(|(name, _)| *name == parameter)
                .map(|(_, sent)| sent)
            else {
                return false;
            };
            for value in sent {
                out.push(value);
            }
            true
        }

        fn acting_role(&self) -> Option<&str> {
            self.role
        }
    }

    fn notes_id(db: &ParserDB) -> TableId {
        catalog_helpers::table_id::<crate::backend::Postgres, _>(db, "notes").unwrap()
    }

    /// A `notes` row: id 4, owned by `owner`.
    fn notes_row(owner: &str) -> Vec<Value<Postgres>> {
        vec![Value::Int(4), text(owner), Value::Null]
    }

    /// The whole point of requirements 3 and 4 for the only consumer. A row
    /// shared through a held key is answered from the watcher's own values,
    /// with no round trip.
    #[test]
    fn a_shared_row_is_answered_from_the_watchers_own_keys() {
        let (db, relations) = translated_with_keys(HELD_KEYS);
        let notes = notes_id(&db);
        let event = insert(notes, notes_row("share-key-7"));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        assert!(
            policy.answers_locally(notes, ActionStatement::Select),
            "the recipe carries an owner arm and a request-gated arm, and both read this row"
        );

        let watchers = [
            Principal::holding("user:bob", &["share-key-7"]),
            Principal::holding("user:eve", &["share-key-9"]),
        ];
        let mut verdicts = vec![Verdict::Deny; 2];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(
            verdicts,
            [Verdict::Allow, Verdict::Deny],
            "bob holds the key the row names and eve holds another"
        );
        assert_eq!(
            policy.inner().calls(),
            0,
            "and neither answer cost a round trip"
        );
    }

    /// The identity arm answers on its own, so a watcher holding no keys at all
    /// is still decided locally.
    #[test]
    fn the_identity_arm_answers_without_any_keys() {
        let (db, relations) = translated_with_keys(HELD_KEYS);
        let notes = notes_id(&db);
        // The column holds the bare id, which is what the watcher
        // authenticates as. A column already carrying the prefix would encode
        // the colon and match nobody.
        let event = insert(notes, notes_row("alice"));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [Principal::holding("user:alice", &[])];
        let mut verdicts = vec![Verdict::Deny];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow]);
        assert_eq!(policy.inner().calls(), 0);
    }

    /// Decision 4's headline: a union whose other arm grants is answered
    /// ALLOW without resolving the arm the row does not settle.
    ///
    /// alice owns the row and cannot say what she sent, so the request-gated arm
    /// is unresolved and the owner arm decides it anyway. Requiring every arm to
    /// resolve would delegate this, which is the pathology that made one
    /// request-gated arm disable the fast path for a whole table.
    #[test]
    fn a_granting_arm_answers_beside_an_unresolved_one() {
        let (db, relations) = translated_with_keys(HELD_KEYS);
        let notes = notes_id(&db);
        let event = insert(notes, notes_row("alice"));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [Principal::identity("user:alice")];
        let mut verdicts = vec![Verdict::Deny];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow], "the owner arm settled it");
        assert_eq!(
            policy.inner().calls(),
            0,
            "and the unresolved arm cost no round trip"
        );
    }

    /// A policy comparing one value is not satisfied by a watcher that sent a
    /// set holding it.
    ///
    /// Reading any element as a match is a wrong allow: the deployment declared
    /// this parameter as one value, and a caller carrying several has not met a
    /// rule that compares against one.
    const SCALAR_GATE: &str = "
CREATE TABLE notes(id INTEGER PRIMARY KEY, owner TEXT, body TEXT);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_p ON notes USING (owner = current_setting('app.department', true));
";

    #[test]
    fn a_single_value_comparison_refuses_a_watcher_that_sent_several() {
        let department = deployments::with_settings([deployments::scalar("app.department")]);
        let (db, relations) = translated_for(SCALAR_GATE, department.clone());
        let notes = notes_id(&db);
        let event = insert(notes, notes_row("physics"));
        let policy = RowPolicy::new(
            shared_for(db, &relations, department),
            Named::<Principal>::default(),
        );
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        assert!(policy.answers_locally(notes, ActionStatement::Select));

        let watchers = [
            Principal::identity("user:one").answering("app_department", &["physics"]),
            Principal::identity("user:many").answering("app_department", &["physics", "chemistry"]),
        ];
        let mut verdicts = vec![Verdict::Deny; 2];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(
            verdicts,
            [Verdict::Allow, Verdict::Deny],
            "one value matches, and a set holding it does not"
        );
        assert_eq!(policy.inner().calls(), 0);
    }

    /// One table readable while the request carries a may-be-unset value, and
    /// one readable while it leaves the value unset.
    const PRESENCE_GATES: &str = "
CREATE TABLE set_notes(id INTEGER PRIMARY KEY);
CREATE TABLE unset_notes(id INTEGER PRIMARY KEY);
ALTER TABLE set_notes ENABLE ROW LEVEL SECURITY;
ALTER TABLE unset_notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY set_read ON set_notes FOR SELECT
  USING (NULLIF(current_setting('app.installation', true), '') IS NOT NULL);
CREATE POLICY unset_read ON unset_notes FOR SELECT
  USING (NULLIF(current_setting('app.installation', true), '') IS NULL);
";

    /// Whether the request carries a may-be-unset value is decided from what
    /// the watcher sent. A sent `''` and no value both leave it unset, several
    /// values answer a single-value parameter with neither state, and a
    /// watcher that cannot state what it sent is delegated.
    #[test]
    fn carrying_a_may_be_unset_value_is_decided_from_the_watchers_values() {
        let installation =
            deployments::with_settings([deployments::scalar("app.installation").may_be_unset()]);
        let (db, relations) = translated_for(PRESENCE_GATES, installation.clone());
        let tables = ["set_notes", "unset_notes"]
            .map(|name| catalog_helpers::table_id::<Postgres, _>(&db, name).unwrap());
        let policy = RowPolicy::new(
            shared_for(db, &relations, installation),
            Granting::<Principal>::to("user:silent"),
        );
        let watchers = [
            Principal::identity("user:carrying").answering("app_installation", &["i-1"]),
            Principal::identity("user:empty").answering("app_installation", &[""]),
            Principal::identity("user:unset").answering("app_installation", &[]),
            Principal::identity("user:several").answering("app_installation", &["i-1", "i-2"]),
            Principal::identity("user:silent"),
        ];
        let answers = tables.map(|table| {
            assert!(policy.answers_locally(table, ActionStatement::Select));
            let event = insert(table, vec![Value::Int(4)]);
            let view = EventRow::current(&event, policy.catalog()).unwrap();
            let mut verdicts = vec![Verdict::Deny; watchers.len()];
            block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();
            verdicts
        });

        assert_eq!(
            answers,
            [
                [
                    Verdict::Allow,
                    Verdict::Deny,
                    Verdict::Deny,
                    Verdict::Deny,
                    Verdict::Allow
                ],
                [
                    Verdict::Deny,
                    Verdict::Allow,
                    Verdict::Allow,
                    Verdict::Deny,
                    Verdict::Allow
                ],
            ]
        );
        assert_eq!(
            policy.inner().seen(),
            2,
            "only the silent watcher is delegated, once per table"
        );
    }

    /// A replacement on connetto's own shape is answered from both versions by
    /// the one relation the model defines for it.
    ///
    /// This is the defect the upstream report was filed for. With one condition
    /// and no explicit `WITH CHECK`, rls2fga emits `can_update` alone and neither
    /// half, so a reader naming the halves asks for relations the model never
    /// defined: the local path answered nothing and the service rejected the
    /// question. Postgres applies a lone `USING` clause to the result as well, so
    /// the one relation judges both versions and both must grant. Both versions
    /// are decided from their own columns and the watcher's keys, with no round
    /// trip, though the delegate here would grant alice.
    #[test]
    fn a_replacement_on_one_condition_is_answered_from_both_versions() {
        let (db, relations) = translated_with_keys(HELD_KEYS);
        let notes = notes_id(&db);
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::to("user:alice"));
        let handover: TestEvent<_> =
            TestEvent::update(notes, notes_row("alice"), notes_row("bob")).with_pk_columns([0u16]);
        let old = EventRow::previous(&handover, policy.catalog()).unwrap();
        let new = EventRow::current(&handover, policy.catalog()).unwrap();
        let verdict_for = |writer: &Principal| {
            block_on(policy.may_write(
                RowWrite::Update {
                    old: &old,
                    new: &new,
                    assigned: &[],
                    read: &[],
                },
                writer,
            ))
        };

        assert!(policy.answers_locally(notes, ActionStatement::Update));
        assert_eq!(
            verdict_for(&Principal::holding("user:alice", &[])),
            Ok(Verdict::Deny),
            "alice holds the row as it is but not the result, which names bob"
        );
        assert_eq!(
            verdict_for(&Principal::holding("user:alice", &["bob"])),
            Ok(Verdict::Allow),
            "holding bob's key, alice holds both versions"
        );
        assert_eq!(
            verdict_for(&Principal::holding("user:bob", &[])),
            Ok(Verdict::Deny),
            "bob holds the result but not the row as it is"
        );
        assert_eq!(policy.inner().calls(), 0, "and the service is never asked");
    }

    /// Each verb carries only the versions it has, so a judgement naming one it
    /// does not carry finds nothing rather than the other one.
    ///
    /// A creation has no existing row and a removal no resulting one. Substituting
    /// the version that is present would judge the rule admitting a result against
    /// the row being removed, which answers a question nobody asked.
    #[test]
    fn a_verb_carries_only_the_versions_it_has() {
        let (db, relations) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let policy = RowPolicy::new(shared(db, &relations), Delegate::default());
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let view = event_view(&policy, &event);

        let created = RowWrite::Insert {
            new: &view,
            assigned: &[],
        };
        assert!(image_of(&created, RowVersion::Resulting).is_some());
        assert!(
            image_of(&created, RowVersion::Existing).is_none(),
            "a creation has no existing row"
        );

        let removed = RowWrite::Delete {
            old: &view,
            read: &[],
        };
        assert!(image_of(&removed, RowVersion::Existing).is_some());
        assert!(
            image_of(&removed, RowVersion::Resulting).is_none(),
            "a removal has no resulting row"
        );

        let taking = RowWrite::UpdateUsing {
            old: &view,
            read: &[],
        };
        assert!(image_of(&taking, RowVersion::Existing).is_some());
        assert!(
            image_of(&taking, RowVersion::Resulting).is_none(),
            "a caller holding one version has only that one"
        );
    }

    /// A table the model reports as restricting nothing grants every write, with
    /// nothing to ask and no round trip.
    ///
    /// `teams` carries no row-level security, so the model grants every acting
    /// role each statement on it without a condition. A table the model knows
    /// nothing about at all is a different thing and delegates, since silence
    /// is not a grant.
    #[test]
    fn a_table_restricting_nothing_grants_without_asking() {
        let (db, relations) = translated(TEAM);
        let teams = catalog_helpers::table_id::<crate::backend::Postgres, _>(&db, "teams").unwrap();
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let event: TestEvent<_> =
            TestEvent::insert(teams, vec![Value::Int(1)]).with_pk_columns([0u16]);
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        assert!(policy.answers_locally(teams, ActionStatement::Insert));
        let got = block_on(policy.may_write(
            RowWrite::Insert {
                new: &view,
                assigned: &[],
            },
            &Principal::identity("user:nobody"),
        ));

        assert_eq!(
            got,
            Ok(Verdict::Allow),
            "no row-level security means no rule to satisfy"
        );
        assert_eq!(policy.inner().calls(), 0);
    }

    /// A watcher that cannot say what it sent loses speed, never correctness:
    /// its question is delegated rather than answered from the row alone.
    #[test]
    fn a_watcher_that_cannot_say_what_it_sent_is_delegated() {
        let (db, relations) = translated_with_keys(HELD_KEYS);
        let notes = notes_id(&db);
        let event = insert(notes, notes_row("share-key-7"));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [Principal::identity("user:bob")];
        let mut verdicts = vec![Verdict::Deny];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(policy.inner().calls(), 1, "the backend was asked");
        assert_eq!(policy.inner().seen(), 1);
    }

    /// Only the watchers the row left unresolved are forwarded, which is what
    /// keeps one unreadable arm from making every watcher a round trip.
    #[test]
    fn only_the_unresolved_watchers_are_delegated() {
        let (db, relations) = translated_with_keys(HELD_KEYS);
        let notes = notes_id(&db);
        let event = insert(notes, notes_row("share-key-7"));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [
            Principal::holding("user:bob", &["share-key-7"]),
            Principal::identity("user:eve"),
            Principal::holding("user:dan", &["share-key-9"]),
        ];
        let mut verdicts = vec![Verdict::Deny; 3];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(verdicts[0], Verdict::Allow, "answered from the row");
        assert_eq!(verdicts[2], Verdict::Deny, "answered from the row");
        assert_eq!(policy.inner().calls(), 1, "one call for the leftovers");
        assert_eq!(
            policy.inner().seen(),
            1,
            "and it named only the watcher the row could not settle"
        );
    }

    /// A verdict the backend returns lands on the watcher it was asked about,
    /// not on the position it occupied in the delegated batch.
    #[test]
    fn a_delegated_verdict_lands_on_the_right_watcher() {
        let (db, relations) = translated_with_keys(HELD_KEYS);
        let notes = notes_id(&db);
        let event = insert(notes, notes_row("share-key-7"));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:eve"),
        );
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [
            Principal::holding("user:bob", &["share-key-9"]),
            Principal::identity("user:eve"),
            Principal::identity("user:dan"),
        ];
        let mut verdicts = vec![Verdict::Deny; 3];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(
            verdicts,
            [Verdict::Deny, Verdict::Allow, Verdict::Deny],
            "the grant belongs to eve, who sat second"
        );
    }

    /// A request-gated record carrying no condition context is refused rather
    /// than read as a grant.
    ///
    /// Its subject is the wildcard, so taking it at face value grants everyone.
    /// The shapes rls2fga emits for this variant always carry a context, so this
    /// is defence in depth against a later one that does not.
    #[test]
    fn a_request_gated_record_without_a_context_is_delegated() {
        let (db, _) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let relations = vec![RelationShapes {
            type_name: test_names::docs_type(),
            relation: can_select_relation(),
            from_one_row: true,
            shapes: Vec::new(),
            decision: Some(RowDecision::RequestGated {
                relation: test_names::relation("owner"),
                shapes: vec![shape_on("docs", "owner_id")],
                gates: vec![CallerGate {
                    context_key: "row_department".to_string(),
                    // A parameter the watcher below does answer, so evaluation
                    // reaches the records rather than stopping at the watcher.
                    request_parameter: "app_subjects".to_string(),
                    comparison: RequestComparison::CallerValueEquals,
                }],
            }),
            grants_nobody: false,
            caller_gates: Vec::new(),
        }];
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:alice"),
        );
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [Principal::holding("user:alice", &["alice"])];
        let mut verdicts = vec![Verdict::Deny];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow], "the backend answered");
        assert_eq!(policy.inner().calls(), 1);
    }

    /// A record carrying the row's side under the key the recipe names is
    /// compared against the watcher's own value.
    #[test]
    fn a_context_the_recipe_names_is_compared() {
        let (db, _) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let relations = vec![RelationShapes {
            type_name: test_names::docs_type(),
            relation: can_select_relation(),
            from_one_row: true,
            shapes: Vec::new(),
            decision: Some(RowDecision::RequestGated {
                relation: test_names::relation("owner"),
                shapes: vec![gated_shape_on("docs", "row_owner", "owner_id")],
                gates: vec![CallerGate {
                    context_key: "row_owner".to_string(),
                    request_parameter: "app_subjects".to_string(),
                    comparison: RequestComparison::CallerSetHolds,
                }],
            }),
            grants_nobody: false,
            caller_gates: Vec::new(),
        }];
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [
            Principal::holding("user:one", &["alice"]),
            Principal::holding("user:two", &["bob"]),
        ];
        let mut verdicts = vec![Verdict::Deny; 2];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow, Verdict::Deny]);
        assert_eq!(policy.inner().calls(), 0);
    }

    /// A request-gated record grants the wildcard of its subject type, which
    /// admits only watchers named by that type, as it does on the service.
    ///
    /// A userset and a name of another type sent a matching value too, and the
    /// comparison alone would grant them.
    #[test]
    fn a_request_gated_record_admits_only_its_subject_type() {
        let (db, _) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let relations = vec![RelationShapes {
            type_name: test_names::docs_type(),
            relation: can_select_relation(),
            from_one_row: true,
            shapes: Vec::new(),
            decision: Some(RowDecision::RequestGated {
                relation: test_names::relation("owner"),
                shapes: vec![gated_shape_on("docs", "row_owner", "owner_id")],
                gates: vec![CallerGate {
                    context_key: "row_owner".to_string(),
                    request_parameter: "app_subjects".to_string(),
                    comparison: RequestComparison::CallerSetHolds,
                }],
            }),
            grants_nobody: false,
            caller_gates: Vec::new(),
        }];
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [
            Principal::holding("user:one", &["alice"]),
            Principal::holding("group:g#member", &["alice"]),
            Principal::holding("bot:x", &["alice"]),
        ];
        let mut verdicts = vec![Verdict::Deny; 3];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow, Verdict::Deny, Verdict::Deny]);
        assert_eq!(policy.inner().calls(), 0);
    }

    /// A record carrying its side under a different key than the recipe names is
    /// refused rather than compared.
    ///
    /// The two come from one traversal upstream, so this is defence in depth.
    /// Comparing anyway would test the caller's value against whatever column
    /// the record happened to carry, which is a comparison nobody wrote.
    #[test]
    fn a_context_under_another_key_is_delegated() {
        let (db, _) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let relations = vec![RelationShapes {
            type_name: test_names::docs_type(),
            relation: can_select_relation(),
            from_one_row: true,
            shapes: Vec::new(),
            decision: Some(RowDecision::RequestGated {
                relation: test_names::relation("owner"),
                shapes: vec![gated_shape_on("docs", "row_editor", "owner_id")],
                gates: vec![CallerGate {
                    context_key: "row_owner".to_string(),
                    request_parameter: "app_subjects".to_string(),
                    comparison: RequestComparison::CallerSetHolds,
                }],
            }),
            grants_nobody: false,
            caller_gates: Vec::new(),
        }];
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:one"),
        );
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [Principal::holding("user:one", &["alice"])];
        let mut verdicts = vec![Verdict::Deny];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Allow], "the backend answered");
        assert_eq!(policy.inner().calls(), 1);
    }

    /// A gate comparing the caller's single value under `request_parameter`
    /// with the row's side under `context_key`.
    fn equals_gate(context_key: &str, request_parameter: &str) -> CallerGate {
        CallerGate {
            context_key: context_key.to_string(),
            request_parameter: request_parameter.to_string(),
            comparison: RequestComparison::CallerValueEquals,
        }
    }

    /// A record two gates read grants only a watcher whose values pass both,
    /// each against the row's side under that gate's own key.
    ///
    /// Passing one gate and failing the other is refused, and so is sending
    /// the right values under each other's parameters. A watcher that cannot
    /// state its value for one gate is the backend's, whatever the other says.
    #[test]
    fn a_record_grants_only_where_every_gate_holds() {
        let (db, _) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let relations = can_select(RowDecision::RequestGated {
            relation: test_names::relation("owner"),
            shapes: vec![gated_shape_reading(
                "docs",
                &[
                    ("row_namespace", "owner_id"),
                    ("row_installation", "editor_id"),
                ],
            )],
            gates: vec![
                equals_gate("row_namespace", "app_namespace"),
                equals_gate("row_installation", "app_installation"),
            ],
        });
        let event = insert(docs, docs_row(text("acme"), text("one")));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:five"),
        );
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [
            Principal::identity("user:both")
                .answering("app_namespace", &["acme"])
                .answering("app_installation", &["one"]),
            Principal::identity("user:namespace")
                .answering("app_namespace", &["acme"])
                .answering("app_installation", &["two"]),
            Principal::identity("user:installation")
                .answering("app_namespace", &["other"])
                .answering("app_installation", &["one"]),
            Principal::identity("user:swapped")
                .answering("app_namespace", &["one"])
                .answering("app_installation", &["acme"]),
            Principal::identity("user:five").answering("app_namespace", &["acme"]),
        ];
        let mut verdicts = vec![Verdict::Deny; watchers.len()];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(
            verdicts,
            [
                Verdict::Allow,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Allow,
            ],
            "only both values matching admit, and the one missing a value is \
             the backend's"
        );
        assert_eq!(policy.inner().calls(), 1);
        assert_eq!(
            policy.inner().seen(),
            1,
            "only the watcher that cannot state every value is delegated"
        );
    }

    /// Two records of one row, each passing a different gate, grant nothing.
    ///
    /// The service checks every gate against one tuple's context, so a row
    /// whose records hold the two halves of a match separately is refused
    /// there as well.
    #[test]
    fn records_each_passing_one_gate_grant_nothing() {
        let (db, _) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let relations = can_select(RowDecision::RequestGated {
            relation: test_names::relation("owner"),
            shapes: vec![
                gated_shape_reading(
                    "docs",
                    &[
                        ("row_namespace", "owner_id"),
                        ("row_installation", "owner_id"),
                    ],
                ),
                gated_shape_reading(
                    "docs",
                    &[
                        ("row_namespace", "editor_id"),
                        ("row_installation", "editor_id"),
                    ],
                ),
            ],
            gates: vec![
                equals_gate("row_namespace", "app_namespace"),
                equals_gate("row_installation", "app_installation"),
            ],
        });
        let event = insert(docs, docs_row(text("acme"), text("one")));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [
            Principal::identity("user:split")
                .answering("app_namespace", &["acme"])
                .answering("app_installation", &["one"]),
            Principal::identity("user:owner")
                .answering("app_namespace", &["acme"])
                .answering("app_installation", &["acme"]),
        ];
        let mut verdicts = vec![Verdict::Deny; watchers.len()];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(
            verdicts,
            [Verdict::Deny, Verdict::Allow],
            "the halves sit on different records, and one record passing both \
             admits"
        );
        assert_eq!(policy.inner().calls(), 0);
    }

    /// One test of `app_subjects` against `value`.
    fn atom(comparison: RequestComparison, value: &str) -> RequestPredicate {
        RequestPredicate::Holds(RequestAtom {
            request_parameter: "app_subjects".to_string(),
            comparison,
            value: value.to_string(),
            fallback: Vec::new(),
        })
    }

    /// A request gate decides from the caller's values alone, for watchers of
    /// the type it grants, on a row that yields its link.
    ///
    /// The link and the granted type are the translation's own. The predicate
    /// is widened to nest both compositions and both comparisons, which no
    /// single policy here produces, so a value one comparison accepts and the
    /// other refuses moves the verdict.
    #[test]
    fn a_request_gate_is_decided_by_the_callers_values() {
        let (db, mut relations) = translated_with_keys(
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, owner_id TEXT, editor_id TEXT);
             ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p ON docs FOR SELECT
               USING ('a' = ANY(string_to_array(current_setting('app.subjects', true), ',')));",
        );
        let docs = docs_id(&db);
        let gate = relations
            .iter_mut()
            .find(|entry| entry.relation == can_select_relation())
            .and_then(|entry| entry.decision.as_mut());
        let Some(RowDecision::All(parts)) = gate else {
            panic!("the value gate is restricted by the acting role");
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
            .expect("the caller's value gate");
        *predicate = RequestPredicate::All(vec![
            atom(RequestComparison::CallerSetHolds, "a"),
            RequestPredicate::Any(vec![
                atom(RequestComparison::CallerValueEquals, "a"),
                atom(RequestComparison::CallerSetHolds, "z"),
            ]),
        ]);
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(
            shared_for(
                db,
                &relations,
                deployments::with_settings([deployments::set("app.subjects")]),
            ),
            Named::<Principal>::default(),
        );
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [
            Principal::holding("user:one", &["a"]),
            Principal::holding("user:two", &["a", "b"]),
            Principal::holding("user:three", &["a", "z"]),
            Principal::holding("user:four", &["b"]),
            Principal::holding("user:five", &[]),
            Principal::holding("group:g#member", &["a"]),
            Principal::holding("bot:x", &["a"]),
            Principal::identity("user:six"),
        ];
        let mut verdicts = vec![Verdict::Deny; watchers.len()];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(
            verdicts,
            [
                Verdict::Allow,
                Verdict::Deny,
                Verdict::Allow,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Deny,
            ]
        );
        assert_eq!(policy.inner().calls(), 1);
        assert_eq!(
            policy.inner().seen(),
            1,
            "only the watcher that cannot state its values is delegated"
        );
    }

    /// A request gate comparing the caller's value with the row's side by
    /// inequality is decided by one value that differs, and by nothing else.
    #[test]
    fn a_unequal_single_value_grants_and_nothing_else_does() {
        let (db, _) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let relations = can_select(RowDecision::RequestGated {
            relation: test_names::relation("owner"),
            shapes: vec![gated_shape_on("docs", "row_owner", "owner_id")],
            gates: vec![CallerGate {
                context_key: "row_owner".to_string(),
                request_parameter: "app_department".to_string(),
                comparison: RequestComparison::CallerValueUnequals,
            }],
        });
        let event = insert(docs, docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:five"),
        );
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [
            Principal::identity("user:bob").answering("app_department", &["bob"]),
            Principal::identity("user:alice").answering("app_department", &["alice"]),
            Principal::identity("user:none").answering("app_department", &[]),
            Principal::identity("user:many").answering("app_department", &["bob", "carol"]),
            Principal::identity("user:five"),
        ];
        let mut verdicts = vec![Verdict::Deny; watchers.len()];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(
            verdicts,
            [
                Verdict::Allow,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Allow,
            ],
            "one differing value admits, equality refuses, an empty or \
             several-valued answer is no single value, and the one that \
             cannot state its value is the backend's"
        );
        assert_eq!(policy.inner().calls(), 1);
        assert_eq!(
            policy.inner().seen(),
            1,
            "only the watcher that cannot state its values is delegated"
        );
    }

    /// A request gate whose row's side is missing refuses the comparison
    /// rather than delegating it, for the inequality as for the equality.
    #[test]
    fn a_unequal_comparison_on_a_row_without_its_side_is_denied() {
        let (db, _) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let relations = can_select(RowDecision::RequestGated {
            relation: test_names::relation("owner"),
            shapes: vec![gated_shape_on("docs", "row_owner", "owner_id")],
            gates: vec![CallerGate {
                context_key: "row_owner".to_string(),
                request_parameter: "app_department".to_string(),
                comparison: RequestComparison::CallerValueUnequals,
            }],
        });
        let event = insert(docs, docs_row(Value::Null, Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Named::<Principal>::default());
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [Principal::identity("user:bob").answering("app_department", &["bob"])];
        let mut verdicts = vec![Verdict::Deny];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(verdicts, [Verdict::Deny]);
        assert_eq!(
            policy.inner().calls(),
            0,
            "a missing row's side is a refusal, not an open door"
        );
    }

    /// The one real policy comparing the caller's value against a constant
    /// rather than against the row.
    const UNEQUALS_GATE: &str = "
CREATE TABLE notes(id INTEGER PRIMARY KEY, owner TEXT, body TEXT);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_p ON notes USING (
  current_setting('app.department', true) <> 'physics');
";

    #[test]
    fn a_unequal_caller_value_is_answered_from_the_request_alone() {
        let department = deployments::with_settings([deployments::scalar("app.department")]);
        let (db, relations) = translated_for(UNEQUALS_GATE, department.clone());
        let notes = notes_id(&db);
        let policy = RowPolicy::new(
            shared_for(db, &relations, department),
            Named::<Principal>::default(),
        );

        assert!(
            policy.answers_locally(notes, ActionStatement::Select),
            "the gate reads no row, so nothing about the row can stop it"
        );

        let event = insert(notes, notes_row("alice"));
        let view = EventRow::current(&event, policy.catalog()).unwrap();

        let watchers = [
            Principal::identity("user:one").answering("app_department", &["chemistry"]),
            Principal::identity("user:two").answering("app_department", &["physics"]),
            Principal::identity("user:three").answering("app_department", &[]),
            Principal::identity("user:four").answering("app_department", &["chemistry", "physics"]),
            Principal::identity("user:five"),
        ];
        let mut verdicts = vec![Verdict::Deny; watchers.len()];
        block_on(policy.may_see(&view, &watchers, &mut verdicts)).unwrap();

        assert_eq!(
            verdicts,
            [
                Verdict::Allow,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Deny,
            ],
            "one differing value admits, equality and every other answer \
             refuse, and the one that cannot state its value is refused by \
             the backend"
        );
        assert_eq!(
            policy.inner().calls(),
            1,
            "only the watcher that cannot state its values is delegated"
        );
        assert_eq!(policy.inner().seen(), 1);
    }

    /// The role the request acts as is compared exactly against the role the
    /// recipe demands: a different role refuses, and one the watcher cannot
    /// state is delegated rather than guessed.
    #[test]
    fn the_role_the_request_acts_as_is_compared_exactly() {
        let (db, relations) = translated(OWNERSHIP);
        let event = insert(docs_id(&db), docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(
            shared(db, &relations),
            Granting::<Principal>::to("user:alice"),
        );

        let got = see(
            &policy,
            &event,
            &[
                Principal::identity("user:alice"),
                Principal::identity("user:alice").acting(Some("other_role")),
                Principal::identity("user:alice").acting(Some("APP_USER")),
                Principal::identity("user:bob"),
                Principal::identity("user:alice").acting(None),
            ],
        )
        .unwrap();

        assert_eq!(
            got,
            [
                Verdict::Allow,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Deny,
                Verdict::Allow,
            ],
            "the role is compared exactly, the watcher naming the row but \
             acting as somebody else is refused, and the one stating no \
             role is the backend's"
        );
        assert_eq!(
            policy.inner().calls(),
            1,
            "only the watcher that cannot state its role is delegated"
        );
    }

    /// The production watcher states neither role nor values, so the gate
    /// delegates it rather than reading its silence as a match.
    #[test]
    fn a_watcher_that_states_nothing_is_delegated_not_answered() {
        let (db, relations) = translated(OWNERSHIP);
        let event = insert(docs_id(&db), docs_row(text("alice"), Value::Null));
        let policy = RowPolicy::new(shared(db, &relations), Delegate::granting("user:alice"));

        let got = see(&policy, &event, &watchers(&["user:alice"])).unwrap();

        assert_eq!(got, [Verdict::Allow], "the backend answered");
        assert_eq!(
            policy.inner().see_calls(),
            1,
            "nothing was answerable from the row alone"
        );
    }

    fn id_key() -> ObjectKey {
        ObjectKey::new(vec![ValueSource::typed_column(
            test_names::column("id"),
            ColumnKind::Integer,
        )])
    }

    // Recipes no single table keys

    /// One request-gated shape reading `table`, carrying `column`'s value as the
    /// row's side of a comparison under `key`.
    ///
    /// Its subject is the wildcard, exactly as rls2fga emits for this variant,
    /// so nothing but the context can decide it.
    fn gated_shape_on(table: &str, key: &str, column: &str) -> RecordDescription {
        gated_shape_reading(table, &[(key, column)])
    }

    /// One request-gated shape reading `table`, carrying each column's value
    /// under the key paired with it, one condition reading them all.
    fn gated_shape_reading(table: &str, entries: &[(&str, &str)]) -> RecordDescription {
        let keys: Vec<&str> = entries.iter().map(|(key, _)| *key).collect();
        RecordDescription {
            tables: vec![test_names::table(table)],
            derivation: RecordDerivation::FromRow {
                table: test_names::table(table),
                template: Box::new(RecordTemplate {
                    object_type: TypeName::canonicalized(table),
                    object_key: id_key(),
                    relation: test_names::relation("owner"),
                    subject_type: TypeName::canonicalized("user"),
                    subject_key: SubjectKey::wildcard(),
                    context: Some(RecordContext {
                        condition: ConditionName::canonicalized(format!("when_{}", keys.join("_"))),
                        entries: entries
                            .iter()
                            .map(|&(key, column)| RecordContextEntry {
                                key: key.to_string(),
                                value: ContextSource::Cell {
                                    value: ValueSource::column(column),
                                    rendering: ContextRendering::SqlText,
                                },
                            })
                            .collect(),
                    }),
                }),
                guards: Vec::new(),
            },
        }
    }

    /// One leaf shape reading `table`, granting `relation` to its `subject`
    /// column.
    fn shape_on(table: &str, subject: &str) -> RecordDescription {
        RecordDescription {
            tables: vec![test_names::table(table)],
            derivation: RecordDerivation::FromRow {
                table: test_names::table(table),
                template: Box::new(RecordTemplate {
                    object_type: TypeName::canonicalized(table),
                    object_key: id_key(),
                    relation: test_names::relation("owner"),
                    subject_type: TypeName::canonicalized("user"),
                    subject_key: SubjectKey::column(subject),
                    context: None,
                }),
                guards: Vec::new(),
            },
        }
    }

    fn leaf(shapes: Vec<RecordDescription>) -> RowDecision {
        RowDecision::Leaf {
            relation: test_names::relation("owner"),
            shapes,
        }
    }

    fn can_select(decision: RowDecision) -> Vec<RelationShapes> {
        vec![RelationShapes {
            type_name: test_names::docs_type(),
            relation: can_select_relation(),
            from_one_row: true,
            shapes: Vec::new(),
            decision: Some(decision),
            grants_nobody: false,
            caller_gates: Vec::new(),
        }]
    }

    /// A recipe is keyed by the one table its leaves read, so a recipe whose
    /// leaves disagree has no key. Picking either table would evaluate it
    /// against a row from the other one.
    #[test]
    fn a_recipe_no_single_table_keys_is_delegated() {
        let joined = RecordDescription {
            tables: vec![test_names::table("docs")],
            derivation: RecordDerivation::Joined {
                queries: Vec::new(),
                reason: "two rows".to_string(),
            },
        };
        let cases = [
            (
                "one leaf shape that has to be queried beside one that does not",
                leaf(vec![joined, shape_on("docs", "owner_id")]),
            ),
            (
                "two leaf shapes on different tables",
                leaf(vec![
                    shape_on("docs", "owner_id"),
                    shape_on("notes", "owner_id"),
                ]),
            ),
            (
                "two children on different tables",
                RowDecision::Any(vec![
                    leaf(vec![shape_on("docs", "owner_id")]),
                    leaf(vec![shape_on("notes", "owner_id")]),
                ]),
            ),
        ];

        for (label, decision) in cases {
            let (db, _) = translated(OWNERSHIP);
            let docs = docs_id(&db);
            let event = insert(docs, docs_row(text("alice"), Value::Null));
            let policy = RowPolicy::new(
                shared(db, &can_select(decision)),
                Delegate::granting("user:alice"),
            );

            assert!(
                !policy.answers_locally(docs, ActionStatement::Select),
                "{label}"
            );
            let got = see(&policy, &event, &watchers(&["user:alice"])).unwrap();

            assert_eq!(got, [Verdict::Allow], "{label}: the backend answered");
            assert_eq!(policy.inner().see_calls(), 1, "{label}");
        }
    }

    /// An unconditional wildcard shape reading `docs`, admitting only a row
    /// whose `owner_id` is set, as an open policy's tuple is admitted by its
    /// guards.
    fn everyone_shape() -> RecordDescription {
        RecordDescription {
            tables: vec![test_names::table("docs")],
            derivation: RecordDerivation::FromRow {
                table: test_names::table("docs"),
                template: Box::new(RecordTemplate {
                    object_type: TypeName::canonicalized("docs"),
                    object_key: id_key(),
                    relation: test_names::relation("owner"),
                    subject_type: TypeName::canonicalized("user"),
                    subject_key: SubjectKey::wildcard(),
                    context: None,
                }),
                guards: vec![Guard::NotNull(test_names::column_read("owner_id"))],
            },
        }
    }

    fn everyone(shapes: Vec<RecordDescription>) -> RowDecision {
        RowDecision::Everyone {
            relation: test_names::relation("owner"),
            shapes,
        }
    }

    /// The wildcard admits every name of its type on a row the guards let
    /// through, and nobody on one they stop, with no round trip either way.
    #[test]
    fn an_everyone_recipe_grants_every_user_on_a_row_it_admits() {
        let (db, _) = translated(OWNERSHIP);
        let docs = docs_id(&db);
        let policy = RowPolicy::new(
            shared(db, &can_select(everyone(vec![everyone_shape()]))),
            Delegate::default(),
        );
        assert!(policy.answers_locally(docs, ActionStatement::Select));
        let names = watchers(&["user:alice", "user:carol", "teams:7", "user:alice#member"]);

        let admitted = insert(docs, docs_row(text("alice"), Value::Null));
        assert_eq!(
            see(&policy, &admitted, &names).unwrap(),
            [Verdict::Allow, Verdict::Allow, Verdict::Deny, Verdict::Deny],
            "every user, and neither another type nor a userset"
        );

        let stopped = insert(docs, docs_row(Value::Null, Value::Null));
        assert_eq!(
            see(&policy, &stopped, &names).unwrap(),
            [Verdict::Deny; 4],
            "the guard admits no record for this row, so nobody is granted"
        );
        assert_eq!(policy.inner().see_calls(), 0);
    }

    /// An everyone recipe whose shape names a subject, or grants the wildcard
    /// under a condition the request completes, is not read as everyone.
    #[test]
    fn an_everyone_recipe_over_another_shape_is_delegated() {
        let cases = [
            ("a named subject", shape_on("docs", "owner_id")),
            (
                "a conditional wildcard",
                gated_shape_on("docs", "row_owner", "owner_id"),
            ),
        ];
        for (label, shape) in cases {
            let (db, _) = translated(OWNERSHIP);
            let docs = docs_id(&db);
            let event = insert(docs, docs_row(text("alice"), Value::Null));
            let policy = RowPolicy::new(
                shared(db, &can_select(everyone(vec![shape]))),
                Delegate::default(),
            );

            assert!(
                !policy.answers_locally(docs, ActionStatement::Select),
                "{label}"
            );
            assert_eq!(
                see(&policy, &event, &watchers(&["user:carol"])).unwrap(),
                [Verdict::Deny],
                "{label}: the backend answered"
            );
            assert_eq!(policy.inner().see_calls(), 1, "{label}");
        }
    }
}
