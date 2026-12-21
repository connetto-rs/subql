//! A durable engine following live access rules refolds the instances it holds.

use std::sync::Arc;

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::PgDieselDatabase;
use subql::{
    catalog_helpers, DefaultIds, DurableAuthorizationError, DurableContext, DurableEngine,
    DurableError, DurableOperation, DurableRefusalCause, PgLsn, PreparedDurable, ReplayTable,
    SubscriptionEngine, SubscriptionRequest, TableId,
};

type Event = TestEvent<Pg18, PgLsn>;
type Compiler = SubscriptionEngine<Event, DefaultIds>;
type Engine = DurableEngine<Event, DefaultIds>;

const SOURCE: &[u8] = b"source-generation-1";
const QUOTA: usize = 1_000_000;

fn context() -> DurableContext {
    DurableContext {
        source: SOURCE.to_vec(),
        authority: b"policy-1".to_vec(),
    }
}

fn table(db: &PgDieselDatabase, name: &str) -> TableId {
    catalog_helpers::table_id::<Postgres>(db, name).expect("the table resolves")
}

/// Persists a follow receipt after checking it moves no source progress and records no evidence.
fn persist_follow(prepared: PreparedDurable<'_, Event, DefaultIds>) {
    let receipt = prepared.commit();
    assert_eq!(receipt.operation, DurableOperation::Follow);
    assert_eq!(
        receipt.previous, receipt.at,
        "a follow moves no source progress"
    );
    assert!(receipt.changed.is_empty(), "a follow records no evidence");
    prepared
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist the follow");
}

/// A restore of `engine`'s published state with `compiler`, which must refuse nothing.
fn restored(engine: &Engine, compiler: Compiler) -> Engine {
    let restore = DurableEngine::restore(
        compiler,
        context(),
        engine.revision(),
        *engine.checkpoint_position(),
        &engine.checkpoint().expect("checkpoint"),
        |_, _| Ok(()),
    )
    .expect("the checkpoint restores");
    assert!(
        restore.refused.is_empty(),
        "nothing is refused, got {:?}",
        restore.refused
    );
    restore.engine
}

/// Instances on two tables, refused by rules that lack one of them and by a denied authorization
/// in the receipt that follows the rules.
#[test]
fn following_rules_refuses_what_they_no_longer_admit_in_its_own_receipt() {
    const ITEMS: &str = "CREATE TABLE items (id INT PRIMARY KEY, cost INT);";
    let catalog = || {
        crate::common::catalog(&format!(
            "{ITEMS} CREATE TABLE notes (id INT PRIMARY KEY, body TEXT);"
        ))
    };
    let items = table(&catalog(), "items");
    let notes = table(&catalog(), "notes");
    let mut engine = Engine::new(SubscriptionEngine::new(catalog()), context(), PgLsn(1))
        .expect("durable engine");
    for (instance, consumer, from, table_id) in [
        (42, 7, "items", items),
        (43, 7, "notes", notes),
        (44, 9, "items", items),
    ] {
        engine
            .prepare_register(
                instance,
                SubscriptionRequest::new(consumer, format!("SELECT COUNT(*) FROM {from}")),
                PgLsn(1),
                vec![ReplayTable {
                    table_id,
                    rows: vec![vec![Value::Int(1), Value::Int(5)]],
                }],
                QUOTA,
                |_| Ok(()),
            )
            .expect("admission")
            .persist(|_| Ok::<_, ()>(()))
            .expect("persist admission");
    }
    let items_only = || Arc::new(crate::common::catalog(ITEMS));

    let revision = engine.revision();
    assert!(matches!(
        engine
            .follow_access_rules(items_only())
            .prepare(Vec::new(), |_, _| Err(
                DurableAuthorizationError::Unavailable
            )),
        Err(DurableError::Authorization(
            DurableAuthorizationError::Unavailable
        ))
    ));
    assert_eq!(
        engine.revision(),
        revision,
        "an undecided follow stages nothing"
    );

    let prepared = engine
        .follow_access_rules(items_only())
        .prepare(Vec::new(), |instance, _| {
            if instance == 44 {
                Err(DurableAuthorizationError::Denied)
            } else {
                Ok(())
            }
        })
        .expect("the follow stages");
    let refused: Vec<(u64, bool)> = prepared
        .commit()
        .refused
        .iter()
        .map(|refusal| {
            (
                refusal.instance,
                matches!(refusal.cause, DurableRefusalCause::Denied),
            )
        })
        .collect();
    assert_eq!(
        refused,
        [(43, false), (44, true)],
        "the rules lack notes and instance 44 is denied"
    );
    assert!(matches!(
        prepared.commit().refused[0].cause,
        DurableRefusalCause::Operator(_)
    ));
    persist_follow(prepared);
    assert!(engine.answer(42).is_some(), "instance 42 follows the rules");
    assert!(engine.answer(43).is_none() && engine.answer(44).is_none());

    let mut compiler = SubscriptionEngine::new(catalog());
    compiler.follow_access_rules(items_only());
    let restored = restored(&engine, compiler);
    assert!(restored.answer(42).is_some() && restored.answer(43).is_none());
}

#[cfg(feature = "membership-term")]
mod read_rules {
    use super::{context, persist_follow, restored, table, Compiler, Engine, Event, QUOTA, SOURCE};
    use std::sync::Arc;
    use subql::{DurableRefusalCause, PreparedDurable};

    use subql::PgDieselDatabase;

    use subql::backend::{Pg18, Postgres, Value};

    use subql::testing::{deployment, TestEvent};
    use subql::{
        AggValue, DefaultIds, DurableError, PgLsn, ReplayAnswer, ReplayError, ReplayTable,
        ReplayValue, SubscriptionEngine, SubscriptionRequest, TableId,
    };

    type Request = SubscriptionRequest<DefaultIds, Pg18>;

    /// The instances whose answer the transaction at `at` changed.
    fn commit(engine: &mut Engine, after: u64, at: u64, events: Vec<Event>) -> Vec<u64> {
        let events: Vec<Event> = events
            .into_iter()
            .map(|event| event.with_checkpoint(PgLsn(at)))
            .collect();
        let mut changed = Vec::new();
        engine
            .prepare_transaction(SOURCE, &PgLsn(after), PgLsn(at), &events)
            .expect("the transaction stages")
            .expect("a new commit")
            .persist(|receipt| {
                changed = receipt
                    .changed
                    .iter()
                    .map(|change| change.instance)
                    .collect();
                Ok::<_, ()>(())
            })
            .expect("persist");
        changed
    }

    const OWNED: &str = "CREATE TABLE owned (id INT PRIMARY KEY, owner TEXT, body TEXT);
        ALTER TABLE owned ENABLE ROW LEVEL SECURITY;";
    const OWNER_READS: &str = "CREATE POLICY owned_p ON owned FOR ALL
        USING (owner = current_setting('app.user_id', true));";
    const TIGHTENED: &str = "CREATE POLICY owned_p ON owned FOR ALL
        USING (owner = current_setting('app.user_id', true) AND body <> 'secret');";
    const LOOSENED: &str = "CREATE POLICY owned_p ON owned FOR ALL
        USING (owner = current_setting('app.user_id', true) OR body = 'public');";

    fn text(value: &str) -> Value<Postgres> {
        Value::String(value.into())
    }

    fn owned(policy: &str) -> PgDieselDatabase {
        crate::common::deployment_catalog(&format!("{OWNED} {policy}"))
    }

    fn compiler(db: PgDieselDatabase) -> Compiler {
        SubscriptionEngine::new(db).with_deployment(deployment::callers())
    }

    fn reader(user: &str, sql: &str) -> Request {
        SubscriptionRequest::new(7, sql)
            .subscriber(Value::String(user.into()))
            .request(deployment::reading(user, &[]))
    }

    fn row(id: i64, owner: &str, body: &str) -> Vec<Value<Postgres>> {
        vec![Value::Int(id), text(owner), text(body)]
    }

    fn ids(answer: Option<&ReplayAnswer<Pg18>>) -> Vec<i64> {
        let Some(ReplayAnswer::Rows(rows)) = answer else {
            panic!("a rows answer, got {answer:?}")
        };
        let mut ids: Vec<i64> = rows
            .iter()
            .map(|(row, _)| match row[0] {
                Value::Int(id) => id,
                ref other => panic!("an integer id, got {other:?}"),
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// A tightened policy stops waking berlin for its secret row and a loosened one wakes it for
    /// a public row, with the instance keeping its id and evidence, and a restart under the
    /// followed rules restores it.
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one contract checked across its cases"
    )]
    fn a_followed_policy_judges_later_transactions_and_keeps_the_evidence() {
        {
            let database = crate::common::pg_database();
            database.apply(&format!("{} {OWNED}", deployment::ROLES));
            let owned = |policy: &str| {
                database.apply("DROP POLICY IF EXISTS owned_p ON owned");
                database.apply(policy);
                database.read()
            };
            let served = owned(OWNER_READS);
            let owned_table = table(&served, "owned");
            let mut engine = Engine::new(compiler(served), context(), PgLsn(1)).expect("engine");
            engine
                .prepare_register(
                    42,
                    reader("berlin", "SELECT id, body FROM owned WHERE id > 0"),
                    PgLsn(1),
                    vec![ReplayTable {
                        table_id: owned_table,
                        rows: vec![row(10, "berlin", "plain")],
                    }],
                    QUOTA,
                    |_| Ok(()),
                )
                .expect("admission")
                .persist(|_| Ok::<_, ()>(()))
                .expect("persist admission");
            let insert = |row| TestEvent::insert(owned_table, row);

            assert_eq!(
                commit(&mut engine, 1, 2, vec![insert(row(11, "berlin", "plain"))]),
                [42]
            );

            let mut follow = engine.follow_access_rules(Arc::new(owned(TIGHTENED)));
            assert_eq!(
                follow.dependencies().expect("dependencies"),
                Vec::<TableId>::new()
            );
            persist_follow(follow.prepare(Vec::new(), |_, _| Ok(())).expect("follow"));
            assert_eq!(engine.unread(42), Some(&PgLsn(2)), "the evidence stays");
            assert_eq!(engine.last_valid(42), Some(&PgLsn(2)));

            assert!(
                commit(&mut engine, 2, 3, vec![insert(row(13, "berlin", "secret"))]).is_empty(),
                "the tightened policy hides berlin's secret row"
            );
            assert_eq!(engine.unread(42), Some(&PgLsn(2)));

            persist_follow(
                engine
                    .follow_access_rules(Arc::new(owned(LOOSENED)))
                    .prepare(Vec::new(), |_, _| Ok(()))
                    .expect("follow"),
            );
            assert_eq!(
                ids(engine.answer(42)),
                [10, 11, 13],
                "the loosened policy reads the retained secret row again"
            );
            assert_eq!(
                commit(&mut engine, 3, 4, vec![insert(row(16, "paris", "public"))]),
                [42],
                "the loosened policy shows paris's public row"
            );
            assert_eq!(engine.unread(42), Some(&PgLsn(4)));

            let mut restart = compiler(owned(OWNER_READS));
            restart.follow_access_rules(Arc::new(owned(LOOSENED)));
            let restored = restored(&engine, restart);
            assert_eq!(restored.unread(42), Some(&PgLsn(4)));
            assert_eq!(ids(restored.answer(42)), [10, 11, 13, 16]);
        }

        {
            let served = owned(OWNER_READS);
            let owned_table = table(&served, "owned");
            let mut engine = Engine::new(compiler(served), context(), PgLsn(1)).expect("engine");
            for (instance, sql) in [
                (42, "SELECT id, body FROM owned WHERE 100 / id > 0"),
                (43, "SELECT id, body FROM owned WHERE id >= 0"),
            ] {
                engine
                    .prepare_register(
                        instance,
                        reader("berlin", sql),
                        PgLsn(1),
                        vec![ReplayTable {
                            table_id: owned_table,
                            rows: vec![row(10, "berlin", "plain"), row(11, "berlin", "secret")],
                        }],
                        QUOTA,
                        |_| Ok(()),
                    )
                    .expect("admission")
                    .persist(|_| Ok::<_, ()>(()))
                    .expect("persist admission");
            }
            assert_eq!(
                commit(
                    &mut engine,
                    1,
                    2,
                    vec![TestEvent::insert(owned_table, row(0, "berlin", "plain"))]
                ),
                [43]
            );
            let failure = engine
                .failure(42)
                .expect("dividing by zero fails 42")
                .clone();

            let mut follow = engine.follow_access_rules(Arc::new(owned(TIGHTENED)));
            assert_eq!(
                follow.dependencies().expect("dependencies"),
                Vec::<TableId>::new()
            );
            persist_follow(follow.prepare(Vec::new(), |_, _| Ok(())).expect("follow"));
            assert_eq!(engine.failure(42), Some(&failure));
            assert_eq!(engine.last_valid(42), Some(&PgLsn(1)));
            assert_eq!(
                ids(engine.answer(42)),
                [10],
                "the tightened policy hides the secret row retained at the last valid boundary"
            );
            assert_eq!(ids(engine.answer(43)), [0, 10]);

            let mut restart = compiler(owned(OWNER_READS));
            restart.follow_access_rules(Arc::new(owned(TIGHTENED)));
            let restored = restored(&engine, restart);
            assert_eq!(restored.failure(42), Some(&failure));
            assert_eq!(ids(restored.answer(42)), [10]);
        }
    }

    /// A followed rule reading a membership table the instance does not retain takes it as a
    /// capture, and the engine keeps judging by its own rules until a follow persists.
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one contract checked across its cases"
    )]
    fn a_followed_rule_reading_a_membership_table_takes_its_capture() {
        {
            let served = teams_owner_reads();
            let notes = table(&served, "team_notes");
            let members = table(&served, "team_members");
            let alice = reader("alice", "SELECT COUNT(*) FROM team_notes");
            let mut engine = Engine::new(compiler(served), context(), PgLsn(1)).expect("engine");
            admit_notes(&mut engine, notes, 42, alice.clone(), QUOTA);
            assert_eq!(count(&engine, 42), 1);

            let mut follow = engine.follow_access_rules(teams_members_read());
            assert_eq!(follow.dependencies().expect("dependencies"), [members]);
            assert!(matches!(
                follow.prepare(Vec::new(), |_, _| Ok(())),
                Err(DurableError::Replay(ReplayError::InvalidState(_)))
            ));
            assert_eq!(
                engine.dependencies(&alice).expect("dependencies"),
                [notes],
                "a follow that never persists leaves the engine's rules"
            );

            persist_follow(
                engine
                    .follow_access_rules(teams_members_read())
                    .prepare(
                        vec![ReplayTable {
                            table_id: members,
                            rows: vec![vec![Value::Int(9), text("alice")]],
                        }],
                        |_, _| Ok(()),
                    )
                    .expect("follow"),
            );
            assert_eq!(count(&engine, 42), 2, "alice reads team 9's notes");
            assert_eq!(engine.unread(42), None, "a follow records no evidence");
            assert_eq!(
                engine.dependencies(&alice).expect("dependencies"),
                [notes, members]
            );

            assert_eq!(
                commit(
                    &mut engine,
                    1,
                    2,
                    vec![TestEvent::insert(
                        members,
                        vec![Value::Int(7), text("alice")]
                    )]
                ),
                [42],
                "joining team 7 moves alice's count"
            );
            assert_eq!(count(&engine, 42), 3);
        }

        {
            let served = teams_owner_reads();
            let notes = table(&served, "team_notes");
            let members = table(&served, "team_members");
            let mut engine = Engine::new(compiler(served), context(), PgLsn(1)).expect("engine");
            admit_notes(
                &mut engine,
                notes,
                42,
                reader("alice", "SELECT COUNT(*) FROM team_notes"),
                QUOTA,
            );
            let joins = [
                TestEvent::insert(members, vec![Value::Int(7), text("alice")])
                    .with_checkpoint(PgLsn(2)),
            ];
            let captured = ReplayTable {
                table_id: members,
                rows: vec![
                    vec![Value::Int(9), text("alice")],
                    vec![Value::Int(7), text("alice")],
                ],
            };

            let rewound = engine
                .rewind_capture(vec![captured], &PgLsn(2), &joins)
                .expect("the rewind");
            persist_follow(
                engine
                    .follow_access_rules(teams_members_read())
                    .prepare(rewound, |_, _| Ok(()))
                    .expect("follow"),
            );
            assert_eq!(count(&engine, 42), 2, "alice reads team 9's notes");

            assert_eq!(
                commit(&mut engine, 1, 2, joins.to_vec()),
                [42],
                "joining team 7 after the boundary wakes alice under the followed rule"
            );
            assert_eq!(engine.failure(42), None);
            assert_eq!(count(&engine, 42), 3);
        }

        {
            let served = teams_owner_reads();
            let notes = table(&served, "team_notes");
            let members = table(&served, "team_members");
            let mut engine = Engine::new(compiler(served), context(), PgLsn(1)).expect("engine");
            admit_notes(
                &mut engine,
                notes,
                42,
                reader("alice", "SELECT COUNT(*) FROM team_notes"),
                QUOTA,
            );
            let revision = engine.revision();
            for rows in [
                vec![vec![Value::Int(9)]],
                vec![vec![Value::Int(9), Value::Missing]],
                vec![
                    vec![Value::Int(9), text("alice")],
                    vec![Value::Int(9), text("alice")],
                ],
            ] {
                let staged = engine.follow_access_rules(teams_members_read()).prepare(
                    vec![ReplayTable {
                        table_id: members,
                        rows: rows.clone(),
                    }],
                    |_, _| Ok(()),
                );
                assert!(
                    matches!(
                        staged,
                        Err(DurableError::Replay(
                            ReplayError::IncompleteInput(_) | ReplayError::InputConflict(_)
                        ))
                    ),
                    "{rows:?} is rejected, got {:?}",
                    staged.map(|prepared| prepared.commit().refused.len())
                );
            }
            assert!(matches!(
                engine.follow_access_rules(teams_members_read()).prepare(
                    vec![ReplayTable {
                        table_id: notes,
                        rows: Vec::new(),
                    }],
                    |_, _| Ok(()),
                ),
                Err(DurableError::Replay(ReplayError::InvalidState(_)))
            ));
            assert_eq!(
                engine.revision(),
                revision,
                "a rejected follow stages nothing"
            );
            assert!(engine.answer(42).is_some());
        }
    }

    const TEAMS: &str = "CREATE TABLE team_members (team_id INT, member_id TEXT,
            PRIMARY KEY (team_id, member_id));
        CREATE TABLE team_notes (id INT PRIMARY KEY, team_id INT, owner TEXT);
        ALTER TABLE team_notes ENABLE ROW LEVEL SECURITY;";

    fn teams_owner_reads() -> PgDieselDatabase {
        crate::common::deployment_catalog(&format!(
            "{TEAMS} CREATE POLICY team_notes_p ON team_notes FOR ALL
                USING (owner = current_setting('app.user_id', true));"
        ))
    }

    fn teams_members_read() -> Arc<PgDieselDatabase> {
        Arc::new(crate::common::deployment_catalog(&format!(
            "{TEAMS} CREATE POLICY team_notes_p ON team_notes FOR ALL USING (team_id IN (
                SELECT team_id FROM team_members
                WHERE member_id = current_setting('app.user_id', true)));"
        )))
    }

    /// The count `instance` answers.
    fn count(engine: &Engine, instance: u64) -> i64 {
        match engine.answer(instance) {
            Some(ReplayAnswer::Scalar(ReplayValue::Folded(AggValue::CountStar(count)))) => *count,
            other => panic!("a count, got {other:?}"),
        }
    }

    /// Admits `request` as `instance` over alice's note 1 in team 7 and bob's notes 2 and 3 in
    /// team 9.
    fn admit_notes(
        engine: &mut Engine,
        notes: TableId,
        instance: u64,
        request: Request,
        quota: usize,
    ) {
        engine
            .prepare_register(
                instance,
                request,
                PgLsn(1),
                vec![ReplayTable {
                    table_id: notes,
                    rows: vec![
                        vec![Value::Int(1), Value::Int(7), text("alice")],
                        vec![Value::Int(2), Value::Int(9), text("bob")],
                        vec![Value::Int(3), Value::Int(9), text("bob")],
                    ],
                }],
                quota,
                |_| Ok(()),
            )
            .expect("admission")
            .persist(|_| Ok::<_, ()>(()))
            .expect("persist admission");
    }

    /// Stages a follow taking `rows` as the membership capture, checking that it refuses failed
    /// instance 43 for the capture it cannot take and instance 44 for its quota `tight`.
    fn stage_refusing(
        engine: &mut Engine,
        members: TableId,
        rows: Vec<Vec<Value<Postgres>>>,
        tight: usize,
    ) -> PreparedDurable<'_, Event, DefaultIds> {
        let prepared = engine
            .follow_access_rules(teams_members_read())
            .prepare(
                vec![ReplayTable {
                    table_id: members,
                    rows,
                }],
                |_, _| Ok(()),
            )
            .expect("the follow stages");
        let refused = &prepared.commit().refused;
        assert_eq!(
            refused
                .iter()
                .map(|refusal| refusal.instance)
                .collect::<Vec<_>>(),
            [43, 44]
        );
        assert!(matches!(
            refused[0].cause,
            DurableRefusalCause::Operator(ReplayError::IncompleteInput(_))
        ));
        assert!(
            matches!(
                refused[1].cause,
                DurableRefusalCause::Operator(ReplayError::Capacity(quota)) if quota == tight
            ),
            "{:?}",
            refused[1].cause
        );
        prepared
    }

    /// A follow refuses a failed instance whose new rule reads a table it does not retain at its
    /// last valid boundary, and an instance the membership capture takes past its quota.
    #[test]
    fn a_follow_refuses_what_it_cannot_rebuild() {
        let served = teams_owner_reads();
        let notes = table(&served, "team_notes");
        let members = table(&served, "team_members");
        let alice = || reader("alice", "SELECT COUNT(*) FROM team_notes");
        let tight = {
            let mut measured =
                Engine::new(compiler(teams_owner_reads()), context(), PgLsn(1)).expect("engine");
            admit_notes(&mut measured, notes, 44, alice(), QUOTA);
            measured
                .state_bytes(44)
                .expect("state size")
                .expect("instance")
                + 256
        };
        let mut engine = Engine::new(compiler(served), context(), PgLsn(1)).expect("engine");
        admit_notes(&mut engine, notes, 42, alice(), QUOTA);
        admit_notes(
            &mut engine,
            notes,
            43,
            reader(
                "alice",
                "SELECT COUNT(*) FROM team_notes WHERE 100 / id > 0",
            ),
            QUOTA,
        );
        admit_notes(&mut engine, notes, 44, alice(), tight);
        assert_eq!(
            commit(
                &mut engine,
                1,
                2,
                vec![TestEvent::insert(
                    notes,
                    vec![Value::Int(0), Value::Int(9), text("alice")]
                )]
            ),
            [42, 44]
        );
        assert!(engine.failure(43).is_some(), "dividing by zero fails 43");

        assert_eq!(
            engine
                .follow_access_rules(teams_members_read())
                .dependencies()
                .expect("dependencies"),
            [members]
        );
        {
            let _never_persisted = stage_refusing(
                &mut engine,
                members,
                vec![vec![Value::Int(9), text(&"x".repeat(tight))]],
                tight,
            );
        }
        let mut rows = vec![vec![Value::Int(9), text("alice")]];
        rows.extend((100..300).map(|team| vec![Value::Int(team), text("someone else")]));
        persist_follow(stage_refusing(&mut engine, members, rows, tight));
        assert!(engine.answer(43).is_none() && engine.answer(44).is_none());
        assert_eq!(
            count(&engine, 42),
            3,
            "alice reads team 9's notes 0, 2 and 3"
        );
    }
}
