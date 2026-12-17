use serde::{Deserialize, Serialize};
use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use std::collections::BTreeMap;
use subql::backend::{Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, DefaultIds, DurableAuthorizationError, DurableContext, DurableEngine,
    DurableError, DurableFailure, DurableFailureCause, DurablePersistError, DurableRefusalCause,
    PgLsn, ReplayError, ReplayTable, SubscriptionEngine, SubscriptionRequest,
};

type Event = TestEvent<Postgres, PgLsn>;
type Engine = DurableEngine<Event, DefaultIds, ParserDB>;

fn compiler() -> (
    SubscriptionEngine<Event, DefaultIds, ParserDB>,
    subql::TableId,
) {
    let db = ParserDB::parse(
        &PostgreSqlDialect {},
        "CREATE TABLE items (id INT PRIMARY KEY, cost INT);",
    )
    .expect("catalog");
    let table = catalog_helpers::table_id::<Postgres, _>(&db, "items").expect("items");
    (SubscriptionEngine::new(db, PostgreSqlDialect {}), table)
}

fn context() -> DurableContext {
    DurableContext {
        source: b"source-generation-1".to_vec(),
        authority: b"policy-1".to_vec(),
    }
}

fn engine() -> (Engine, subql::TableId) {
    let (compiler, table) = compiler();
    (
        DurableEngine::new(compiler, context(), PgLsn(1)).expect("durable engine"),
        table,
    )
}

#[test]
fn separate_compensating_commits_survive_checkpoint_restore() {
    let (mut engine, table) = engine();
    engine
        .prepare_register(
            42,
            SubscriptionRequest::new(7, "SELECT COUNT(*) FROM items"),
            PgLsn(1),
            vec![ReplayTable {
                table_id: table,
                rows: vec![vec![Value::Int(1), Value::Int(5)]],
            }],
            1_000_000,
            |_| Ok(()),
        )
        .expect("admission")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist admission");
    let bytes = engine.checkpoint().expect("checkpoint");
    let revision = engine.revision();
    drop(engine);
    let (compiler, _) = compiler();
    let mut restored = Engine::restore(compiler, context(), revision, PgLsn(1), &bytes, |_, _| {
        Ok(())
    })
    .expect("restore")
    .engine;
    for (after, at, event) in [
        (
            1,
            2,
            Event::insert(table, vec![Value::Int(2), Value::Int(4)]),
        ),
        (
            2,
            3,
            Event::delete(table, vec![Value::Int(2), Value::Int(4)]),
        ),
    ] {
        restored
            .prepare_transaction(
                b"source-generation-1",
                &PgLsn(after),
                PgLsn(at),
                &[event.with_checkpoint(PgLsn(at))],
            )
            .expect("prepare commit")
            .expect("new commit")
            .persist(|_| Ok::<_, ()>(()))
            .expect("persist commit");
    }
    assert_eq!(restored.unread(42), Some(&PgLsn(3)));
    restored
        .prepare_acknowledge(42, &PgLsn(2), |_| Ok(()))
        .expect("older catch-up")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist acknowledgement");
    assert_eq!(restored.unread(42), Some(&PgLsn(3)));
    restored
        .prepare_acknowledge(42, &PgLsn(3), |_| Ok(()))
        .expect("catch-up")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist acknowledgement");
    assert_eq!(restored.unread(42), None);
}

fn register(engine: &mut Engine, table: subql::TableId, quota: usize) {
    register_instance(engine, table, 42, quota);
}

fn register_instance(engine: &mut Engine, table: subql::TableId, instance: u64, quota: usize) {
    engine
        .prepare_register(
            instance,
            SubscriptionRequest::new(7, "SELECT COUNT(*) FROM items"),
            PgLsn(1),
            vec![ReplayTable {
                table_id: table,
                rows: vec![vec![Value::Int(1), Value::Int(5)]],
            }],
            quota,
            |_| Ok(()),
        )
        .expect("admission")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist admission");
}

#[test]
fn failed_persistence_and_dropped_preparation_leave_checkpoint_retryable() {
    let (mut engine, table) = engine();
    register(&mut engine, table, 1_000_000);
    let revision = engine.revision();
    let events =
        [Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(PgLsn(2))];
    let prepare = |engine: &mut Engine| {
        engine
            .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &events)
            .expect("prepare")
            .expect("new commit")
            .persist(|receipt| {
                assert_eq!(receipt.changed[0].instance, 42);
                Err("storage unavailable")
            })
            .map_err(|DurablePersistError::Callback { error, .. }| error)
    };
    assert_eq!(prepare(&mut engine), Err("storage unavailable"));
    assert_eq!(engine.revision(), revision);
    assert_eq!(engine.checkpoint_position(), &PgLsn(1));
    assert_eq!(engine.unread(42), None);
    drop(
        engine
            .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &events)
            .expect("prepare")
            .expect("new commit"),
    );
    assert_eq!(engine.revision(), revision);
    engine
        .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &events)
        .expect("retry")
        .expect("new commit")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist retry");
    assert_eq!(engine.unread(42), Some(&PgLsn(2)));
    assert!(engine
        .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &events)
        .expect("duplicate")
        .is_none());
    assert_eq!(engine.revision(), revision + 1);
}

#[test]
fn cancellation_inside_one_commit_and_unauthorized_acknowledgement_preserve_evidence() {
    let (mut engine, table) = engine();
    register(&mut engine, table, 1_000_000);
    let row = vec![Value::Int(2), Value::Int(4)];
    let events = [
        Event::insert(table, row.clone()).with_checkpoint(PgLsn(2)),
        Event::delete(table, row).with_checkpoint(PgLsn(2)),
    ];
    engine
        .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &events)
        .expect("prepare")
        .expect("new commit")
        .persist(|receipt| {
            assert!(receipt.changed.is_empty());
            Ok::<_, ()>(())
        })
        .expect("persist");
    assert_eq!(engine.unread(42), None);
    let events =
        [Event::insert(table, vec![Value::Int(3), Value::Int(9)]).with_checkpoint(PgLsn(3))];
    engine
        .prepare_transaction(b"source-generation-1", &PgLsn(2), PgLsn(3), &events)
        .expect("prepare")
        .expect("new commit")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist");
    assert!(engine
        .prepare_acknowledge(42, &PgLsn(3), |_| Err(DurableAuthorizationError::Denied))
        .is_err());
    assert_eq!(engine.unread(42), Some(&PgLsn(3)));
    assert!(engine
        .prepare_acknowledge(42, &PgLsn(4), |_| Ok(()))
        .is_err());
    assert_eq!(engine.unread(42), Some(&PgLsn(3)));
}

#[test]
fn recovery_requires_the_committed_receipt_source_and_available_authority() {
    let (mut engine, table) = engine();
    register(&mut engine, table, 1_000_000);
    let bytes = engine.checkpoint().expect("checkpoint");
    let revision = engine.revision();
    let restore = |context, revision, at, bytes: &[u8]| {
        let (compiler, _) = compiler();
        Engine::restore(compiler, context, revision, at, bytes, |_, _| Ok(()))
    };
    assert!(restore(context(), revision, PgLsn(1), &[]).is_err());
    assert!(restore(context(), revision + 1, PgLsn(1), &bytes).is_err());
    assert!(restore(context(), revision, PgLsn(2), &bytes).is_err());
    let mut wrong_source = context();
    wrong_source.source = b"other-generation".to_vec();
    assert!(restore(wrong_source, revision, PgLsn(1), &bytes).is_err());
    let mut wrong_authority = context();
    wrong_authority.authority = b"other-policy".to_vec();
    assert!(restore(wrong_authority, revision, PgLsn(1), &bytes).is_err());
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(restore(context(), revision, PgLsn(1), &trailing).is_err());
    // An authority that cannot answer refuses nothing for good.
    let (compiler, _) = compiler();
    assert!(matches!(
        Engine::restore(compiler, context(), revision, PgLsn(1), &bytes, |_, _| {
            Err(DurableAuthorizationError::Unavailable)
        }),
        Err(DurableError::Authorization(
            DurableAuthorizationError::Unavailable
        ))
    ));
    assert_eq!(engine.unread(42), None);
    assert_eq!(engine.checkpoint_position(), &PgLsn(1));
}

#[test]
fn restore_refuses_only_the_instances_that_no_longer_authorize_or_fit() {
    let (mut engine, table) = engine();
    register_instance(&mut engine, table, 42, 1_000_000);
    register_instance(&mut engine, table, 43, 1_000_000);
    let bytes = engine.checkpoint().expect("checkpoint");
    let revision = engine.revision();
    drop(engine);

    // A denied owner loses only its own instance, and the revision holds.
    let deny_43 = |instance: u64, _: &SubscriptionRequest<DefaultIds, Postgres>| {
        if instance == 43 {
            Err(DurableAuthorizationError::Denied)
        } else {
            Ok(())
        }
    };
    let restored = Engine::restore(compiler().0, context(), revision, PgLsn(1), &bytes, deny_43)
        .expect("a denial refuses one instance, not the receipt");
    assert_eq!(restored.refused.len(), 1);
    assert_eq!(restored.refused[0].instance, 43);
    assert_eq!(restored.refused[0].consumer, 7);
    assert!(matches!(
        restored.refused[0].cause,
        DurableRefusalCause::Denied
    ));
    let mut survivor = restored.engine;
    assert!(survivor.answer(42).is_some());
    assert!(survivor.answer(43).is_none());
    assert_eq!(survivor.revision(), revision);

    // A catalog the stored operators no longer fit refuses each of them alone.
    let drifted = ParserDB::parse(
        &PostgreSqlDialect {},
        "CREATE TABLE items (id INT PRIMARY KEY, cost TEXT);",
    )
    .expect("drifted catalog");
    let restored = Engine::restore(
        SubscriptionEngine::new(drifted, PostgreSqlDialect {}),
        context(),
        revision,
        PgLsn(1),
        &bytes,
        |_, _| Ok(()),
    )
    .expect("a drifted catalog refuses instances, not the receipt");
    let mut refused: Vec<u64> = restored.refused.iter().map(|r| r.instance).collect();
    refused.sort_unstable();
    assert_eq!(refused, [42, 43]);
    assert!(restored
        .refused
        .iter()
        .all(|r| matches!(r.cause, DurableRefusalCause::Operator(_))));
    assert_eq!(restored.engine.revision(), revision);

    // Until a receipt persists, the stored bytes still hold the refused instance.
    let again = Engine::restore(
        compiler().0,
        context(),
        revision,
        PgLsn(1),
        &bytes,
        |_, _| Ok(()),
    )
    .expect("restore from the same bytes");
    assert!(again.refused.is_empty());
    assert!(again.engine.answer(43).is_some());

    // The next receipt drops it for good.
    let events =
        [Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(PgLsn(2))];
    survivor
        .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &events)
        .expect("prepare")
        .expect("new commit")
        .persist(|receipt| {
            assert_eq!(receipt.expected_revision, revision);
            assert!(receipt.changed.iter().all(|change| change.instance == 42));
            Ok::<_, ()>(())
        })
        .expect("persist");
    let bytes = survivor.checkpoint().expect("checkpoint");
    let after = Engine::restore(
        compiler().0,
        context(),
        survivor.revision(),
        PgLsn(2),
        &bytes,
        |_, _| Ok(()),
    )
    .expect("restore after the receipt");
    assert!(after.refused.is_empty());
    assert!(after.engine.answer(42).is_some());
    assert!(after.engine.answer(43).is_none());
}

#[test]
fn history_gaps_wrong_sources_and_mixed_commit_events_cannot_advance_progress() {
    let (mut engine, table) = engine();
    register(&mut engine, table, 1_000_000);
    let event = Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(PgLsn(2));
    assert!(engine
        .prepare_transaction(b"source-generation-1", &PgLsn(0), PgLsn(2), &[event])
        .is_err());
    let event = Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(PgLsn(2));
    assert!(engine
        .prepare_transaction(b"other-source", &PgLsn(1), PgLsn(2), &[event])
        .is_err());
    let event = Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(PgLsn(3));
    assert!(engine
        .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &[event])
        .is_err());
    assert_eq!(engine.checkpoint_position(), &PgLsn(1));
    assert_eq!(engine.unread(42), None);
}

#[tokio::test]
async fn cancelled_async_persistence_does_not_publish_staged_state() {
    let (mut engine, table) = engine();
    register(&mut engine, table, 1_000_000);
    let events =
        [Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(PgLsn(2))];
    let prepared = engine
        .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &events)
        .expect("prepare")
        .expect("new commit");
    assert!(tokio::time::timeout(
        std::time::Duration::from_millis(10),
        prepared.persist_async(async |_| { core::future::pending::<Result<(), ()>>().await }),
    )
    .await
    .is_err());
    assert_eq!(engine.checkpoint_position(), &PgLsn(1));
    assert_eq!(engine.unread(42), None);
}

#[test]
fn row_ordinals_share_a_complete_postgres_commit_boundary() {
    use subql::{Checkpoint, PgCommitPosition, PgXid};

    let commit = PgCommitPosition::at_commit(PgLsn(100), PgXid(7));
    for ordinal in [1, 2, 90] {
        let row = PgCommitPosition::new(PgLsn(100), PgXid(7), ordinal);
        assert_eq!(row.transaction_boundary(), Some(commit));
        assert!(row < commit);
    }
    let resume = PgCommitPosition::before_commit(PgLsn(100));
    assert_eq!(resume.transaction_boundary(), Some(resume));
    assert_eq!(subql::NoCheckpoint.transaction_boundary(), None);
}

#[test]
fn isolated_capacity_failure_preserves_unread_until_failure_persistence_succeeds() {
    let (mut measured, table) = engine();
    register(&mut measured, table, 1_000_000);
    let quota = measured
        .state_bytes(42)
        .expect("state size")
        .expect("instance")
        + 96;
    let (mut engine, table) = engine();
    register(&mut engine, table, quota);
    engine
        .prepare_register(
            43,
            SubscriptionRequest::new(8, "SELECT COUNT(*) FROM items"),
            PgLsn(1),
            vec![ReplayTable {
                table_id: table,
                rows: vec![vec![Value::Int(1), Value::Int(5)]],
            }],
            1_000_000,
            |_| Ok(()),
        )
        .expect("unrelated admission")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist admission");
    let events =
        [Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(PgLsn(2))];
    engine
        .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &events)
        .expect("prepare")
        .expect("new commit")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist");
    assert_eq!(engine.unread(42), Some(&PgLsn(2)));
    assert!(engine.failure(42).is_none());
    let events = (3..203)
        .map(|id| {
            Event::insert(table, vec![Value::Int(id), Value::Int(4)]).with_checkpoint(PgLsn(3))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        engine
            .prepare_transaction(b"source-generation-1", &PgLsn(2), PgLsn(3), &events)
            .expect("prepare")
            .expect("new commit")
            .persist(|receipt| {
                assert_eq!(receipt.failures[0].instance, 42);
                assert_eq!(receipt.failures[0].last_valid, PgLsn(2));
                assert_eq!(
                    receipt.failures[0].cause,
                    DurableFailureCause::Capacity { quota }
                );
                assert_eq!(receipt.changed[0].instance, 43);
                Err("failure record rejected")
            })
            .map_err(|DurablePersistError::Callback { error, .. }| error),
        Err("failure record rejected")
    );
    assert!(engine.failure(42).is_none());
    assert_eq!(engine.checkpoint_position(), &PgLsn(2));
    assert_eq!(engine.unread(43), Some(&PgLsn(2)));
    engine
        .prepare_transaction(b"source-generation-1", &PgLsn(2), PgLsn(3), &events)
        .expect("retry")
        .expect("new commit")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist failure");
    assert_eq!(engine.unread(42), Some(&PgLsn(2)));
    assert_eq!(engine.last_valid(42), Some(&PgLsn(2)));
    assert_eq!(engine.failure(42).expect("isolated failure").at, PgLsn(3));
    assert_eq!(engine.last_valid(43), Some(&PgLsn(3)));
    assert_eq!(engine.unread(43), Some(&PgLsn(3)));
}

/// A failed instance may be stored past its quota, and restoring it keeps the failure.
#[test]
fn a_failed_instance_stored_past_its_quota_restores() {
    let mut quota = 1_000_000;
    for _ in 0..2 {
        let (mut measured, table) = engine();
        register(&mut measured, table, quota);
        quota = measured
            .state_bytes(42)
            .expect("state size")
            .expect("instance");
    }
    let (mut engine, table) = engine();
    register(&mut engine, table, quota);
    let events =
        [Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(PgLsn(2))];
    engine
        .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &events)
        .expect("prepare")
        .expect("new commit")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist failure");
    assert_eq!(
        engine.failure(42).expect("the changed result overflows").at,
        PgLsn(2)
    );
    assert!(
        engine
            .state_bytes(42)
            .expect("state size")
            .expect("instance")
            > quota
    );
    let bytes = engine.checkpoint().expect("checkpoint");
    let restored = Engine::restore(
        compiler().0,
        context(),
        engine.revision(),
        PgLsn(2),
        &bytes,
        |_, _| Ok(()),
    )
    .expect("a failed instance restores past its quota")
    .engine;
    assert_eq!(
        restored.failure(42).expect("failure survives restore").at,
        PgLsn(2)
    );
    assert_eq!(restored.last_valid(42), Some(&PgLsn(1)));
}

/// Instance 42 divides by `cost` and instance 43 counts, both advanced to `PgLsn(2)`.
fn divider_and_counter() -> (Engine, subql::TableId) {
    let (mut engine, table) = engine();
    engine
        .prepare_register(
            42,
            SubscriptionRequest::new(7, "SELECT COUNT(*) FROM items WHERE 100 / cost > 1"),
            PgLsn(1),
            vec![ReplayTable {
                table_id: table,
                rows: vec![vec![Value::Int(1), Value::Int(5)]],
            }],
            1_000_000,
            |_| Ok(()),
        )
        .expect("admission")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist admission");
    register_instance(&mut engine, table, 43, 1_000_000);
    engine
        .prepare_transaction(
            b"source-generation-1",
            &PgLsn(1),
            PgLsn(2),
            &[Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(PgLsn(2))],
        )
        .expect("prepare")
        .expect("new commit")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist");
    (engine, table)
}

/// Inserts a row whose zero `cost` fails instance 42's predicate at `PgLsn(3)`.
fn divide_by_zero(table: subql::TableId) -> [Event; 1] {
    [Event::insert(table, vec![Value::Int(3), Value::Int(0)]).with_checkpoint(PgLsn(3))]
}

/// An instance whose evaluation fails stops alone, and the others advance in the same receipt.
#[test]
fn an_evaluation_error_fails_only_its_instance() {
    let (mut engine, table) = divider_and_counter();
    let prepared = engine
        .prepare_transaction(
            b"source-generation-1",
            &PgLsn(2),
            PgLsn(3),
            &divide_by_zero(table),
        )
        .expect("one instance's evaluation error isolates")
        .expect("new commit");
    let commit = prepared.commit();
    assert_eq!(commit.at, PgLsn(3));
    assert_eq!(commit.changed.len(), 1);
    assert_eq!(commit.changed[0].instance, 43);
    assert_eq!(commit.failures.len(), 1);
    let failure = commit.failures[0].clone();
    assert_eq!(failure.instance, 42);
    assert_eq!(failure.at, PgLsn(3));
    assert_eq!(failure.last_valid, PgLsn(2));
    assert!(matches!(
        failure.cause,
        DurableFailureCause::Replay(ReplayError::Evaluation(_))
    ));
    prepared
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist failure");
    assert_eq!(engine.failure(42), Some(&failure));
    assert_eq!(engine.unread(42), Some(&PgLsn(2)));
    assert_eq!(engine.last_valid(42), Some(&PgLsn(2)));
    assert_eq!(engine.last_valid(43), Some(&PgLsn(3)));
    assert_eq!(engine.unread(43), Some(&PgLsn(3)));
    let restored = Engine::restore(
        compiler().0,
        context(),
        engine.revision(),
        PgLsn(3),
        &engine.checkpoint().expect("checkpoint"),
        |_, _| Ok(()),
    )
    .expect("a failed instance restores")
    .engine;
    assert_eq!(restored.failure(42), Some(&failure));
    assert_eq!(restored.unread(42), Some(&PgLsn(2)));
}

/// An operator that fits the quota can still leave no room for a wide unread boundary.
#[test]
fn an_unread_boundary_past_the_quota_fails_on_capacity() {
    let far = PgLsn(1 << 40);
    let advance = |quota| {
        let (mut engine, table) = engine();
        register(&mut engine, table, quota);
        let events =
            [Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(far)];
        engine
            .prepare_transaction(b"source-generation-1", &PgLsn(1), far, &events)
            .expect("prepare")
            .expect("new commit")
            .persist(|_| Ok::<_, ()>(()))
            .expect("persist");
        engine
    };
    let mut quota = 1_000_000;
    for _ in 0..2 {
        let measured = advance(quota);
        assert!(measured.failure(42).is_none());
        quota = measured
            .state_bytes(42)
            .expect("state size")
            .expect("instance");
    }
    let quota = quota - 1;
    let engine = advance(quota);
    assert_eq!(
        engine.failure(42).map(|failure| &failure.cause),
        Some(&DurableFailureCause::Capacity { quota })
    );
    assert_eq!(engine.last_valid(42), Some(&PgLsn(1)));
    assert_eq!(engine.unread(42), None);
}

/// The stored layout of a durable checkpoint, read and rewritten to forge receipts.
#[derive(Clone, Serialize, Deserialize)]
struct StoredCheckpoint {
    version: u32,
    backend: String,
    checkpoint_type: String,
    context: DurableContext,
    revision: u64,
    at: PgLsn,
    instances: BTreeMap<u64, StoredInstance>,
}

/// The stored layout of one durable instance record.
#[derive(Clone, Serialize, Deserialize)]
struct StoredInstance {
    declaration: Vec<u8>,
    operator: Vec<u8>,
    quota: usize,
    unread: Option<PgLsn>,
    last_valid: PgLsn,
    failure: Option<DurableFailure<PgLsn>>,
}

/// Instance 42 failed at `PgLsn(3)` with last valid `PgLsn(2)`, and instance 43 is healthy there.
fn failed_and_healthy() -> (Engine, StoredCheckpoint, Vec<u8>) {
    let (mut engine, table) = divider_and_counter();
    engine
        .prepare_transaction(
            b"source-generation-1",
            &PgLsn(2),
            PgLsn(3),
            &divide_by_zero(table),
        )
        .expect("prepare")
        .expect("new commit")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist");
    let bytes = engine.checkpoint().expect("checkpoint");
    let stored: StoredCheckpoint = postcard::from_bytes(&bytes).expect("the stored layout");
    assert_eq!(
        postcard::to_allocvec(&stored).expect("encoding"),
        bytes,
        "the stored layout reproduces the checkpoint"
    );
    (engine, stored, bytes)
}

/// `state_bytes` is the size of the instance record the checkpoint stores.
#[test]
fn state_bytes_measures_the_stored_record() {
    let (engine, stored, _) = failed_and_healthy();
    for (id, record) in &stored.instances {
        assert_eq!(
            engine.state_bytes(*id).expect("state size"),
            Some(postcard::to_allocvec(record).expect("encoding").len())
        );
    }
}

/// The healthy instance 43 of a [`failed_and_healthy`] receipt.
fn healthy(forged: &mut StoredCheckpoint) -> &mut StoredInstance {
    forged.instances.get_mut(&43).expect("instance 43")
}

/// The failure record of instance 42 in a [`failed_and_healthy`] receipt.
fn failure(forged: &mut StoredCheckpoint) -> &mut DurableFailure<PgLsn> {
    forged
        .instances
        .get_mut(&42)
        .and_then(|record| record.failure.as_mut())
        .expect("instance 42 failed")
}

/// A named rewrite of a stored receipt.
type Forgery = (&'static str, fn(&mut StoredCheckpoint));

/// Restore refuses a receipt whose envelope or any instance record is inconsistent.
#[test]
fn restore_refuses_every_inconsistent_record() {
    let (engine, stored, bytes) = failed_and_healthy();
    let restore = |bytes: &[u8]| {
        Engine::restore(
            compiler().0,
            context(),
            engine.revision(),
            PgLsn(3),
            bytes,
            |_, _| Ok(()),
        )
    };
    assert!(restore(&bytes).is_ok());
    let forge = |change: fn(&mut StoredCheckpoint)| {
        let mut forged = stored.clone();
        change(&mut forged);
        postcard::to_allocvec(&forged).expect("encoding")
    };
    let consistent_capacity = forge(|forged| {
        let record = forged.instances.get_mut(&42).expect("instance 42");
        let quota = record.quota;
        record.failure.as_mut().expect("instance 42 failed").cause =
            DurableFailureCause::Capacity { quota };
    });
    assert!(restore(&consistent_capacity).is_ok());
    let forgeries: [Forgery; 11] = [
        ("another envelope version", |forged| forged.version = 1),
        ("another backend", |forged| forged.backend.push('X')),
        ("another checkpoint type", |forged| {
            forged.checkpoint_type.push('X');
        }),
        ("a failed record with a zero quota", |forged| {
            forged.instances.get_mut(&42).expect("instance 42").quota = 0;
        }),
        ("a healthy record behind the boundary", |forged| {
            let record = healthy(forged);
            record.last_valid = PgLsn(2);
            record.unread = None;
        }),
        ("unread evidence past the last valid boundary", |forged| {
            healthy(forged).unread = Some(PgLsn(4));
        }),
        ("a failure naming another instance", |forged| {
            failure(forged).instance = 43;
        }),
        ("a capacity failure under another quota", |forged| {
            failure(forged).cause = DurableFailureCause::Capacity { quota: 1 };
        }),
        ("a failure with another last valid boundary", |forged| {
            failure(forged).last_valid = PgLsn(1);
        }),
        ("a failure at its last valid boundary", |forged| {
            failure(forged).at = PgLsn(2);
        }),
        ("a failure past the receipt boundary", |forged| {
            failure(forged).at = PgLsn(4);
        }),
    ];
    for (forgery, change) in forgeries {
        assert!(
            matches!(restore(&forge(change)), Err(DurableError::State)),
            "restore accepted {forgery}"
        );
    }
}

/// A healthy stored instance larger than its quota is a corrupt receipt, not a refusal.
#[test]
fn restore_rejects_a_healthy_instance_stored_over_its_quota() {
    const QUOTA: usize = 987_654_321;
    let (mut engine, table) = engine();
    register(&mut engine, table, QUOTA);
    let bytes = engine.checkpoint().expect("checkpoint");
    let revision = engine.revision();
    let stored = postcard::to_allocvec(&QUOTA).expect("quota encoding");
    let mut at = bytes
        .windows(stored.len())
        .enumerate()
        .filter(|(_, window)| *window == stored.as_slice())
        .map(|(at, _)| at);
    let position = at.next().expect("the receipt stores the quota");
    assert_eq!(
        at.next(),
        None,
        "the quota encoding is unique in the receipt"
    );
    let shrunk = postcard::to_allocvec(&1_usize).expect("quota encoding");
    let forged = [
        &bytes[..position],
        shrunk.as_slice(),
        &bytes[position + stored.len()..],
    ]
    .concat();
    let restore = |bytes: &[u8]| {
        Engine::restore(
            compiler().0,
            context(),
            revision,
            PgLsn(1),
            bytes,
            |_, _| Ok(()),
        )
    };
    assert!(restore(&bytes).is_ok());
    assert!(matches!(restore(&forged), Err(DurableError::State)));
}

#[test]
fn unchanged_results_can_fill_the_exact_record_quota() {
    let admit = |engine: &mut Engine, table, quota| {
        engine
            .prepare_register(
                42,
                SubscriptionRequest::new(7, "SELECT COUNT(*) FROM items WHERE cost > 100"),
                PgLsn(1),
                vec![ReplayTable {
                    table_id: table,
                    rows: vec![vec![Value::Int(1), Value::Int(5)]],
                }],
                quota,
                |_| Ok(()),
            )
            .expect("the initial input fits")
            .persist(|_| Ok::<_, ()>(()))
            .expect("admission persists");
    };
    let advance = |engine: &mut Engine, table| {
        let event = Event::insert(table, vec![Value::Int(2), Value::Int(4)])
            .with_pk_columns([0])
            .with_checkpoint(PgLsn(2));
        engine
            .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &[event])
            .expect("the unmatched input applies")
            .expect("one new commit")
            .persist(|_| Ok::<_, ()>(()))
            .expect("the complete state persists");
    };
    let mut quota = 1_000_000;
    for _ in 0..2 {
        let (mut measured, table) = engine();
        admit(&mut measured, table, quota);
        advance(&mut measured, table);
        assert!(measured.failure(42).is_none());
        quota = measured
            .state_bytes(42)
            .expect("the record measures")
            .expect("the instance exists");
    }
    let (mut bounded, table) = engine();
    admit(&mut bounded, table, quota);
    advance(&mut bounded, table);
    assert!(
        bounded.failure(42).is_none(),
        "an unchanged result needs no unread boundary"
    );
    assert_eq!(bounded.unread(42), None);
    assert_eq!(bounded.last_valid(42), Some(&PgLsn(2)));
    assert_eq!(
        bounded.state_bytes(42).expect("the record measures"),
        Some(quota)
    );
    let restored = Engine::restore(
        compiler().0,
        context(),
        bounded.revision(),
        PgLsn(2),
        &bounded.checkpoint().expect("checkpoint"),
        |_, _| Ok(()),
    )
    .expect("a record filling its quota restores")
    .engine;
    assert_eq!(
        restored.state_bytes(42).expect("the record measures"),
        Some(quota)
    );
}

#[tokio::test]
async fn persistence_errors_return_admission_and_transaction_for_retry() {
    let (mut engine, table) = engine();
    let prepared = engine
        .prepare_register(
            42,
            SubscriptionRequest::new(7, "SELECT COUNT(*) FROM items"),
            PgLsn(1),
            vec![ReplayTable {
                table_id: table,
                rows: vec![vec![Value::Int(1), Value::Int(5)]],
            }],
            1_000_000,
            |_| Ok(()),
        )
        .expect("admission");
    let revision = prepared.commit().revision;
    let DurablePersistError::Callback { error, preparation } = prepared
        .persist(|_| Err("admission storage unavailable"))
        .expect_err("storage refuses admission");
    assert_eq!(error, "admission storage unavailable");
    assert_eq!(preparation.commit().revision, revision);
    preparation
        .persist(|_| Ok::<_, ()>(()))
        .expect("the retained admission retries");
    assert_eq!(
        engine.answer(42),
        Some(&subql::ReplayAnswer::Scalar(subql::ReplayValue::Folded(
            subql::AggValue::CountStar(1)
        )))
    );

    let events =
        [Event::insert(table, vec![Value::Int(2), Value::Int(4)]).with_checkpoint(PgLsn(2))];
    let prepared = engine
        .prepare_transaction(b"source-generation-1", &PgLsn(1), PgLsn(2), &events)
        .expect("prepare")
        .expect("new commit");
    let DurablePersistError::Callback { error, preparation } = prepared
        .persist_async(async |_| Err("transaction storage unavailable"))
        .await
        .expect_err("storage refuses the transaction");
    assert_eq!(error, "transaction storage unavailable");
    assert_eq!(preparation.commit().revision, revision + 1);
    preparation
        .persist_async(async |_| Ok::<_, ()>(()))
        .await
        .expect("the retained transaction retries");
    assert_eq!(engine.checkpoint_position(), &PgLsn(2));
    assert_eq!(engine.unread(42), Some(&PgLsn(2)));
    assert_eq!(
        engine.answer(42),
        Some(&subql::ReplayAnswer::Scalar(subql::ReplayValue::Folded(
            subql::AggValue::CountStar(2)
        )))
    );
}

fn refusals_agree(
    engine: &mut Engine,
    spec: SubscriptionRequest<DefaultIds, Postgres>,
    tables: &[subql::TableId],
) {
    let refused = engine
        .dependencies(&spec)
        .expect_err("the request names no dependencies");
    let inputs = tables
        .iter()
        .map(|&table_id| ReplayTable {
            table_id,
            rows: Vec::new(),
        })
        .collect();
    let admission = engine
        .prepare_register(42, spec, PgLsn(1), inputs, 1_000_000, |_| Ok(()))
        .expect_err("admission refuses the request");
    assert_eq!(format!("{refused:?}"), format!("{admission:?}"));
}

#[test]
fn dependencies_refuse_what_admission_refuses() {
    let (mut engine, table) = engine();
    for spec in [
        SubscriptionRequest::new(7, "SELECT AVG(cost) FROM items"),
        SubscriptionRequest::new(7, "SELECT COUNT(*) FROM items")
            .scope(subql::SubscriptionScope::Session(1)),
    ] {
        refusals_agree(&mut engine, spec, &[table]);
    }
}

#[cfg(feature = "membership-term")]
#[test]
fn dependencies_name_the_membership_table_an_owners_read_rule_reads() {
    use subql::testing::deployment;

    let db = deployment::db(
        "CREATE TABLE team_members (team_id INT, member_id TEXT, PRIMARY KEY (team_id, member_id));
        CREATE TABLE team_notes (id INT PRIMARY KEY, team_id INT);
        ALTER TABLE team_notes ENABLE ROW LEVEL SECURITY;
        CREATE POLICY team_notes_p ON team_notes FOR ALL USING (
            team_id IN (SELECT team_id FROM team_members WHERE member_id = current_setting('app.user_id', true)));",
    );
    let notes = catalog_helpers::table_id::<Postgres, _>(&db, "team_notes").expect("team_notes");
    let members =
        catalog_helpers::table_id::<Postgres, _>(&db, "team_members").expect("team_members");
    let compiler =
        SubscriptionEngine::new(db, PostgreSqlDialect {}).with_deployment(deployment::callers());
    let mut engine = Engine::new(compiler, context(), PgLsn(1)).expect("durable engine");
    let spec = SubscriptionRequest::new(7, "SELECT COUNT(*) FROM team_notes")
        .request(deployment::reading("alice", &[]));
    let alice = spec.clone().subscriber(Value::String("alice".into()));
    let dependencies = engine
        .dependencies(&alice)
        .expect("an owner's count is replayed");
    assert_eq!(dependencies, [notes, members]);

    refusals_agree(
        &mut engine,
        spec.subscriber(Value::Float(1.0)),
        &dependencies,
    );
    let inputs = |tables: &[subql::TableId]| {
        tables
            .iter()
            .map(|&table_id| ReplayTable {
                table_id,
                rows: if table_id == notes {
                    vec![
                        vec![Value::Int(1), Value::Int(1)],
                        vec![Value::Int(2), Value::Int(2)],
                    ]
                } else {
                    vec![vec![Value::Int(1), Value::String("alice".into())]]
                },
            })
            .collect()
    };
    assert!(matches!(
        engine.prepare_register(
            42,
            alice.clone(),
            PgLsn(1),
            inputs(&[notes]),
            1_000_000,
            |_| Ok(())
        ),
        Err(DurableError::Replay(ReplayError::InvalidState(_)))
    ));
    engine
        .prepare_register(
            42,
            alice,
            PgLsn(1),
            inputs(&dependencies),
            1_000_000,
            |_| Ok(()),
        )
        .expect("admission")
        .persist(|_| Ok::<_, ()>(()))
        .expect("persist admission");
    assert_eq!(
        engine.answer(42),
        Some(&subql::ReplayAnswer::Scalar(subql::ReplayValue::Folded(
            subql::AggValue::CountStar(1)
        )))
    );
}
