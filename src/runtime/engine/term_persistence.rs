//! Current term audiences and membership watches in durable shards.

use hashbrown::{HashMap, HashSet};

use crate::backend::{CdcEvent, PgVersion, Postgres, ScalarKindOf, Value, ValueKindOf};
use crate::catalog_helpers;
use crate::persistence::{
    codec,
    shard::{ShardPayload, TermSeedData},
};
use crate::runtime::dispatch::ConsumerDictionary;
use crate::runtime::ids::{ConsumerOrdinal, PredicateId};
use crate::runtime::partition::TablePartition;
use crate::runtime::predicate::PredicateStore;
use crate::term::{kind_can_key, TermKey, TermLookup, TermMovement, TermSeed, TermSubject};
use crate::{ColumnId, IdTypes, StorageError, TableId};

use super::{RebuildPayloadError, SubscriptionEngine, TermWatch};

type StoredSeed<V> = (
    Vec<Vec<Value<Postgres<V>>>>,
    Vec<(Vec<Value<Postgres<V>>>, Vec<Value<Postgres<V>>>)>,
);
type DecodedSeeds<I> = HashMap<(u128, <I as IdTypes>::ConsumerId, u16), TermSeed>;

fn seed_key<V: PgVersion + 'static>(
    value: Value<Postgres<V>>,
) -> Result<TermKey, RebuildPayloadError> {
    match TermLookup::of(value) {
        TermLookup::Key(key) => Ok(key),
        TermLookup::Nobody | TermLookup::Unknown => Err(RebuildPayloadError::Corrupt(
            "term seed contains a value that cannot key a term".into(),
        )),
    }
}

fn encode_term_seed<V: PgVersion + 'static>(seed: TermSeed) -> Result<Vec<u8>, StorageError> {
    let mut subjects = seed
        .subjects
        .into_iter()
        .map(|subject| {
            let value = subject
                .into_iter()
                .map(TermKey::into_value::<V>)
                .collect::<Vec<_>>();
            codec::serialize(&value).map(|bytes| (bytes, value))
        })
        .collect::<Result<Vec<_>, _>>()?;
    subjects.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    let subjects = subjects
        .into_iter()
        .map(|(_, value)| value)
        .collect::<Vec<_>>();
    let mut rows = seed
        .rows
        .into_iter()
        .map(|(subject, values)| {
            let pair = (
                subject
                    .into_iter()
                    .map(TermKey::into_value::<V>)
                    .collect::<Vec<_>>(),
                values
                    .into_iter()
                    .map(TermKey::into_value::<V>)
                    .collect::<Vec<_>>(),
            );
            codec::serialize(&pair).map(|bytes| (bytes, pair))
        })
        .collect::<Result<Vec<_>, _>>()?;
    rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    let rows = rows.into_iter().map(|(_, pair)| pair).collect::<Vec<_>>();
    codec::serialize(&(subjects, rows))
}

fn column_kind<V: PgVersion + 'static>(
    database: &crate::PgDieselDatabase,
    table: TableId,
    column: ColumnId,
) -> Result<ScalarKindOf<Postgres<V>>, RebuildPayloadError> {
    match catalog_helpers::column_scalar_kind::<Postgres<V>>(database, table, column) {
        Some(kind) if kind_can_key::<V>(kind) => Ok(kind),
        _ => Err(RebuildPayloadError::Corrupt(format!(
            "term column {column} of table {table} has no keyable catalog kind"
        ))),
    }
}

fn decode_term_seeds<V: PgVersion + 'static, I: IdTypes>(
    table_id: TableId,
    payload: &ShardPayload<I>,
    term_slots: &HashMap<u128, &[Vec<ColumnId>]>,
    consumer_dict: &ConsumerDictionary<I>,
    expected_kind: &mut impl FnMut(
        TableId,
        ColumnId,
    ) -> Result<ValueKindOf<Postgres<V>>, RebuildPayloadError>,
) -> Result<DecodedSeeds<I>, RebuildPayloadError> {
    let live_pairs: HashSet<(u128, I::ConsumerId)> = payload
        .bindings
        .iter()
        .map(|binding| (binding.predicate_hash, binding.consumer_id))
        .collect();
    let mut decoded = HashMap::new();
    for record in &payload.term_seeds {
        if !live_pairs.contains(&(record.predicate_hash, record.consumer_id))
            || consumer_dict.get(record.consumer_id).is_none()
        {
            return Err(RebuildPayloadError::Corrupt(
                "term seed has no live consumer binding".into(),
            ));
        }
        let columns = term_slots
            .get(&record.predicate_hash)
            .and_then(|slots| slots.get(usize::from(record.slot)))
            .filter(|columns| !columns.is_empty())
            .ok_or_else(|| {
                RebuildPayloadError::Corrupt(
                    "term seed references an unknown predicate or slot".into(),
                )
            })?;
        let (subjects, rows): StoredSeed<V> = codec::deserialize(&record.seed)
            .map_err(|error| RebuildPayloadError::Codec(error.to_string()))?;
        let subjects = subjects
            .into_iter()
            .map(|subject| subject.into_iter().map(seed_key).collect())
            .collect::<Result<Vec<TermSubject>, _>>()?;
        let keys = {
            let claimed: HashSet<&TermSubject> = subjects.iter().collect();
            let mut keys = Vec::with_capacity(rows.len());
            for (subject, values) in rows {
                let subject = subject
                    .into_iter()
                    .map(seed_key)
                    .collect::<Result<TermSubject, _>>()?;
                if !claimed.contains(&subject) || values.len() != columns.len() {
                    return Err(RebuildPayloadError::Corrupt(
                        "term seed row has an unclaimed grant or invalid width".into(),
                    ));
                }
                let values = values
                    .into_iter()
                    .map(seed_key)
                    .collect::<Result<Vec<_>, _>>()?;
                for (value, column) in values.iter().zip(columns) {
                    if value.scalar_kind::<V>() != expected_kind(table_id, *column)? {
                        return Err(RebuildPayloadError::Corrupt(
                            "term seed value disagrees with its column kind".into(),
                        ));
                    }
                }
                keys.push((subject, values));
            }
            keys
        };
        let key = (record.predicate_hash, record.consumer_id, record.slot);
        if decoded
            .insert(
                key,
                TermSeed {
                    subjects,
                    rows: keys,
                },
            )
            .is_some()
        {
            return Err(RebuildPayloadError::Corrupt(
                "duplicate term seed record".into(),
            ));
        }
    }
    for (hash, consumer) in &live_pairs {
        let slots = term_slots.get(hash).ok_or_else(|| {
            RebuildPayloadError::Corrupt("term binding names an absent predicate".into())
        })?;
        for (slot, _) in slots.iter().enumerate() {
            let slot = u16::try_from(slot).map_err(|_| {
                RebuildPayloadError::Corrupt("predicate has too many term slots".into())
            })?;
            if !decoded.contains_key(&(*hash, *consumer, slot)) {
                return Err(RebuildPayloadError::Corrupt(
                    "bound term has no seed record".into(),
                ));
            }
        }
    }
    Ok(decoded)
}

fn rebuild_term_watches<V: PgVersion + 'static, I: IdTypes>(
    table_id: TableId,
    payload: &ShardPayload<I>,
    store: &PredicateStore<I, V>,
    term_slots: &HashMap<u128, &[Vec<ColumnId>]>,
    decoded: &DecodedSeeds<I>,
    expected_kind: &mut impl FnMut(
        TableId,
        ColumnId,
    ) -> Result<ValueKindOf<Postgres<V>>, RebuildPayloadError>,
) -> Result<Vec<TermWatch>, RebuildPayloadError> {
    let mut watches = Vec::new();
    let mut movements: HashMap<(u128, u16), &TermMovement> = HashMap::new();
    for predicate in &payload.predicates {
        let Some(slots) = term_slots.get(&predicate.hash) else {
            continue;
        };
        let mut seen_slots = HashSet::new();
        for (slot, movement) in &predicate.term_movements {
            if !seen_slots.insert(*slot) {
                return Err(RebuildPayloadError::Corrupt(
                    "duplicate term movement slot".into(),
                ));
            }
            let columns = slots
                .get(usize::from(*slot))
                .filter(|columns| !columns.is_empty())
                .ok_or_else(|| {
                    RebuildPayloadError::Corrupt("term movement references an absent slot".into())
                })?;
            if movement.member_keys.len() != columns.len() {
                return Err(RebuildPayloadError::Corrupt(
                    "term movement has an invalid column width".into(),
                ));
            }
            for (column, member) in columns.iter().zip(&movement.member_keys) {
                let compared = expected_kind(table_id, *column)?;
                let member = expected_kind(movement.member_table, *member)?;
                if compared != member {
                    return Err(RebuildPayloadError::Corrupt(
                        "term movement columns have incompatible kinds".into(),
                    ));
                }
            }
            if movement.member_subjects.is_empty() {
                return Err(RebuildPayloadError::Corrupt(
                    "term movement names no subject column".into(),
                ));
            }
            for column in &movement.member_subjects {
                expected_kind(movement.member_table, *column)?;
            }
            if movements
                .insert((predicate.hash, *slot), movement)
                .is_none()
            {
                let predicate_id = store.find_by_hash(predicate.hash).ok_or_else(|| {
                    RebuildPayloadError::Corrupt("term movement has no live predicate".into())
                })?;
                watches.push(TermWatch {
                    subscribed: table_id,
                    member_table: movement.member_table,
                    predicate: predicate_id,
                    slot: *slot,
                    columns: columns.clone(),
                    member_keys: movement.member_keys.clone(),
                    member_subjects: movement.member_subjects.clone(),
                    restated: movement.restated.clone(),
                });
            }
        }
    }
    for ((hash, _, slot), seed) in decoded {
        let columns = &term_slots[hash][usize::from(*slot)];
        let (table, subject_columns) = movements
            .get(&(*hash, *slot))
            .map_or((table_id, columns.as_slice()), |movement| {
                (movement.member_table, movement.member_subjects.as_slice())
            });
        let expected = subject_columns
            .iter()
            .map(|column| expected_kind(table, *column))
            .collect::<Result<Vec<_>, _>>()?;
        if seed.subjects.iter().any(|subject| {
            subject.len() != expected.len()
                || subject
                    .iter()
                    .zip(&expected)
                    .any(|(value, kind)| value.scalar_kind::<V>() != *kind)
        }) {
            return Err(RebuildPayloadError::Corrupt(
                "term subject disagrees with its column kinds".into(),
            ));
        }
    }
    watches.sort_unstable_by_key(|watch| (watch.predicate, watch.slot));
    Ok(watches)
}

impl<E: CdcEvent, I: IdTypes> SubscriptionEngine<E, I> {
    pub(super) fn snapshot_term_seeds(
        table_id: TableId,
        store: &PredicateStore<I, E::Version>,
        consumer_dict: &ConsumerDictionary<I>,
    ) -> Result<Vec<TermSeedData<I>>, StorageError> {
        let mut records = Vec::new();
        for ((pred_id, slot), members) in store.term_members.iter() {
            let predicate = store.get_predicate(*pred_id).ok_or_else(|| {
                StorageError::Corrupt(format!("term slot in table {table_id} has no predicate"))
            })?;
            for (ordinal, seed) in members.snapshot_seeds() {
                let consumer_id = consumer_dict.get_consumer(ordinal).ok_or_else(|| {
                    StorageError::Corrupt(format!(
                        "term seed ordinal {} in table {table_id} has no consumer",
                        ordinal.get()
                    ))
                })?;
                records.push(TermSeedData {
                    predicate_hash: predicate.hash,
                    consumer_id,
                    slot: *slot,
                    seed: encode_term_seed::<E::Version>(seed)?,
                });
            }
        }
        records.sort_unstable_by_key(|record| {
            (record.predicate_hash, record.consumer_id, record.slot)
        });
        Ok(records)
    }

    pub(super) fn snapshot_term_movements(
        &self,
        table_id: TableId,
    ) -> HashMap<PredicateId, Vec<(u16, TermMovement)>> {
        let mut movements: HashMap<PredicateId, Vec<(u16, TermMovement)>> = HashMap::new();
        // A restated watch is indexed under its dependencies too, and counted once, under its member table.
        for watch in self
            .term_watch
            .iter()
            .flat_map(|(table, watches)| {
                watches
                    .iter()
                    .filter(move |watch| watch.member_table == *table)
            })
            .filter(|watch| watch.subscribed == table_id)
        {
            movements.entry(watch.predicate).or_default().push((
                watch.slot,
                TermMovement {
                    member_table: watch.member_table,
                    member_keys: watch.member_keys.clone(),
                    member_subjects: watch.member_subjects.clone(),
                    restated: watch.restated.clone(),
                },
            ));
        }
        for slots in movements.values_mut() {
            slots.sort_unstable_by_key(|(slot, _)| *slot);
        }
        movements
    }

    pub(super) fn rebuild_term_state(
        &self,
        table_id: TableId,
        payload: &ShardPayload<I>,
        consumer_dict: &ConsumerDictionary<I>,
        partition: &mut TablePartition<I, E::Version>,
    ) -> Result<Vec<TermWatch>, RebuildPayloadError> {
        let snapshot = partition.load_snapshot();
        let store = &snapshot.predicates;
        let term_slots: HashMap<u128, &[Vec<ColumnId>]> = store
            .predicates
            .iter()
            .map(|(_, predicate)| (predicate.hash, predicate.bytecode.term_columns.as_slice()))
            .collect();
        let mut kinds: HashMap<(TableId, ColumnId), ValueKindOf<Postgres<E::Version>>> =
            HashMap::new();
        let mut expected_kind = |table, column| {
            if let Some(kind) = kinds.get(&(table, column)) {
                return Ok(*kind);
            }
            let kind = column_kind::<E::Version>(&self.database, table, column)?.value_kind();
            kinds.insert((table, column), kind);
            Ok::<_, RebuildPayloadError>(kind)
        };
        let decoded = decode_term_seeds::<E::Version, I>(
            table_id,
            payload,
            &term_slots,
            consumer_dict,
            &mut expected_kind,
        )?;

        let watches = rebuild_term_watches(
            table_id,
            payload,
            store,
            &term_slots,
            &decoded,
            &mut expected_kind,
        )?;
        if decoded.is_empty() {
            return Ok(watches);
        }

        let mut ordered = decoded.into_iter().collect::<Vec<_>>();
        ordered.sort_unstable_by_key(|(key, _)| *key);
        let mut grouped: HashMap<(PredicateId, ConsumerOrdinal), Vec<TermSeed>> = HashMap::new();
        for ((hash, consumer, _), seed) in ordered {
            let predicate = store.find_by_hash(hash).ok_or_else(|| {
                RebuildPayloadError::Corrupt("term seed has no live predicate".into())
            })?;
            let ordinal = consumer_dict.get(consumer).ok_or_else(|| {
                RebuildPayloadError::Corrupt("term seed has no live consumer".into())
            })?;
            grouped.entry((predicate, ordinal)).or_default().push(seed);
        }
        partition.mutate(|txn| {
            for ((predicate, ordinal), seeds) in &grouped {
                txn.seed_terms(*predicate, *ordinal, seeds);
            }
        });
        Ok(watches)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{Pg18, Postgres};
    use crate::compiler::sql_shape::QueryProjection;
    use crate::compiler::{BytecodeProgram, Instruction, PrefilterPlan};
    use crate::persistence::codec;
    use crate::persistence::shard::{
        serialize_shard, BindingData, ConsumerDictData, PredicateData, ShardPayload, TermSeedData,
    };
    use crate::term::{TermKey, TermMovement, TermSeed};
    use crate::testing::TestEvent;
    use crate::{ColumnId, DefaultIds, SubscriptionScope, TableId};

    type Engine = SubscriptionEngine<TestEvent<Pg18>, DefaultIds>;
    const TERM_HASH: u128 = 0x0100;
    const CONSUMER: u64 = 7;
    const DDL: &str = "CREATE TABLE _persistence_pad (id INT PRIMARY KEY, amount INT, status TEXT);
         CREATE TABLE orders (id INT PRIMARY KEY, amount INT, status TEXT);";

    struct Fixture {
        engine: Engine,
        orders: TableId,
        other: TableId,
        identifier: ColumnId,
        amount: ColumnId,
    }

    impl Fixture {
        fn new() -> Self {
            let database = crate::testdb::database(DDL);
            let orders = crate::catalog_helpers::table_id::<Postgres>(&database, "orders")
                .expect("orders exists");
            let other = crate::catalog_helpers::table_id::<Postgres>(&database, "_persistence_pad")
                .expect("the other table exists");
            let identifier = crate::catalog_helpers::column_id::<Postgres>(&database, orders, "id")
                .expect("the identifier exists");
            let amount = crate::catalog_helpers::column_id::<Postgres>(&database, orders, "amount")
                .expect("the amount exists");
            Self {
                engine: SubscriptionEngine::new(database),
                orders,
                other,
                identifier,
                amount,
            }
        }

        fn predicate(&self, hash: u128, column: ColumnId, watched: bool) -> PredicateData {
            PredicateData {
                hash,
                normalized_sql: "amount = 5".into(),
                bytecode_instructions: codec::serialize(&BytecodeProgram::<Postgres>::with_terms(
                    vec![Instruction::TermTruth(0)],
                    vec![vec![column]],
                ))
                .expect("the program encodes"),
                prefilter_plan: codec::serialize(&PrefilterPlan::default())
                    .expect("the plan encodes"),
                dependency_columns: vec![column],
                projection: QueryProjection::Rows,
                refcount: 1,
                updated_at_unix_ms: 0,
                term_movements: if watched {
                    vec![(
                        0,
                        TermMovement {
                            member_table: self.orders,
                            member_keys: vec![self.amount],
                            member_subjects: vec![self.identifier],
                            restated: None,
                        },
                    )]
                } else {
                    vec![]
                },
            }
        }

        fn payload(&self) -> ShardPayload<DefaultIds> {
            ShardPayload {
                predicates: vec![self.predicate(TERM_HASH, self.amount, true)],
                bindings: vec![binding(TERM_HASH, CONSUMER, 1)],
                consumer_dict: ConsumerDictData {
                    ordinal_to_consumer: vec![CONSUMER],
                },
                term_seeds: vec![seed_record(TERM_HASH, CONSUMER, grant(42, 5))],
                created_at_unix_ms: 0,
            }
        }

        fn replace(
            &mut self,
            table: TableId,
            payload: &ShardPayload<DefaultIds>,
        ) -> Result<crate::MergeReport, crate::MergeError> {
            let directory = tempfile::tempdir().expect("the shard directory opens");
            let path = directory.path().join("replacement.shard");
            let bytes =
                serialize_shard(table, payload, self.engine.database()).expect("the shard encodes");
            std::fs::write(&path, bytes).expect("the shard writes");
            let job = self.engine.merge_shards_background(table, &[path])?;
            assert!(
                self.engine
                    .wait_for_merge(job, std::time::Duration::from_secs(10))?,
                "merge {job:?} timed out"
            );
            Ok(self
                .engine
                .try_complete_merge(job)?
                .expect("the merge completed"))
        }

        fn recipients(&mut self, table: TableId, identifier: i64, amount: i64) -> Vec<u64> {
            self.engine
                .consumers(&TestEvent::insert(table, order_row(identifier, amount)))
                .expect("the row dispatches")
                .inserted()
                .to_vec()
        }

        fn assert_seeded(&mut self) {
            assert_eq!(self.recipients(self.orders, 101, 5), [CONSUMER]);
            assert_eq!(self.recipients(self.orders, 101, 6), [0_u64; 0]);
        }
    }

    fn binding(hash: u128, consumer: u64, subscription: u64) -> BindingData<DefaultIds> {
        BindingData {
            subscription_id: subscription,
            predicate_hash: hash,
            consumer_id: consumer,
            scope: SubscriptionScope::Durable,
            updated_at_unix_ms: 0,
        }
    }

    /// Encode a seed whose subjects are each one value wide.
    fn seed_bytes(subjects: Vec<TermKey>, rows: Vec<(TermKey, Vec<TermKey>)>) -> Vec<u8> {
        encode_term_seed::<Pg18>(TermSeed {
            subjects: subjects.into_iter().map(|subject| vec![subject]).collect(),
            rows: rows
                .into_iter()
                .map(|(subject, values)| (vec![subject], values))
                .collect(),
        })
        .expect("the seed encodes")
    }

    fn grant(subject: i64, value: i64) -> Vec<u8> {
        seed_bytes(
            vec![TermKey::Int(subject)],
            vec![(TermKey::Int(subject), vec![TermKey::Int(value)])],
        )
    }

    fn seed_record(hash: u128, consumer: u64, seed: Vec<u8>) -> TermSeedData<DefaultIds> {
        TermSeedData {
            predicate_hash: hash,
            consumer_id: consumer,
            slot: 0,
            seed,
        }
    }

    fn order_row(identifier: i64, amount: i64) -> Vec<Value<Postgres>> {
        vec![
            Value::Int(identifier),
            Value::Int(amount),
            Value::String("paid".into()),
        ]
    }

    #[test]
    fn replacing_a_watched_term_with_a_static_term_removes_the_old_watch() {
        let mut fixture = Fixture::new();
        let mut payload = fixture.payload();
        fixture
            .replace(fixture.orders, &payload)
            .expect("the watched audience restores");
        payload.predicates[0].term_movements.clear();
        fixture
            .replace(fixture.orders, &payload)
            .expect("the static audience replaces it");
        let notification = fixture
            .engine
            .consumers(&TestEvent::insert(fixture.orders, order_row(42, 9)))
            .expect("the former membership dispatches");
        assert_eq!(notification.narrowings(), []);
        assert_eq!(fixture.recipients(fixture.orders, 101, 9), [0_u64; 0]);
        fixture.assert_seeded();
    }

    #[test]
    fn replacing_one_table_preserves_another_tables_membership_watch() {
        let mut fixture = Fixture::new();
        let mut payload = fixture.payload();
        payload.predicates[0].term_movements[0].1.member_table = fixture.other;
        fixture
            .replace(fixture.orders, &payload)
            .expect("the first audience restores");
        let mut other = payload.clone();
        other.bindings[0] = binding(TERM_HASH, 8, 2);
        other.consumer_dict.ordinal_to_consumer = vec![8];
        other.term_seeds[0].consumer_id = 8;
        fixture
            .replace(fixture.other, &other)
            .expect("the other audience restores");
        payload.predicates[0].term_movements.clear();
        fixture
            .replace(fixture.orders, &payload)
            .expect("the first audience is replaced");
        let granted = fixture
            .engine
            .consumers(&TestEvent::insert(fixture.other, order_row(42, 9)))
            .expect("the surviving watch receives the grant");
        let [narrowing] = granted.narrowings() else {
            panic!("one surviving watch must change")
        };
        assert_eq!(narrowing.table, fixture.other);
        assert_eq!(narrowing.subscription, 2);
        assert!(narrowing.entered);
        assert_eq!(fixture.recipients(fixture.other, 101, 9), [8]);
        assert_eq!(fixture.recipients(fixture.orders, 101, 9), [0_u64; 0]);
        fixture.assert_seeded();
    }

    #[test]
    fn refusing_a_corrupt_replacement_keeps_the_current_audience_and_watch() {
        let mut fixture = Fixture::new();
        let payload = fixture.payload();
        fixture
            .replace(fixture.orders, &payload)
            .expect("the audience restores");
        let unkeyable = |subjects: Vec<Vec<Value<Postgres>>>, granted_by: Vec<Value<Postgres>>| {
            codec::serialize(&(
                subjects,
                vec![(granted_by, vec![Value::<Postgres>::Int(5)])],
            ))
            .expect("the malformed seed encodes")
        };
        for corruption in 0..15 {
            let mut corrupt = payload.clone();
            match corruption {
                0 => corrupt.term_seeds[0].seed = b"not a term seed".to_vec(),
                1 => corrupt.term_seeds[0].slot = 1,
                2 => corrupt.term_seeds[0].consumer_id = 99,
                3 => corrupt.term_seeds.clear(),
                4 => {
                    corrupt.term_seeds[0].seed = seed_bytes(
                        vec![TermKey::Int(42)],
                        vec![(TermKey::Int(99), vec![TermKey::Int(5)])],
                    );
                }
                5 => {
                    corrupt.term_seeds[0].seed =
                        seed_bytes(vec![TermKey::Int(42)], vec![(TermKey::Int(42), vec![])]);
                }
                6 => {
                    corrupt.term_seeds[0].seed = seed_bytes(
                        vec![TermKey::Int(42)],
                        vec![(TermKey::Int(42), vec![TermKey::String("five".into())])],
                    );
                }
                7 => corrupt.predicates[0].term_movements[0].1.member_table = u32::MAX,
                8 => corrupt.predicates[0].term_movements[0]
                    .1
                    .member_keys
                    .clear(),
                9 => corrupt.predicates[0].term_movements[0]
                    .1
                    .member_subjects
                    .clear(),
                10 => corrupt.predicates[0].term_movements[0].1.member_subjects = vec![u16::MAX],
                11 => {
                    corrupt.term_seeds[0].seed =
                        unkeyable(vec![vec![Value::Null]], vec![Value::Int(42)]);
                }
                12 => {
                    corrupt.term_seeds[0].seed =
                        unkeyable(vec![vec![Value::Int(42)]], vec![Value::Null]);
                }
                13 => {
                    corrupt.term_seeds[0].seed = seed_bytes(
                        vec![TermKey::String("alice".into())],
                        vec![(TermKey::String("alice".into()), vec![TermKey::Int(5)])],
                    );
                }
                _ => {
                    corrupt.predicates[0] = fixture.predicate(TERM_HASH, u16::MAX, false);
                    corrupt.term_seeds[0].seed = seed_bytes(vec![TermKey::Int(42)], vec![]);
                }
            }
            assert!(
                matches!(
                    fixture.replace(fixture.orders, &corrupt),
                    Err(crate::MergeError::BuildFailed(_))
                ),
                "corruption {corruption}"
            );
            fixture.assert_seeded();
        }
        let withdrawn = fixture
            .engine
            .consumers(&TestEvent::delete(fixture.orders, order_row(42, 5)))
            .expect("the original watch withdraws");
        assert_eq!(withdrawn.narrowings().len(), 1);
        assert!(!withdrawn.narrowings()[0].entered);
        assert_eq!(fixture.recipients(fixture.orders, 101, 5), [0_u64; 0]);
    }

    #[cfg(feature = "membership-term")]
    #[test]
    fn canonical_seed_order_preserves_each_subjects_grants() {
        use crate::testing::deployment;
        use crate::SubscriptionRequest;

        const MEMBERSHIP_DDL: &str =
            "CREATE TABLE orders (id INT PRIMARY KEY, amount INT, status TEXT);
             CREATE TABLE memberships (subject TEXT, amount INT);";
        const QUERY: &str = "SELECT * FROM orders WHERE amount IN
            (SELECT amount FROM memberships WHERE subject = ANY(string_to_array(current_setting('app.subjects', true), ',')))";
        let directory = tempfile::tempdir().expect("the store opens");
        let database = crate::testdb::deployment_database(MEMBERSHIP_DDL);
        let orders = crate::catalog_helpers::table_id::<Postgres>(&database, "orders")
            .expect("orders exists");
        let members = crate::catalog_helpers::table_id::<Postgres>(&database, "memberships")
            .expect("memberships exists");
        let mut engine: Engine = Engine::with_storage(database, directory.path().to_path_buf())
            .expect("the engine opens")
            .into_parts()
            .0
            .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
        engine
            .register(
                SubscriptionRequest::new(CONSUMER, QUERY)
                    .subjects(
                        ["99", "7", "42"]
                            .map(|subject| Value::String(subject.into()))
                            .to_vec(),
                    )
                    .term_values(
                        vec!["amount"],
                        [("99", 9), ("7", 6), ("42", 5)]
                            .into_iter()
                            .map(|(subject, amount)| {
                                (
                                    vec![Value::String(subject.into())],
                                    vec![Value::Int(amount)],
                                )
                            })
                            .collect(),
                    ),
            )
            .expect("the subjects register");
        engine
            .snapshot_table(orders)
            .expect("the subscriptions persist");
        drop(engine);
        let database = crate::testdb::deployment_database(MEMBERSHIP_DDL);
        let mut restored: Engine = Engine::with_storage(database, directory.path().to_path_buf())
            .expect("the engine reopens")
            .into_parts()
            .0
            .with_deployment(deployment::with_settings([deployment::set("app.subjects")]));
        for (subject, amount, remaining) in
            [("42", 5, vec![6, 9]), ("99", 9, vec![6]), ("7", 6, vec![])]
        {
            let withdrawn = restored
                .consumers(&TestEvent::delete(
                    members,
                    vec![Value::String(subject.into()), Value::Int(amount)],
                ))
                .expect("the subject withdraws its grant");
            assert_eq!(withdrawn.narrowings().len(), 1);
            assert!(!withdrawn.narrowings()[0].entered);
            assert_eq!(
                restored
                    .consumers(&TestEvent::insert(orders, order_row(101, amount)))
                    .expect("the withdrawn grant dispatches")
                    .inserted(),
                [0_u64; 0]
            );
            for retained in remaining {
                assert_eq!(
                    restored
                        .consumers(&TestEvent::insert(orders, order_row(101, retained)))
                        .expect("another subject retains its grant")
                        .inserted(),
                    &[CONSUMER]
                );
            }
        }
    }

    #[test]
    fn duplicate_predicate_records_restore_one_watch_per_audience() {
        let mut fixture = Fixture::new();
        let mut payload = fixture.payload();
        payload
            .predicates
            .push(fixture.predicate(0x0200, fixture.amount, true));
        payload.predicates.push(payload.predicates[0].clone());
        payload.bindings.push(binding(0x0200, 8, 2));
        payload.consumer_dict.ordinal_to_consumer.push(8);
        payload
            .term_seeds
            .push(seed_record(0x0200, 8, grant(42, 9)));
        fixture
            .replace(fixture.orders, &payload)
            .expect("the audiences restore");
        assert_eq!(fixture.recipients(fixture.orders, 101, 5), [CONSUMER]);
        assert_eq!(fixture.recipients(fixture.orders, 101, 9), [8]);
        let granted = fixture
            .engine
            .consumers(&TestEvent::insert(fixture.orders, order_row(42, 11)))
            .expect("the shared membership dispatches");
        assert_eq!(granted.narrowings().len(), 2);
        assert!(granted.narrowings().iter().all(|change| change.entered));
        assert_eq!(fixture.recipients(fixture.orders, 101, 11), [CONSUMER, 8]);
    }

    #[test]
    fn a_respelled_term_predicate_stays_apart_from_one_saved_under_its_current_hash() {
        let normalized = crate::compiler::normalize_sql(
            "SELECT * FROM t WHERE amount = 5",
            &sqlparser::dialect::PostgreSqlDialect {},
        )
        .expect("the predicate canonicalizes");
        let current = crate::compiler::hash_sql(&crate::compiler::parser::projection_hash_input(
            &normalized,
            &QueryProjection::Rows,
        ));
        for holder in [TERM_HASH, current] {
            let mut fixture = Fixture::new();
            let mut payload = fixture.payload();
            payload.predicates[0] = fixture.predicate(holder, fixture.amount, false);
            let mut other = fixture.predicate(0x0200, fixture.identifier, false);
            other.normalized_sql = "5 = amount".into();
            payload.predicates.push(other);
            payload.bindings = vec![binding(holder, CONSUMER, 1), binding(0x0200, 8, 2)];
            payload.consumer_dict.ordinal_to_consumer.push(8);
            payload.term_seeds = vec![
                seed_record(holder, CONSUMER, grant(42, 5)),
                seed_record(0x0200, 8, grant(43, 7)),
            ];
            fixture
                .replace(fixture.orders, &payload)
                .expect("both spellings restore");
            assert_eq!(fixture.recipients(fixture.orders, 101, 5), [CONSUMER]);
            assert_eq!(fixture.recipients(fixture.orders, 7, 1), [8]);
        }
    }
}
