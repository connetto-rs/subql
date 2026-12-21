//! Background merge operations with atomic swap

use super::predicate_data::dedup_predicates_by_hash;
use super::shard::{
    deserialize_shard_checked, BindingData, ConsumerDictData, PredicateData,
    ShardFingerprintEnvelope, ShardPayload, TermSeedData,
};
use crate::{IdTypes, MergeError, MergeJobId, MergeReport, SubscriptionId, TableId};
use hashbrown::{HashMap, HashSet};
use std::sync::{
    mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError},
    Arc, Mutex,
};
use std::thread;
use std::time::Duration;

/// Fixed worker count for background merge tasks.
const MERGE_WORKER_COUNT: usize = 4;

/// Merged shard ready for swap
#[derive(Debug)]
pub struct MergedShard<I: IdTypes> {
    pub table_id: TableId,
    pub payload: ShardPayload<I>,
    pub stats: MergeStats,
}

/// Merge statistics
#[derive(Debug, Clone)]
pub struct MergeStats {
    pub input_shards: usize,
    pub input_predicates: usize,
    pub output_predicates: usize,
    pub input_bindings: usize,
    pub output_bindings: usize,
    pub build_ms: u64,
}

/// Background merge job
struct MergeJob<I: IdTypes> {
    receiver: Receiver<Result<MergedShard<I>, String>>,
    /// The result a wait received and nobody has taken yet.
    finished: Option<Result<MergedShard<I>, String>>,
}

struct MergeTask<I: IdTypes> {
    table_id: TableId,
    shard_bytes: Vec<Vec<u8>>,
    fingerprint: ShardFingerprintEnvelope,
    result_sender: Sender<Result<MergedShard<I>, String>>,
}

/// Manager for background merge operations
pub struct MergeManager<I: IdTypes> {
    jobs: HashMap<MergeJobId, MergeJob<I>>,
    next_job_id: u64,
    /// Worker pool sender, spawned lazily on the first merge. `None`
    /// until then, so engines that never merge spawn no threads.
    task_sender: Option<Sender<MergeTask<I>>>,
}

impl<I: IdTypes> MergeManager<I> {
    fn recv_task(receiver: &Arc<Mutex<Receiver<MergeTask<I>>>>) -> Option<MergeTask<I>> {
        let lock = receiver
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        lock.recv().ok()
    }

    /// Create new merge manager. Worker threads spawn on first merge.
    #[must_use]
    pub fn new() -> Self {
        Self {
            jobs: HashMap::new(),
            next_job_id: 1,
            task_sender: None,
        }
    }

    /// Spawn the worker pool on first use and return its task sender.
    fn task_sender(&mut self) -> &Sender<MergeTask<I>> {
        self.task_sender.get_or_insert_with(|| {
            let (task_sender, task_receiver) = mpsc::channel::<MergeTask<I>>();
            let shared_receiver = Arc::new(Mutex::new(task_receiver));

            for _ in 0..MERGE_WORKER_COUNT {
                let receiver = Arc::clone(&shared_receiver);
                thread::spawn(move || {
                    loop {
                        let Some(task) = Self::recv_task(&receiver) else {
                            break;
                        };

                        let start = std::time::Instant::now();
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            merge_shards_impl::<I>(
                                task.table_id,
                                &task.shard_bytes,
                                &task.fingerprint,
                                start,
                            )
                        }))
                        .unwrap_or_else(|_| {
                            Err("Merge worker panicked while processing task".to_string())
                        });

                        // Receiver may have been dropped if caller discarded the job.
                        if task.result_sender.send(result).is_err() {
                            #[cfg(feature = "observability")]
                            tracing::warn!("Merge result receiver dropped before result was sent");
                        }
                    }
                });
            }

            task_sender
        })
    }

    /// Start background merge of shards
    ///
    /// Returns job ID immediately. Merge runs in background thread.
    /// The worker pool is spawned lazily on the first call.
    pub fn merge_shards_background(
        &mut self,
        table_id: TableId,
        shard_bytes: Vec<Vec<u8>>,
        fingerprint: ShardFingerprintEnvelope,
    ) -> Result<MergeJobId, MergeError> {
        let job_id = MergeJobId::new(self.next_job_id);
        self.next_job_id += 1;

        let (tx, rx) = mpsc::channel();

        let task = MergeTask {
            table_id,
            shard_bytes,
            fingerprint,
            result_sender: tx,
        };
        self.task_sender()
            .send(task)
            .map_err(|_| MergeError::BuildFailed("Merge worker pool is unavailable".to_string()))?;

        self.jobs.insert(
            job_id,
            MergeJob {
                receiver: rx,
                finished: None,
            },
        );

        Ok(job_id)
    }

    /// Check if merge is complete and return result
    ///
    /// Returns Some(result) if merge complete, None if still running.
    pub fn try_get_result(
        &mut self,
        job_id: MergeJobId,
    ) -> Result<Option<MergedShard<I>>, MergeError> {
        let job = self
            .jobs
            .get_mut(&job_id)
            .ok_or(MergeError::UnknownJob(job_id))?;

        let received = match job.finished.take() {
            Some(result) => Ok(result),
            None => job.receiver.try_recv(),
        };
        match received {
            Ok(Ok(merged)) => {
                // Job complete, clean up
                self.jobs.remove(&job_id);
                Ok(Some(merged))
            }
            Ok(Err(e)) => {
                // Job failed
                self.jobs.remove(&job_id);
                Err(MergeError::BuildFailed(e))
            }
            Err(TryRecvError::Empty) => {
                // Still running
                Ok(None)
            }
            Err(TryRecvError::Disconnected) => {
                // Thread panicked
                self.jobs.remove(&job_id);
                Err(MergeError::BuildFailed("Thread panicked".to_string()))
            }
        }
    }

    /// Wait up to `timeout` for job `job_id` to finish, keeping its result
    /// for [`Self::try_get_result`]. Answers whether it finished.
    ///
    /// # Errors
    ///
    /// [`MergeError::UnknownJob`] for a job this manager does not hold.
    pub fn wait_for_result(
        &mut self,
        job_id: MergeJobId,
        timeout: Duration,
    ) -> Result<bool, MergeError> {
        let job = self
            .jobs
            .get_mut(&job_id)
            .ok_or(MergeError::UnknownJob(job_id))?;
        if job.finished.is_none() {
            job.finished = match job.receiver.recv_timeout(timeout) {
                Ok(result) => Some(result),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => Some(Err("Thread panicked".to_string())),
            };
        }
        Ok(job.finished.is_some())
    }

    /// Every merge still outstanding, so one whose name was lost can be
    /// reached again.
    #[must_use]
    pub fn pending_merges(&self) -> Vec<MergeJobId> {
        let mut ids: Vec<MergeJobId> = self.jobs.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// Get number of active jobs
    #[must_use]
    pub fn active_jobs(&self) -> usize {
        self.jobs.len()
    }
}

impl<I: IdTypes> Default for MergeManager<I> {
    fn default() -> Self {
        Self::new()
    }
}

/// Milliseconds since the UNIX epoch for `now`.
fn unix_ms_from(now: std::time::SystemTime) -> Result<u64, String> {
    let elapsed = now
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| format!("System clock is before UNIX epoch: {e}"))?;
    u64::try_from(elapsed.as_millis())
        .map_err(|_| format!("UNIX timestamp does not fit into u64 milliseconds: {elapsed:?}"))
}

type TermSeedWinners<I> = HashMap<(u128, <I as IdTypes>::ConsumerId, u16), (u64, Vec<u8>)>;

fn live_term_seeds<I: IdTypes>(
    winners: TermSeedWinners<I>,
    bindings: &[BindingData<I>],
) -> Vec<TermSeedData<I>> {
    let live_pairs: HashSet<(u128, I::ConsumerId)> = bindings
        .iter()
        .map(|binding| (binding.predicate_hash, binding.consumer_id))
        .collect();
    let mut seeds: Vec<_> = winners
        .into_iter()
        .filter(|((hash, consumer, _), _)| live_pairs.contains(&(*hash, *consumer)))
        .map(
            |((predicate_hash, consumer_id, slot), (_, seed))| TermSeedData {
                predicate_hash,
                consumer_id,
                slot,
                seed,
            },
        )
        .collect();
    seeds.sort_unstable_by_key(|seed| (seed.predicate_hash, seed.consumer_id, seed.slot));
    seeds
}

/// Perform merge operation
fn merge_shards_impl<I: IdTypes>(
    table_id: TableId,
    shard_bytes: &[Vec<u8>],
    fingerprint: &ShardFingerprintEnvelope,
    start: std::time::Instant,
) -> Result<MergedShard<I>, String> {
    let mut all_predicates = Vec::new();
    let mut all_bindings = Vec::new();
    let mut consumer_ordinals: Vec<I::ConsumerId> = Vec::new();
    let mut seed_winners: TermSeedWinners<I> = HashMap::new();

    // 1. Load all shards
    for bytes in shard_bytes {
        let (header, payload) = deserialize_shard_checked(bytes, fingerprint)
            .map_err(|e| format!("Shard deserialize error: {e:?}"))?;

        if header.table_id != table_id {
            return Err(format!(
                "Shard table_id mismatch: expected {table_id}, got {}",
                header.table_id
            ));
        }

        all_predicates.extend(payload.predicates);
        all_bindings.extend(payload.bindings);
        consumer_ordinals.extend(payload.consumer_dict.ordinal_to_consumer);
        for seed in payload.term_seeds {
            let key = (seed.predicate_hash, seed.consumer_id, seed.slot);
            let candidate = (payload.created_at_unix_ms, seed.seed);
            match seed_winners.get_mut(&key) {
                Some(existing) if candidate > *existing => *existing = candidate,
                Some(_) => {}
                None => {
                    seed_winners.insert(key, candidate);
                }
            }
        }
    }

    // Deduplicate consumers via sort + dedup (O(n log n) instead of O(n^2))
    consumer_ordinals.sort_unstable();
    consumer_ordinals.dedup();

    let input_predicates = all_predicates.len();
    let input_bindings = all_bindings.len();

    // 2. Deduplicate predicates by hash (keep most recent)
    let unique_predicates = dedup_predicates_by_hash(all_predicates, |msg| msg)?;

    // 3. Collect final predicates, sorted by hash for deterministic output.
    let mut output_predicates: Vec<PredicateData> = unique_predicates.into_values().collect();
    output_predicates.sort_unstable_by_key(|p| p.hash);

    // 4. Filter bindings (remove duplicates, keep most recent by timestamp;
    //    break ties deterministically by predicate_hash so output is stable
    //    regardless of shard input order).
    let mut unique_bindings: HashMap<SubscriptionId, BindingData<I>> = HashMap::new();

    for binding in all_bindings {
        unique_bindings
            .entry(binding.subscription_id)
            .and_modify(|existing| {
                let newer_ts = binding.updated_at_unix_ms > existing.updated_at_unix_ms;
                let same_ts_higher_hash = binding.updated_at_unix_ms == existing.updated_at_unix_ms
                    && binding.predicate_hash > existing.predicate_hash;
                if newer_ts || same_ts_higher_hash {
                    *existing = binding;
                }
            })
            .or_insert(binding);
    }

    // Sort bindings by subscription_id for deterministic output order.
    let mut output_bindings: Vec<_> = unique_bindings.into_values().collect();
    output_bindings.sort_unstable_by_key(|b| b.subscription_id);

    let output_seeds = live_term_seeds(seed_winners, &output_bindings);

    let created_at_unix_ms = unix_ms_from(std::time::SystemTime::now())?;

    // Capture lengths before moving into payload
    let num_output_predicates = output_predicates.len();
    let num_output_bindings = output_bindings.len();

    // 6. Build merged payload
    let payload: ShardPayload<I> = ShardPayload {
        predicates: output_predicates,
        bindings: output_bindings,
        consumer_dict: ConsumerDictData {
            ordinal_to_consumer: consumer_ordinals,
        },
        term_seeds: output_seeds,
        created_at_unix_ms,
    };

    #[allow(clippy::cast_possible_truncation)] // build time won't exceed u64::MAX ms
    let build_ms = start.elapsed().as_millis() as u64;

    let stats = MergeStats {
        input_shards: shard_bytes.len(),
        input_predicates,
        output_predicates: num_output_predicates,
        input_bindings,
        output_bindings: num_output_bindings,
        build_ms,
    };

    Ok(MergedShard {
        table_id,
        payload,
        stats,
    })
}

/// Convert merge stats to report
impl From<MergeStats> for MergeReport {
    fn from(stats: MergeStats) -> Self {
        #[allow(clippy::cast_precision_loss)] // approximate ratio is fine for reporting
        let dedup_ratio = if stats.output_predicates > 0 {
            stats.input_predicates as f32 / stats.output_predicates as f32
        } else {
            1.0
        };

        Self {
            input_shards: stats.input_shards,
            output_predicates: stats.output_predicates,
            output_bindings: stats.output_bindings,
            dedup_ratio,
            build_ms: stats.build_ms,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::float_cmp)]
mod tests {
    use super::super::codec;
    use super::super::shard::{
        expected_envelope, serialize_shard, ConsumerDictData, PredicateData,
    };
    use super::super::test_support::make_catalog;
    use super::*;
    use crate::{DefaultIds, SubscriptionScope};
    fn merge(
        table: crate::TableId,
        shards: Vec<Vec<u8>>,
        fingerprint: &ShardFingerprintEnvelope,
    ) -> Result<MergedShard<DefaultIds>, MergeError> {
        let mut manager = MergeManager::<DefaultIds>::new();
        let job = manager.merge_shards_background(table, shards, *fingerprint)?;
        assert!(manager.wait_for_result(job, std::time::Duration::from_secs(5))?);
        manager
            .try_get_result(job)
            .map(|result| result.expect("the merge completed"))
    }

    #[test]
    fn test_merge_manager_unknown_job() {
        let mut manager: MergeManager<DefaultIds> = MergeManager::new();

        // Try to get result for non-existent job
        let result = manager.try_get_result(MergeJobId::new(999));
        assert!(matches!(result, Err(MergeError::UnknownJob(id)) if id.get() == 999));
    }

    #[test]
    fn test_merge_predicate_keeps_most_recent() {
        let catalog = make_catalog();
        let table =
            crate::catalog_helpers::table_id::<crate::backend::Postgres>(&catalog, "orders")
                .unwrap();

        // Create two shards with same predicate but different timestamps
        let pred_old = PredicateData {
            hash: 0x1234,
            normalized_sql: "age > 18".to_string(),
            bytecode_instructions: vec![7, 8, 9],
            prefilter_plan: codec::serialize(&crate::compiler::PrefilterPlan::default()).unwrap(),
            dependency_columns: vec![1],
            projection: crate::compiler::sql_shape::QueryProjection::Rows,
            refcount: 1,
            term_movements: vec![],
            updated_at_unix_ms: 1000, // Older
        };

        let pred_new = PredicateData {
            hash: 0x1234, // Same hash
            normalized_sql: "age > 18".to_string(),
            bytecode_instructions: vec![7, 8, 9],
            prefilter_plan: codec::serialize(&crate::compiler::PrefilterPlan::default()).unwrap(),
            dependency_columns: vec![1],
            projection: crate::compiler::sql_shape::QueryProjection::Rows,
            refcount: 2,
            term_movements: vec![],
            updated_at_unix_ms: 2000, // Newer
        };

        let payload1: ShardPayload<DefaultIds> = ShardPayload {
            predicates: vec![pred_old],
            bindings: vec![],
            consumer_dict: ConsumerDictData {
                ordinal_to_consumer: vec![],
            },
            term_seeds: vec![],
            created_at_unix_ms: 1000,
        };

        let expected = codec::serialize(&pred_new).unwrap();
        let payload2: ShardPayload<DefaultIds> = ShardPayload {
            predicates: vec![pred_new],
            bindings: vec![],
            consumer_dict: ConsumerDictData {
                ordinal_to_consumer: vec![],
            },
            term_seeds: vec![],
            created_at_unix_ms: 2000,
        };

        let shard1 = serialize_shard(table, &payload1, &catalog).unwrap();
        let shard2 = serialize_shard(table, &payload2, &catalog).unwrap();

        let result = merge(
            table,
            vec![shard1, shard2],
            &expected_envelope(&catalog, table).unwrap(),
        );

        assert!(result.is_ok());
        let merged = result.unwrap();

        // Should keep the newer one
        assert_eq!(merged.payload.predicates.len(), 1);
        assert_eq!(merged.payload.predicates[0].updated_at_unix_ms, 2000);
        assert_eq!(merged.payload.predicates[0].normalized_sql, "age > 18");
        assert_eq!(
            codec::serialize(&merged.payload.predicates[0]).unwrap(),
            expected
        );
    }

    #[test]
    fn test_merge_rejects_non_equivalent_predicates_with_same_hash() {
        let catalog = make_catalog();
        let table =
            crate::catalog_helpers::table_id::<crate::backend::Postgres>(&catalog, "orders")
                .unwrap();

        let pred_a = PredicateData {
            hash: 0x2222,
            normalized_sql: "age > 18".to_string(),
            bytecode_instructions: vec![1],
            prefilter_plan: codec::serialize(&crate::compiler::PrefilterPlan::default()).unwrap(),
            dependency_columns: vec![1],
            projection: crate::compiler::sql_shape::QueryProjection::Rows,
            refcount: 1,
            term_movements: vec![],
            updated_at_unix_ms: 1000,
        };

        let pred_b = PredicateData {
            hash: 0x2222, // same hash, different predicate payload
            normalized_sql: "status = 'active'".to_string(),
            bytecode_instructions: vec![2],
            prefilter_plan: codec::serialize(&crate::compiler::PrefilterPlan::default()).unwrap(),
            dependency_columns: vec![2],
            projection: crate::compiler::sql_shape::QueryProjection::Rows,
            refcount: 1,
            term_movements: vec![],
            updated_at_unix_ms: 2000,
        };

        let payload1: ShardPayload<DefaultIds> = ShardPayload {
            predicates: vec![pred_a],
            bindings: vec![],
            consumer_dict: ConsumerDictData {
                ordinal_to_consumer: vec![],
            },
            term_seeds: vec![],
            created_at_unix_ms: 1000,
        };

        let payload2: ShardPayload<DefaultIds> = ShardPayload {
            predicates: vec![pred_b],
            bindings: vec![],
            consumer_dict: ConsumerDictData {
                ordinal_to_consumer: vec![],
            },
            term_seeds: vec![],
            created_at_unix_ms: 2000,
        };

        let shard1 = serialize_shard(table, &payload1, &catalog).unwrap();
        let shard2 = serialize_shard(table, &payload2, &catalog).unwrap();

        let result = merge(
            table,
            vec![shard1, shard2],
            &expected_envelope(&catalog, table).unwrap(),
        );
        assert!(
            matches!(result, Err(MergeError::BuildFailed(message)) if message.contains("hash collision"))
        );
    }

    #[test]
    fn test_merge_bindings_keeps_most_recent() {
        let catalog = make_catalog();
        let table =
            crate::catalog_helpers::table_id::<crate::backend::Postgres>(&catalog, "orders")
                .unwrap();

        // Create two shards with same binding but different timestamps
        let binding_old: BindingData<DefaultIds> = BindingData {
            subscription_id: 100,
            predicate_hash: 0x1234,
            consumer_id: 42,
            scope: SubscriptionScope::Session(1000),
            updated_at_unix_ms: 1000, // Older
        };

        let binding_new: BindingData<DefaultIds> = BindingData {
            subscription_id: 100, // Same sub_id
            predicate_hash: 0x1234,
            consumer_id: 42,
            scope: SubscriptionScope::Session(2000), // Different session
            updated_at_unix_ms: 2000,                // Newer
        };

        let payload1: ShardPayload<DefaultIds> = ShardPayload {
            predicates: vec![],
            bindings: vec![binding_old],
            consumer_dict: ConsumerDictData {
                ordinal_to_consumer: vec![],
            },
            term_seeds: vec![],
            created_at_unix_ms: 1000,
        };

        let payload2: ShardPayload<DefaultIds> = ShardPayload {
            predicates: vec![],
            bindings: vec![binding_new],
            consumer_dict: ConsumerDictData {
                ordinal_to_consumer: vec![],
            },
            term_seeds: vec![],
            created_at_unix_ms: 2000,
        };

        let shard1 = serialize_shard(table, &payload1, &catalog).unwrap();
        let shard2 = serialize_shard(table, &payload2, &catalog).unwrap();

        let result = merge(
            table,
            vec![shard1, shard2],
            &expected_envelope(&catalog, table).unwrap(),
        );

        assert!(result.is_ok());
        let merged = result.unwrap();

        // Should keep the newer one
        assert_eq!(merged.payload.bindings.len(), 1);
        assert_eq!(merged.payload.bindings[0].updated_at_unix_ms, 2000);
        assert_eq!(
            merged.payload.bindings[0].scope,
            crate::SubscriptionScope::Session(2000)
        );
    }

    #[test]
    fn test_merge_with_invalid_shard_bytes() {
        let mut manager: MergeManager<DefaultIds> = MergeManager::new();

        let catalog = make_catalog();
        let table =
            crate::catalog_helpers::table_id::<crate::backend::Postgres>(&catalog, "orders")
                .unwrap();
        let fingerprint = expected_envelope(&catalog, table).unwrap();
        // Invalid shard bytes - will fail to deserialize
        let invalid_shard = vec![0u8, 1, 2, 3, 4, 5];

        let job_id = manager
            .merge_shards_background(table, vec![invalid_shard], fingerprint)
            .unwrap();

        assert!(manager
            .wait_for_result(job_id, std::time::Duration::from_secs(5))
            .unwrap());
        let result = manager.try_get_result(job_id);
        assert!(matches!(result, Err(MergeError::BuildFailed(_))));
    }

    #[test]
    fn test_merge_rejects_shard_with_wrong_table_id() {
        // Build a catalog with two tables so we can serialize a shard for
        // table 1 and then attempt to merge it as table 0 (different ids).
        let catalog = crate::testdb::database(
            "CREATE TABLE a (id INT PRIMARY KEY); CREATE TABLE b (id INT PRIMARY KEY);",
        );

        let table =
            crate::catalog_helpers::table_id::<crate::backend::Postgres>(&catalog, "b").unwrap();
        let other =
            crate::catalog_helpers::table_id::<crate::backend::Postgres>(&catalog, "a").unwrap();

        let payload: ShardPayload<DefaultIds> = ShardPayload {
            predicates: vec![],
            bindings: vec![],
            consumer_dict: ConsumerDictData {
                ordinal_to_consumer: vec![],
            },
            term_seeds: vec![],
            created_at_unix_ms: 1000,
        };

        let shard_wrong_table = serialize_shard(table, &payload, &catalog).unwrap();
        let result = merge(
            other,
            vec![shard_wrong_table],
            &expected_envelope(&catalog, table).unwrap(),
        );

        assert!(
            matches!(result, Err(MergeError::BuildFailed(message)) if message.contains("table_id mismatch"))
        );
    }

    // D3 merge determinism: equal-timestamp tie-breaking

    #[test]
    fn test_binding_tie_break_equal_timestamp() {
        use super::super::shard::BindingData;

        let catalog = make_catalog();
        let table =
            crate::catalog_helpers::table_id::<crate::backend::Postgres>(&catalog, "orders")
                .unwrap();

        let prefilter = codec::serialize(&crate::compiler::PrefilterPlan::default()).unwrap();

        let pred = PredicateData {
            hash: 0xAAAA,
            normalized_sql: "age > 18".to_string(),
            bytecode_instructions: vec![],
            prefilter_plan: prefilter,
            dependency_columns: vec![0],
            projection: crate::compiler::sql_shape::QueryProjection::Rows,
            refcount: 1,
            term_movements: vec![],
            updated_at_unix_ms: 1000,
        };

        // Two bindings with same subscription_id and identical updated_at_unix_ms
        // but different predicate_hash: output must be deterministic.
        let binding_a = BindingData::<DefaultIds> {
            subscription_id: 42,
            predicate_hash: 0xAAAA,
            consumer_id: 1,
            scope: SubscriptionScope::Durable,
            updated_at_unix_ms: 5000,
        };
        let binding_b = BindingData::<DefaultIds> {
            subscription_id: 42,
            predicate_hash: 0xBBBB, // different hash
            consumer_id: 1,
            scope: SubscriptionScope::Durable,
            updated_at_unix_ms: 5000, // same timestamp
        };

        let payload1: ShardPayload<DefaultIds> = ShardPayload {
            predicates: vec![pred.clone()],
            bindings: vec![binding_a],
            consumer_dict: ConsumerDictData {
                ordinal_to_consumer: vec![1],
            },
            term_seeds: vec![],
            created_at_unix_ms: 1000,
        };
        let payload2: ShardPayload<DefaultIds> = ShardPayload {
            predicates: vec![pred],
            bindings: vec![binding_b],
            consumer_dict: ConsumerDictData {
                ordinal_to_consumer: vec![1],
            },
            term_seeds: vec![],
            created_at_unix_ms: 2000,
        };

        let shard1 = serialize_shard(table, &payload1, &catalog).unwrap();
        let shard2 = serialize_shard(table, &payload2, &catalog).unwrap();

        // Run merge twice in both shard orders: result must be identical
        let result_fwd = merge(
            table,
            vec![shard1.clone(), shard2.clone()],
            &expected_envelope(&catalog, table).unwrap(),
        )
        .unwrap();
        let result_rev = merge(
            table,
            vec![shard2, shard1],
            &expected_envelope(&catalog, table).unwrap(),
        )
        .unwrap();

        // Both runs must pick the same winner (higher predicate_hash wins on tie)
        assert_eq!(result_fwd.payload.bindings.len(), 1);
        assert_eq!(result_rev.payload.bindings.len(), 1);
        assert_eq!(
            result_fwd.payload.bindings[0].predicate_hash,
            result_rev.payload.bindings[0].predicate_hash,
            "tie-break result must not depend on shard order"
        );
    }

    fn term_seed_shard(
        created_at: u64,
        consumers: Vec<u64>,
        seeds: Vec<(u64, Vec<u8>)>,
    ) -> ShardPayload<DefaultIds> {
        ShardPayload {
            predicates: vec![PredicateData {
                hash: 0x5A5A,
                normalized_sql: "age > 18".to_string(),
                bytecode_instructions: vec![],
                prefilter_plan: codec::serialize(&crate::compiler::PrefilterPlan::default())
                    .expect("the prefilter encodes"),
                dependency_columns: vec![0],
                projection: crate::compiler::sql_shape::QueryProjection::Rows,
                refcount: 2,
                updated_at_unix_ms: 1000,
                term_movements: vec![],
            }],
            bindings: [(1, 7), (2, 8)]
                .into_iter()
                .map(|(subscription_id, consumer_id)| BindingData {
                    subscription_id,
                    predicate_hash: 0x5A5A,
                    consumer_id,
                    scope: SubscriptionScope::Durable,
                    updated_at_unix_ms: created_at,
                })
                .collect(),
            consumer_dict: ConsumerDictData {
                ordinal_to_consumer: consumers,
            },
            term_seeds: seeds
                .into_iter()
                .map(|(consumer_id, seed)| TermSeedData {
                    predicate_hash: 0x5A5A,
                    consumer_id,
                    slot: 0,
                    seed,
                })
                .collect(),
            created_at_unix_ms: created_at,
        }
    }

    #[test]
    fn test_merge_term_seeds_newer_withdrawal_wins_and_unrelated_intact() {
        use crate::backend::{Postgres, Value};

        let catalog = make_catalog();
        let table =
            crate::catalog_helpers::table_id::<crate::backend::Postgres>(&catalog, "orders")
                .unwrap();

        let grant = (
            vec![Value::<Postgres>::Int(7)],
            vec![(
                Value::<Postgres>::Int(7),
                vec![Value::<Postgres>::Int(1), Value::<Postgres>::Int(2)],
            )],
        );
        let grant_seed = codec::serialize(&grant).unwrap();
        let empty = (
            Vec::<Value<Postgres>>::new(),
            Vec::<(Value<Postgres>, Vec<Value<Postgres>>)>::new(),
        );
        let empty_seed = codec::serialize(&empty).unwrap();
        let intact = (
            vec![Value::<Postgres>::Int(8)],
            vec![(Value::<Postgres>::Int(8), vec![Value::<Postgres>::Int(3)])],
        );
        let intact_seed = codec::serialize(&intact).unwrap();
        let unbound = (
            vec![Value::<Postgres>::Int(9)],
            Vec::<(Value<Postgres>, Vec<Value<Postgres>>)>::new(),
        );
        let unbound_seed = codec::serialize(&unbound).unwrap();

        let older = term_seed_shard(
            1000,
            vec![7, 8],
            vec![(7, grant_seed), (8, intact_seed.clone())],
        );
        let newer = term_seed_shard(
            2000,
            vec![7, 8, 9],
            vec![(7, empty_seed.clone()), (9, unbound_seed)],
        );

        let shard_older = serialize_shard(table, &older, &catalog).unwrap();
        let shard_newer = serialize_shard(table, &newer, &catalog).unwrap();
        let envelope = expected_envelope(&catalog, table).unwrap();

        let mut shards = [shard_older, shard_newer];
        for _ in 0..2 {
            let merged = merge(table, shards.to_vec(), &envelope).unwrap();

            assert_eq!(
                merged.payload.term_seeds.len(),
                2,
                "the unbound consumer's record dies with its missing binding"
            );
            let keys: Vec<(u128, u64, u16)> = merged
                .payload
                .term_seeds
                .iter()
                .map(|s| (s.predicate_hash, s.consumer_id, s.slot))
                .collect();
            assert_eq!(
                keys,
                vec![(0x5A5A, 7, 0), (0x5A5A, 8, 0)],
                "output is sorted by (predicate, consumer, slot)"
            );
            assert_eq!(
                merged.payload.term_seeds[0].seed, empty_seed,
                "the newer withdrawal beats the older grant in either input order"
            );
            assert_eq!(
                merged.payload.term_seeds[1].seed, intact_seed,
                "the consumer the newer shard does not name keeps its seed intact"
            );
            shards.reverse();
        }
    }

    #[test]
    fn test_merge_term_seeds_equal_timestamp_tie_breaks_on_seed_bytes_regardless_of_order() {
        use crate::backend::{Postgres, Value};

        let catalog = make_catalog();
        let table =
            crate::catalog_helpers::table_id::<crate::backend::Postgres>(&catalog, "orders")
                .unwrap();

        let first = (
            vec![Value::<Postgres>::Int(7)],
            vec![(Value::<Postgres>::Int(7), vec![Value::<Postgres>::Int(1)])],
        );
        let second = (
            vec![Value::<Postgres>::Int(7)],
            vec![(Value::<Postgres>::Int(7), vec![Value::<Postgres>::Int(2)])],
        );
        let first_seed = codec::serialize(&first).unwrap();
        let second_seed = codec::serialize(&second).unwrap();
        assert!(first_seed < second_seed);

        let low = term_seed_shard(1500, vec![7, 8], vec![(7, first_seed)]);
        let high = term_seed_shard(1500, vec![7, 8], vec![(7, second_seed.clone())]);
        let shard_low = serialize_shard(table, &low, &catalog).unwrap();
        let shard_high = serialize_shard(table, &high, &catalog).unwrap();
        let envelope = expected_envelope(&catalog, table).unwrap();

        let mut shards = [shard_low, shard_high];
        for _ in 0..2 {
            let merged = merge(table, shards.to_vec(), &envelope).unwrap();
            assert_eq!(
                merged.payload.term_seeds.len(),
                1,
                "both shards name the same (predicate, consumer, slot) path once each"
            );
            assert_eq!(
                merged.payload.term_seeds[0].seed, second_seed,
                "the equal-timestamp tie resolves to the greater encoding in either input order"
            );
            shards.reverse();
        }
    }
}
