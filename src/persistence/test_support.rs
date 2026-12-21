use super::shard::{ConsumerDictData, ShardPayload};
use crate::DefaultIds;
use pg_diesel::PgDieselDatabase;

/// DDL fixture used by persistence tests. A leading `_persistence_pad` table
/// keeps `orders` at table id `1`, so existing tests that pass `1` directly
/// (e.g. `serialize_shard(1, ...)`) continue to resolve the right table.
const FIXTURE_DDL: &str = "CREATE TABLE _persistence_pad (id INT);\n\
                            CREATE TABLE orders (id INT PRIMARY KEY, amount INT, status TEXT);";

/// Build the standard persistence-test catalog as a [`PgDieselDatabase`].
#[must_use]
pub fn make_catalog() -> PgDieselDatabase {
    crate::testdb::database(FIXTURE_DDL)
}

/// Empty shard payload (no predicates, no bindings, no consumers).
#[must_use]
pub fn empty_shard_payload(created_at_unix_ms: u64) -> ShardPayload<DefaultIds> {
    shard_payload_with_consumers(vec![], created_at_unix_ms)
}

/// Shard payload with specific consumer ordinals (no predicates or bindings).
#[must_use]
pub fn shard_payload_with_consumers(
    consumers: Vec<u64>,
    created_at_unix_ms: u64,
) -> ShardPayload<DefaultIds> {
    ShardPayload {
        predicates: vec![],
        bindings: vec![],
        consumer_dict: ConsumerDictData {
            ordinal_to_consumer: consumers,
        },
        term_seeds: vec![],
        created_at_unix_ms,
    }
}
