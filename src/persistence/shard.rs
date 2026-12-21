//! Shard format with header and validation
//!
//! # v7 header (49 bytes, fixed size)
//!
//! ```text
//!  0..5    magic                    "SUBQL"
//!  5..7    version (LE u16)          7
//!  7       padding                   0
//!  8..12   table_id (LE u32)
//! 12       algorithm_id              1 = sha2-256
//! 13..15   canonicalization_version (BE u16)
//! 15..17   profile_id               (BE u16)
//! 17..33   fingerprint128           (first 16 bytes of fp256)
//! 33..41   uncompressed_size (LE u64)
//! 41..49   compressed_size   (LE u64)
//! ```
//!
//! v7 replaces v6's bare 8-byte `u64` fingerprint with the full
//! `SchemaFingerprint` envelope (algorithm + canonicalization version +
//! profile + 128-bit digest). Older v6 shards refuse to load: a clean
//! break, no compat path.

use super::codec;
use crate::{
    catalog_helpers, compiler::sql_shape::QueryProjection, IdTypes, StorageError, TableId,
};
use serde::{Deserialize, Serialize};
use sql_traits::structs::{AlgorithmId, SchemaFingerprint};

/// Shard format version, written into every shard header.
///
/// Loading refuses a shard carrying any other version, so a change to what a
/// stored field means bumps it.
const SHARD_VERSION: u16 = 21;

/// Hard cap for decompressed shard payload size (defense in depth).
///
/// Separate from [`super::codec::MAX_DECODE_UNCOMPRESSED`]: each layer enforces
/// its own limit independently.
const MAX_SHARD_UNCOMPRESSED_SIZE: u64 = 256 * 1024 * 1024; // 256 MiB

/// Magic bytes for shard identification
const MAGIC: &[u8; 5] = b"SUBQL";

/// Shard header (49 bytes, fixed size). See module docs for layout.
const SHARD_HEADER_SIZE: usize = 49;

/// Numeric algorithm identifier for `AlgorithmId::Sha2_256` in the v7 header.
///
/// `SchemaFingerprint` exposes the algorithm as an enum. For the wire format we
/// project it to a single byte. New algorithms added to
/// [`sql_traits::structs::fingerprint::AlgorithmId`] must be assigned a stable
/// byte here, with shard-version bumps for any reassignment.
const ALGORITHM_ID_SHA2_256: u8 = 1;

/// The persisted projection of a [`SchemaFingerprint`] inside a shard header.
///
/// The on-disk header stores the envelope (algorithm + canonicalization
/// version + profile + 128-bit digest) directly so we can compare each field
/// without reconstructing a full [`SchemaFingerprint`] from bytes (the
/// constructor for which is crate-private in `sql-traits`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardFingerprintEnvelope {
    /// Numeric algorithm identifier (1 = sha2-256).
    pub algorithm_id: u8,
    /// Canonicalization-rules version (BE on the wire).
    pub canonicalization_version: u16,
    /// Persistence profile identifier (BE on the wire).
    pub profile_id: u16,
    /// First 128 bits of the digest (fingerprint128 per spec section 11).
    pub digest128: [u8; 16],
}

impl ShardFingerprintEnvelope {
    /// Project a live [`SchemaFingerprint`] into the on-disk envelope.
    ///
    /// **Wire-format invariant**: the `algorithm_id` byte is a stable on-disk
    /// identifier. Any new [`AlgorithmId`] variant added upstream MUST be
    /// assigned a fresh constant here (and SHOULD bump `SHARD_VERSION` so
    /// pre-existing shards can be distinguished). Reassigning an existing
    /// `u8` value would silently produce shards that validate but were
    /// computed under a different hash.
    #[must_use]
    pub fn from_schema(fp: &SchemaFingerprint) -> Self {
        let algorithm_id = match fp.algorithm_id() {
            AlgorithmId::Sha2_256 => ALGORITHM_ID_SHA2_256,
            // Any future variant gets a sentinel that does not match any
            // currently emitted shard, surfacing as a version/algorithm
            // mismatch on load rather than a silent acceptance.
            _ => 0,
        };
        Self {
            algorithm_id,
            canonicalization_version: fp.canonicalization_version(),
            profile_id: fp.profile_id(),
            digest128: fp.fingerprint128(),
        }
    }
}

impl std::fmt::Display for ShardFingerprintEnvelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let algo = match self.algorithm_id {
            ALGORITHM_ID_SHA2_256 => "sha2-256",
            _ => "unknown",
        };
        write!(
            f,
            "{}:v{}:p{}:",
            algo, self.canonicalization_version, self.profile_id
        )?;
        for byte in &self.digest128 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

/// Shard header metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardHeader {
    /// Magic bytes: "SUBQL"
    pub magic: [u8; 5],
    /// Format version
    pub version: u16,
    /// Padding for alignment
    pub padding: u8,
    /// Table ID this shard belongs to
    pub table_id: TableId,
    /// Full schema fingerprint envelope.
    pub fingerprint: ShardFingerprintEnvelope,
    /// Uncompressed payload size
    pub uncompressed_size: u64,
    /// Compressed payload size
    pub compressed_size: u64,
}

impl ShardHeader {
    /// Create new shard header
    #[must_use]
    pub const fn new(
        table_id: TableId,
        fingerprint: ShardFingerprintEnvelope,
        uncompressed_size: u64,
        compressed_size: u64,
    ) -> Self {
        Self {
            magic: *MAGIC,
            version: SHARD_VERSION,
            padding: 0,
            table_id,
            fingerprint,
            uncompressed_size,
            compressed_size,
        }
    }

    /// Validate header against the live catalog.
    ///
    /// Rejects malformed magic, version mismatch, and any difference in the
    /// fingerprint envelope (algorithm, canonicalization version, profile, or
    /// digest). No zero-fingerprint bypass: every live catalog must produce a
    /// fingerprint or the shard is rejected.
    /// Validate magic, version, and that the shard's stored schema fingerprint
    /// equals `expected`. Catalog-free: the caller supplies the envelope it
    /// already computed (or carried across a thread boundary), so this never
    /// needs a live `DatabaseLike`.
    pub fn validate_against(
        &self,
        expected: &ShardFingerprintEnvelope,
    ) -> Result<(), StorageError> {
        // Check magic
        if &self.magic != MAGIC {
            return Err(StorageError::Corrupt(format!(
                "Invalid magic bytes: expected {:?}, got {:?}",
                MAGIC, self.magic
            )));
        }

        // Check version
        if self.version != SHARD_VERSION {
            return Err(StorageError::VersionMismatch {
                expected: SHARD_VERSION,
                got: self.version,
            });
        }

        if *expected != self.fingerprint {
            return Err(StorageError::SchemaMismatch {
                table_id: self.table_id,
                expected: *expected,
                got: self.fingerprint,
            });
        }

        Ok(())
    }

    /// Validate the header against a live catalog by computing this table's
    /// schema fingerprint and delegating to [`Self::validate_against`].
    pub fn validate(&self, database: &crate::PgDieselDatabase) -> Result<(), StorageError> {
        let expected = expected_envelope(database, self.table_id)?;
        self.validate_against(&expected)
    }
}

fn encode_header(header: &ShardHeader) -> [u8; SHARD_HEADER_SIZE] {
    let mut bytes = [0_u8; SHARD_HEADER_SIZE];
    bytes[0..5].copy_from_slice(&header.magic);
    bytes[5..7].copy_from_slice(&header.version.to_le_bytes());
    bytes[7] = header.padding;
    bytes[8..12].copy_from_slice(&header.table_id.to_le_bytes());
    // Fingerprint envelope: BE for the two u16 fields.
    bytes[12] = header.fingerprint.algorithm_id;
    bytes[13..15].copy_from_slice(&header.fingerprint.canonicalization_version.to_be_bytes());
    bytes[15..17].copy_from_slice(&header.fingerprint.profile_id.to_be_bytes());
    bytes[17..33].copy_from_slice(&header.fingerprint.digest128);
    bytes[33..41].copy_from_slice(&header.uncompressed_size.to_le_bytes());
    bytes[41..49].copy_from_slice(&header.compressed_size.to_le_bytes());
    bytes
}

fn decode_header(bytes: &[u8]) -> Result<ShardHeader, StorageError> {
    if bytes.len() < SHARD_HEADER_SIZE {
        return Err(StorageError::Corrupt(format!(
            "Truncated shard header: expected at least {SHARD_HEADER_SIZE} bytes, got {}",
            bytes.len()
        )));
    }

    let mut magic = [0_u8; 5];
    magic.copy_from_slice(&bytes[0..5]);

    let mut digest128 = [0_u8; 16];
    digest128.copy_from_slice(&bytes[17..33]);

    Ok(ShardHeader {
        magic,
        version: u16::from_le_bytes([bytes[5], bytes[6]]),
        padding: bytes[7],
        table_id: u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
        fingerprint: ShardFingerprintEnvelope {
            algorithm_id: bytes[12],
            canonicalization_version: u16::from_be_bytes([bytes[13], bytes[14]]),
            profile_id: u16::from_be_bytes([bytes[15], bytes[16]]),
            digest128,
        },
        uncompressed_size: u64::from_le_bytes([
            bytes[33], bytes[34], bytes[35], bytes[36], bytes[37], bytes[38], bytes[39], bytes[40],
        ]),
        compressed_size: u64::from_le_bytes([
            bytes[41], bytes[42], bytes[43], bytes[44], bytes[45], bytes[46], bytes[47], bytes[48],
        ]),
    })
}

/// Shard payload (compressed)
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct ShardPayload<I: IdTypes> {
    /// Predicates in this shard
    pub predicates: Vec<PredicateData>,
    /// Bindings in this shard
    pub bindings: Vec<BindingData<I>>,
    /// Consumer dictionary
    pub consumer_dict: ConsumerDictData<I>,
    /// Term seed records, one per bound (predicate, consumer, slot)
    pub term_seeds: Vec<TermSeedData<I>>,
    /// Shard creation timestamp (milliseconds since Unix epoch)
    pub created_at_unix_ms: u64,
}

impl<I: IdTypes> Clone for ShardPayload<I> {
    fn clone(&self) -> Self {
        Self {
            predicates: self.predicates.clone(),
            bindings: self.bindings.clone(),
            consumer_dict: self.consumer_dict.clone(),
            term_seeds: self.term_seeds.clone(),
            created_at_unix_ms: self.created_at_unix_ms,
        }
    }
}

/// Serializable predicate data
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PredicateData {
    pub hash: u128,
    pub normalized_sql: String,
    pub bytecode_instructions: Vec<u8>, // Serialized bytecode
    pub prefilter_plan: Vec<u8>,        // Serialized prefilter plan
    pub dependency_columns: Vec<u16>,
    pub projection: QueryProjection,
    pub refcount: u32,
    pub updated_at_unix_ms: u64,
    pub term_movements: Vec<(u16, crate::term::TermMovement)>, // Slot plus the movement, one per membership term
}

/// Serializable binding data
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct BindingData<I: IdTypes> {
    pub subscription_id: crate::SubscriptionId,
    pub predicate_hash: u128, // Link to predicate
    pub consumer_id: I::ConsumerId,
    pub scope: crate::SubscriptionScope<I>,
    pub updated_at_unix_ms: u64,
}

impl<I: IdTypes> Clone for BindingData<I> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<I: IdTypes> Copy for BindingData<I> {}

/// Serializable consumer dictionary
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct ConsumerDictData<I: IdTypes> {
    pub ordinal_to_consumer: Vec<I::ConsumerId>,
}

impl<I: IdTypes> Clone for ConsumerDictData<I> {
    fn clone(&self) -> Self {
        Self {
            ordinal_to_consumer: self.ordinal_to_consumer.clone(),
        }
    }
}

/// Explicit current claims and grants for a bound predicate, consumer, and slot.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct TermSeedData<I: IdTypes> {
    pub predicate_hash: u128,
    pub consumer_id: I::ConsumerId,
    pub slot: u16,
    /// Codec encoding of `(Vec<Value<Postgres<V>>>, Vec<(Value<Postgres<V>>, Vec<Value<Postgres<V>>>)>)`.
    pub seed: Vec<u8>,
}

impl<I: IdTypes> Clone for TermSeedData<I> {
    fn clone(&self) -> Self {
        Self {
            predicate_hash: self.predicate_hash,
            consumer_id: self.consumer_id,
            slot: self.slot,
            seed: self.seed.clone(),
        }
    }
}

/// Serialize shard to bytes
///
/// Returns full shard (header + compressed payload).
pub fn serialize_shard<I: IdTypes>(
    table_id: TableId,
    payload: &ShardPayload<I>,
    database: &crate::PgDieselDatabase,
) -> Result<Vec<u8>, StorageError> {
    let uncompressed = codec::serialize(payload)?;

    // Compress payload (reuse the already serialized buffer)
    let compressed = codec::encode_serialized(&uncompressed)?;

    // Compute the full fingerprint envelope from the live catalog.
    let live = catalog_helpers::schema_fingerprint(database, table_id)
        .map_err(|e| StorageError::Corrupt(format!("fingerprint computation failed: {e}")))?
        .ok_or_else(|| {
            StorageError::Corrupt(format!("No schema fingerprint for table {table_id}"))
        })?;
    let fingerprint = ShardFingerprintEnvelope::from_schema(&live);

    // Create header
    let header = ShardHeader::new(
        table_id,
        fingerprint,
        uncompressed.len() as u64,
        compressed.len() as u64,
    );

    let header_bytes = encode_header(&header);

    // Concatenate fixed-size header + compressed payload
    let mut result = Vec::with_capacity(SHARD_HEADER_SIZE + compressed.len());
    result.extend_from_slice(&header_bytes);
    result.extend_from_slice(&compressed);

    Ok(result)
}

/// Deserialize shard from bytes
///
/// Returns (header, payload).
/// Compute the expected fingerprint envelope for `table_id` from a live
/// catalog. This is the only place shard validation needs a `DatabaseLike`,
/// so callers that already hold (or carry) the envelope can skip it.
pub fn expected_envelope(
    database: &crate::PgDieselDatabase,
    table_id: TableId,
) -> Result<ShardFingerprintEnvelope, StorageError> {
    let live = catalog_helpers::schema_fingerprint(database, table_id)
        .map_err(|e| StorageError::Corrupt(format!("fingerprint computation failed: {e}")))?
        .ok_or_else(|| {
            StorageError::Corrupt(format!(
                "shard references unknown table {table_id} (no fingerprint available)"
            ))
        })?;
    Ok(ShardFingerprintEnvelope::from_schema(&live))
}

/// Size sanity check, run before the (more expensive) fingerprint check: a
/// tampered header claiming `u64::MAX` is rejected here first.
fn check_payload_size(header: &ShardHeader) -> Result<(), StorageError> {
    if header.uncompressed_size > MAX_SHARD_UNCOMPRESSED_SIZE {
        return Err(StorageError::Corrupt(format!(
            "Uncompressed payload too large: {} > {}",
            header.uncompressed_size, MAX_SHARD_UNCOMPRESSED_SIZE
        )));
    }
    Ok(())
}

/// Decode the payload after the header has already been size-checked and
/// validated. Shared by both deserialize entry points.
fn decode_validated_payload<I: IdTypes>(
    bytes: &[u8],
    header: ShardHeader,
) -> Result<(ShardHeader, ShardPayload<I>), StorageError> {
    // Extract payload bytes (skip fixed-size header).
    let payload_bytes = bytes
        .get(SHARD_HEADER_SIZE..)
        .ok_or_else(|| StorageError::Corrupt("Truncated shard".to_string()))?;

    let expected_compressed = usize::try_from(header.compressed_size)
        .map_err(|_| StorageError::Corrupt("Compressed size does not fit usize".to_string()))?;
    if payload_bytes.len() != expected_compressed {
        return Err(StorageError::Corrupt(format!(
            "Compressed payload size mismatch: header {}, actual {}",
            expected_compressed,
            payload_bytes.len()
        )));
    }

    let expected_uncompressed = usize::try_from(header.uncompressed_size)
        .map_err(|_| StorageError::Corrupt("Uncompressed size does not fit usize".to_string()))?;
    let decompressed = codec::decompress_with_limit(payload_bytes, expected_uncompressed)?;
    if decompressed.len() != expected_uncompressed {
        return Err(StorageError::Corrupt(format!(
            "Uncompressed payload size mismatch: header {}, actual {}",
            expected_uncompressed,
            decompressed.len()
        )));
    }

    let payload: ShardPayload<I> = codec::deserialize(&decompressed)?;
    Ok((header, payload))
}

/// Deserialize a shard, validating its fingerprint against a **precomputed**
/// envelope, no live catalog required.
///
/// Used by the merge worker, which runs off-thread and is handed the envelope
/// rather than the whole catalog.
pub fn deserialize_shard_checked<I: IdTypes>(
    bytes: &[u8],
    expected: &ShardFingerprintEnvelope,
) -> Result<(ShardHeader, ShardPayload<I>), StorageError> {
    let header = decode_header(bytes)?;
    check_payload_size(&header)?;
    header.validate_against(expected)?;
    decode_validated_payload(bytes, header)
}

/// Deserialize a shard, validating its fingerprint against a live catalog.
pub fn deserialize_shard<I: IdTypes>(
    bytes: &[u8],
    database: &crate::PgDieselDatabase,
) -> Result<(ShardHeader, ShardPayload<I>), StorageError> {
    let header = decode_header(bytes)?;
    check_payload_size(&header)?;
    header.validate(database)?;
    decode_validated_payload(bytes, header)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::unreadable_literal)]
mod tests {
    use super::super::test_support::{
        empty_shard_payload, make_catalog, shard_payload_with_consumers,
    };
    use super::*;
    use crate::backend::Postgres;
    use crate::{catalog_helpers, DefaultIds};

    /// Resolve the single test-fixture table id from a [`PgDieselDatabase`].
    fn fixture_table_id(db: &pg_diesel::PgDieselDatabase) -> TableId {
        catalog_helpers::table_id::<Postgres>(db, "orders").expect("fixture table 'orders' exists")
    }

    /// Serialize a shard, decode+mutate its header, and re-encode the tampered
    /// bytes. The payload bytes are kept unchanged.
    fn tamper_shard_header(bytes: &[u8], mutate: impl FnOnce(&mut ShardHeader)) -> Vec<u8> {
        let mut hdr = decode_header(bytes).unwrap();
        mutate(&mut hdr);
        let mut tampered = encode_header(&hdr).to_vec();
        tampered.extend_from_slice(&bytes[SHARD_HEADER_SIZE..]);
        tampered
    }

    #[test]
    fn test_shard_roundtrip() {
        let catalog = make_catalog();
        let tid = fixture_table_id(&catalog);
        let payload = shard_payload_with_consumers(vec![10, 20, 30], 1_234_567_890);

        let bytes = serialize_shard(tid, &payload, &catalog).unwrap();
        let (header, decoded_payload) = deserialize_shard::<DefaultIds>(&bytes, &catalog).unwrap();

        assert_eq!(header.table_id, tid);
        let expected = catalog_helpers::schema_fingerprint(&catalog, tid)
            .unwrap()
            .unwrap();
        assert_eq!(
            header.fingerprint,
            ShardFingerprintEnvelope::from_schema(&expected)
        );
        assert_eq!(
            decoded_payload.consumer_dict.ordinal_to_consumer,
            vec![10, 20, 30]
        );
    }

    #[test]
    fn test_deserialize_rejects_compressed_size_mismatch() {
        let catalog = make_catalog();
        let tid = fixture_table_id(&catalog);
        let payload = shard_payload_with_consumers(vec![1, 2, 3], 1);

        let bytes = serialize_shard(tid, &payload, &catalog).unwrap();
        let corruptions: [fn(&mut ShardHeader); 4] = [
            |header| header.compressed_size += 1,
            |header| header.uncompressed_size += 1,
            |header| header.magic = *b"WRONG",
            |header| header.table_id = u32::MAX,
        ];
        for corrupt in corruptions {
            let tampered = tamper_shard_header(&bytes, corrupt);
            let result = deserialize_shard::<DefaultIds>(&tampered, &catalog);
            assert!(matches!(result, Err(StorageError::Corrupt(_))));
        }
    }

    #[test]
    fn test_deserialize_rejects_oversized_uncompressed_header() {
        let catalog = make_catalog();
        let tid = fixture_table_id(&catalog);
        let payload = shard_payload_with_consumers(vec![42], 3);

        let bytes = serialize_shard(tid, &payload, &catalog).unwrap();
        let tampered = tamper_shard_header(&bytes, |hdr| {
            hdr.uncompressed_size = u64::MAX;
        });

        let result = deserialize_shard::<DefaultIds>(&tampered, &catalog);
        assert!(matches!(result, Err(StorageError::Corrupt(_))));
    }

    /// Loading a shard whose header carries an older version must fail with
    /// `VersionMismatch`: no legacy decode path is supported. v13 is the
    /// version whose stored `LIKE` carries its own case flag, so decoding
    /// one under a later shape would read a pattern's case handling off the
    /// wrong field entirely. v14 reads a bare boolean column as `= true`,
    /// which fails every dispatch under `AND`, `OR` and `NOT`, and a program
    /// kept from it would also absorb a fresh registration of the same filter.
    /// Its `LIKE` also carries no escape field, so its bytes would decode
    /// against a different shape. v15 predates the term seed and movement
    /// fields, so its payload restores no term state at all. v16 stores each
    /// named collation without its resolved PostgreSQL identity, so a
    /// comparison's bytes would decode against a different shape. v17 stores a
    /// column subset without its tracked columns, so its projection would
    /// decode against a different shape. v18 stores a term movement without
    /// its restatement, so its bytes would decode against a different shape.
    /// v19 stores a column comparison without its enumerated labels, so its
    /// bytes would decode against a different shape. v20 stores a term subject
    /// as one value, so a subject row would decode against a different shape.
    #[test]
    fn test_older_versions_rejected() {
        let catalog = make_catalog();
        let tid = fixture_table_id(&catalog);
        let payload = empty_shard_payload(1);
        let bytes = serialize_shard(tid, &payload, &catalog).unwrap();

        for stored in [
            6_u16,
            7,
            8,
            9,
            10,
            11,
            12,
            13,
            14,
            15,
            16,
            17,
            18,
            19,
            20,
            22,
            u16::MAX,
        ] {
            let tampered = tamper_shard_header(&bytes, |hdr| {
                hdr.version = stored;
            });

            let result = deserialize_shard::<DefaultIds>(&tampered, &catalog);
            assert!(
                matches!(
                    &result,
                    Err(StorageError::VersionMismatch { expected: 21, got })
                        if *got == stored
                ),
                "expected VersionMismatch{{expected: 21, got: {stored}}}, got {result:?}"
            );
        }
    }

    /// Writing a shard under one schema and loading it under a different
    /// schema for the same table id must fail with `SchemaMismatch`: the
    /// digest differs even though all envelope metadata matches.
    #[test]
    fn test_envelope_mismatch_rejected() {
        let database = crate::testdb::live_database(
            "CREATE TABLE orders (id INT PRIMARY KEY, amount INT, status TEXT);",
        );
        let writer = database.read();
        database.apply("ALTER TABLE orders RENAME COLUMN amount TO total;");
        let loader = database.read();
        let tid = fixture_table_id(&writer);
        assert_eq!(
            tid,
            fixture_table_id(&loader),
            "both fixtures must agree on the table id used by serialize_shard"
        );

        let payload = empty_shard_payload(1);
        let bytes = serialize_shard(tid, &payload, &writer).unwrap();
        let mismatches: [fn(&mut ShardHeader); 3] = [
            |header| header.fingerprint.algorithm_id ^= 1,
            |header| header.fingerprint.canonicalization_version += 1,
            |header| header.fingerprint.profile_id += 1,
        ];
        for mismatch in mismatches {
            let tampered = tamper_shard_header(&bytes, mismatch);
            let result = deserialize_shard::<DefaultIds>(&tampered, &writer);
            assert!(matches!(result, Err(StorageError::SchemaMismatch { .. })));
        }

        let result = deserialize_shard::<DefaultIds>(&bytes, &loader);
        assert!(matches!(result, Err(StorageError::SchemaMismatch { .. })));
    }
}
