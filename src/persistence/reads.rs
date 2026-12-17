//! The re-read answers' own file.
//!
//! A shard belongs to one table and every subscription in it points at a
//! compiled predicate. An answer that needs a database read has no predicate,
//! and one of them can be woken by several tables, so it is not a property of
//! one table and is not stored as if it were.
//!
//! Layout: a 15-byte header (magic, version, entry count, payload length)
//! followed by the encoded payload. Uncompressed on purpose: this file holds
//! one small record per re-read answer, so compression would buy nothing and
//! cost a dependency on the shard machinery's framing.
//!
//! Each entry carries the fingerprints of the tables it reads, so loading
//! judges every answer on its own tables rather than refusing the whole file
//! because one unrelated table changed.

use alloc::string::String;
use alloc::vec::Vec;
use serde::{Deserialize, Serialize};

use crate::backend::{PgVersion, Postgres};
use crate::persistence::shard::ShardFingerprintEnvelope;
use crate::{IdTypes, ReadTier, StorageError, SubscriptionId, TableId};

/// Magic bytes for the re-read file, distinct from a shard's.
const MAGIC: [u8; 5] = *b"SUBQR";

const VERSION: u16 = 6;

/// Header length in bytes.
const HEADER_LEN: usize = 15;

/// Refuse a payload claiming more than this, so a tampered length cannot make
/// the loader allocate wildly. One entry is well under a kilobyte.
const MAX_PAYLOAD_LEN: u64 = 64 * 1024 * 1024;

mod bound_query_wire {
    use super::{PgVersion, Postgres, String, Vec};
    use crate::backend::Backend;
    use crate::backend::Value;
    use serde::ser::{Error as _, SerializeSeq};
    use serde::{Deserialize, Serialize};

    #[derive(Deserialize)]
    #[serde(bound = "")]
    enum Bind<V: PgVersion + 'static> {
        Missing,
        Null,
        Bool(<Postgres<V> as Backend>::Bool),
        Int(<Postgres<V> as Backend>::Int),
        Float(<Postgres<V> as Backend>::Float),
        String(<Postgres<V> as Backend>::String),
        Bytes(<Postgres<V> as Backend>::Bytes),
        Uuid(<Postgres<V> as Backend>::Uuid),
        Timestamp(<Postgres<V> as Backend>::Timestamp),
        TimestampTz(<Postgres<V> as Backend>::TimestampTz),
        Date(<Postgres<V> as Backend>::Date),
        Time(<Postgres<V> as Backend>::Time),
        Decimal(Vec<u8>),
        Json(Vec<u8>),
        Jsonb(Vec<u8>),
        Custom(<<Postgres<V> as Backend>::Custom as crate::backend::CustomScalars>::Value),
        Interval(crate::backend::Interval),
    }

    impl<V: PgVersion + 'static> Bind<V> {
        fn into_value(self) -> Result<Value<Postgres<V>>, serde_json::Error> {
            Ok(match self {
                Self::Missing => Value::Missing,
                Self::Null => Value::Null,
                Self::Bool(value) => Value::Bool(value),
                Self::Int(value) => Value::Int(value),
                Self::Float(value) => Value::Float(value),
                Self::String(value) => Value::String(value),
                Self::Bytes(value) => Value::Bytes(value),
                Self::Uuid(value) => Value::Uuid(value),
                Self::Timestamp(value) => Value::Timestamp(value),
                Self::TimestampTz(value) => Value::TimestampTz(value),
                Self::Date(value) => Value::Date(value),
                Self::Time(value) => Value::Time(value),
                Self::Decimal(bytes) => Value::Decimal(serde_json::from_slice(&bytes)?),
                Self::Json(bytes) => Value::Json(serde_json::from_slice(&bytes)?),
                Self::Jsonb(bytes) => Value::Jsonb(serde_json::from_slice(&bytes)?),
                Self::Custom(value) => Value::Custom(value),
                Self::Interval(value) => Value::Interval(value),
            })
        }
    }

    struct BindRef<'a, V: PgVersion + 'static>(&'a Value<Postgres<V>>);

    impl<V: PgVersion + 'static> Serialize for BindRef<'_, V> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            match self.0 {
                Value::Missing => serializer.serialize_unit_variant("Bind", 0, "Missing"),
                Value::Null => serializer.serialize_unit_variant("Bind", 1, "Null"),
                Value::Bool(value) => {
                    serializer.serialize_newtype_variant("Bind", 2, "Bool", value)
                }
                Value::Int(value) => serializer.serialize_newtype_variant("Bind", 3, "Int", value),
                Value::Float(value) => {
                    serializer.serialize_newtype_variant("Bind", 4, "Float", value)
                }
                Value::String(value) => {
                    serializer.serialize_newtype_variant("Bind", 5, "String", value)
                }
                Value::Bytes(value) => {
                    serializer.serialize_newtype_variant("Bind", 6, "Bytes", value)
                }
                Value::Uuid(value) => {
                    serializer.serialize_newtype_variant("Bind", 7, "Uuid", value)
                }
                Value::Timestamp(value) => {
                    serializer.serialize_newtype_variant("Bind", 8, "Timestamp", value)
                }
                Value::TimestampTz(value) => {
                    serializer.serialize_newtype_variant("Bind", 9, "TimestampTz", value)
                }
                Value::Date(value) => {
                    serializer.serialize_newtype_variant("Bind", 10, "Date", value)
                }
                Value::Time(value) => {
                    serializer.serialize_newtype_variant("Bind", 11, "Time", value)
                }
                Value::Decimal(value) => serializer.serialize_newtype_variant(
                    "Bind",
                    12,
                    "Decimal",
                    &serde_json::to_vec(value).map_err(S::Error::custom)?,
                ),
                Value::Json(value) => serializer.serialize_newtype_variant(
                    "Bind",
                    13,
                    "Json",
                    &serde_json::to_vec(value).map_err(S::Error::custom)?,
                ),
                Value::Jsonb(value) => serializer.serialize_newtype_variant(
                    "Bind",
                    14,
                    "Jsonb",
                    &serde_json::to_vec(value).map_err(S::Error::custom)?,
                ),
                Value::Custom(value) => {
                    serializer.serialize_newtype_variant("Bind", 15, "Custom", value)
                }
                Value::Interval(value) => {
                    serializer.serialize_newtype_variant("Bind", 16, "Interval", value)
                }
            }
        }
    }

    struct BindsRef<'a, V: PgVersion + 'static>(&'a [Value<Postgres<V>>]);

    impl<V: PgVersion + 'static> Serialize for BindsRef<'_, V> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
            for bind in self.0 {
                sequence.serialize_element(&BindRef(bind))?;
            }
            sequence.end()
        }
    }

    #[derive(Serialize)]
    #[serde(bound = "")]
    struct QueryRef<'a, V: PgVersion + 'static> {
        sql: &'a str,
        binds: BindsRef<'a, V>,
    }

    #[derive(Deserialize)]
    #[serde(bound = "")]
    struct Query<V: PgVersion + 'static> {
        sql: String,
        binds: Vec<Bind<V>>,
    }

    pub fn serialize<V: PgVersion + 'static, S: serde::Serializer>(
        query: &crate::reexec::BoundQuery<V>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        QueryRef {
            sql: query.sql(),
            binds: BindsRef(query.binds()),
        }
        .serialize(serializer)
    }

    pub fn deserialize<'de, V: PgVersion + 'static, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<crate::reexec::BoundQuery<V>, D::Error> {
        let query = Query::<V>::deserialize(deserializer)?;
        let binds = query
            .binds
            .into_iter()
            .map(Bind::into_value)
            .collect::<Result<Vec<_>, _>>()
            .map_err(serde::de::Error::custom)?;
        Ok(crate::reexec::BoundQuery::new(query.sql, binds))
    }
}

/// One stored re-read answer.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct ReadEntry<I: IdTypes, V: PgVersion + 'static> {
    /// Identity it had, and keeps: a caller holds this id.
    pub subscription_id: SubscriptionId,
    /// Consumer that registered it.
    pub consumer_id: I::ConsumerId,
    /// Durable, or bound to a session.
    pub scope: crate::SubscriptionScope<I>,
    /// Original query used to rebuild the plan.
    #[serde(with = "bound_query_wire")]
    pub source_query: crate::reexec::BoundQuery<V>,
    /// Tables it reads, each with the fingerprint it was saved under.
    pub tables: Vec<(TableId, ShardFingerprintEnvelope)>,
    /// The tier it had when saved.
    pub tier: ReadTier,
    /// Whether each database read runs under the individual consumer's
    /// database identity.
    pub database_reads_per_consumer: bool,
}

impl<I: IdTypes, V: PgVersion + 'static> Clone for ReadEntry<I, V> {
    fn clone(&self) -> Self {
        Self {
            subscription_id: self.subscription_id,
            consumer_id: self.consumer_id,
            scope: self.scope,
            source_query: self.source_query.clone(),
            tables: self.tables.clone(),
            tier: self.tier,
            database_reads_per_consumer: self.database_reads_per_consumer,
        }
    }
}

/// One stored answer the engine maintains itself.
///
/// Its predicate lives in the table's shard, which holds a `WHERE`
/// expression rather than a statement. The statement is here, because a
/// stream that cannot answer the filter falls back to reading it.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct InProcessEntry<I: IdTypes, V: PgVersion + 'static> {
    /// Identity it had, and keeps.
    pub subscription_id: SubscriptionId,
    /// Consumer that registered it.
    pub consumer_id: I::ConsumerId,
    /// Durable, or bound to a session.
    pub scope: crate::SubscriptionScope<I>,
    /// The statement it was registered with.
    #[serde(with = "bound_query_wire")]
    pub source_query: crate::reexec::BoundQuery<V>,
    /// Whether each database read runs under the individual consumer's
    /// database identity.
    pub database_reads_per_consumer: bool,
}

impl<I: IdTypes, V: PgVersion + 'static> Clone for InProcessEntry<I, V> {
    fn clone(&self) -> Self {
        Self {
            subscription_id: self.subscription_id,
            consumer_id: self.consumer_id,
            scope: self.scope,
            source_query: self.source_query.clone(),
            database_reads_per_consumer: self.database_reads_per_consumer,
        }
    }
}

/// Everything the file holds.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct ReadsPayload<I: IdTypes, V: PgVersion + 'static> {
    /// One per re-read answer.
    pub entries: Vec<ReadEntry<I, V>>,
    /// One per answer the engine maintains itself.
    pub in_process: Vec<InProcessEntry<I, V>>,
    /// When the file was written, milliseconds since the Unix epoch.
    pub created_at_unix_ms: u64,
}

/// Encode `payload` into the file's bytes.
pub fn serialize<I: IdTypes, V: PgVersion + 'static>(
    payload: &ReadsPayload<I, V>,
) -> Result<Vec<u8>, StorageError> {
    let body = crate::persistence::codec::serialize(payload)
        .map_err(|e| StorageError::Codec(alloc::format!("reads serialize failed: {e}")))?;
    let mut bytes = Vec::with_capacity(HEADER_LEN + body.len());
    bytes.extend_from_slice(&MAGIC);
    bytes.extend_from_slice(&VERSION.to_be_bytes());
    #[allow(clippy::cast_possible_truncation)]
    bytes.extend_from_slice(&(payload.entries.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&(body.len() as u64).to_le_bytes()[..4]);
    bytes.extend_from_slice(&body);
    Ok(bytes)
}

/// Decode a file written by [`serialize`].
///
/// Refuses a wrong magic, a version this build does not write, a truncated
/// body, and a length past this module's own ceiling.
pub fn deserialize<I: IdTypes, V: PgVersion + 'static>(
    bytes: &[u8],
) -> Result<ReadsPayload<I, V>, StorageError> {
    if bytes.len() < HEADER_LEN {
        return Err(StorageError::Corrupt(String::from(
            "reads file shorter than its header",
        )));
    }
    if bytes[..5] != MAGIC {
        return Err(StorageError::Corrupt(String::from(
            "reads file has the wrong magic",
        )));
    }
    let version = u16::from_be_bytes([bytes[5], bytes[6]]);
    if version != VERSION {
        return Err(StorageError::Corrupt(alloc::format!(
            "reads file version {version}, this build writes {VERSION}"
        )));
    }
    let body_len = u64::from(u32::from_le_bytes([
        bytes[11], bytes[12], bytes[13], bytes[14],
    ]));
    if body_len > MAX_PAYLOAD_LEN {
        return Err(StorageError::Corrupt(alloc::format!(
            "reads file claims {body_len} bytes of payload"
        )));
    }
    let body = bytes
        .get(HEADER_LEN..)
        .filter(|rest| rest.len() as u64 == body_len)
        .ok_or_else(|| {
            StorageError::Corrupt(String::from("reads file payload length does not match"))
        })?;
    crate::persistence::codec::deserialize(body)
        .map_err(|e| StorageError::Codec(alloc::format!("reads deserialize failed: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{Pg18, Postgres, Value};
    use crate::DefaultIds;
    use proptest::prelude::*;
    use sql_values::postgres::{
        parse_timestamp, PgDate, PgJsonb, PgTime, PgTimestamp, PgTimestampTz, PgUuid,
    };

    fn payload() -> ReadsPayload<DefaultIds, Pg18> {
        payload_with_binds(alloc::vec![Value::Float(5.0)])
    }

    fn payload_with_binds(binds: Vec<Value<Postgres>>) -> ReadsPayload<DefaultIds, Pg18> {
        ReadsPayload {
            in_process: alloc::vec![InProcessEntry::<DefaultIds, Pg18> {
                subscription_id: 8,
                consumer_id: 4,
                scope: crate::SubscriptionScope::Durable,
                source_query: crate::reexec::BoundQuery::new(
                    String::from("SELECT COUNT(*) FROM orders"),
                    Vec::new(),
                ),
                database_reads_per_consumer: true,
            }],
            entries: alloc::vec![ReadEntry::<DefaultIds, Pg18> {
                subscription_id: 7,
                consumer_id: 3,
                scope: crate::SubscriptionScope::Durable,
                source_query: crate::reexec::BoundQuery::new(
                    String::from("SELECT MIN(price) FROM orders"),
                    binds,
                ),
                tables: alloc::vec![(
                    1,
                    ShardFingerprintEnvelope {
                        algorithm_id: 1,
                        canonicalization_version: 1,
                        profile_id: 1,
                        digest128: [9u8; 16],
                    },
                )],
                tier: ReadTier::Scalar,
                database_reads_per_consumer: true,
            }],
            created_at_unix_ms: 42,
        }
    }

    fn payloads_equal(
        left: &ReadsPayload<DefaultIds, Pg18>,
        right: &ReadsPayload<DefaultIds, Pg18>,
    ) -> bool {
        left.created_at_unix_ms == right.created_at_unix_ms
            && left.entries.len() == right.entries.len()
            && left
                .entries
                .iter()
                .zip(&right.entries)
                .all(|(left, right)| {
                    left.subscription_id == right.subscription_id
                        && left.consumer_id == right.consumer_id
                        && left.scope == right.scope
                        && left.source_query == right.source_query
                        && left.tables == right.tables
                        && left.tier == right.tier
                        && left.database_reads_per_consumer == right.database_reads_per_consumer
                })
            && left.in_process.len() == right.in_process.len()
            && left
                .in_process
                .iter()
                .zip(&right.in_process)
                .all(|(left, right)| {
                    left.subscription_id == right.subscription_id
                        && left.consumer_id == right.consumer_id
                        && left.scope == right.scope
                        && left.source_query == right.source_query
                        && left.database_reads_per_consumer == right.database_reads_per_consumer
                })
    }

    fn arb_date() -> BoxedStrategy<PgDate> {
        (1970i32..=2100, 1u8..=12, 1u8..=28)
            .prop_map(|(year, month, day)| PgDate::from_ymd(year, month, day).expect("valid date"))
            .boxed()
    }

    fn arb_time() -> BoxedStrategy<PgTime> {
        (0u8..24, 0u8..60, 0u8..60, 0u32..1_000_000)
            .prop_map(|(hour, minute, second, microsecond)| {
                PgTime::from_hms_micro(hour, minute, second, microsecond).expect("valid time")
            })
            .boxed()
    }

    fn arb_timestamp() -> BoxedStrategy<PgTimestamp> {
        (arb_date(), arb_time())
            .prop_map(|(date, time)| PgTimestamp::new(date, time).expect("valid timestamp"))
            .boxed()
    }

    fn arb_jsonb() -> BoxedStrategy<PgJsonb> {
        arb_json()
            .prop_map(|document| PgJsonb::parse(&document.to_string()).expect("valid jsonb"))
            .boxed()
    }

    fn arb_json() -> BoxedStrategy<serde_json::Value> {
        let leaf = prop_oneof![
            Just(serde_json::Value::Null),
            any::<bool>().prop_map(serde_json::Value::Bool),
            (-1_000i64..=1_000).prop_map(|value| serde_json::Value::Number(value.into())),
            "[a-zA-Z0-9 _-]{0,16}".prop_map(serde_json::Value::String),
        ];

        leaf.prop_recursive(3, 32, 4, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..=4).prop_map(serde_json::Value::Array),
                proptest::collection::btree_map("[a-z]{1,6}", inner, 0..=4)
                    .prop_map(|entries| serde_json::Value::Object(entries.into_iter().collect())),
            ]
        })
        .boxed()
    }

    fn arb_bind() -> BoxedStrategy<Value<Postgres>> {
        prop_oneof![
            Just(Value::Missing),
            Just(Value::Null),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(Value::Int),
            (-10_000i32..=10_000).prop_map(|value| Value::Float(f64::from(value) / 10.0)),
            "[a-zA-Z0-9 _-]{0,16}".prop_map(Value::String),
            proptest::collection::vec(any::<u8>(), 0..=16).prop_map(Value::Bytes),
            any::<[u8; 16]>().prop_map(|bytes| Value::Uuid(PgUuid::from(bytes))),
            arb_timestamp().prop_map(Value::Timestamp),
            arb_timestamp().prop_map(|value| {
                Value::TimestampTz(
                    PgTimestampTz::from_pg_micros(value.pg_micros()).expect("valid timestamptz"),
                )
            }),
            arb_date().prop_map(Value::Date),
            arb_time().prop_map(Value::Time),
            any::<i64>()
                .prop_map(|value| { Value::Decimal(sql_values::postgres::PgNumeric::from(value)) }),
            arb_json().prop_map(Value::Json),
            arb_jsonb().prop_map(Value::Jsonb),
            any::<(i32, i32, i64)>().prop_map(|(months, days, microseconds)| {
                Value::Interval(crate::backend::Interval::from(
                    sql_values::postgres::PgInterval {
                        months,
                        days,
                        microseconds,
                    },
                ))
            }),
        ]
        .boxed()
    }

    fn every_builtin_bind() -> Vec<Value<Postgres>> {
        let timestamp = parse_timestamp("2026-01-02 03:04:05.678901").expect("valid timestamp");
        alloc::vec![
            Value::Missing,
            Value::Null,
            Value::Bool(true),
            Value::Int(-42),
            Value::Float(-12.5),
            Value::String(String::from("fixed string")),
            Value::Bytes(alloc::vec![0, 1, 127, 255]),
            Value::Uuid(PgUuid::parse("550e8400-e29b-41d4-a716-446655440000").expect("valid UUID"),),
            Value::Timestamp(timestamp),
            Value::TimestampTz(
                PgTimestampTz::from_pg_micros(timestamp.pg_micros()).expect("valid timestamptz"),
            ),
            Value::Date(timestamp.date()),
            Value::Time(timestamp.time().expect("a finite timestamp has a time")),
            Value::Decimal(
                sql_values::postgres::PgNumeric::parse("1234.5678").expect("valid decimal"),
            ),
            Value::Json(serde_json::json!({"bind": [1, true, null]})),
            Value::Jsonb(PgJsonb::parse(r#"{"bindb": {"nested": "value"}}"#).expect("valid jsonb"),),
            Value::Interval(
                crate::backend::Interval::parse("1 year 2 mons -3 days +04:05:06.789")
                    .expect("valid interval"),
            ),
        ]
    }

    #[test]
    fn every_builtin_bind_round_trips() {
        let original = payload_with_binds(every_builtin_bind());
        let encoded = serialize(&original).expect("serialize");
        let decoded: ReadsPayload<DefaultIds, Pg18> = deserialize(&encoded).expect("deserialize");

        assert!(payloads_equal(&decoded, &original), "{decoded:?}");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn reads_payload_round_trips_arbitrary_bind_vectors(
            binds in proptest::collection::vec(arb_bind(), 0..=8),
        ) {
            let original = payload_with_binds(binds);
            let encoded = serialize(&original).expect("serialize");
            let decoded: ReadsPayload<DefaultIds, Pg18> =
                deserialize(&encoded).expect("deserialize");

            prop_assert!(payloads_equal(&decoded, &original), "{decoded:?}");
        }
    }

    #[test]
    fn a_written_file_reads_back_the_same() {
        let bytes = serialize(&payload()).expect("serialize");
        let back: ReadsPayload<DefaultIds, Pg18> = deserialize(&bytes).expect("deserialize");
        assert_eq!(back.entries.len(), 1);
        assert_eq!(back.entries[0].subscription_id, 7);
        assert_eq!(back.entries[0].tier, ReadTier::Scalar);
        assert_eq!(
            back.entries[0].source_query.sql(),
            "SELECT MIN(price) FROM orders"
        );
        assert_eq!(back.entries[0].source_query.binds(), &[Value::Float(5.0)]);
        assert_eq!(back.created_at_unix_ms, 42);
    }

    #[test]
    fn a_file_from_another_format_is_refused() {
        let mut bytes = serialize(&payload()).expect("serialize");
        bytes[5..7].copy_from_slice(&99u16.to_be_bytes());
        let refused = deserialize::<DefaultIds, Pg18>(&bytes).expect_err("version is checked");
        assert!(
            alloc::format!("{refused}").contains("version 99"),
            "the refusal names the version it found, got {refused}"
        );
    }

    /// The in-process entry as an old writer held it, without the read-mode
    /// field.
    #[derive(Debug, Serialize)]
    #[serde(bound = "")]
    struct InProcessEntryWithoutReadMode<I: IdTypes, V: PgVersion + 'static> {
        subscription_id: SubscriptionId,
        consumer_id: I::ConsumerId,
        scope: crate::SubscriptionScope<I>,
        #[serde(with = "bound_query_wire")]
        source_query: crate::reexec::BoundQuery<V>,
    }

    /// A payload an old writer stored, holding the old entry.
    #[derive(Debug, Serialize)]
    #[serde(bound = "")]
    struct ReadsPayloadWithoutReadMode<I: IdTypes, V: PgVersion + 'static> {
        entries: Vec<ReadEntry<I, V>>,
        in_process: Vec<InProcessEntryWithoutReadMode<I, V>>,
        created_at_unix_ms: u64,
    }

    /// An in-process entry written before the read-mode field existed is
    /// refused with the versions named, as the file's version check refuses
    /// every older file.
    #[test]
    fn an_entry_written_before_the_read_mode_field_is_refused() {
        let old = ReadsPayloadWithoutReadMode::<DefaultIds, Pg18> {
            entries: Vec::new(),
            in_process: alloc::vec![InProcessEntryWithoutReadMode::<DefaultIds, Pg18> {
                subscription_id: 8,
                consumer_id: 4,
                scope: crate::SubscriptionScope::Durable,
                source_query: crate::reexec::BoundQuery::new(
                    String::from("SELECT COUNT(*) FROM orders"),
                    Vec::new(),
                ),
            }],
            created_at_unix_ms: 42,
        };
        let body = crate::persistence::codec::serialize(&old).expect("serialize");
        let len = u32::try_from(body.len()).expect("the test body is small");
        let mut bytes = Vec::with_capacity(HEADER_LEN + body.len());
        bytes.extend_from_slice(&MAGIC);
        // The version the file carried before the field, one under this
        // build's.
        bytes.extend_from_slice(&5u16.to_be_bytes());
        bytes.extend_from_slice(&0u32.to_le_bytes());
        bytes.extend_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(&body);
        let refused = deserialize::<DefaultIds, Pg18>(&bytes).expect_err("the version is checked");
        let message = alloc::format!("{refused}");
        assert!(
            message.contains("version 5"),
            "the refusal names the version it found, got {message}"
        );
        assert!(
            message.contains("writes 6"),
            "the refusal names the version this build writes, got {message}"
        );
    }

    #[test]
    fn a_truncated_file_is_refused() {
        let bytes = serialize(&payload()).expect("serialize");
        let refused = deserialize::<DefaultIds, Pg18>(&bytes[..bytes.len() - 3])
            .expect_err("length is checked");
        assert!(alloc::format!("{refused}").contains("length"), "{refused}");
    }

    /// The header check refuses one byte short and admits exactly enough.
    ///
    /// Both sides matter: refusing a file that is exactly a header long
    /// would reject a store holding no answers, and admitting one byte
    /// less would index past the end while reading the length.
    #[test]
    fn the_header_boundary_is_the_header_length() {
        let bytes = serialize(&payload()).expect("serialize");

        let short = deserialize::<DefaultIds, Pg18>(&bytes[..HEADER_LEN - 1])
            .expect_err("a byte short of a header is not a file");
        assert!(
            alloc::format!("{short}").contains("shorter than its header"),
            "{short}"
        );

        let header_only = deserialize::<DefaultIds, Pg18>(&bytes[..HEADER_LEN])
            .expect_err("a header claiming a body it does not carry");
        assert!(
            !alloc::format!("{header_only}").contains("shorter than its header"),
            "a file exactly a header long is past that check, got {header_only}"
        );
    }

    /// The payload ceiling refuses what is past it and admits what is on it.
    #[test]
    fn the_payload_ceiling_is_the_ceiling_itself() {
        let mut bytes = serialize(&payload()).expect("serialize");

        #[allow(clippy::cast_possible_truncation)]
        let write_len = |bytes: &mut [u8], len: u64| {
            bytes[11..15].copy_from_slice(&(len as u32).to_le_bytes());
        };

        // The ceiling does not fit in the header's four bytes, so the
        // check above it is reached with the largest length that does.
        write_len(&mut bytes, u64::from(u32::MAX));
        let over = deserialize::<DefaultIds, Pg18>(&bytes)
            .expect_err("a claim past the ceiling is refused");
        assert!(alloc::format!("{over}").contains("claims"), "{over}");

        write_len(&mut bytes, MAX_PAYLOAD_LEN);
        let on_it = deserialize::<DefaultIds, Pg18>(&bytes)
            .expect_err("the body does not match that claim");
        assert!(
            !alloc::format!("{on_it}").contains("claims"),
            "a claim of exactly the ceiling is not past it, got {on_it}"
        );
    }

    /// The ceiling admits a store of ordinary size.
    ///
    /// It exists to stop a tampered length making the loader allocate
    /// wildly, so it has to sit far above what a real store weighs. A
    /// ceiling low enough to refuse one is a store that cannot reopen.
    #[test]
    fn an_ordinary_store_is_under_the_ceiling() {
        let mut big = payload();
        let entry = big.entries[0].clone();
        for id in 0..40_000 {
            let mut next = entry.clone();
            next.subscription_id = id;
            big.entries.push(next);
        }
        let bytes = serialize(&big).expect("serialize");
        // Past every ceiling a single arithmetic slip would leave behind,
        // the largest of which is a megabyte.
        assert!(
            bytes.len() > 2 * 1024 * 1024,
            "the fixture has to outweigh a shrunken ceiling to test one, got {}",
            bytes.len()
        );
        let back = deserialize::<DefaultIds, Pg18>(&bytes).expect("a real store reopens");
        assert_eq!(back.entries.len(), big.entries.len());
    }
}
