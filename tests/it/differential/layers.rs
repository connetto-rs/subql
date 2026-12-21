//! Two layers, and why one of them cannot be the only one.
//!
//! Every test in Parts II and III, and both phases of this harness so
//! far, hands subql a [`TestEvent`]: a change event constructed in Rust.
//! That exercises the compiler and the VM, which is most of what those
//! parts corrected, and it bypasses the wire decoders entirely. Two of
//! the worst defects in the series live exactly where a constructed
//! event cannot reach:
//!
//! ```text
//! commit    defect                              why a TestEvent misses it
//! d4e07bc   a cell the event did not carry      a constructed row always
//!           reported a subscription unnotified  carries every cell
//! 9a59536   a float decoded at the wrong width  the decoder is what picks
//!                                               the width
//! ```
//!
//! So there are two layers. The outer one drives real DML against a real
//! server, reads the change event off the replication slot, and feeds
//! *that* event to the engine: it is the only layer that covers wire
//! decoding, unchanged TOAST and the [`CellPresence::Missing`] path. The
//! inner one is the constructed event, fast enough for thousands of
//! generated cases, and never the only layer.
//! [`inner_layer_cannot_stand_alone`](tests::inner_layer_cannot_stand_alone)
//! pins that rule against a real stream rather than leaving it as a
//! comment.
//!
//! # Three assertions, not one
//!
//! An end-to-end comparison that only asks "did subql notify" cannot
//! tell a decode bug from a comparison bug from a fold bug, and Part II
//! and Part III together prove all three families exist. So each case
//! asks three separate questions of the same event:
//!
//! ```text
//! assertion         what it defends            defect it would have caught
//! decoded cell      the wire decoders          9a59536, d4e07bc
//! dispatch verdict  the comparison semantics   537ea04 .. 7e80b5a
//! folded aggregate  the fold arithmetic        c87c343 .. bfbd7dc
//! ```
//!
//! The aggregate is compared against the engine's own `SUM`, which is
//! the same rule Phase D1b had to correct: a sum answers in the type the
//! engine sums into.
#![allow(clippy::unwrap_used)]

use bigdecimal::BigDecimal;
#[cfg(feature = "pg-streaming")]
use diesel::{sql_query, RunQueryDsl};
use sql_traits::structs::ParserDB;
use subql::backend::{CdcEvent, CellPresence, RowKind, Value};
use subql::backend::{PgVersion, Postgres};
use subql::compiler::Tri;
use subql::{
    catalog_helpers, AggValue, AggregateSeedInstall, DefaultIds, Install, NumericValue,
    SubscriptionEngine, SubscriptionRequest, Tier,
};

use super::oracle::{OracleCase, OracleVerdict};

/// What subql answered for one case, read from one event.
///
/// Every field is an answer to a different question, so a divergence
/// names the layer it came from instead of just failing.
#[derive(Debug)]
pub struct Answers<V: PgVersion + 'static> {
    /// What the event says about each column, by name, in schema order.
    pub cells: Vec<(String, CellPresence)>,
    /// The integer column's decoded value, which is the one carrier that
    /// compares exactly against what the server returns without any
    /// formatting in between.
    pub wide: Option<Value<Postgres<V>>>,
    /// Whether the predicate selected the row.
    pub dispatch: Option<bool>,
    /// What the aggregate folded to, or why it did not.
    pub folded: Folded,
}

/// What came of feeding the event to an aggregate subscription.
///
/// Three outcomes rather than an `Option`, because "not served in
/// process" is a legitimate skip and "served, seeded, and the event
/// moved nothing" is a divergence: the row the event describes is in the
/// table, so the aggregate over it has an answer. Folding those two into
/// one `None` is how the defect `f0148c9` pinned went unnoticed, where a
/// served aggregate reported its seed forever.
#[derive(Debug, PartialEq)]
pub enum Folded {
    /// Routed to a database read, so there is no in-process value.
    NotServed,
    /// Served, and the event folded to this.
    Value(AggValue),
    /// Served and seeded, and the event produced no update at all.
    NoUpdate,
}

/// Ask subql all three questions about one event.
///
/// `catalog_ddl` is the schema as text, `predicate` and `aggregate` are
/// the two subscriptions, and `event` is the event under test, which is
/// the whole point of the parameter: the same function answers for a
/// streamed event and for a constructed one, so the two layers differ in
/// exactly one thing.
pub fn answers_for<E>(
    catalog_ddl: &str,
    predicate: &str,
    aggregate: &str,
    event: &E,
) -> Answers<E::Version>
where
    E: CdcEvent,
{
    let database = ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, catalog_ddl)
        .expect("the catalog DDL parses");
    let table = catalog_helpers::table_id::<Postgres, _>(&database, "t")
        .expect("the table is in the catalog");

    let mut cells = Vec::new();
    let mut wide = None;
    let arity = catalog_helpers::table_arity(&database, table).expect("the table has an arity");
    for ordinal in 0..arity {
        let column = subql::ColumnId::from(u16::try_from(ordinal).expect("arity fits a u16"));
        let name = catalog_helpers::column_name::<E::Version, _>(&database, table, column)
            .expect("a column in range has a name");
        cells.push((
            name.clone(),
            event.presence_at(&database, RowKind::New, column),
        ));
        if name == "wide" {
            wide = event.value_at(&database, RowKind::New, column).ok();
        }
    }

    let dispatch = {
        let mut engine: SubscriptionEngine<E, DefaultIds, ParserDB> = SubscriptionEngine::new(
            ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, catalog_ddl)
                .expect("parses"),
        );
        engine
            .register(SubscriptionRequest::new(
                1u64,
                format!("SELECT * FROM t WHERE {predicate}"),
            ))
            .ok()
            .filter(|registered| registered.not_served_because.is_none())
            .and_then(|_| engine.consumers(event).ok())
            .map(|notifications| !notifications.inserted().is_empty())
    };

    let folded = {
        let mut engine: SubscriptionEngine<E, DefaultIds, ParserDB> = SubscriptionEngine::new(
            ParserDB::parse(&sqlparser::dialect::PostgreSqlDialect {}, catalog_ddl)
                .expect("parses"),
        );
        let registered = engine
            .register(SubscriptionRequest::new(2u64, aggregate))
            .expect("the aggregate registers");
        if registered.not_served_because.is_some() || !matches!(registered.tier, Tier::InProcess(_))
        {
            Folded::NotServed
        } else {
            // Seeded with one empty group, so every number the
            // comparison sees came from folding this event rather than
            // from the seed, and the seed's position is behind the
            // event's so maintenance does not skip it as already
            // counted.
            Install::install(
                &mut engine,
                registered.subscription_id,
                AggregateSeedInstall::<E::Version, E::Checkpoint> {
                    rows: vec![Vec::new()],
                    fence: None,
                },
            )
            .expect("the empty seed lands");
            engine
                .aggregate_updates(event)
                .expect("the event folds")
                .updates
                .first()
                .and_then(subql::AggregateValueUpdate::folded_value)
                .map_or(Folded::NoUpdate, Folded::Value)
        }
    };

    Answers {
        cells,
        wide,
        dispatch,
        folded,
    }
}

#[cfg(feature = "pg-streaming")]
/// A nullable `bigint` read back from the server.
#[derive(diesel::QueryableByName)]
struct NullableInt {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::BigInt>)]
    value: Option<i64>,
}

#[cfg(feature = "pg-streaming")]
/// A nullable boolean read back from the server.
#[derive(diesel::QueryableByName)]
struct NullableFlag {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Bool>)]
    value: Option<bool>,
}

#[cfg(feature = "pg-streaming")]
/// A nullable `numeric`, which is what PostgreSQL answers for a sum over
/// a `bigint` column: measured, `pg_typeof(SUM(wide))` is `numeric`, and
/// that is the type Phase D1b had to make subql sum into.
#[derive(diesel::QueryableByName)]
struct NullableNumeric {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Numeric>)]
    value: Option<BigDecimal>,
}

/// What the server itself says about the row the event described.
///
/// Read back from the table rather than assumed from the statement that
/// wrote it, because the question is what the engine holds and not what
/// the test meant to write.
pub struct ServerRow {
    /// Which columns hold SQL `NULL`, by name.
    pub nulls: Vec<(String, bool)>,
    pub wide: Option<i64>,
    /// The engine's own sum, in the type the engine sums into. Read as
    /// `numeric` rather than cast to an integer, because the cast would
    /// hide precisely the type question Phase D1b was about.
    pub sum_wide: Option<BigDecimal>,
}

// Reading a row back needs a live connection, which only the streaming
// feature brings in. The struct itself stays: `assert_agrees` compares
// against one however it was built.
#[cfg(feature = "pg-streaming")]
impl ServerRow {
    /// Read it off a live PostgreSQL connection.
    ///
    /// Every column comes back in its own declared type, with no cast in
    /// the SQL: a cast is the server answering about a converted value,
    /// and the whole point is what it answers about the real one.
    pub fn read_pg(connection: &mut diesel::PgConnection, columns: &[&str]) -> Self {
        let mut nulls = Vec::new();
        for column in columns {
            let row = sql_query(format!("SELECT {column} IS NULL AS value FROM t"))
                .get_result::<NullableFlag>(connection)
                .expect("the server reads the column back");
            nulls.push(((*column).to_string(), row.value == Some(true)));
        }
        let wide = sql_query("SELECT wide AS value FROM t")
            .get_result::<NullableInt>(connection)
            .expect("the server reads `wide` back")
            .value;
        let sum_wide = sql_query("SELECT SUM(wide) AS value FROM t")
            .get_result::<NullableNumeric>(connection)
            .expect("the server sums `wide`")
            .value;
        Self {
            nulls,
            wide,
            sum_wide,
        }
    }
}

/// Compare one layer's answers against the server's, and say which
/// question diverged.
///
/// A refusal is not compared: when the engine raised there is no answer
/// to hold subql to, which is the distinction Phase E1 built
/// [`OracleVerdict`] to keep.
pub fn assert_agrees<V: PgVersion + 'static>(
    answers: &Answers<V>,
    server: &ServerRow,
    verdict: &OracleVerdict,
    case: &OracleCase<'_>,
) where
    i64: From<i64>,
{
    for (name, null) in &server.nulls {
        let presence = answers
            .cells
            .iter()
            .find(|(column, _)| column == name)
            .map_or_else(
                || panic!("the event has no cell for `{name}`"),
                |(_, presence)| *presence,
            );
        let expected = if *null {
            CellPresence::Null
        } else {
            CellPresence::Present
        };
        assert_eq!(
            presence, expected,
            "the decoded cell for `{name}` disagrees with the server: an INSERT under \
             REPLICA IDENTITY FULL carries every column, so `Missing` here is the defect \
             d4e07bc corrected and `Null` for a value is a decode bug"
        );
    }

    match (&answers.wide, server.wide) {
        (Some(Value::Int(decoded)), Some(read)) => assert_eq!(
            *decoded, read,
            "`wide` decoded off the wire is not the integer the server holds"
        ),
        (Some(Value::Null), None) => {}
        (decoded, read) => panic!("`wide` decoded as {decoded:?} where the server holds {read:?}"),
    }

    if let (Some(dispatch), Some(answered)) = (answers.dispatch, verdict.answered()) {
        assert_eq!(
            dispatch,
            answered == Tri::True,
            "subql {} the row for `{}` where the engine answered {answered:?}: only TRUE \
             selects a row, and NULL is not TRUE",
            if dispatch {
                "selected"
            } else {
                "did not select"
            },
            case.predicate
        );
    }

    match &answers.folded {
        Folded::NotServed => {}
        Folded::NoUpdate => panic!(
            "`SUM(wide)` is served and seeded empty, and the event moved it nowhere, while \
             the engine answers {:?} over the same row",
            server.sum_wide
        ),
        Folded::Value(AggValue::Sum(total)) => {
            // The variant is part of the answer, not packaging. PostgreSQL
            // sums a `bigint` into `numeric`, measured, so a sum that came
            // back as a machine integer would be the exact type
            // divergence Phase D1b corrected even when the digits agree.
            let actual = match total {
                Some(NumericValue::Decimal(value)) => Some(value.clone()),
                None => None,
                other => panic!(
                    "`SUM(wide)` over a BIGINT column folded to {other:?}, where the engine \
                     answers in `numeric`"
                ),
            };
            match (&actual, &server.sum_wide) {
                (Some(folded), Some(engine)) => assert_eq!(
                    folded.normalized(),
                    engine.normalized(),
                    "the folded sum disagrees with the engine's own SUM(wide)"
                ),
                (folded, engine) => assert_eq!(
                    folded.is_some(),
                    engine.is_some(),
                    "the folded sum is {folded:?} where the engine answers {engine:?}"
                ),
            }
        }
        Folded::Value(other) => panic!("`SUM(wide)` folded to {other:?}, which is not a sum"),
    }
}

/// The outer layer, which only exists when the streaming source is
/// compiled in.
///
/// `pg-streaming` is what brings [`PgStreamingCdcSource`] into the build,
/// and without it there is no replication slot to read: the inner-layer
/// tests above still run, which is exactly the asymmetry
/// [`inner_layer_cannot_stand_alone`] is about.
#[cfg(all(test, feature = "pg-streaming"))]
mod streamed_tests {
    use super::{answers_for, assert_agrees, Folded, ServerRow};
    use crate::common;
    use crate::differential::oracle::OracleCase;
    use diesel::{sql_query, RunQueryDsl};
    use sql_traits::structs::ParserDB;
    use sqlparser::dialect::PostgreSqlDialect;
    use subql::backend::{CdcEvent as _, CellPresence, Pg18, Postgres, RowKind, Value};
    use subql::testing::TestEvent;

    use subql::{catalog_helpers, CdcSource as _, PgLsn, PgStreamingCdcSource, PgStreamingConfig};

    const DDL: &str = "CREATE TABLE t (id INT PRIMARY KEY, wide BIGINT, \
                       padded CHAR(5), bulky TEXT)";
    const COLUMNS: &[&str] = &["id", "wide", "padded", "bulky"];

    fn current_thread_rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a current-thread runtime builds")
    }
    /// Stand up the table with a full replica identity and a slot, run `dml`,
    /// and return the setup connection and the change event the server streamed.
    ///
    /// Everything about this is the outer layer: the event is decoded from the
    /// wire by the same code a deployment runs, not built in the test.
    fn streamed(
        db: &common::PgDatabase,
        slot: &str,
        dml: &str,
    ) -> (diesel::PgConnection, subql::PgChangeEvent) {
        let mut setup = db.connect();
        let mut writer = db.connect();

        sql_query(DDL)
            .execute(&mut setup)
            .expect("create the table");
        sql_query("ALTER TABLE t REPLICA IDENTITY FULL")
            .execute(&mut setup)
            .expect("a full replica identity");
        let publication = format!("{slot}_pub");
        common::create_publication(&mut setup, &publication, "t");
        common::create_pgoutput_slot(&mut setup, slot);

        let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("the DDL parses");
        let url = db.url();
        let config = PgStreamingConfig::new(url, slot, &publication);

        let event = current_thread_rt().block_on(async move {
            let mut source = PgStreamingCdcSource::connect(config, catalog)
                .await
                .expect("the replication connection opens");
            sql_query(dml).execute(&mut writer).expect("the DML lands");
            loop {
                let item = tokio::time::timeout(STREAM_HANG_GUARD, source.next_item())
                    .await
                    .expect("the server streams the event")
                    .expect("the stream does not error")
                    .expect("the source is still open");
                if let Some(ev) = item.into_event() {
                    break ev;
                }
            }
        });
        (setup, event)
    }
    /// How long a replication read may take before the test gives up.
    ///
    /// A hang guard, not a latency budget. That delivery rides the wire rather
    /// than a tick is asserted in
    /// `pg_streaming_e2e::next_item_delivers_an_insert_without_waiting_for_a_tick`
    /// and nowhere else. Here the deadline exists only so a stalled slot
    /// fails instead of hanging the run. Thirty seconds is what the rest of
    /// the container suite uses for the same purpose, at
    /// `cdc_equivalence::DRAIN_HANG_GUARD` and `cdc_cross_db.rs:351`.
    ///
    /// Ten seconds was enough on this workstation and not on CI, where the
    /// job runs eight container-backed tests at once: it timed out there
    /// while passing locally, which is the signature of a deadline standing
    /// in for an assertion nobody meant to make.
    const STREAM_HANG_GUARD: core::time::Duration = core::time::Duration::from_secs(30);

    /// The folded aggregate is what the engine's own `SUM` answers over
    /// the same row.
    #[test]
    #[ignore = "requires Docker; run with --ignored"]
    fn folded_aggregate_matches_the_engine() {
        common::assert_docker_available();
        let db = common::pg_database();
        let slot = db.slot("sdr_folded");
        let (mut setup, event) = streamed(
            &db,
            &slot,
            "INSERT INTO t (id, wide, padded, bulky) VALUES (1, 9007199254740993, 'ab', 'x')",
        );
        let answers = answers_for(DDL, "wide > 0", "SELECT SUM(wide) FROM t", &event);
        assert!(
            matches!(&answers.folded, Folded::Value(_)),
            "`SUM(wide)` over a BIGINT column is served and folded in process, got {:?}",
            answers.folded
        );
        let server = ServerRow::read_pg(&mut setup, COLUMNS);
        assert_agrees(
            &answers,
            &server,
            &crate::differential::oracle::OracleVerdict::Answered(subql::compiler::Tri::True),
            &OracleCase {
                ddl: &[DDL],
                insert: "",
                predicate: "wide > 0",
            },
        );
        common::drop_slot(&mut setup, &slot);
    }
    /// Proves the inner layer is insufficient: a streamed UPDATE for an unchanged TOASTed column
    /// carries `Missing`, which a constructed event never can (`d4e07bc`).
    #[test]
    #[ignore = "requires Docker; run with --ignored"]
    fn inner_layer_cannot_stand_alone() {
        let bulky = "z".repeat(64 * 1024);
        common::assert_docker_available();
        let db = common::pg_database();
        let slot = db.slot("sdr_toast");
        let mut setup = db.connect();
        let mut writer = db.connect();

        sql_query(DDL)
            .execute(&mut setup)
            .expect("create the table");
        // SET STORAGE EXTERNAL forces out-of-line storage; repeated chars compress and stay inline otherwise
        sql_query("ALTER TABLE t ALTER COLUMN bulky SET STORAGE EXTERNAL")
            .execute(&mut setup)
            .expect("the column stores out of line, uncompressed");
        // DEFAULT identity so the server omits unchanged TOASTed columns
        sql_query("ALTER TABLE t REPLICA IDENTITY DEFAULT")
            .execute(&mut setup)
            .expect("the default replica identity");
        sql_query(format!(
            "INSERT INTO t (id, wide, padded, bulky) VALUES (1, 1, 'ab', '{bulky}')"
        ))
        .execute(&mut setup)
        .expect("the wide row lands");
        let publication = format!("{slot}_pub");
        common::create_publication(&mut setup, &publication, "t");
        common::create_pgoutput_slot(&mut setup, &slot);

        let catalog = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("the DDL parses");
        let url = db.url();
        let config = PgStreamingConfig::new(url, &slot, &publication);
        let event = current_thread_rt().block_on(async move {
            let mut source = PgStreamingCdcSource::connect(config, catalog)
                .await
                .expect("the replication connection opens");
            sql_query("UPDATE t SET wide = 2 WHERE id = 1")
                .execute(&mut writer)
                .expect("the update lands");
            loop {
                let item = tokio::time::timeout(STREAM_HANG_GUARD, source.next_item())
                    .await
                    .expect("the server streams the event")
                    .expect("the stream does not error")
                    .expect("the source is still open");
                if let Some(ev) = item.into_event() {
                    break ev;
                }
            }
        });

        let database = ParserDB::parse(&PostgreSqlDialect {}, DDL).expect("the DDL parses");
        let table = catalog_helpers::table_id::<Postgres, _>(&database, "t")
            .expect("the table is in the catalog");
        let bulky_column = catalog_helpers::column_id::<Postgres, _>(&database, table, "bulky")
            .expect("`bulky` is a column");

        assert_eq!(
            event.presence_at(&database, RowKind::New, bulky_column),
            CellPresence::Missing,
            "an UPDATE that leaves a TOASTed column alone streams without it, which is the \
             only reason the Missing path exists"
        );

        // the inner layer fills every cell, so it cannot produce Missing
        let constructed: TestEvent<Pg18, PgLsn> = TestEvent::update(
            table,
            vec![
                Value::Int(1),
                Value::Int(1),
                Value::String("ab   ".to_string()),
                Value::String(bulky.clone()),
            ],
            vec![
                Value::Int(1),
                Value::Int(2),
                Value::String("ab   ".to_string()),
                Value::String(bulky),
            ],
        )
        .with_pk_columns([0u16]);
        assert_eq!(
            constructed.presence_at(&database, RowKind::New, bulky_column),
            CellPresence::Present,
            "a constructed event carries every cell, so the inner layer can never produce \
             the case the outer layer just produced: it cannot stand alone"
        );

        common::drop_slot(&mut setup, &slot);
    }
}
