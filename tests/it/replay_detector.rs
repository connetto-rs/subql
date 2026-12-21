//! Replay admission, transaction boundaries, and checkpoint verification.

use sql_traits::structs::ParserDB;
use sql_values::postgres::{
    parse_date, parse_time, parse_timestamp, parse_timestamp_tz, PgJsonb, PgUuid,
};
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::{
    catalog_helpers, AggValue, DefaultIds, NumericValue, ReplayAnswer, ReplayDetector, ReplayError,
    ReplayTable, ReplayValue, SubscriptionEngine, SubscriptionRequest, TableId,
};

type Event = TestEvent<Pg18>;
type Engine = SubscriptionEngine<Event, DefaultIds, ParserDB>;

const WIDE_DDL: &str = "CREATE TABLE wide (
    id INT PRIMARY KEY,
    flag BOOL,
    f DOUBLE PRECISION,
    s TEXT,
    b BYTEA,
    u UUID,
    ts TIMESTAMP,
    tstz TIMESTAMPTZ,
    d DATE,
    t TIME,
    num NUMERIC,
    j JSON,
    jb JSONB
);";

const WIDE_WRONG_TYPE_DDL: &str = "CREATE TABLE wide (
    id INT PRIMARY KEY,
    flag BOOL,
    f DOUBLE PRECISION,
    s BIGINT,
    b BYTEA,
    u UUID,
    ts TIMESTAMP,
    tstz TIMESTAMPTZ,
    d DATE,
    t TIME,
    num NUMERIC,
    j JSON,
    jb JSONB
);";

const READINGS_DDL: &str = "CREATE TABLE readings (id INT PRIMARY KEY, grp INT, qty INT, \
                             price DOUBLE PRECISION, note TEXT, amount NUMERIC);";

fn parse(ddl: &str) -> ParserDB {
    ParserDB::parse(&PostgreSqlDialect {}, ddl).expect("the DDL parses")
}

fn table_of(db: &ParserDB, name: &str) -> TableId {
    catalog_helpers::table_id::<Postgres, _>(db, name).expect("the table is in the catalog")
}

fn engine_of(db: ParserDB) -> Engine {
    SubscriptionEngine::new(db)
}

fn insert(table: TableId, row: Vec<Value<Postgres>>) -> Event {
    Event::insert(table, row).with_pk_columns([0u16])
}

fn update(table: TableId, old: Vec<Value<Postgres>>, new: Vec<Value<Postgres>>) -> Event {
    Event::update(table, old, new).with_pk_columns([0u16])
}

fn delete(table: TableId, row: Vec<Value<Postgres>>) -> Event {
    Event::delete(table, row).with_pk_columns([0u16])
}

fn detector_of(
    engine: &Engine,
    sql: &str,
    table: TableId,
    rows: Vec<Vec<Value<Postgres>>>,
) -> ReplayDetector<Pg18> {
    engine
        .replay_detector(
            &SubscriptionRequest::new(1, sql),
            vec![ReplayTable {
                table_id: table,
                rows,
            }],
        )
        .expect("the statement replays in process")
}

fn restored_of(engine: &Engine, sql: &str, bytes: &[u8]) -> ReplayDetector<Pg18> {
    engine
        .restore_replay_detector(&SubscriptionRequest::new(1, sql), bytes)
        .expect("the checkpoint verifies against the same plan and catalog")
}

fn rows_of(answer: &ReplayAnswer<Pg18>) -> Vec<(Vec<Value<Postgres>>, u64)> {
    match answer {
        ReplayAnswer::Rows(rows) => rows.clone(),
        other => panic!("the rows tier answers rows, got {other:?}"),
    }
}

fn grouped_of<F>(answer: &ReplayAnswer<Pg18>, extract: F) -> Vec<(i64, i64)>
where
    F: Fn(&ReplayValue<Pg18>) -> i64,
{
    match answer {
        ReplayAnswer::Grouped(rows) => {
            let mut out = Vec::new();
            for (group, value) in rows {
                let grp = match group.values.first().expect("one group column") {
                    Value::Int(g) => *g,
                    other => panic!("the group key is an int, got {other:?}"),
                };
                out.push((grp, extract(value)));
            }
            out.sort_unstable();
            out
        }
        other => panic!("a grouped query answers groups, got {other:?}"),
    }
}

#[cfg(feature = "membership-term")]
fn grouped_fold_of(answer: &ReplayAnswer<Pg18>) -> Vec<(i64, i64)> {
    grouped_of(answer, |value| match value {
        ReplayValue::Folded(AggValue::Sum(Some(NumericValue::Integer(s)))) => *s,
        other => panic!("the group total is an exact integer, got {other:?}"),
    })
}

#[cfg(feature = "membership-term")]
fn grouped_extreme_of(answer: &ReplayAnswer<Pg18>) -> Vec<(i64, f64)> {
    match answer {
        ReplayAnswer::Grouped(rows) => {
            let mut out = Vec::new();
            for (group, value) in rows {
                let grp = match group.values.first().expect("one group column") {
                    Value::Int(g) => *g,
                    other => panic!("the group key is an int, got {other:?}"),
                };
                let max = match value {
                    ReplayValue::Scalar(Value::Float(f)) => *f,
                    other => panic!("the group extreme is a float, got {other:?}"),
                };
                out.push((grp, max));
            }
            out.sort_by_key(|(group, _)| *group);
            out
        }
        other => panic!("a grouped extreme answers groups, got {other:?}"),
    }
}

#[cfg(feature = "membership-term")]
fn extreme_of(answer: &ReplayAnswer<Pg18>) -> Value<Postgres> {
    match answer {
        ReplayAnswer::Scalar(ReplayValue::Scalar(value)) => value.clone(),
        other => panic!("a scalar extreme answers one scalar, got {other:?}"),
    }
}

fn count_star_of(answer: &ReplayAnswer<Pg18>) -> i64 {
    match answer {
        ReplayAnswer::Scalar(ReplayValue::Folded(AggValue::CountStar(n))) => *n,
        other => panic!("count(*) answers a row count, got {other:?}"),
    }
}

fn sum_integer_of(answer: &ReplayAnswer<Pg18>) -> i64 {
    match answer {
        ReplayAnswer::Scalar(ReplayValue::Folded(AggValue::Sum(Some(NumericValue::Integer(
            n,
        ))))) => *n,
        other => panic!("sum(qty) answers an exact integer, got {other:?}"),
    }
}

/// A retained row of `wide` carrying one edge value per scalar family.
fn wide_row_a() -> Vec<Value<Postgres>> {
    vec![
        Value::Int(1),
        Value::Bool(true),
        Value::Float(1.5),
        Value::String("a".into()),
        Value::Bytes(vec![0, 1, 2]),
        Value::Uuid(
            PgUuid::parse("6ba7b810-9dad-11d1-80b4-00c04fd430c8").expect("a fixed literal parses"),
        ),
        Value::Timestamp(parse_timestamp("2024-03-01 12:34:56.789").expect("a fixed timestamp")),
        Value::TimestampTz(
            parse_timestamp_tz("2024-03-01 12:28:16.5+00").expect("a fixed instant"),
        ),
        Value::Date(parse_date("2024-03-01").expect("a fixed date")),
        Value::Time(parse_time("13:14:15.123").expect("a fixed time of day")),
        Value::Decimal(crate::common::decimal("0.30")),
        Value::Json(serde_json::json!({ "k": 1 })),
        Value::Jsonb(PgJsonb::parse(r#"[1, 2.5, {"x":"y"}]"#).expect("valid JSONB")),
    ]
}

/// Structured `JSON` nulls remain distinct from `SQL` nulls.
fn wide_row_b() -> Vec<Value<Postgres>> {
    let mut row = wide_row_a();
    row[0] = Value::Int(2);
    row[1] = Value::Bool(false);
    row[2] = Value::Float(f64::INFINITY);
    row[3] = Value::String(String::new());
    row[4] = Value::Bytes(Vec::new());
    row[5] = Value::Uuid(
        PgUuid::parse("00000000-0000-0000-0000-000000000001").expect("a fixed literal parses"),
    );
    row[6] = Value::Timestamp(parse_timestamp("1970-01-01 00:00:01").expect("a fixed timestamp"));
    row[7] = Value::TimestampTz(
        parse_timestamp_tz("1968-01-12 20:06:44.25+00").expect("a fixed instant"),
    );
    row[8] = Value::Date(parse_date("1970-01-01").expect("a fixed date"));
    row[9] = Value::Time(parse_time("23:59:59").expect("a fixed time"));
    row[10] = Value::Decimal(crate::common::decimal("-12345678901234567890.123000"));
    row[11] = Value::Json(serde_json::Value::Null);
    row[12] = Value::Jsonb(PgJsonb::parse(r#"{"x":true}"#).expect("valid JSONB"));
    row
}

#[test]
fn rows_tier_round_trips_every_scalar_family() {
    let db = parse(WIDE_DDL);
    let wide = table_of(&db, "wide");
    let sql = "SELECT * FROM wide";
    let rows = vec![wide_row_a(), wide_row_b()];
    let engine = engine_of(db.clone());
    let detector = detector_of(&engine, sql, wide, rows.clone());

    let mut got = rows_of(detector.answer());
    got.sort_by_key(|(row, _)| match &row[0] {
        Value::Int(id) => *id,
        other => panic!("the key is an int, got {other:?}"),
    });
    assert_eq!(got, vec![(wide_row_a(), 1), (wide_row_b(), 1)]);

    let bytes = detector.checkpoint().expect("the checkpoint encodes");
    let restored = restored_of(&engine, sql, &bytes);
    assert_eq!(
        restored.answer(),
        detector.answer(),
        "restore answers what the detector answered"
    );

    let mut twin = detector_of(&engine, sql, wide, rows);
    let event = update(wide, wide_row_a(), {
        let mut edited = wide_row_a();
        edited[3] = Value::String("b".into());
        edited
    });
    let mut restored = restored;
    restored
        .apply_transaction(core::slice::from_ref(&event), &db)
        .expect("the update applies to the restored detector");
    twin.apply_transaction(&[event], &db)
        .expect("the update applies to the twin");
    assert_eq!(restored.answer(), twin.answer());
}

#[test]
fn rows_tier_restore_refuses_mismatched_state() {
    let db = parse(WIDE_DDL);
    let wide = table_of(&db, "wide");
    let engine = engine_of(db);
    let detector = detector_of(
        &engine,
        "SELECT * FROM wide",
        wide,
        vec![wide_row_a(), wide_row_b()],
    );
    let bytes = detector.checkpoint().expect("the checkpoint encodes");

    let wrong_plan = engine
        .restore_replay_detector(&SubscriptionRequest::new(1, "SELECT s FROM wide"), &bytes)
        .expect_err("another projection is another plan signature");
    assert!(
        matches!(wrong_plan, ReplayError::Restore(_)),
        "the refusal is a restore failure, got {wrong_plan:?}"
    );

    let mut trailing = bytes.clone();
    trailing.push(0xAB);
    let wrong_length = engine
        .restore_replay_detector(
            &SubscriptionRequest::new(1, "SELECT * FROM wide"),
            &trailing,
        )
        .expect_err("bytes past the state are not a state");
    assert!(
        matches!(wrong_length, ReplayError::Restore(_)),
        "the refusal is a restore failure, got {wrong_length:?}"
    );

    let garbage = engine
        .restore_replay_detector(
            &SubscriptionRequest::new(1, "SELECT * FROM wide"),
            &[0x01, 0x02, 0x03],
        )
        .expect_err("undecodable bytes are not a state");
    assert!(
        matches!(garbage, ReplayError::Restore(_)),
        "the refusal is a restore failure, got {garbage:?}"
    );

    let other_db = parse(WIDE_WRONG_TYPE_DDL);
    let other_engine = engine_of(other_db);
    let wrong_catalog = other_engine
        .restore_replay_detector(&SubscriptionRequest::new(1, "SELECT * FROM wide"), &bytes)
        .expect_err("a changed column type is a changed fingerprint");
    assert!(
        matches!(wrong_catalog, ReplayError::Restore(_)),
        "the refusal is a restore failure, got {wrong_catalog:?}"
    );
}

fn reading(
    id: i64,
    grp: i64,
    qty: Value<Postgres>,
    price: f64,
    note: &str,
    amount: &str,
) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(id),
        Value::Int(grp),
        qty,
        Value::Float(price),
        Value::String(note.into()),
        Value::Decimal(crate::common::decimal(amount)),
    ]
}

fn readings_seed() -> Vec<Vec<Value<Postgres>>> {
    vec![
        reading(1, 1, Value::Int(100), 1.5, "a", "0.30"),
        reading(2, 1, Value::Null, 2.5, "b", "0.10"),
        reading(3, 2, Value::Int(9_007_199_254_740_991), 3.5, "c", "0.001"),
    ]
}

fn reading_four() -> Vec<Value<Postgres>> {
    reading(4, 2, Value::Int(7), 4.5, "d", "0.50")
}

#[cfg(feature = "membership-term")]
#[test]
fn an_unfolded_read_policy_refuses_replay_admission() {
    use subql::testing::deployment;
    // Unregistered `app.tenant_id` prevents the read rule from folding.
    const DDL: &str = "CREATE TABLE rls_items (id INT PRIMARY KEY, owner TEXT, price DOUBLE PRECISION);
        ALTER TABLE rls_items ENABLE ROW LEVEL SECURITY;
        CREATE POLICY rls_items_p ON rls_items FOR ALL USING (owner = current_setting('app.tenant_id', true));";

    let rows = vec![vec![
        Value::Int(1),
        Value::String("one".into()),
        Value::Float(2.5),
    ]];

    let db = deployment::db(DDL);
    let table = table_of(&db, "rls_items");
    let engine =
        engine_of(db).with_deployment(deployment::with_settings([deployment::set("app.subjects")]));

    for sql in [
        "SELECT id FROM rls_items",
        "SELECT COUNT(*) FROM rls_items",
        "SELECT MAX(price) FROM rls_items",
    ] {
        let error = engine
            .replay_detector(
                &SubscriptionRequest::new(5, sql),
                vec![ReplayTable {
                    table_id: table,
                    rows: rows.clone(),
                }],
            )
            .expect_err("an unclassifiable read policy cannot admit replay");
        assert!(
            matches!(error, ReplayError::Unsupported(_)),
            "{sql} returned {error:?}"
        );
    }
}

#[cfg(feature = "membership-term")]
fn alice_reading(sql: &str) -> SubscriptionRequest<DefaultIds, Pg18> {
    SubscriptionRequest::new(1, sql)
        .request(subql::testing::deployment::reading("alice", &[]))
        .subscriber(Value::String("alice".into()))
}

/// How a case spells the answer it expects.
#[cfg(feature = "membership-term")]
type AnswerText = fn(&ReplayAnswer<Pg18>) -> String;

#[cfg(feature = "membership-term")]
const TEAM_NOTES_DDL: &str = "CREATE TABLE team_members (team_id INT, member_id TEXT, PRIMARY KEY (team_id, member_id));
    CREATE TABLE team_notes (id INT PRIMARY KEY, team_id INT, words INT, score DOUBLE PRECISION);
    ALTER TABLE team_notes ENABLE ROW LEVEL SECURITY;
    CREATE POLICY team_notes_p ON team_notes FOR ALL USING (
        team_id IN (SELECT team_id FROM team_members WHERE member_id = current_setting('app.user_id', true)));";

#[cfg(feature = "membership-term")]
#[test]
fn a_membership_change_refolds_the_owners_aggregates_and_extremes() {
    use subql::testing::deployment;

    let db = deployment::db(TEAM_NOTES_DDL);
    let notes = table_of(&db, "team_notes");
    let members = table_of(&db, "team_members");
    let engine = engine_of(db.clone()).with_deployment(deployment::callers());
    let note = |id: i64, team: i64, words: i64, score: f64| {
        vec![
            Value::Int(id),
            Value::Int(team),
            Value::Int(words),
            Value::Float(score),
        ]
    };
    let member = |team: i64, user: &str| vec![Value::Int(team), Value::String(user.into())];
    let member_event = |event: Event| event.with_pk_columns([0u16, 1]);
    let inputs = || {
        vec![
            ReplayTable {
                table_id: notes,
                rows: vec![note(1, 1, 5, 1.5), note(2, 2, 50, 9.5), note(3, 1, 7, 0.5)],
            },
            ReplayTable {
                table_id: members,
                rows: vec![member(1, "alice"), member(2, "bob")],
            },
        ]
    };
    let joins_and_writes = [
        insert(notes, note(4, 2, 1, 20.0)),
        member_event(Event::insert(members, member(2, "alice"))),
    ];
    let bob_joins = [member_event(Event::insert(members, member(1, "bob")))];
    let leaves = [member_event(Event::delete(members, member(1, "alice")))];

    let cases: [(&str, AnswerText, [&str; 3]); 5] = [
        (
            "SELECT COUNT(*) FROM team_notes",
            |answer| count_star_of(answer).to_string(),
            ["2", "4", "2"],
        ),
        (
            "SELECT SUM(words) FROM team_notes",
            |answer| sum_integer_of(answer).to_string(),
            ["12", "63", "51"],
        ),
        (
            "SELECT MAX(score) FROM team_notes",
            |answer| format!("{:?}", extreme_of(answer)),
            ["Float(1.5)", "Float(20.0)", "Float(20.0)"],
        ),
        (
            "SELECT team_id, SUM(words) FROM team_notes GROUP BY team_id",
            |answer| format!("{:?}", grouped_fold_of(answer)),
            ["[(1, 12)]", "[(1, 12), (2, 51)]", "[(2, 51)]"],
        ),
        (
            "SELECT team_id, MAX(score) FROM team_notes GROUP BY team_id",
            |answer| format!("{:?}", grouped_extreme_of(answer)),
            ["[(1, 1.5)]", "[(1, 1.5), (2, 20.0)]", "[(2, 20.0)]"],
        ),
    ];
    for (sql, read, [admitted, joined, left]) in cases {
        let mut detector = engine
            .replay_detector(&alice_reading(sql), inputs())
            .unwrap_or_else(|error| panic!("{sql} replays under alice's rule: {error:?}"));
        assert_eq!(read(detector.answer()), admitted, "{sql}");
        assert!(
            detector
                .apply_transaction(&joins_and_writes, &db)
                .expect("the join applies"),
            "{sql}"
        );
        assert_eq!(read(detector.answer()), joined, "{sql}");
        assert!(
            !detector
                .apply_transaction(&bob_joins, &db)
                .expect("bob's join applies"),
            "{sql} moves on a membership alice does not hold"
        );
        assert_eq!(
            detector
                .apply_transaction(&leaves, &db)
                .expect("the leave applies"),
            joined != left,
            "{sql}"
        );
        assert_eq!(read(detector.answer()), left, "{sql}");
        let restored = engine
            .restore_replay_detector(
                &alice_reading(sql),
                &detector.checkpoint().expect("the checkpoint encodes"),
            )
            .unwrap_or_else(|error| panic!("{sql} restores under alice's rule: {error:?}"));
        assert_eq!(restored.answer(), detector.answer(), "{sql}");
    }
}

#[test]
fn failed_transactions_and_capacity_keep_the_published_operator() {
    let db = parse(READINGS_DDL);
    let table = table_of(&db, "readings");
    let engine = engine_of(db.clone());
    let mut detector = detector_of(
        &engine,
        "SELECT COUNT(*) FROM readings",
        table,
        readings_seed(),
    );
    let before = detector.checkpoint().expect("the initial state encodes");
    let missing = reading(99, 1, Value::Int(1), 1.0, "missing", "1");
    let events = [insert(table, reading_four()), delete(table, missing)];
    assert!(matches!(
        detector.apply_transaction(&events, &db),
        Err(ReplayError::InputConflict(_))
    ));
    assert_eq!(count_star_of(detector.answer()), 3);
    assert_eq!(
        detector.checkpoint().expect("the rejected state encodes"),
        before
    );
    assert!(matches!(
        detector.apply_transaction_limited(&[insert(table, reading_four())], &db, before.len()),
        Err(ReplayError::Capacity(_))
    ));
    assert_eq!(count_star_of(detector.answer()), 3);
    assert_eq!(
        detector.checkpoint().expect("capacity preserves state"),
        before
    );
    assert!(detector
        .apply_transaction(&[insert(table, reading_four())], &db)
        .expect("the retry applies"));
    assert_eq!(count_star_of(detector.answer()), 4);
}

#[test]
fn partial_updates_verify_previous_cells_and_primary_key_changes() {
    let db = parse("CREATE TABLE readings (id INT PRIMARY KEY, qty INT);");
    let table = table_of(&db, "readings");
    let engine = engine_of(db.clone());
    let mut detector = detector_of(
        &engine,
        "SELECT SUM(qty) FROM readings",
        table,
        vec![
            vec![Value::Int(1), Value::Int(5)],
            vec![Value::Int(2), Value::Int(10)],
        ],
    );
    let contradictory = update(
        table,
        vec![Value::Int(1), Value::Int(99)],
        vec![Value::Int(1), Value::Int(6)],
    );
    assert!(matches!(
        detector.apply_transaction(&[contradictory], &db),
        Err(ReplayError::InputConflict(_))
    ));
    assert_eq!(sum_integer_of(detector.answer()), 15);
    let conflict = update(
        table,
        vec![Value::Int(1), Value::Missing],
        vec![Value::Int(2), Value::Missing],
    );
    assert!(matches!(
        detector.apply_transaction(&[conflict], &db),
        Err(ReplayError::InputConflict(_))
    ));
    let changed_key = update(
        table,
        vec![Value::Int(1), Value::Missing],
        vec![Value::Int(3), Value::Int(7)],
    );
    assert!(detector
        .apply_transaction(&[changed_key], &db)
        .expect("the old key locates the row"));
    assert_eq!(sum_integer_of(detector.answer()), 17);
    assert!(detector
        .apply_transaction(&[delete(table, vec![Value::Int(3), Value::Missing])], &db)
        .expect("the new key locates its hydrated row"));
    assert_eq!(sum_integer_of(detector.answer()), 10);
}

#[test]
fn zero_net_fold_contributions_preserve_floating_results() {
    let db = parse(READINGS_DDL);
    let table = table_of(&db, "readings");
    let engine = engine_of(db.clone());
    let first = reading(1, 1, Value::Int(1), 1e16, "a", "1");
    let mut edited = first.clone();
    edited[4] = Value::String("edited".into());
    let mut doubled = edited.clone();
    doubled[3] = Value::Float(2e16);
    let seed = vec![
        first.clone(),
        reading(2, 1, Value::Int(1), -1e16, "b", "1"),
        reading(3, 1, Value::Int(1), 1.0, "c", "1"),
    ];
    for sql in [
        "SELECT SUM(price) FROM readings",
        "SELECT grp, SUM(price) FROM readings GROUP BY grp HAVING AVG(price) > 0",
    ] {
        let mut detector = detector_of(&engine, sql, table, seed.clone());
        let before = detector.answer().clone();
        assert!(
            !detector
                .apply_transaction(&[update(table, first.clone(), edited.clone())], &db)
                .expect("an unrelated cell changes without touching the total"),
            "{sql}"
        );
        let compensating = [
            update(table, edited.clone(), doubled.clone()),
            update(table, doubled.clone(), edited.clone()),
        ];
        assert!(
            !detector
                .apply_transaction(&compensating, &db)
                .expect("one transaction restores its contribution"),
            "{sql}"
        );
        assert_eq!(detector.answer(), &before);
        let restored = restored_of(
            &engine,
            sql,
            &detector.checkpoint().expect("the cancelled fold encodes"),
        );
        assert_eq!(restored.answer(), &before);
    }
}

#[test]
fn grouped_having_preserves_exact_thresholds_across_restore() {
    const BEFORE: i64 = 9_007_199_254_740_992;
    const AFTER: i64 = BEFORE + 1;
    let db = parse("CREATE TABLE readings (id INT PRIMARY KEY, grp INT, qty BIGINT);");
    let table = table_of(&db, "readings");
    let engine = engine_of(db.clone());
    let row = |qty| vec![Value::Int(1), Value::Int(1), Value::Int(qty)];
    let total = |value: &ReplayValue<Pg18>| match value {
        ReplayValue::Folded(AggValue::Sum(Some(NumericValue::Decimal(sum)))) => {
            sum.to_string().parse().expect("the total fits an integer")
        }
        other => panic!("expected an exact decimal sum, got {other:?}"),
    };
    for threshold in [
        "9007199254740992",
        "9007199254740992.5",
        "9.0071992547409925e15",
    ] {
        let sql = format!(
            "SELECT grp, SUM(qty) FROM readings GROUP BY grp HAVING SUM(qty) > {threshold}"
        );
        let detector = detector_of(&engine, &sql, table, vec![row(BEFORE)]);
        assert_eq!(grouped_of(detector.answer(), total), []);
        let mut restored = restored_of(
            &engine,
            &sql,
            &detector.checkpoint().expect("the hidden group encodes"),
        );
        assert!(restored
            .apply_transaction(&[update(table, row(BEFORE), row(AFTER))], &db)
            .expect("the sum crosses the exact threshold"));
        assert_eq!(grouped_of(restored.answer(), total), [(1, AFTER)]);
        let mut continued = restored_of(
            &engine,
            &sql,
            &restored.checkpoint().expect("the visible group encodes"),
        );
        assert!(continued
            .apply_transaction(&[update(table, row(AFTER), row(BEFORE))], &db)
            .expect("the sum returns below the exact threshold"));
        assert_eq!(grouped_of(continued.answer(), total), []);
    }
}

#[test]
fn truncate_discards_pending_deltas_and_replays_later_rows() {
    let db = parse(READINGS_DDL);
    let table = table_of(&db, "readings");
    let engine = engine_of(db.clone());
    let first = reading(1, 1, Value::Int(6), 6.0, "a", "6");
    let second = reading(2, 1, Value::Int(8), 8.0, "b", "8");
    let pending = reading(3, 1, Value::Int(100), 100.0, "c", "100");
    let retained = reading(4, 1, Value::Int(4), 4.0, "d", "4");
    for sql in [
        "SELECT qty FROM readings",
        "SELECT COUNT(*) FROM readings",
        "SELECT SUM(qty) FROM readings",
        "SELECT grp, SUM(qty) FROM readings GROUP BY grp HAVING SUM(qty) > 0",
        "SELECT MIN(price) FROM readings",
        "SELECT MAX(price) FROM readings",
        "SELECT grp, MIN(price) FROM readings GROUP BY grp",
        "SELECT grp, MAX(price) FROM readings GROUP BY grp",
    ] {
        let mut detector = detector_of(&engine, sql, table, vec![first.clone(), second.clone()]);
        let expected = detector_of(&engine, sql, table, vec![retained.clone()]);
        assert!(
            detector
                .apply_transaction(
                    &[
                        insert(table, pending.clone()),
                        Event::truncate(table),
                        insert(table, retained.clone()),
                    ],
                    &db
                )
                .expect("the transaction applies"),
            "{sql}"
        );
        assert_eq!(detector.answer(), expected.answer(), "{sql}");
        let restored = restored_of(
            &engine,
            sql,
            &detector.checkpoint().expect("the result encodes"),
        );
        assert_eq!(restored.answer(), expected.answer(), "{sql}");
    }
}

#[test]
fn projected_rows_merge_equal_decimal_jsonb_and_nan_values() {
    let db = parse("CREATE TABLE cells (f DOUBLE PRECISION, n NUMERIC, j JSONB);");
    let table = table_of(&db, "cells");
    let engine = engine_of(db.clone());
    let first = vec![
        Value::Float(f64::NAN),
        Value::Decimal(crate::common::decimal("0.30")),
        Value::Jsonb(PgJsonb::parse(r#"{"n":1}"#).expect("valid JSONB")),
    ];
    let second = vec![
        Value::Float(f64::from_bits(0x7ff8_0000_0000_0001)),
        Value::Decimal(crate::common::decimal("0.3")),
        Value::Jsonb(PgJsonb::parse(r#"{"n":1.0}"#).expect("valid JSONB")),
    ];
    let mut detector = detector_of(
        &engine,
        "SELECT * FROM cells",
        table,
        vec![first.clone(), second.clone()],
    );
    assert_eq!(
        detector.answer(),
        &ReplayAnswer::Rows(vec![(first.clone(), 2)])
    );
    assert!(!detector
        .apply_transaction(&[Event::update(table, second, first)], &db)
        .expect("the logical row stays equal"));
    let restored = restored_of(
        &engine,
        "SELECT * FROM cells",
        &detector.checkpoint().expect("the bag encodes"),
    );
    assert_eq!(restored.answer(), detector.answer());
}
