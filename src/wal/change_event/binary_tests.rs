use super::{PgChangeEvent, PgOutputOrder, PgRowItem};
use crate::backend::{ArrayCell, CdcEvent, RowKind, Value};
use crate::wal::{PgCellFormat, PgTypeRegistry};
use crate::PgDieselDatabase;
use crate::ValueError;
use bytes::Bytes;
use pg_walstream::{ChangeEvent, ColumnValue, Lsn, RelationColumn, ReplicaIdentity, RowData};

/// One column of every builtin family, in catalog order.
const DDL: &str = "CREATE TABLE kinds (
    id INT PRIMARY KEY, flag BOOL, small SMALLINT, big BIGINT, single REAL,
    double DOUBLE PRECISION, amount NUMERIC(10, 2), body TEXT, code VARCHAR(8),
    fixed CHAR(4), blob BYTEA, uid UUID, day DATE, at TIME, stamp TIMESTAMP,
    stamptz TIMESTAMPTZ, span INTERVAL, doc JSON, docb JSONB, acl ACLITEM
);";

const RELATION: u32 = 16_384;

/// The ordinal of `acl` in [`DDL`].
const ACL: u16 = 19;

/// A column with its type OID, its text cell, and the bytes its type's send
/// function writes for the same value.
struct Cell {
    name: &'static str,
    type_oid: u32,
    text: &'static str,
    binary: Vec<u8>,
}

const fn cell(name: &'static str, type_oid: u32, text: &'static str, binary: Vec<u8>) -> Cell {
    Cell {
        name,
        type_oid,
        text,
        binary,
    }
}

/// Every family's cell. The binary forms are written out by hand from
/// PostgreSQL's send functions, never by an encoder under test.
fn cells() -> Vec<Cell> {
    let interval = [
        &14_706_000_000_i64.to_be_bytes()[..],
        &3_i32.to_be_bytes(),
        &14_i32.to_be_bytes(),
    ]
    .concat();
    vec![
        cell("id", 23, "7", 7_i32.to_be_bytes().to_vec()),
        cell("flag", 16, "t", vec![1]),
        cell("small", 21, "-3", (-3_i16).to_be_bytes().to_vec()),
        cell(
            "big",
            20,
            "9223372036854775807",
            i64::MAX.to_be_bytes().to_vec(),
        ),
        cell("single", 700, "0.1", vec![0x3d, 0xcc, 0xcc, 0xcd]),
        cell("double", 701, "2.5", 2.5_f64.to_be_bytes().to_vec()),
        // numeric_send: ndigits 2, weight 0, sign +, dscale 2, then the
        // base-10000 digits 12 and 5000.
        cell(
            "amount",
            1700,
            "12.50",
            vec![0, 2, 0, 0, 0, 0, 0, 2, 0, 12, 0x13, 0x88],
        ),
        cell("body", 25, "héllo", "héllo".as_bytes().to_vec()),
        cell("code", 1043, "ab", b"ab".to_vec()),
        cell("fixed", 1042, "ab  ", b"ab  ".to_vec()),
        cell("blob", 17, "\\xdead", vec![0xde, 0xad]),
        cell(
            "uid",
            2950,
            "550e8400-e29b-41d4-a716-446655440000",
            vec![
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00,
            ],
        ),
        // Days since 2000-01-01.
        cell("day", 1082, "2024-03-15", 8840_i32.to_be_bytes().to_vec()),
        // Microseconds since midnight.
        cell(
            "at",
            1083,
            "12:34:56.789",
            45_296_789_000_i64.to_be_bytes().to_vec(),
        ),
        // Microseconds since 2000-01-01 00:00:00.
        cell(
            "stamp",
            1114,
            "2024-03-15 12:34:56.789",
            763_821_296_789_000_i64.to_be_bytes().to_vec(),
        ),
        cell(
            "stamptz",
            1184,
            "2024-03-15 14:34:56.789+02",
            763_821_296_789_000_i64.to_be_bytes().to_vec(),
        ),
        // Microseconds, then days, then months.
        cell("span", 1186, "1 year 2 mons 3 days 04:05:06", interval),
        cell("doc", 114, r#"{"a": 1}"#, br#"{"a": 1}"#.to_vec()),
        // jsonb_send: version 1, then the document's text.
        cell(
            "docb",
            3802,
            r#"{"a": 1}"#,
            [&[1][..], br#"{"a": 1}"#].concat(),
        ),
    ]
}

fn relation(columns: &[(&str, u32)]) -> ChangeEvent {
    ChangeEvent::relation(
        RELATION,
        "public",
        "kinds",
        ReplicaIdentity::Default,
        columns
            .iter()
            .map(|&(name, type_id)| RelationColumn {
                name: name.into(),
                type_id,
                type_modifier: -1,
                is_key: name == "id",
            })
            .collect(),
        Lsn::new(0),
    )
}

fn begin() -> ChangeEvent {
    ChangeEvent::begin(3, Lsn::new(1500), chrono::DateTime::UNIX_EPOCH, Lsn::new(0))
}

fn insert(row: RowData, record: u64) -> ChangeEvent {
    ChangeEvent::insert("public", "kinds", RELATION, row, Lsn::new(record))
}

/// The row events `order` yields for `changes`, inside one transaction.
fn deliver_all(mut order: PgOutputOrder, changes: Vec<ChangeEvent>) -> Vec<PgChangeEvent> {
    let mut items = Vec::new();
    for change in core::iter::once(begin()).chain(changes) {
        order.apply(change, &mut items).expect("frames in place");
    }
    items
        .into_iter()
        .filter_map(|item| match item {
            PgRowItem::Event(event) => Some(event),
            PgRowItem::Relation(_) => None,
        })
        .collect()
}

/// The row event `order` yields for an insert of `row`, announced by
/// `announce`.
fn deliver(order: PgOutputOrder, announce: ChangeEvent, row: RowData) -> PgChangeEvent {
    deliver_all(order, vec![announce, insert(row, 1000)])
        .pop()
        .expect("the insert is a row event")
}

fn binary_order() -> PgOutputOrder {
    PgOutputOrder::binary(PgTypeRegistry::builtin())
}

fn kinds() -> PgDieselDatabase {
    crate::testdb::database(DDL)
}

fn int4(value: i32) -> ColumnValue {
    ColumnValue::binary_bytes(Bytes::copy_from_slice(&value.to_be_bytes()))
}

fn text_row(cells: &[Cell]) -> RowData {
    RowData::from_pairs(
        cells
            .iter()
            .map(|c| (c.name, ColumnValue::text(c.text)))
            .collect(),
    )
}

fn binary_row(cells: &[Cell]) -> RowData {
    RowData::from_pairs(
        cells
            .iter()
            .map(|c| {
                (
                    c.name,
                    ColumnValue::binary_bytes(Bytes::copy_from_slice(&c.binary)),
                )
            })
            .collect(),
    )
}

fn types(cells: &[Cell]) -> Vec<(&'static str, u32)> {
    cells.iter().map(|c| (c.name, c.type_oid)).collect()
}

#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn scalar_boundaries(database: &PgDieselDatabase, cells: &[Cell]) {
    for binary in [false, true] {
        let event = deliver(
            if binary {
                binary_order()
            } else {
                PgOutputOrder::new()
            },
            relation(&types(cells)),
            RowData::from_pairs(
                cells
                    .iter()
                    .map(|cell| (cell.name, ColumnValue::Null))
                    .collect(),
            ),
        );
        for column in 0..u16::try_from(cells.len()).expect("column count") {
            assert_eq!(
                event.value_at(database, RowKind::New, column),
                Ok(Value::Null)
            );
        }
    }
    for (column, sample) in [
        (1, cell("flag", 16, "f", vec![0])),
        (
            2,
            cell("small", 21, "-32768", i16::MIN.to_be_bytes().to_vec()),
        ),
        (
            3,
            cell(
                "big",
                20,
                "-9223372036854775808",
                i64::MIN.to_be_bytes().to_vec(),
            ),
        ),
        (
            6,
            cell(
                "amount",
                1700,
                "-0.01",
                vec![0, 1, 0xff, 0xff, 0x40, 0, 0, 2, 0, 100],
            ),
        ),
        (
            6,
            cell(
                "amount",
                1700,
                "99999999.99",
                vec![0, 3, 0, 1, 0, 0, 0, 2, 0x27, 0x0f, 0x27, 0x0f, 0x26, 0xac],
            ),
        ),
        (10, cell("blob", 17, "\\x", vec![])),
        (
            13,
            cell(
                "at",
                1083,
                "24:00:00",
                86_400_000_000_i64.to_be_bytes().to_vec(),
            ),
        ),
        (
            12,
            cell(
                "day",
                1082,
                "0001-01-01",
                (-730_119_i32).to_be_bytes().to_vec(),
            ),
        ),
        (
            14,
            cell(
                "stamp",
                1114,
                "0001-01-01 00:00:00",
                (-63_082_281_600_000_000_i64).to_be_bytes().to_vec(),
            ),
        ),
    ] {
        let announce = || relation(&[(sample.name, sample.type_oid)]);
        let text = deliver(
            PgOutputOrder::new(),
            announce(),
            RowData::from_pairs(vec![(sample.name, ColumnValue::text(sample.text))]),
        );
        let binary = deliver(
            binary_order(),
            announce(),
            RowData::from_pairs(vec![(
                sample.name,
                ColumnValue::binary_bytes(Bytes::from(sample.binary)),
            )]),
        );
        let text_value = text
            .value_at(database, RowKind::New, column)
            .expect("text boundary");
        assert!(!text_value.is_missing());
        assert_eq!(
            binary.value_at(database, RowKind::New, column),
            Ok(text_value)
        );
    }
    for (column, name, type_oid) in [
        (0, "id", 23),
        (4, "single", 700),
        (6, "amount", 1700),
        (11, "uid", 2950),
        (12, "day", 1082),
        (14, "stamp", 1114),
        (17, "doc", 114),
        (18, "docb", 3802),
    ] {
        for binary in [false, true] {
            let event = deliver(
                if binary {
                    binary_order()
                } else {
                    PgOutputOrder::new()
                },
                relation(&[(name, type_oid)]),
                RowData::from_pairs(vec![(
                    name,
                    if binary {
                        ColumnValue::binary_bytes(Bytes::from_static(&[0xff]))
                    } else {
                        ColumnValue::text("invalid")
                    },
                )]),
            );
            assert!(
                matches!(event.value_at(database, RowKind::New, column), Err(ValueError::Builtin { column: failed, .. }) if failed == column)
            );
        }
    }
    for (spelling, number) in [
        ("NaN", f64::NAN),
        ("Infinity", f64::INFINITY),
        ("-Infinity", f64::NEG_INFINITY),
    ] {
        for (order, payload) in [
            (PgOutputOrder::new(), ColumnValue::text(spelling)),
            (
                binary_order(),
                ColumnValue::binary_bytes(Bytes::copy_from_slice(&number.to_be_bytes())),
            ),
        ] {
            let event = deliver(
                order,
                relation(&[("double", 701)]),
                RowData::from_pairs(vec![("double", payload)]),
            );
            let Value::Float(decoded) = event
                .value_at(database, RowKind::New, 5)
                .expect("floating point special")
            else {
                panic!("floating point family");
            };
            assert!(if number.is_nan() {
                decoded.is_nan()
            } else {
                decoded.to_bits() == number.to_bits()
            });
        }
    }
}

#[test]
fn every_family_reads_the_same_value_from_text_and_binary() {
    let database = kinds();
    let cells = cells();
    scalar_boundaries(&database, &cells);
    let widened = deliver(
        binary_order(),
        relation(&[("single", 701)]),
        RowData::from_pairs(vec![(
            "single",
            ColumnValue::binary_bytes(Bytes::copy_from_slice(&0.1_f64.to_be_bytes())),
        )]),
    );
    let narrow = deliver(
        PgOutputOrder::new(),
        relation(&[("single", 700)]),
        RowData::from_pairs(vec![("single", ColumnValue::text("0.1"))]),
    );
    assert_eq!(
        widened.value_at(&database, RowKind::New, 4),
        narrow.value_at(&database, RowKind::New, 4)
    );
    let text = deliver(
        PgOutputOrder::new(),
        relation(&types(&cells)),
        text_row(&cells),
    );
    let binary = deliver(binary_order(), relation(&types(&cells)), binary_row(&cells));
    for (col, cell) in (0_u16..).zip(&cells) {
        let from_text = text
            .value_at(&database, RowKind::New, col)
            .expect("text decodes");
        let from_binary = binary
            .value_at(&database, RowKind::New, col)
            .expect("binary decodes");
        assert!(!from_text.is_missing(), "{} decodes from text", cell.name);
        assert_eq!(
            from_binary, from_text,
            "{} reads alike in both formats",
            cell.name
        );
        if let (Value::Decimal(a), Value::Decimal(b)) = (&from_text, &from_binary) {
            assert_eq!(
                a.to_string(),
                b.to_string(),
                "{} keeps its scale",
                cell.name
            );
        }
    }
}

#[test]
fn a_text_cell_in_a_column_whose_type_sends_binary_is_an_error() {
    let database = lists();
    for binary in [false, true] {
        let expected = if binary {
            PgCellFormat::Binary
        } else {
            PgCellFormat::Text
        };
        let order = if binary {
            binary_order()
        } else {
            PgOutputOrder::new()
        };
        let event = deliver(
            order,
            relation(&[("id", 23), ("editors", 1009)]),
            RowData::from_pairs(vec![
                (
                    "id",
                    if binary {
                        ColumnValue::text("7")
                    } else {
                        int4(7)
                    },
                ),
                (
                    "editors",
                    if binary {
                        ColumnValue::text("{a}")
                    } else {
                        ColumnValue::binary_bytes(Bytes::from(vector_send(25, &[Some(b"a")])))
                    },
                ),
            ]),
        );
        assert_eq!(
            event.value_at(&database, RowKind::New, 0),
            Err(ValueError::CellFormat {
                column: 0,
                expected
            })
        );
        assert_eq!(
            event.list_at(&database, RowKind::New, 1),
            Err(ValueError::CellFormat {
                column: 1,
                expected
            })
        );
    }
}

/// `aclitem` has no send function, so a binary stream still sends it as
/// text, and the column reads as it does on a text stream.
#[test]
fn a_type_without_a_send_function_stays_text_on_a_binary_stream() {
    let database = kinds();
    let columns = [("id", 23), ("acl", 1033)];
    let acl_text = || ("acl", ColumnValue::text("=r/postgres"));
    let binary = deliver(
        binary_order(),
        relation(&columns),
        RowData::from_pairs(vec![("id", int4(7)), acl_text()]),
    );
    let text = deliver(
        PgOutputOrder::new(),
        relation(&columns),
        RowData::from_pairs(vec![("id", ColumnValue::text("7")), acl_text()]),
    );
    assert_eq!(
        binary.value_at(&database, RowKind::New, ACL),
        text.value_at(&database, RowKind::New, ACL)
    );
    assert_eq!(
        binary.value_at(&database, RowKind::New, 0),
        Ok(Value::Int(7))
    );

    let refused = deliver(
        binary_order(),
        relation(&columns),
        RowData::from_pairs(vec![
            ("id", int4(7)),
            (
                "acl",
                ColumnValue::binary_bytes(Bytes::from_static(b"=r/postgres")),
            ),
        ]),
    );
    assert_eq!(
        refused.value_at(&database, RowKind::New, ACL),
        Err(ValueError::CellFormat {
            column: ACL,
            expected: PgCellFormat::Text
        })
    );
}

/// A domain over `int4` sends what `int4` sends, and reads through it.
#[test]
fn a_registered_domain_reads_through_its_base_type() {
    let database = kinds();
    let domain = 16_500;
    let event = deliver(
        PgOutputOrder::binary(PgTypeRegistry::builtin().with_type(domain, true, Some(23), [])),
        relation(&[("id", domain)]),
        RowData::from_pairs(vec![("id", int4(7))]),
    );
    assert_eq!(
        event.value_at(&database, RowKind::New, 0),
        Ok(Value::Int(7))
    );
}

/// A type created after the stream read its registry has no known format,
/// so neither form of its cell is read.
#[test]
fn a_user_type_the_registry_does_not_know_is_refused() {
    let database = kinds();
    let unknown = 16_700;
    let unannounced = deliver_all(
        binary_order(),
        vec![insert(RowData::from_pairs(vec![("id", int4(7))]), 1000)],
    );
    assert_eq!(
        unannounced[0].value_at(&database, RowKind::New, 0),
        Err(ValueError::UnresolvedFormat {
            column: 0,
            type_oid: None
        })
    );
    for cell in [ColumnValue::text("7"), int4(7)] {
        let event = deliver(
            binary_order(),
            relation(&[("id", unknown)]),
            RowData::from_pairs(vec![("id", cell)]),
        );
        assert_eq!(
            event.value_at(&database, RowKind::New, 0),
            Err(ValueError::UnresolvedFormat {
                column: 0,
                type_oid: Some(unknown)
            })
        );
    }
}

/// A relation announced again after `ALTER TABLE` replans its columns.
#[test]
fn a_reannounced_relation_replans_its_columns() {
    let database = kinds();
    let id = || RowData::from_pairs(vec![("id", int4(7))]);
    let rows = deliver_all(
        binary_order(),
        vec![
            relation(&[("id", 23)]),
            insert(id(), 1000),
            relation(&[("id", 1033)]),
            insert(id(), 1100),
        ],
    );
    assert_eq!(
        rows[0].value_at(&database, RowKind::New, 0),
        Ok(Value::Int(7))
    );
    assert_eq!(
        rows[1].value_at(&database, RowKind::New, 0),
        Err(ValueError::CellFormat {
            column: 0,
            expected: PgCellFormat::Text
        })
    );
}

/// Bytes sent by a type outside the declared family are not a value of the
/// column, whatever they decode to.
#[test]
fn a_cell_of_another_family_than_the_column_declares_is_refused() {
    let database = kinds();
    let body = 7;
    let event = deliver(
        binary_order(),
        relation(&[("body", 23)]),
        RowData::from_pairs(vec![("body", int4(7))]),
    );
    assert_eq!(
        event.value_at(&database, RowKind::New, body),
        Err(ValueError::Builtin {
            column: body,
            kind: crate::backend::ScalarFamily::String
        })
    );
    let database = lists();
    let event = deliver(
        binary_order(),
        relation(&[("scores", 1007)]),
        RowData::from_pairs(vec![(
            "scores",
            ColumnValue::binary_bytes(Bytes::from(vector_send(25, &[Some(b"7")]))),
        )]),
    );
    assert_eq!(
        event.list_at(&database, RowKind::New, 2),
        Err(ValueError::Builtin {
            column: 2,
            kind: crate::backend::ScalarFamily::Int
        })
    );
}

/// `array_send`'s bytes for a one-dimensional array of `element`, lower
/// bound 1.
fn vector_send(element: u32, items: &[Option<&[u8]>]) -> Vec<u8> {
    let length = i32::try_from(items.len()).expect("a short test array");
    crate::wal::pg_array::array_send(element, &[(length, 1)], items)
}

/// `enum_send` writes a label's text, so an enumerated cell, alone or as an
/// array element, reads as its label from either format.
#[test]
fn an_enumerated_cell_reads_its_label_from_text_and_binary() {
    let database = crate::testdb::database(
        "CREATE TYPE mood AS ENUM ('sad', 'ok');
         CREATE TABLE kinds (id INT PRIMARY KEY, mood mood, moods mood[]);",
    );
    let (mood, moods) = (16_800, 16_801);
    let announce = || relation(&[("id", 23), ("mood", mood), ("moods", moods)]);
    let text = deliver(
        PgOutputOrder::new(),
        announce(),
        RowData::from_pairs(vec![
            ("id", ColumnValue::text("7")),
            ("mood", ColumnValue::text("ok")),
            ("moods", ColumnValue::text("{sad,NULL}")),
        ]),
    );
    let registry = PgTypeRegistry::builtin()
        .with_type(mood, true, None, [])
        .with_type(moods, true, None, [mood]);
    let binary = deliver(
        PgOutputOrder::binary(registry),
        announce(),
        RowData::from_pairs(vec![
            ("id", int4(7)),
            ("mood", ColumnValue::binary_bytes(Bytes::from_static(b"ok"))),
            (
                "moods",
                ColumnValue::binary_bytes(Bytes::from(vector_send(mood, &[Some(b"sad"), None]))),
            ),
        ]),
    );
    for event in [&text, &binary] {
        assert_eq!(
            event.value_at(&database, RowKind::New, 1),
            Ok(Value::String("ok".into()))
        );
        assert_eq!(
            event.list_at(&database, RowKind::New, 2),
            Ok(ArrayCell::Elements(vec![
                Value::String("sad".into()),
                Value::Null
            ]))
        );
    }
}

fn lists() -> PgDieselDatabase {
    crate::testdb::database(
        "CREATE TABLE kinds (id INT PRIMARY KEY, editors TEXT[], scores INT[]);",
    )
}

#[test]
fn an_array_reads_the_same_elements_from_text_and_binary() {
    let database = lists();
    for (text, dimensions, values) in [
        ("{}", vec![], vec![]),
        (
            "[0:1][5:6]={{a,NULL},{\"b c\",\"NULL\"}}",
            vec![(2, 0), (2, 5)],
            vec![Some("a"), None, Some("b c"), Some("NULL")],
        ),
        (
            "{\"a,b\",\"a\\\"b\",\"a\\\\b\",\"\"}",
            vec![(4, 1)],
            vec![Some("a,b"), Some("a\"b"), Some("a\\b"), Some("")],
        ),
        ("{{{{{{a}}}}}}", vec![(1, 1); 6], vec![Some("a")]),
        ("{null,NuLl,NULL}", vec![(3, 1)], vec![None, None, None]),
    ] {
        let elements: Vec<_> = values
            .iter()
            .map(|value| value.map(str::as_bytes))
            .collect();
        let bytes = crate::wal::pg_array::array_send(25, &dimensions, &elements);
        let expected = ArrayCell::Elements(
            values
                .iter()
                .map(|value| value.map_or(Value::Null, |value| Value::String(value.into())))
                .collect(),
        );
        for (order, payload) in [
            (PgOutputOrder::new(), ColumnValue::text(text)),
            (
                binary_order(),
                ColumnValue::binary_bytes(Bytes::from(bytes)),
            ),
        ] {
            let event = deliver(
                order,
                relation(&[("editors", 1009)]),
                RowData::from_pairs(vec![("editors", payload)]),
            );
            assert_eq!(
                event.list_at(&database, RowKind::New, 1).as_ref(),
                Ok(&expected),
                "{text}"
            );
        }
    }
    let announce = || relation(&[("id", 23), ("editors", 1009), ("scores", 1007)]);
    let text = deliver(
        PgOutputOrder::new(),
        announce(),
        RowData::from_pairs(vec![
            ("id", ColumnValue::text("7")),
            ("editors", ColumnValue::text(r#"{alice,NULL,"b c"}"#)),
            ("scores", ColumnValue::text("{3,-4}")),
        ]),
    );
    let editors = vector_send(25, &[Some(b"alice"), None, Some(b"b c")]);
    let scores = vector_send(
        23,
        &[Some(&3_i32.to_be_bytes()), Some(&(-4_i32).to_be_bytes())],
    );
    let binary = deliver(
        binary_order(),
        announce(),
        RowData::from_pairs(vec![
            ("id", int4(7)),
            ("editors", ColumnValue::binary_bytes(Bytes::from(editors))),
            ("scores", ColumnValue::binary_bytes(Bytes::from(scores))),
        ]),
    );
    for event in [&text, &binary] {
        assert_eq!(
            event.list_at(&database, RowKind::New, 1),
            Ok(ArrayCell::Elements(vec![
                Value::String("alice".into()),
                Value::Null,
                Value::String("b c".into()),
            ]))
        );
        assert_eq!(
            event.list_at(&database, RowKind::New, 2),
            Ok(ArrayCell::Elements(vec![Value::Int(3), Value::Int(-4)]))
        );
    }
}

#[test]
fn an_array_cell_the_image_does_not_carry_is_missing() {
    let database = lists();
    let insert = deliver(
        PgOutputOrder::new(),
        relation(&[("id", 23), ("editors", 1009)]),
        RowData::from_pairs(vec![
            ("id", ColumnValue::text("7")),
            ("editors", ColumnValue::text("{a}")),
        ]),
    );
    for (row, column) in [
        (RowKind::Pk, 1),
        (RowKind::Old, 1),
        (RowKind::New, 3),
        (RowKind::New, 2),
        (RowKind::New, 0),
    ] {
        assert_eq!(
            insert.list_at(&database, row, column),
            Ok(ArrayCell::Missing),
            "{row:?} {column}"
        );
    }
    for identity in [ReplicaIdentity::Default, ReplicaIdentity::Full] {
        let deleted = deliver_all(
            PgOutputOrder::new(),
            vec![ChangeEvent {
                event_type: pg_walstream::EventType::Delete {
                    schema: "public".into(),
                    table: "kinds".into(),
                    relation_oid: RELATION,
                    old_data: RowData::from_pairs(vec![
                        ("id", ColumnValue::text("7")),
                        ("editors", ColumnValue::Null),
                    ]),
                    replica_identity: identity,
                    key_columns: vec!["id".into()],
                },
                lsn: Lsn::new(1000),
                metadata: None,
                xid: None,
            }],
        );
        assert_eq!(
            deleted[0].list_at(&database, RowKind::Old, 1),
            Ok(if identity == ReplicaIdentity::Full {
                ArrayCell::Null
            } else {
                ArrayCell::Missing
            })
        );
    }
}

/// A binary array names its element type in its header, and one the stream
/// cannot read binary, a short body, or an unknown type refuses the cell.
#[test]
fn a_binary_array_header_the_stream_cannot_read_is_refused() {
    const ACLITEM: u32 = 1033;
    const UNKNOWN: u32 = 4_000_000;
    let database = lists();
    let read = |bytes: Vec<u8>| {
        deliver(
            binary_order(),
            relation(&[("editors", 1009)]),
            RowData::from_pairs(vec![(
                "editors",
                ColumnValue::binary_bytes(Bytes::from(bytes)),
            )]),
        )
        .list_at(&database, RowKind::New, 1)
    };
    for malformed in [
        "",
        "{",
        "{a",
        "{a,}",
        "{{a},{b,c}}",
        "[2:4]={a}",
        "{\"unterminated}",
    ] {
        let event = deliver(
            PgOutputOrder::new(),
            relation(&[("editors", 1009)]),
            RowData::from_pairs(vec![("editors", ColumnValue::text(malformed))]),
        );
        assert_eq!(
            event.list_at(&database, RowKind::New, 1),
            Err(ValueError::Array { column: 1 }),
            "{malformed}"
        );
    }
    let invalid_utf8 = deliver(
        PgOutputOrder::new(),
        relation(&[("editors", 1009)]),
        RowData::from_pairs(vec![(
            "editors",
            ColumnValue::text_bytes(Bytes::from_static(&[0xff])),
        )]),
    );
    assert_eq!(
        invalid_utf8.list_at(&database, RowKind::New, 1),
        Err(ValueError::Array { column: 1 })
    );
    for bytes in [vec![], vec![0; 11], vec![0xff; 12]] {
        assert_eq!(read(bytes), Err(ValueError::Array { column: 1 }));
    }
    let array = crate::wal::pg_array::array_send;
    assert_eq!(
        read(array(ACLITEM, &[(1, 1)], &[Some(b"a")])),
        Err(ValueError::Array { column: 1 })
    );
    assert_eq!(
        read(array(25, &[(2, 1)], &[Some(b"a")])),
        Err(ValueError::Array { column: 1 })
    );
    assert_eq!(
        read(array(UNKNOWN, &[(1, 1)], &[Some(b"a")])),
        Err(ValueError::UnresolvedFormat {
            column: 1,
            type_oid: Some(UNKNOWN)
        })
    );
}
