//! A capture taken past a durable engine's boundary rewinds to it through the commits between.

use subql::backend::{Pg18, Postgres, Value};
use subql::testing::TestEvent;
use subql::PgDieselDatabase;
use subql::{
    catalog_helpers, DefaultIds, DurableContext, DurableEngine, DurableError, PgCommitPosition,
    PgLsn, PgXid, ReplayAnswer, ReplayError, ReplayTable, SubscriptionEngine, SubscriptionRequest,
    TableId,
};

type Event = TestEvent<Pg18, PgLsn>;
type Engine = DurableEngine<Event, DefaultIds>;
type Row = Vec<Value<Postgres>>;

const SOURCE: &[u8] = b"source-generation-1";
const QUOTA: usize = 1_000_000;
const CATALOG: &str = "CREATE TABLE items (id INT PRIMARY KEY, cost INT, body TEXT);
    CREATE TABLE tags (label TEXT, weight INT);
    CREATE TABLE notes (id INT PRIMARY KEY, body TEXT);";

fn catalog() -> PgDieselDatabase {
    crate::common::catalog(CATALOG)
}

fn table(name: &str) -> TableId {
    catalog_helpers::table_id::<Postgres>(&catalog(), name).expect("the table resolves")
}

/// An empty engine at `PgLsn(1)`.
fn engine() -> Engine {
    Engine::new(
        SubscriptionEngine::new(catalog()),
        DurableContext {
            source: SOURCE.to_vec(),
            authority: b"policy-1".to_vec(),
        },
        PgLsn(1),
    )
    .expect("durable engine")
}

fn item(id: i64, cost: i64, body: &str) -> Row {
    vec![Value::Int(id), Value::Int(cost), Value::String(body.into())]
}

fn tag(label: &str, weight: i64) -> Row {
    vec![Value::String(label.into()), Value::Int(weight)]
}

fn at(event: Event, lsn: u64) -> Event {
    event.with_checkpoint(PgLsn(lsn))
}

fn sorted<'a>(rows: impl IntoIterator<Item = &'a Row>) -> Vec<String> {
    let mut rows: Vec<String> = rows.into_iter().map(|row| format!("{row:?}")).collect();
    rows.sort_unstable();
    rows
}

fn rows_answer(answer: Option<&ReplayAnswer<Pg18>>) -> Vec<String> {
    let Some(ReplayAnswer::Rows(rows)) = answer else {
        panic!("a rows answer, got {answer:?}")
    };
    sorted(
        rows.iter()
            .flat_map(|(row, count)| (0..*count).map(move |_| row)),
    )
}

/// The rows `engine` rewinds a capture of one table to, or its refusal.
fn rewind(
    engine: &Engine,
    table_id: TableId,
    rows: Vec<Row>,
    to: u64,
    events: &[Event],
) -> Result<Vec<Row>, DurableError> {
    let mut tables =
        engine.rewind_capture(vec![ReplayTable { table_id, rows }], &PgLsn(to), events)?;
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0].table_id, table_id);
    Ok(tables.remove(0).rows)
}

/// An insert, an update moving its key and one leaving a cell missing, a delete and a re-insert
/// of the deleted key rewind to the rows before them, and an instance admitted on those rows
/// folds the commits to the capture's rows.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn a_keyed_capture_rewinds_every_kind_to_the_boundary() {
    {
        let items = table("items");
        let before = vec![item(1, 10, "a"), item(2, 20, "b"), item(3, 30, "c")];
        let second = vec![
            at(Event::insert(items, item(4, 40, "d")), 2),
            at(Event::update(items, item(1, 10, "a"), item(1, 11, "a")), 2),
        ];
        let third = vec![
            at(Event::delete(items, item(2, 20, "b")), 3),
            at(Event::insert(items, item(2, 22, "b")), 3),
            at(Event::update(items, item(3, 30, "c"), item(5, 30, "c")), 3),
            at(
                Event::update(
                    items,
                    vec![Value::Int(4), Value::Int(40), Value::Missing],
                    vec![Value::Int(4), Value::Int(41), Value::Missing],
                ),
                3,
            ),
        ];
        let captured = vec![
            item(1, 11, "a"),
            item(2, 22, "b"),
            item(4, 41, "d"),
            item(5, 30, "c"),
        ];
        let events: Vec<Event> = second.iter().chain(&third).cloned().collect();

        let mut engine = engine();
        let rewound = rewind(&engine, items, captured.clone(), 3, &events).expect("the rewind");
        assert_eq!(sorted(&rewound), sorted(&before));

        engine
            .prepare_register(
                42,
                SubscriptionRequest::new(7, "SELECT * FROM items"),
                PgLsn(1),
                vec![ReplayTable {
                    table_id: items,
                    rows: rewound,
                }],
                QUOTA,
                |_| Ok(()),
            )
            .expect("admission at the boundary")
            .persist(|_| Ok::<_, ()>(()))
            .expect("persist admission");
        for (after, commit, events) in [(1, 2, &second), (2, 3, &third)] {
            engine
                .prepare_transaction(SOURCE, &PgLsn(after), PgLsn(commit), events)
                .expect("the commit stages")
                .expect("a new commit")
                .persist(|_| Ok::<_, ()>(()))
                .expect("persist");
        }
        assert_eq!(engine.failure(42), None);
        assert_eq!(rows_answer(engine.answer(42)), sorted(&captured));
    }

    {
        let tags = table("tags");
        let events = [
            at(Event::delete(tags, tag("a", 1)), 2),
            at(Event::insert(tags, tag("c", 3)), 2),
            at(Event::update(tags, tag("b", 2), tag("b", 5)), 3),
            at(Event::insert(tags, tag("c", 3)), 3),
        ];
        let rewound = rewind(
            &engine(),
            tags,
            vec![tag("a", 1), tag("c", 3), tag("b", 5), tag("c", 3)],
            3,
            &events,
        )
        .expect("the rewind");
        assert_eq!(
            sorted(&rewound),
            sorted(&[tag("a", 1), tag("a", 1), tag("b", 2)])
        );
    }

    {
        let items = table("items");
        let tags = table("tags");
        let undo =
            |table_id, rows, event: Event| rewind(&engine(), table_id, rows, 2, &[at(event, 2)]);
        let refusal = |table_id, rows, event| match undo(table_id, rows, event) {
            Err(DurableError::Replay(error)) => error,
            other => panic!("a replay refusal, got {other:?}"),
        };

        assert_eq!(
            undo(
                items,
                vec![item(1, 11, "a")],
                Event::update(
                    items,
                    item(1, 10, "a"),
                    vec![Value::Missing, Value::Int(11), Value::String("a".into())]
                )
            )
            .expect("the previous key locates the row"),
            [item(1, 10, "a")]
        );
        assert!(matches!(
            refusal(
                items,
                vec![item(1, 11, "a")],
                Event::update(
                    items,
                    vec![Value::Missing; 3],
                    vec![Value::Missing, Value::Int(11), Value::String("a".into())]
                )
            ),
            ReplayError::IncompleteInput(_)
        ));
        assert!(matches!(
            refusal(
                items,
                vec![item(1, 11, "a")],
                Event::insert(items, vec![Value::Int(1), Value::Int(11), Value::Missing])
            ),
            ReplayError::IncompleteInput(_)
        ));
        assert!(matches!(
            refusal(
                tags,
                vec![tag("b", 5)],
                Event::update(
                    tags,
                    vec![Value::String("b".into()), Value::Missing],
                    tag("b", 5)
                )
            ),
            ReplayError::IncompleteInput(_)
        ));
        assert!(matches!(
            refusal(
                items,
                vec![item(1, 10, "a"), item(2, 20, "b")],
                Event::update(items, item(1, 10, "a"), item(2, 20, "b"))
            ),
            ReplayError::InputConflict(_)
        ));
    }
}

/// An event the captured rows contradict or whose images cannot restore a row is refused, and
/// an event on a table outside the capture is skipped.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn a_rewind_refuses_what_it_cannot_undo() {
    {
        let items = table("items");
        let notes = table("notes");
        let captured = || vec![item(1, 11, "a")];
        let refusal = |events: &[Event]| match rewind(&engine(), items, captured(), 2, events) {
            Err(DurableError::Replay(error)) => error,
            other => panic!("a replay refusal, got {other:?}"),
        };
        let conflict = |error| matches!(error, ReplayError::InputConflict(_));
        let incomplete = |error| matches!(error, ReplayError::IncompleteInput(_));

        assert!(conflict(refusal(&[at(
            Event::insert(items, item(2, 20, "b")),
            2
        )])));
        assert!(conflict(refusal(&[at(
            Event::insert(items, item(1, 12, "a")),
            2
        )])));
        assert!(conflict(refusal(&[at(
            Event::update(items, item(1, 10, "a"), item(1, 12, "a")),
            2
        )])));
        assert!(conflict(refusal(&[at(
            Event::delete(items, item(1, 10, "a")),
            2
        )])));
        assert!(incomplete(refusal(&[at(
            Event::update(
                items,
                vec![Value::Int(1), Value::Missing, Value::String("a".into())],
                item(1, 11, "a")
            ),
            2
        )])));
        assert!(incomplete(refusal(&[at(
            Event::delete(items, vec![Value::Int(2), Value::Missing, Value::Missing]),
            2
        )])));
        assert!(incomplete(refusal(&[at(Event::truncate(items), 2)])));
        assert!(conflict(refusal(&[at(
            Event::update(items, item(2, 20, "b"), item(3, 20, "b")),
            2
        )])));
        assert!(incomplete(refusal(&[at(
            Event::update(
                items,
                item(1, 10, "a"),
                vec![
                    Value::String("1".into()),
                    Value::Int(11),
                    Value::String("a".into())
                ]
            ),
            2
        )])));
        let tags = table("tags");
        assert!(matches!(
            rewind(
                &engine(),
                tags,
                vec![tag("a", 1)],
                2,
                &[at(Event::update(tags, tag("b", 2), tag("b", 5)), 2)],
            ),
            Err(DurableError::Replay(ReplayError::InputConflict(_)))
        ));

        assert_eq!(
            rewind(
                &engine(),
                items,
                captured(),
                2,
                &[
                    at(Event::truncate(notes), 2),
                    at(Event::insert(notes, vec![Value::Int(1), Value::Null]), 2),
                ],
            )
            .expect("the rewind"),
            captured()
        );
    }

    {
        let items = table("items");
        assert!(matches!(
            rewind(
                &engine(),
                items,
                vec![item(1, 11, "a"), item(1, 12, "b")],
                1,
                &[]
            ),
            Err(DurableError::Replay(ReplayError::InputConflict(_)))
        ));
        let capture = || ReplayTable {
            table_id: items,
            rows: vec![item(1, 11, "a")],
        };
        assert!(matches!(
            engine().rewind_capture(vec![capture(), capture()], &PgLsn(1), &[]),
            Err(DurableError::Replay(ReplayError::InvalidState(_)))
        ));
    }

    {
        let items = table("items");
        let insert = |lsn| at(Event::insert(items, item(2, 20, "b")), lsn);
        let refused =
            |to, events: &[Event]| rewind(&engine(), items, vec![item(2, 20, "b")], to, events);

        assert!(matches!(
            refused(2, &[insert(1)]),
            Err(DurableError::EventBoundary)
        ));
        assert!(matches!(
            refused(2, &[insert(3)]),
            Err(DurableError::EventBoundary)
        ));
        assert!(matches!(
            refused(3, &[insert(3), at(Event::truncate(table("notes")), 2)]),
            Err(DurableError::EventBoundary)
        ));
        assert!(matches!(
            refused(2, &[Event::insert(items, item(2, 20, "b"))]),
            Err(DurableError::EventBoundary)
        ));
        assert!(matches!(
            refused(0, &[]),
            Err(DurableError::BootstrapBoundary)
        ));
        assert_eq!(
            refused(1, &[]).expect("a capture at the boundary"),
            [item(2, 20, "b")]
        );
    }
}

/// A capture position inside a transaction is refused, and the row positions of the commit a
/// capture stands at rewind.
#[test]
fn a_rewind_takes_row_positions_up_to_the_capture_commit() {
    type RowEvent = TestEvent<Pg18, PgCommitPosition>;

    let items = table("items");
    let engine = DurableEngine::<RowEvent, DefaultIds>::new(
        SubscriptionEngine::new(catalog()),
        DurableContext {
            source: SOURCE.to_vec(),
            authority: b"policy-1".to_vec(),
        },
        PgCommitPosition::at_commit(PgLsn(1), PgXid(1)),
    )
    .expect("durable engine");
    let events = [1, 2].map(|ordinal| {
        RowEvent::insert(items, item(ordinal, 10, "a")).with_checkpoint(PgCommitPosition::new(
            PgLsn(2),
            PgXid(2),
            ordinal.cast_unsigned(),
        ))
    });
    let rewind = |at| {
        engine.rewind_capture(
            vec![ReplayTable {
                table_id: items,
                rows: vec![item(1, 10, "a"), item(2, 10, "a")],
            }],
            &at,
            &events,
        )
    };

    assert!(matches!(
        rewind(PgCommitPosition::new(PgLsn(2), PgXid(2), 2)),
        Err(DurableError::EventBoundary)
    ));
    let rewound = rewind(PgCommitPosition::at_commit(PgLsn(2), PgXid(2))).expect("the rewind");
    assert_eq!(rewound[0].rows, [] as [Row; 0]);
}
