//! PostgreSQL interval arithmetic answered in process.
//!
//! Every expected answer is PostgreSQL's, measured on 16 and 18: months
//! added to the calendar month with the day clamped, `interval * number`
//! cascading what a month and a day leave over, `timestamp - timestamp`
//! carrying whole days into the days field, and a time wrapping in its day.

#![allow(clippy::unwrap_used)]

use crate::common::semantics::{notifies, register};

const HUGE_AMOUNT: &str = concat!(
    "99999999999999999999999999999999999999999999999999",
    "99999999999999999999999999999999999999999999999999",
    "99999999999999999999999999999999999999999999999999",
    "99999999999999999999999999999999999999999999999999",
    "99999999999999999999999999999999999999999999999999",
    "99999999999999999999999999999999999999999999999999",
    "99999999999999999999999999999999999999999999999999",
);
use sql_values::postgres::{parse_date, parse_time, parse_timestamp, parse_timestamp_tz};
use subql::backend::{Interval, Pg18, Postgres, Value};
use subql::compiler::vm::refusal::{ArithmeticOp, EvaluationRefusal};

const DDL: &str = "CREATE TABLE shifts (id INT PRIMARY KEY, start TIMESTAMP, zoned TIMESTAMPTZ, \
                   day DATE, clock TIME, span INTERVAL, factor DOUBLE PRECISION, units INT, \
                   amount NUMERIC);";

/// One row's cells, in column order.
struct Shift {
    start: &'static str,
    zoned: &'static str,
    day: &'static str,
    clock: &'static str,
    span: &'static str,
    factor: f64,
    units: i64,
    amount: &'static str,
}

const SHIFT: Shift = Shift {
    start: "2024-01-31 10:00:00",
    zoned: "2024-03-01 00:00:00+00",
    day: "2024-01-31",
    clock: "23:30:00",
    span: "1 mon 1 day 00:00:01",
    factor: 1.5,
    units: 3,
    amount: "0.3333",
};

impl Shift {
    fn cells(&self) -> Vec<Value<Postgres>> {
        vec![
            Value::Int(1),
            Value::Timestamp(parse_timestamp(self.start).expect("valid timestamp")),
            Value::TimestampTz(parse_timestamp_tz(self.zoned).expect("valid instant")),
            Value::Date(parse_date(self.day).expect("valid date")),
            Value::Time(parse_time(self.clock).expect("valid time")),
            Value::Interval(Interval::parse(self.span).unwrap()),
            Value::Float(self.factor),
            Value::Int(self.units),
            Value::Decimal(crate::common::decimal(self.amount)),
        ]
    }
}

fn holds(shift: &Shift, predicate: &str) -> bool {
    notifies::<Pg18>(
        DDL,
        "shifts",
        &format!("SELECT * FROM shifts WHERE {predicate}"),
        shift.cells(),
    )
}

/// Each predicate is true of the row and its neighbour by a microsecond is
/// not, so an answer off by any amount fails one of the two.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one contract checked across its cases"
)]
fn arithmetic_answers_as_postgres_answers() {
    {
        for (predicate, wrong) in [
            (
                "start + span = '2024-03-01 10:00:01'",
                "start + span = '2024-03-01 10:00:01.000001'",
            ),
            (
                "span + start = '2024-03-01 10:00:01'",
                "span + start = '2024-03-01 10:00:00'",
            ),
            (
                "start + interval '1 mon' = '2024-02-29 10:00:00'",
                "start + interval '1 mon' = '2024-03-02 10:00:00'",
            ),
            (
                "start - interval '1 mon' = '2023-12-31 10:00:00'",
                "start - interval '1 mon' = '2024-01-01 10:00:00'",
            ),
            (
                "start + '1 day' = '2024-02-01 10:00:00'",
                "start + '1 day' = '2024-02-01 10:00:01'",
            ),
            (
                "start - '2024-01-01 00:00:00' = '30 days 10:00:00'",
                "start - '2024-01-01 00:00:00' = '30 days 10:00:01'",
            ),
            (
                "day + interval '1 mon 12:00' = '2024-02-29 12:00:00'",
                "day + interval '1 mon 12:00' = '2024-02-29 12:00:01'",
            ),
            (
                "day - interval '1 mon' = '2023-12-31 00:00:00'",
                "day - interval '1 mon' = '2023-12-31 00:00:01'",
            ),
            (
                "clock + interval '1 day 01:00' = '00:30:00'",
                "clock + interval '1 day 01:00' = '00:31:00'",
            ),
            (
                "clock - interval '50:00' = '21:30:00'",
                "clock - interval '50:00' = '21:31:00'",
            ),
            (
                "span * 1.5 = '1 mon 16 days 12:00:01.5'",
                "span * 1.5 = '1 mon 16 days 12:00:01.4'",
            ),
            (
                "span * factor = '1 mon 16 days 12:00:01.5'",
                "factor * span = '1 mon 16 days 12:00:01.6'",
            ),
            (
                "units * span = '3 mons 3 days 00:00:03'",
                "span * units = '3 mons 3 days 00:00:04'",
            ),
            (
                "span * amount = '10 days 07:58:31.0533'",
                "span * amount = '10 days 07:58:31.0534'",
            ),
            (
                "span / units = '10 days 08:00:00.333333'",
                "span / units = '10 days 08:00:00.333334'",
            ),
            (
                "-span = '-1 mons -1 days -00:00:01'",
                "-span = '-1 mons -1 days'",
            ),
            (
                "span + '1 hour' = '1 mon 1 day 01:00:01'",
                "'1 hour' + span = '1 mon 1 day 01:00:02'",
            ),
            (
                "span - interval '1 day' = '1 mon 00:00:01'",
                "span - interval '1 day' = '1 mon 00:00:02'",
            ),
            (
                "zoned + interval '90 minutes' = '2024-03-01 01:30:00+00'",
                "zoned + interval '90 minutes' = '2024-03-01 01:30:01+00'",
            ),
            (
                "zoned - interval '90 minutes' = '2024-02-29 22:30:00+00'",
                "zoned - interval '90 minutes' = '2024-02-29 22:30:01+00'",
            ),
            (
                "zoned + (- interval '90 minutes') = '2024-02-29 22:30:00+00'",
                "zoned + (- interval '90 minutes') = '2024-02-29 22:30:01+00'",
            ),
            (
                "zoned - '2024-01-31 12:00:00+05' = '29 days 17:00:00'",
                "zoned - '2024-01-31 12:00:00+05' = '29 days 17:00:01'",
            ),
            (
                "start + span * 2 > '2024-04-01 00:00:00'",
                "start + span * 2 > '2024-04-02 10:00:02'",
            ),
        ] {
            assert!(holds(&SHIFT, predicate), "{predicate}");
            assert!(!holds(&SHIFT, wrong), "{wrong}");
        }
    }

    {
        let leap = Shift {
            start: "2023-01-31 10:00:00",
            ..SHIFT
        };
        assert!(holds(
            &leap,
            "start + interval '1 mon' = '2023-02-28 10:00:00'"
        ));
        assert!(holds(
            &SHIFT,
            "start + interval '1 mon' = '2024-02-29 10:00:00'"
        ));
    }

    {
        for (span, clock, wrong) in [
            ("-178956970 years -8 mons +01:00:00", "22:30:00", "22:30:01"),
            ("-2147483648 days", "23:30:00", "23:30:01"),
        ] {
            let shift = Shift { span, ..SHIFT };
            assert!(
                holds(&shift, &format!("clock - span = '{clock}'")),
                "{span}"
            );
            assert!(
                !holds(&shift, &format!("clock - span = '{wrong}'")),
                "{span}"
            );
        }
    }

    {
        let shift = Shift {
            clock: "23:59:59",
            span: "2562047788:00:54.775807",
            ..SHIFT
        };
        for moved in ["clock + span", "clock - (-span)"] {
            assert!(
                holds(&shift, &format!("{moved} = '19:59:04.224191'")),
                "{moved}"
            );
            assert!(
                !holds(&shift, &format!("{moved} = '19:59:04.224192'")),
                "{moved}"
            );
        }
    }

    {
        let late = Shift {
            start: "262000-12-31 00:00:00",
            ..SHIFT
        };
        assert_eq!(
            refusals(&late, &["start + interval '33000 years' IS NOT NULL"]),
            [EvaluationRefusal::DatetimeOutOfRange {
                operation: ArithmeticOp::Add
            }]
        );
        for predicate in [
            "start + interval '1000 years' = '263000-12-31 00:00:00'",
            "(start - span) + '1000 years' > '2024-01-01 00:00:00'",
        ] {
            assert!(holds(&late, predicate), "{predicate}");
        }
        let late_zoned = Shift {
            zoned: "262142-12-31 23:59:59+00",
            ..SHIFT
        };
        assert!(holds(
            &late_zoned,
            "zoned + interval '1 hour' = '262143-01-01 00:59:59+00'"
        ));
    }
}

/// The refusal each predicate meets on `shift`, sorted.
fn refusals(shift: &Shift, predicates: &[&str]) -> Vec<EvaluationRefusal> {
    use subql::testing::TestEvent;

    let database = crate::common::catalog(DDL);
    let table = subql::catalog_helpers::table_id::<Postgres>(&database, "shifts").unwrap();
    let mut engine: subql::SubscriptionEngine<TestEvent<Pg18>, subql::DefaultIds> =
        subql::SubscriptionEngine::new(database);

    for (id, predicate) in (1u64..).zip(predicates) {
        let registered = engine
            .register(subql::SubscriptionRequest::new(
                id,
                format!("SELECT * FROM shifts WHERE {predicate}"),
            ))
            .unwrap();
        assert!(registered.not_served_because.is_none(), "{predicate}");
    }
    let notifications = engine
        .consumers(&TestEvent::insert(table, shift.cells()))
        .unwrap();
    assert!(
        notifications.inserted().is_empty(),
        "a refused row reaches no consumer"
    );
    let mut refused: Vec<_> = notifications
        .evaluation_failures()
        .iter()
        .map(|failure| failure.refusal)
        .collect();
    refused.sort_by_key(|refusal| format!("{refusal:?}"));
    refused
}

/// What PostgreSQL raises on is refused for the row, and the subscription
/// is told why.
#[test]
fn a_result_postgres_raises_on_is_refused() {
    {
        assert_eq!(
            refusals(
                &SHIFT,
                &[
                    "start + interval '2147483647 mons' > '2024-01-01 00:00:00'",
                    "span / (units - 3) > '1 day'",
                    "span * 1e10 > '1 day'",
                    "clock + interval 'infinity' > '00:00:00'",
                    "clock - interval 'infinity' > '00:00:00'",
                ]
            ),
            [
                EvaluationRefusal::DatetimeOutOfRange {
                    operation: ArithmeticOp::Add
                },
                EvaluationRefusal::DatetimeOutOfRange {
                    operation: ArithmeticOp::Add
                },
                EvaluationRefusal::DatetimeOutOfRange {
                    operation: ArithmeticOp::Multiply
                },
                EvaluationRefusal::DatetimeOutOfRange {
                    operation: ArithmeticOp::Subtract
                },
                EvaluationRefusal::DivisionByZero {
                    operation: ArithmeticOp::Divide
                },
            ]
        );
    }

    {
        let shift = Shift {
            start: "4713-01-01 00:00:00 BC",
            ..SHIFT
        };
        assert_eq!(
            refusals(&shift, &["start - interval '1 year' IS NOT NULL"]),
            [EvaluationRefusal::DatetimeOutOfRange {
                operation: ArithmeticOp::Subtract
            }]
        );
    }

    {
        let lowest = Shift {
            span: "-178956970 years -8 mons",
            ..SHIFT
        };
        assert_eq!(
            refusals(&lowest, &["start - span IS NOT NULL"]),
            [EvaluationRefusal::DatetimeOutOfRange {
                operation: ArithmeticOp::Subtract
            }]
        );
    }

    {
        let big = Shift {
            amount: HUGE_AMOUNT,
            ..SHIFT
        };
        assert_eq!(
            refusals(
                &big,
                &["span * amount > '1 day'", "span / amount > '1 day'"]
            ),
            [
                EvaluationRefusal::DecimalOutsideFloatRange,
                EvaluationRefusal::DecimalOutsideFloatRange,
            ]
        );
    }
}

/// What stays a read: a `timestamptz` moved by months, days or an interval
/// column, which the session's time zone decides, and the operators
/// PostgreSQL resolves and subql does not evaluate.
#[test]
fn what_postgres_or_the_time_zone_decides_is_read() {
    for predicate in [
        "zoned + span > '2024-01-01 00:00:00+00'",
        "zoned + interval '1 day' > '2024-01-01 00:00:00+00'",
        "zoned - interval '1 mon' > '2024-01-01 00:00:00+00'",
        "clock - '01:00' > '00:00'",
        "span * '2' > '1 day'",
        "start - zoned > '1 day'",
    ] {
        let registered = register::<Pg18>(DDL, &format!("SELECT * FROM shifts WHERE {predicate}"));

        assert!(
            registered.not_served_because.is_some(),
            "{predicate} is served in process"
        );
    }
}

/// The operators PostgreSQL cannot resolve, or resolves to more than one,
/// refuse the subscription with its SQLSTATE.
#[test]
fn what_postgres_cannot_resolve_is_refused() {
    for (predicate, sqlstate) in [
        (
            "zoned + (+ interval '90 minutes') > '2024-01-01 00:00:00+00'",
            "42883",
        ),
        ("day + '1 day' > '2024-01-01'", "42725"),
        ("span % 2 > '1 day'", "42883"),
        ("span - start > '1 day'", "42883"),
        ("2 / span > '1 day'", "42883"),
        ("start + day > '2024-01-01 00:00:00'", "42883"),
        ("factor > (1 + 'a') / 2", "22P02"),
    ] {
        let reason = crate::common::refused_by_postgres::<Pg18>(
            DDL,
            &format!("SELECT * FROM shifts WHERE {predicate}"),
        );
        assert!(reason.contains(sqlstate), "{predicate}: {reason}");
    }
}
