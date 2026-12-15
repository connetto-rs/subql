//! Arithmetic over PostgreSQL intervals and the dates and times they move.
//!
//! Registration admits these pairs only on the engine that has an interval,
//! and only those whose answer does not depend on the session's time zone.
//! A timestamp PostgreSQL answers that `chrono` does not carry, an infinite
//! one or one past the year 262142, is refused for the row with
//! [`EvaluationRefusal::DatetimeUnrepresentable`].

use core::any::Any;

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use sql_values::postgres::{IntervalError, PgInterval, ShiftError};

use super::refusal::{ArithmeticOp, EvaluationRefusal};
use crate::backend::chrono_bridge::{time_from_pg, time_to_pg, timestamp_from_pg, timestamp_to_pg};
use crate::backend::{Backend, Interval, Value};

/// `a + b` over an interval and a date, time or interval.
///
/// # Errors
///
/// [`EvaluationRefusal::DatetimeOutOfRange`] where PostgreSQL raises,
/// [`EvaluationRefusal::DatetimeUnrepresentable`] for a timestamp `chrono`
/// does not carry, and [`EvaluationRefusal::OperandKinds`] for a pair it is
/// not computed over.
pub(super) fn add<B: Backend>(a: Value<B>, b: Value<B>) -> Result<Value<B>, EvaluationRefusal> {
    let operation = ArithmeticOp::Add;
    match (a, b) {
        (Value::Interval(x), Value::Interval(y)) => {
            interval(x.span().checked_add(y.span()), operation)
        }
        (Value::Interval(span), other) | (other, Value::Interval(span)) => {
            shifted(other, span, false, operation)
        }
        _ => Err(EvaluationRefusal::OperandKinds { operation }),
    }
}

/// `a - b`: an interval from an interval or a date or time, or two
/// timestamps apart.
///
/// # Errors
///
/// As [`add`].
pub(super) fn subtract<B: Backend>(
    a: Value<B>,
    b: Value<B>,
) -> Result<Value<B>, EvaluationRefusal> {
    let operation = ArithmeticOp::Subtract;
    match (a, b) {
        (Value::Interval(x), Value::Interval(y)) => {
            interval(x.span().checked_sub(y.span()), operation)
        }
        (other, Value::Interval(span)) => shifted(other, span, true, operation),
        (Value::Timestamp(x), Value::Timestamp(y)) => {
            let (x, y) = carriers::<NaiveDateTime, _>(&x, &y, operation)?;
            difference(x, y, operation)
        }
        (Value::TimestampTz(x), Value::TimestampTz(y)) => {
            let (x, y) = carriers::<DateTime<Utc>, _>(&x, &y, operation)?;
            difference(x.naive_utc(), y.naive_utc(), operation)
        }
        _ => Err(EvaluationRefusal::OperandKinds { operation }),
    }
}

/// `interval * number` in either order, as `interval_mul` scales it.
///
/// # Errors
///
/// As [`add`], and [`EvaluationRefusal::DecimalOutsideFloatRange`] for a
/// decimal factor no double holds.
pub(super) fn multiply<B: Backend>(
    a: Value<B>,
    b: Value<B>,
) -> Result<Value<B>, EvaluationRefusal> {
    let operation = ArithmeticOp::Multiply;
    match (a, b) {
        (Value::Interval(span), factor) | (factor, Value::Interval(span)) => {
            let factor = float_factor(&factor, operation)?;
            interval(span.span().checked_mul(factor), operation)
        }
        _ => Err(EvaluationRefusal::OperandKinds { operation }),
    }
}

/// `interval / number`, as `interval_div` divides.
///
/// # Errors
///
/// As [`multiply`], and [`EvaluationRefusal::DivisionByZero`] for a zero
/// divisor, which PostgreSQL raises on.
pub(super) fn divide<B: Backend>(a: Value<B>, b: Value<B>) -> Result<Value<B>, EvaluationRefusal> {
    let operation = ArithmeticOp::Divide;
    match (a, b) {
        (Value::Interval(span), divisor) => {
            let divisor = float_factor(&divisor, operation)?;
            interval(span.span().checked_div(divisor), operation)
        }
        _ => Err(EvaluationRefusal::OperandKinds { operation }),
    }
}

/// `-interval`.
///
/// # Errors
///
/// [`EvaluationRefusal::DatetimeOutOfRange`] for a field at its minimum.
pub(super) fn negate<B: Backend>(a: &Value<B>) -> Result<Value<B>, EvaluationRefusal> {
    let operation = ArithmeticOp::Negate;
    match a {
        Value::Interval(span) => interval(span.span().checked_neg(), operation),
        _ => Err(EvaluationRefusal::OperandKinds { operation }),
    }
}

/// An interval answer as a value, PostgreSQL's error as the row's refusal.
fn interval<B: Backend>(
    result: Result<PgInterval, IntervalError>,
    operation: ArithmeticOp,
) -> Result<Value<B>, EvaluationRefusal> {
    result
        .map(|answer| Value::Interval(Interval::from(answer)))
        .map_err(|error| match error {
            IntervalError::DivisionByZero => EvaluationRefusal::DivisionByZero { operation },
            _ => EvaluationRefusal::DatetimeOutOfRange { operation },
        })
}

/// `later - earlier` of two timestamps.
fn difference<B: Backend>(
    later: NaiveDateTime,
    earlier: NaiveDateTime,
    operation: ArithmeticOp,
) -> Result<Value<B>, EvaluationRefusal> {
    let out_of_range = EvaluationRefusal::DatetimeOutOfRange { operation };
    let later = timestamp_to_pg(&later).ok_or(out_of_range)?;
    let earlier = timestamp_to_pg(&earlier).ok_or(out_of_range)?;
    PgInterval::timestamp_difference(later, earlier)
        .map(|answer| Value::Interval(Interval::from(answer)))
        .map_err(|error| refusal(error, operation))
}

/// A date, time or timestamp moved by `span`, forward or back.
fn shifted<B: Backend>(
    at: Value<B>,
    span: Interval,
    subtract: bool,
    operation: ArithmeticOp,
) -> Result<Value<B>, EvaluationRefusal> {
    let span = span.span();
    // A carrier outside PostgreSQL's range is one the server raises on, and
    // a result `chrono` does not carry is one it answers.
    let out_of_range = EvaluationRefusal::DatetimeOutOfRange { operation };
    let unrepresentable = EvaluationRefusal::DatetimeUnrepresentable { operation };
    // A time moves by the clock alone, so months and days that cannot be
    // negated never refuse it.
    if let Value::Time(at) = at {
        let at = carrier::<NaiveTime, _>(&at, operation)?;
        let at = time_to_pg(&at).ok_or(out_of_range)?;
        let moved = if subtract {
            span.subtract_from_time(at)
        } else {
            span.add_to_time(at)
        };
        let moved = moved.map_err(|error| refusal(error, operation))?;
        let moved = time_from_pg(moved).ok_or(unrepresentable)?;
        return same::<B::Time, _>(moved, operation).map(Value::Time);
    }
    let shift = |at: NaiveDateTime| {
        let at = timestamp_to_pg(&at).ok_or(out_of_range)?;
        if subtract {
            span.subtract_from_timestamp(at)
        } else {
            span.add_to_timestamp(at)
        }
        .map_err(|error| refusal(error, operation))
        .and_then(|moved| timestamp_from_pg(moved).ok_or(unrepresentable))
    };
    match at {
        Value::Timestamp(at) => {
            let moved = shift(naive::<B>(&at, operation)?)?;
            same::<B::Timestamp, _>(moved, operation).map(Value::Timestamp)
        }
        // A date moves as the timestamp at its midnight, and answers one.
        Value::Date(day) => {
            let day = carrier::<NaiveDate, _>(&day, operation)?;
            let moved = shift(day.and_time(NaiveTime::MIN))?;
            same::<B::Timestamp, _>(moved, operation).map(Value::Timestamp)
        }
        // Only an interval without months or days is admitted, whose result
        // no time zone moves.
        Value::TimestampTz(at) if span.months == 0 && span.days == 0 => {
            let moved = shift(instant::<B>(&at, operation)?.naive_utc())?;
            same::<B::TimestampTz, _>(moved.and_utc(), operation).map(Value::TimestampTz)
        }
        _ => Err(EvaluationRefusal::OperandKinds { operation }),
    }
}

const fn refusal(error: ShiftError, operation: ArithmeticOp) -> EvaluationRefusal {
    match error {
        ShiftError::TimestampOutOfRange
        | ShiftError::IntervalOutOfRange
        | ShiftError::InfiniteIntervalAddedToTime
        | ShiftError::InfiniteIntervalSubtractedFromTime => {
            EvaluationRefusal::DatetimeOutOfRange { operation }
        }
    }
}

/// A backend's carrier read as the `chrono` type PostgreSQL's carries.
fn carrier<T: Any + Copy, C: Any>(
    value: &C,
    operation: ArithmeticOp,
) -> Result<T, EvaluationRefusal> {
    (value as &dyn Any)
        .downcast_ref::<T>()
        .copied()
        .ok_or(EvaluationRefusal::OperandKinds { operation })
}

/// Two carriers of one type read as the `chrono` type PostgreSQL's carries.
fn carriers<T: Any + Copy, C: Any>(
    x: &C,
    y: &C,
    operation: ArithmeticOp,
) -> Result<(T, T), EvaluationRefusal> {
    let read = |value: &C| (value as &dyn Any).downcast_ref::<T>().copied();
    read(x)
        .zip(read(y))
        .ok_or(EvaluationRefusal::OperandKinds { operation })
}

fn naive<B: Backend>(
    value: &B::Timestamp,
    operation: ArithmeticOp,
) -> Result<NaiveDateTime, EvaluationRefusal> {
    carrier::<NaiveDateTime, _>(value, operation)
}

fn instant<B: Backend>(
    value: &B::TimestampTz,
    operation: ArithmeticOp,
) -> Result<DateTime<Utc>, EvaluationRefusal> {
    carrier::<DateTime<Utc>, _>(value, operation)
}

/// A `chrono` result as the backend's own carrier of it.
fn same<C: Any + Clone, T: Any>(value: T, operation: ArithmeticOp) -> Result<C, EvaluationRefusal> {
    (&value as &dyn Any)
        .downcast_ref::<C>()
        .cloned()
        .ok_or(EvaluationRefusal::OperandKinds { operation })
}

/// A number as the `double precision` PostgreSQL scales an interval by: an
/// integer cast as C casts it, a decimal read back from its text as
/// `numeric_float8` reads it.
fn float_factor<B: Backend>(
    value: &Value<B>,
    operation: ArithmeticOp,
) -> Result<f64, EvaluationRefusal> {
    match value {
        // C's `(float8) int8`, rounding past 2^53 as PostgreSQL does.
        #[allow(clippy::cast_precision_loss)]
        Value::Int(int) => carrier::<i64, _>(int, operation).map(|int| int as f64),
        Value::Float(float) => carrier::<f64, _>(float, operation),
        Value::Decimal(decimal) => crate::backend::ScalarText::scalar_text(decimal)
            .parse::<f64>()
            .ok()
            .filter(|float| float.is_finite())
            .ok_or(EvaluationRefusal::DecimalOutsideFloatRange),
        _ => Err(EvaluationRefusal::OperandKinds { operation }),
    }
}
