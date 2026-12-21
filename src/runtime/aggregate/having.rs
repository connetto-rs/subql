use super::{AggAccumulator, FoldRule, SumOutOfRange, Total};
use crate::backend::{Backend, NumericWidening, PgVersion, Postgres, ScalarFamily};
use crate::compiler::sql_shape::HavingFunction;
use crate::{AggHaving, AggValue, HavingOp, HavingSubject, NumericValue};
use bigdecimal::{BigDecimal, FromPrimitive, ToPrimitive};
use core::cmp::Ordering;

/// A grouped predicate with its constant conversions cached.
#[derive(serde::Serialize)]
pub struct GroupHaving {
    subject: HavingSubject,
    op: HavingOp,
    threshold: NumericThreshold,
}

impl GroupHaving {
    pub(crate) fn new<V: PgVersion + 'static>(having: &AggHaving) -> Option<Self> {
        Some(Self {
            subject: having.subject,
            op: having.op,
            threshold: NumericThreshold::new::<V>(&having.threshold)?,
        })
    }

    pub(crate) fn comparisons_served<V: PgVersion + 'static>(&self, rule: FoldRule) -> bool {
        use crate::backend::SumRule;
        let family = match self.subject {
            HavingSubject::RowCount | HavingSubject::Aggregate(HavingFunction::CountColumn) => {
                ScalarFamily::Int
            }
            HavingSubject::Aggregate(HavingFunction::Sum) => match rule.total {
                SumRule::Integer => ScalarFamily::Int,
                SumRule::Decimal { .. } => ScalarFamily::Decimal,
                SumRule::Single | SumRule::Double => ScalarFamily::Float,
                SumRule::Interval => ScalarFamily::Interval,
            },
            HavingSubject::Aggregate(HavingFunction::Avg) => match rule.total {
                SumRule::Interval => ScalarFamily::Interval,
                SumRule::Single | SumRule::Double => ScalarFamily::Float,
                SumRule::Integer | SumRule::Decimal { .. } => ScalarFamily::Decimal,
            },
            HavingSubject::Aggregate(
                HavingFunction::VarPop
                | HavingFunction::VarSamp
                | HavingFunction::StddevPop
                | HavingFunction::StddevSamp,
            ) => ScalarFamily::Float,
        };
        self.threshold.widening::<V>(family).is_some()
    }

    pub(crate) fn passes<V: PgVersion + 'static>(
        &self,
        rows: i64,
        accumulator: &AggAccumulator,
    ) -> Result<bool, SumOutOfRange> {
        let ordering = match self.subject {
            HavingSubject::RowCount => self.threshold.integer::<V>(rows),
            HavingSubject::Aggregate(HavingFunction::CountColumn) => {
                self.threshold.integer::<V>(accumulator.contributions)
            }
            HavingSubject::Aggregate(HavingFunction::Sum) => {
                if accumulator.contributions == 0 {
                    return Ok(false);
                }
                match &accumulator.total {
                    Total::Integer { value } => self.threshold.integer::<V>(*value),
                    Total::Decimal { value, .. } => self.threshold.decimal::<V>(value),
                    Total::Single(parts) | Total::Double(parts) => {
                        self.threshold.float::<V>(parts.value())
                    }
                    // A numeric threshold never compares with an interval,
                    // and registration reads any such condition instead.
                    Total::Interval(_) => Ok(None),
                }
            }
            HavingSubject::Aggregate(function) => match accumulator.value_as(function) {
                AggValue::CountStar(count) | AggValue::CountColumn(count) => {
                    self.threshold.integer::<V>(count)
                }
                AggValue::Sum(value) | AggValue::Avg(value) => match value {
                    Some(value) => self.threshold.number::<V>(&value),
                    None => return Ok(false),
                },
                AggValue::VarPop(value)
                | AggValue::VarSamp(value)
                | AggValue::StddevPop(value)
                | AggValue::StddevSamp(value) => match value {
                    Some(value) => self.threshold.float::<V>(value),
                    None => return Ok(false),
                },
            },
        }?;
        Ok(ordering.is_some_and(|ordering| self.op.admits(ordering)))
    }
}

struct NumericThreshold {
    family: ScalarFamily,
    exact: Option<BigDecimal>,
    float: f64,
    integer: Option<IntegerThreshold>,
    float_residual: Ordering,
}

impl serde::Serialize for NumericThreshold {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use crate::backend::{
            declared_type_of, FloatWidth, IntWidth, NoCustom, ScalarKind, TextWidth,
        };

        let kind = ScalarKind::<NoCustom>::Builtin(declared_type_of(
            self.family,
            IntWidth::SixtyFour,
            FloatWidth::Double,
            TextWidth::Varying,
        ));
        serde::Serialize::serialize(&(kind, &self.exact, self.float), serializer)
    }
}

impl NumericThreshold {
    fn new<V: PgVersion + 'static>(text: &str) -> Option<Self> {
        let family = Postgres::<V>::numeric_literal_family(text);
        let float = sql_values::parse_f64(text)?;
        let exact = if family == ScalarFamily::Float {
            BigDecimal::from_f64(float)
        } else {
            Some(sql_values::parse_decimal(text)?)
        };
        let integer = exact.as_ref().map(IntegerThreshold::new);
        let float_residual = exact.as_ref().map_or(Ordering::Equal, |exact| {
            BigDecimal::from_f64(float).map_or_else(
                || {
                    if float.is_sign_negative() {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                },
                |rounded| rounded.cmp(exact),
            )
        });
        Some(Self {
            family,
            exact,
            float,
            integer,
            float_residual,
        })
    }

    fn widening<V: PgVersion + 'static>(&self, left: ScalarFamily) -> Option<NumericWidening> {
        if left == self.family {
            Some(if left == ScalarFamily::Float {
                NumericWidening::AtFloatWidth
            } else {
                NumericWidening::Exact
            })
        } else {
            Postgres::<V>::numeric_widening(left, self.family)
        }
    }

    fn float_width(&self, left: f64) -> Result<Option<Ordering>, SumOutOfRange> {
        if self.family != ScalarFamily::Float && !self.float.is_finite() {
            return Err(SumOutOfRange);
        }
        Ok(Some(crate::backend::float_order(left, self.float)))
    }

    fn integer<V: PgVersion + 'static>(
        &self,
        left: i64,
    ) -> Result<Option<Ordering>, SumOutOfRange> {
        match self.widening::<V>(ScalarFamily::Int) {
            Some(NumericWidening::AtFloatWidth) => {
                self.float_width(crate::backend::widen_i64_to_f64(left))
            }
            Some(NumericWidening::Exact) => Ok(self.integer.as_ref().map_or_else(
                || Some(crate::backend::float_order(0.0, self.float)),
                |threshold| Some(threshold.compare(left)),
            )),
            None => Ok(None),
        }
    }

    fn decimal<V: PgVersion + 'static>(
        &self,
        left: &BigDecimal,
    ) -> Result<Option<Ordering>, SumOutOfRange> {
        match self.widening::<V>(ScalarFamily::Decimal) {
            Some(NumericWidening::AtFloatWidth) => {
                let left = left
                    .to_f64()
                    .filter(|value| value.is_finite())
                    .ok_or(SumOutOfRange)?;
                self.float_width(left)
            }
            Some(NumericWidening::Exact) => Ok(self.exact.as_ref().map_or_else(
                || Some(crate::backend::float_order(0.0, self.float)),
                |right| Some(left.cmp(right)),
            )),
            None => Ok(None),
        }
    }

    fn float<V: PgVersion + 'static>(&self, left: f64) -> Result<Option<Ordering>, SumOutOfRange> {
        match self.widening::<V>(ScalarFamily::Float) {
            Some(NumericWidening::AtFloatWidth) => self.float_width(left),
            // Break rounded equality using the constant's exact boundary.
            Some(NumericWidening::Exact) => Ok(Some(
                crate::backend::float_order(left, self.float).then(self.float_residual),
            )),
            None => Ok(None),
        }
    }

    fn number<V: PgVersion + 'static>(
        &self,
        left: &NumericValue,
    ) -> Result<Option<Ordering>, SumOutOfRange> {
        match left {
            NumericValue::Integer(value) => self.integer::<V>(*value),
            NumericValue::Decimal(value) => self.decimal::<V>(value),
            NumericValue::Double(value) => self.float::<V>(*value),
            NumericValue::Interval(_) => Ok(None),
        }
    }
}

enum IntegerThreshold {
    Below,
    Above,
    Within { integer: i64, residual: Ordering },
}

impl IntegerThreshold {
    fn new(value: &BigDecimal) -> Self {
        if value < &BigDecimal::from(i64::MIN) {
            return Self::Below;
        }
        if value > &BigDecimal::from(i64::MAX) {
            return Self::Above;
        }
        let integer = if value > &BigDecimal::from(-1) && value < &BigDecimal::from(1) {
            0
        } else {
            value
                .to_i64()
                .expect("a bounded decimal has an integer part")
        };
        Self::Within {
            integer,
            residual: BigDecimal::from(integer).cmp(value),
        }
    }

    fn compare(&self, left: i64) -> Ordering {
        match self {
            Self::Below => Ordering::Greater,
            Self::Above => Ordering::Less,
            Self::Within { integer, residual } => match left.cmp(integer) {
                Ordering::Equal => *residual,
                ordering => ordering,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::backend::{Pg18, Postgres, Value};
    use crate::testing::TestEvent;
    use crate::{DefaultIds, SubscriptionEngine, SubscriptionRequest};

    /// Register a grouped `SUM(amount) {comparison} {literal}` on `totals`
    /// and seed it with no groups.
    fn register_unseeded(
        engine: &mut SubscriptionEngine<TestEvent<Pg18>, DefaultIds>,
        comparison: &str,
        literal: &str,
    ) -> crate::SubscriptionId {
        let registered = engine
            .register(SubscriptionRequest::new(
                7,
                format!("SELECT category, SUM(amount) FROM totals GROUP BY category HAVING SUM(amount) {comparison} {literal}"),
            ))
            .expect("the grouped aggregate registers");
        crate::Install::install(
            engine,
            registered.subscription_id,
            crate::AggregateSeedInstall {
                rows: vec![],
                fence: None,
            },
        )
        .expect("the empty groups seed");
        registered.subscription_id
    }

    #[test]
    fn integer_comparisons_preserve_fractional_and_range_boundaries() {
        let database = crate::testdb::database(
            "CREATE TABLE totals (id INTEGER PRIMARY KEY, category INTEGER, amount BIGINT);",
        );
        let table = crate::catalog_helpers::table_id::<Postgres>(&database, "totals")
            .expect("the table exists");
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(database);
        for (integer, literal, operator) in [
            (9_007_199_254_740_993_i64, "9007199254740992", ">"),
            (9_007_199_254_740_993, "9007199254740992.5", ">"),
            (i64::MAX, "9223372036854775807", "="),
            (i64::MAX, "9223372036854775807.5", "<"),
            (i64::MIN, "-9223372036854775808.5", ">"),
            (i64::MIN, "-9223372036854775807.5", "<"),
            (0, "1e-10000", "<"),
            (0, "-1e-10000", ">"),
            (i64::MAX, "1e10000", "<"),
            (i64::MIN, "-1e10000", ">"),
        ] {
            for (comparison, visible) in [
                (operator, true),
                (
                    match operator {
                        ">" => "<=",
                        "<" => ">=",
                        _ => "<>",
                    },
                    false,
                ),
            ] {
                let subscription = register_unseeded(&mut engine, comparison, literal);
                let output = engine
                    .aggregate_updates(&TestEvent::insert(
                        table,
                        vec![Value::Int(1), Value::Int(1), Value::Int(integer)],
                    ))
                    .expect("the boundary comparison folds");
                assert_eq!(output.transitions, []);
                assert_eq!(
                    output.updates.len(),
                    usize::from(visible),
                    "{integer} {comparison} {literal}"
                );
                if visible {
                    assert_eq!(
                        output.updates[0].folded_value(),
                        Some(crate::AggValue::Sum(Some(crate::NumericValue::Decimal(
                            integer.into()
                        )),))
                    );
                }
                assert!(engine.unregister_subscription(subscription));
            }
        }
        let database = crate::testdb::database(
            "CREATE TABLE totals (id INTEGER PRIMARY KEY, category INTEGER, amount DOUBLE PRECISION);",
        );
        let table = crate::catalog_helpers::table_id::<Postgres>(&database, "totals")
            .expect("the table exists");
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(database);
        for (number, literal, comparison) in [
            (1.5, "1.25", ">"),
            (9_007_199_254_740_992.0, "9007199254740993", "="),
            (1e20, "1e19", ">"),
        ] {
            let subscription = register_unseeded(&mut engine, comparison, literal);
            let output = engine
                .aggregate_updates(&TestEvent::insert(
                    table,
                    vec![Value::Int(1), Value::Int(1), Value::Float(number)],
                ))
                .expect("the floating comparison folds");
            assert_eq!(output.transitions, []);
            assert_eq!(output.updates.len(), 1);
            assert_eq!(
                output.updates[0].folded_value(),
                Some(crate::AggValue::Sum(Some(crate::NumericValue::Double(
                    number
                )),))
            );
            assert!(engine.unregister_subscription(subscription));
        }
    }

    #[test]
    fn overflowing_float_coercion_fails_instead_of_comparing_infinities() {
        let database = crate::testdb::database(
            "CREATE TABLE totals (id INTEGER PRIMARY KEY, category INTEGER, amount DOUBLE PRECISION);",
        );
        let table = crate::catalog_helpers::table_id::<Postgres>(&database, "totals")
            .expect("the table exists");
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(database);
        let registered = engine.register(SubscriptionRequest::new(7,
            "SELECT category, SUM(amount) FROM totals GROUP BY category HAVING SUM(amount) < 1e10000",
        )).expect("the grouped aggregate registers");
        crate::Install::install(
            &mut engine,
            registered.subscription_id,
            crate::AggregateSeedInstall {
                rows: vec![],
                fence: None,
            },
        )
        .expect("the empty groups seed");
        let output = engine
            .aggregate_updates(&TestEvent::insert(
                table,
                vec![Value::Int(1), Value::Int(1), Value::Float(1.0)],
            ))
            .expect("the comparison stops maintenance");
        assert!(output.updates.is_empty());
        assert_eq!(output.transitions.len(), 1);
        assert_eq!(
            output.transitions[0].subscription_id,
            registered.subscription_id
        );
        assert_eq!(
            output.transitions[0].reason,
            crate::MaintenanceStopReason::SumOutOfRange { table_id: table }
        );
    }
}
