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
        use crate::backend::{MeanRule, SumRule};
        let mut promoted = None;
        let family = match self.subject {
            HavingSubject::RowCount | HavingSubject::Aggregate(HavingFunction::CountColumn) => {
                ScalarFamily::Int
            }
            HavingSubject::Aggregate(HavingFunction::Sum) => match rule.total {
                SumRule::Integer => ScalarFamily::Int,
                SumRule::IntegerPromotingToDouble => {
                    promoted = Some(ScalarFamily::Float);
                    ScalarFamily::Int
                }
                SumRule::Decimal { .. } => ScalarFamily::Decimal,
                SumRule::Single | SumRule::Double => ScalarFamily::Float,
                SumRule::Interval => ScalarFamily::Interval,
            },
            HavingSubject::Aggregate(HavingFunction::Avg) => match (rule.total, rule.mean) {
                (SumRule::Interval, _) => ScalarFamily::Interval,
                (SumRule::Single | SumRule::Double, _) | (_, MeanRule::Double) => {
                    ScalarFamily::Float
                }
                (_, MeanRule::Exact) => ScalarFamily::Decimal,
            },
            HavingSubject::Aggregate(
                HavingFunction::VarPop
                | HavingFunction::VarSamp
                | HavingFunction::StddevPop
                | HavingFunction::StddevSamp,
            ) => ScalarFamily::Float,
        };
        self.threshold.widening::<V>(family).is_some()
            && promoted.is_none_or(|family| self.threshold.widening::<V>(family).is_some())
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
                    Total::Integer { value, reals, .. } if reals.is_zero() => {
                        self.threshold.integer::<V>(*value)
                    }
                    Total::Integer { .. } => self.threshold.number::<V>(&accumulator.total.value()),
                    Total::Decimal { value, .. } => self.threshold.decimal::<V>(value),
                    Total::Single(parts, _) | Total::Double(parts, _) => {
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

    fn float_width<V: PgVersion + 'static>(
        &self,
        left: f64,
    ) -> Result<Option<Ordering>, SumOutOfRange> {
        if self.family != ScalarFamily::Float && !self.float.is_finite() {
            return Err(SumOutOfRange);
        }
        Ok(Postgres::<V>::FLOAT_ORDER.compare(left, self.float))
    }

    fn integer<V: PgVersion + 'static>(
        &self,
        left: i64,
    ) -> Result<Option<Ordering>, SumOutOfRange> {
        match self.widening::<V>(ScalarFamily::Int) {
            Some(NumericWidening::AtFloatWidth) => {
                self.float_width::<V>(crate::backend::widen_i64_to_f64(left))
            }
            Some(NumericWidening::Exact) => Ok(self.integer.as_ref().map_or_else(
                || Postgres::<V>::FLOAT_ORDER.compare(0.0, self.float),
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
                self.float_width::<V>(left)
            }
            Some(NumericWidening::Exact) => Ok(self.exact.as_ref().map_or_else(
                || Postgres::<V>::FLOAT_ORDER.compare(0.0, self.float),
                |right| Some(left.cmp(right)),
            )),
            None => Ok(None),
        }
    }

    fn float<V: PgVersion + 'static>(&self, left: f64) -> Result<Option<Ordering>, SumOutOfRange> {
        match self.widening::<V>(ScalarFamily::Float) {
            Some(NumericWidening::AtFloatWidth) => self.float_width::<V>(left),
            // Break rounded equality using the constant's exact boundary.
            Some(NumericWidening::Exact) => Ok(Postgres::<V>::FLOAT_ORDER
                .compare(left, self.float)
                .map(|ordering| ordering.then(self.float_residual))),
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
    use super::{NumericThreshold, SumOutOfRange};
    use crate::backend::{Pg18, PgVersion};
    use crate::NumericValue;
    use core::cmp::Ordering;

    fn compare<V: PgVersion + 'static>(value: &NumericValue, literal: &str) -> Option<Ordering> {
        NumericThreshold::new::<V>(literal)
            .expect("the numeric literal parses")
            .number::<V>(value)
            .expect("the comparison stays in range")
    }

    #[test]
    fn integer_comparisons_preserve_fractional_and_range_boundaries() {
        for (integer, literal, ordering) in [
            (9_007_199_254_740_993, "9007199254740992", Ordering::Greater),
            (
                9_007_199_254_740_993,
                "9007199254740992.5",
                Ordering::Greater,
            ),
            (i64::MAX, "9223372036854775807", Ordering::Equal),
            (i64::MAX, "9223372036854775807.5", Ordering::Less),
            (i64::MIN, "-9223372036854775808.5", Ordering::Greater),
            (i64::MIN, "-9223372036854775807.5", Ordering::Less),
            (0, "1e-10000", Ordering::Less),
            (0, "-1e-10000", Ordering::Greater),
            (i64::MAX, "1e10000", Ordering::Less),
            (i64::MIN, "-1e10000", Ordering::Greater),
        ] {
            assert_eq!(
                compare::<Pg18>(&NumericValue::Integer(integer), literal),
                Some(ordering),
                "{integer} against {literal}"
            );
        }
    }

    #[test]
    fn overflowing_float_coercion_fails_instead_of_comparing_infinities() {
        let threshold = NumericThreshold::new::<Pg18>("1e10000").expect("an exact literal");
        assert_eq!(threshold.float::<Pg18>(1.0), Err(SumOutOfRange));
    }
}
