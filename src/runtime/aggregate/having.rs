use super::{AggAccumulator, FoldRule, SumOutOfRange, Total};
use crate::backend::{
    declared_type_of, Backend, FloatWidth, IntWidth, NoCustom, PgVersion, Postgres, ScalarKind,
    SumRule, TextWidth,
};
use crate::compiler::sql_shape::HavingFunction;
use crate::{AggHaving, AggValue, HavingOp, HavingSubject, NumericValue};
use bigdecimal::BigDecimal;
use core::convert::Infallible;
use sql_values::postgres::{
    cast_literal, number_constant, number_literal_type, BuiltinType, CastValue, Literal, PgFloat8,
    PgNumeric, PgValue, PgValueRef,
};
use sqlparser_expr_eval::{
    Callee, ComparisonOperator, Context, PreparedComparison, Resolved, TextRules, Truth, Type,
};

/// A grouped predicate with its constant typed and cast once, as PostgreSQL
/// does while it plans the query.
#[derive(serde::Serialize)]
pub struct GroupHaving {
    subject: HavingSubject,
    op: HavingOp,
    threshold: ThresholdSignature,
    #[serde(skip)]
    constant: PgValue,
    /// The constant cast to `double precision`, `None` when that cast raises.
    #[serde(skip)]
    float_constant: Option<PgFloat8>,
    #[serde(skip)]
    bigint: Option<PreparedComparison>,
    #[serde(skip)]
    numeric: Option<PreparedComparison>,
    #[serde(skip)]
    float: Option<PreparedComparison>,
}

impl GroupHaving {
    pub(crate) fn new<V: PgVersion + 'static>(having: &AggHaving) -> Option<Self> {
        let text = having.threshold.as_str();
        let unsigned = text.strip_prefix('-').unwrap_or(text);
        let constant_type = number_literal_type(unsigned, unsigned.len() != text.len())?;
        let constant = PgValue::from(number_constant(text).ok()?);
        let float_constant = match cast_literal(Literal::Number(text), BuiltinType::DoublePrecision)
        {
            Ok(CastValue::Float8(value)) => Some(value),
            _ => None,
        };
        let operator = having.op.comparison();
        let prepare = |left| {
            PreparedComparison::new(
                &Type::Builtin(left),
                TextRules::ABSENT,
                operator,
                &Type::Builtin(constant_type),
                TextRules::ABSENT,
                &Builtins,
            )
            .filter(PreparedComparison::always_decides)
        };
        Some(Self {
            subject: having.subject,
            op: having.op,
            threshold: ThresholdSignature::new::<V>(text)?,
            constant,
            float_constant,
            bigint: prepare(BuiltinType::Bigint),
            numeric: prepare(BuiltinType::Numeric(None)),
            float: prepare(BuiltinType::DoublePrecision),
        })
    }

    pub(crate) const fn comparisons_served(&self, rule: FoldRule) -> bool {
        let comparison = match self.subject {
            HavingSubject::RowCount | HavingSubject::Aggregate(HavingFunction::CountColumn) => {
                &self.bigint
            }
            HavingSubject::Aggregate(HavingFunction::Sum) => match rule.total {
                SumRule::Integer => &self.bigint,
                SumRule::Decimal { .. } => &self.numeric,
                SumRule::Single | SumRule::Double => &self.float,
                SumRule::Interval => return false,
            },
            HavingSubject::Aggregate(HavingFunction::Avg) => match rule.total {
                SumRule::Interval => return false,
                SumRule::Single | SumRule::Double => &self.float,
                SumRule::Integer | SumRule::Decimal { .. } => &self.numeric,
            },
            HavingSubject::Aggregate(
                HavingFunction::VarPop
                | HavingFunction::VarSamp
                | HavingFunction::StddevPop
                | HavingFunction::StddevSamp,
            ) => &self.float,
        };
        comparison.is_some()
    }

    pub(crate) fn passes(
        &self,
        rows: i64,
        accumulator: &AggAccumulator,
    ) -> Result<bool, SumOutOfRange> {
        match self.subject {
            HavingSubject::RowCount => self.integer(rows),
            HavingSubject::Aggregate(HavingFunction::CountColumn) => {
                self.integer(accumulator.contributions)
            }
            HavingSubject::Aggregate(HavingFunction::Sum) => {
                if accumulator.contributions == 0 {
                    return Ok(false);
                }
                match &accumulator.total {
                    Total::Integer { value } => self.integer(*value),
                    Total::Decimal { value, .. } => self.decimal(value),
                    Total::Single(parts) | Total::Double(parts) => self.float(parts.value()),
                    // A numeric threshold never compares with an interval,
                    // and registration reads any such condition instead.
                    Total::Interval(_) => Ok(false),
                }
            }
            HavingSubject::Aggregate(function) => match accumulator.value_as(function) {
                AggValue::CountStar(count) | AggValue::CountColumn(count) => self.integer(count),
                AggValue::Sum(value) | AggValue::Avg(value) => match value {
                    Some(NumericValue::Integer(value)) => self.integer(value),
                    Some(NumericValue::Decimal(value)) => self.decimal(&value),
                    Some(NumericValue::Double(value)) => self.float(value),
                    Some(NumericValue::Interval(_)) | None => Ok(false),
                },
                AggValue::VarPop(value)
                | AggValue::VarSamp(value)
                | AggValue::StddevPop(value)
                | AggValue::StddevSamp(value) => value.map_or(Ok(false), |value| self.float(value)),
            },
        }
    }

    fn integer(&self, left: i64) -> Result<bool, SumOutOfRange> {
        decide(
            self.bigint.as_ref(),
            &PgValueRef::Integer(left),
            &PgValueRef::from(&self.constant),
        )
    }

    fn decimal(&self, left: &BigDecimal) -> Result<bool, SumOutOfRange> {
        let left = PgNumeric::try_from(left).map_err(|_| SumOutOfRange)?;
        decide(
            self.numeric.as_ref(),
            &PgValueRef::Numeric(&left),
            &PgValueRef::from(&self.constant),
        )
    }

    fn float(&self, left: f64) -> Result<bool, SumOutOfRange> {
        let constant = self.float_constant.ok_or(SumOutOfRange)?;
        decide(
            self.float.as_ref(),
            &PgValueRef::Float8(PgFloat8::from(left)),
            &PgValueRef::Float8(constant),
        )
    }
}

/// Whether `left` against `right` holds under `comparison`, never for a
/// comparison PostgreSQL does not have.
fn decide(
    comparison: Option<&PreparedComparison>,
    left: &PgValueRef<'_>,
    right: &PgValueRef<'_>,
) -> Result<bool, SumOutOfRange> {
    let Some(comparison) = comparison else {
        return Ok(false);
    };
    match comparison.apply(Some(left), Some(right)) {
        Truth::True => Ok(true),
        Truth::False | Truth::Null => Ok(false),
        Truth::Raises(_) | Truth::Undecided => Err(SumOutOfRange),
    }
}

impl HavingOp {
    const fn comparison(self) -> ComparisonOperator {
        match self {
            Self::Eq => ComparisonOperator::Eq,
            Self::NotEq => ComparisonOperator::NotEq,
            Self::Lt => ComparisonOperator::Lt,
            Self::LtEq => ComparisonOperator::LtEq,
            Self::Gt => ComparisonOperator::Gt,
            Self::GtEq => ComparisonOperator::GtEq,
        }
    }
}

/// The threshold as a stored plan signature encodes it, the declared type
/// of its literal family, its exact value and its nearest `f64`.
struct ThresholdSignature {
    kind: ScalarKind<NoCustom>,
    exact: BigDecimal,
    float: f64,
}

impl ThresholdSignature {
    fn new<V: PgVersion + 'static>(text: &str) -> Option<Self> {
        Some(Self {
            kind: ScalarKind::Builtin(declared_type_of(
                Postgres::<V>::numeric_literal_family(text),
                IntWidth::SixtyFour,
                FloatWidth::Double,
                TextWidth::Varying,
            )),
            exact: sql_values::parse_decimal(text)?,
            float: sql_values::parse_f64(text)?,
        })
    }
}

impl serde::Serialize for ThresholdSignature {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serde::Serialize::serialize(&(&self.kind, Some(&self.exact), self.float), serializer)
    }
}

/// A context resolving no reference and no call, which is all a comparison
/// between built-in types reads.
struct Builtins;

impl Context for Builtins {
    type Reference = ();
    type Type = Infallible;
    type Operator = Infallible;
    type Function = Infallible;
    type Cast = Infallible;
    type OperatorFamily = Infallible;
    type Error = Infallible;

    fn reference(
        &mut self,
        _expression: &sqlparser::ast::Expr,
    ) -> Result<Option<Resolved<()>>, Infallible> {
        Ok(None)
    }

    fn callees(&mut self, _call: &sqlparser::ast::Function) -> Result<Vec<Callee>, Infallible> {
        Ok(Vec::new())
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

    #[test]
    fn underflowing_float_coercion_fails_instead_of_comparing_zero() {
        let database = crate::testdb::database(
            "CREATE TABLE totals (id INTEGER PRIMARY KEY, category INTEGER, amount DOUBLE PRECISION);",
        );
        let table = crate::catalog_helpers::table_id::<Postgres>(&database, "totals")
            .expect("the table exists");
        let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
            SubscriptionEngine::new(database);
        let subscription = register_unseeded(&mut engine, "=", "1e-10000");
        let output = engine
            .aggregate_updates(&TestEvent::insert(
                table,
                vec![Value::Int(1), Value::Int(1), Value::Float(0.0)],
            ))
            .expect("the comparison stops maintenance");
        assert!(output.updates.is_empty());
        assert_eq!(output.transitions.len(), 1);
        assert_eq!(output.transitions[0].subscription_id, subscription);
        assert_eq!(
            output.transitions[0].reason,
            crate::MaintenanceStopReason::SumOutOfRange { table_id: table }
        );
    }

    #[test]
    fn parenthesized_negative_thresholds_compare() {
        for (column, float) in [("BIGINT", false), ("DOUBLE PRECISION", true)] {
            let database = crate::testdb::database(&format!(
                "CREATE TABLE totals (id INTEGER PRIMARY KEY, category INTEGER, amount {column});"
            ));
            let table = crate::catalog_helpers::table_id::<Postgres>(&database, "totals")
                .expect("the table exists");
            let mut engine: SubscriptionEngine<TestEvent<Pg18>, DefaultIds> =
                SubscriptionEngine::new(database);
            for literal in ["(-1)", "-(-(-1))"] {
                let (amount, folded) = if float {
                    (Value::Float(0.0), crate::NumericValue::Double(0.0))
                } else {
                    (Value::Int(0), crate::NumericValue::Decimal(0.into()))
                };
                let subscription = register_unseeded(&mut engine, ">", literal);
                let output = engine
                    .aggregate_updates(&TestEvent::insert(
                        table,
                        vec![Value::Int(1), Value::Int(1), amount],
                    ))
                    .expect("the comparison folds");
                assert_eq!(output.transitions, []);
                assert_eq!(output.updates.len(), 1, "{column} > {literal}");
                assert_eq!(
                    output.updates[0].folded_value(),
                    Some(crate::AggValue::Sum(Some(folded)))
                );
                assert!(engine.unregister_subscription(subscription));
            }
        }
    }
}
