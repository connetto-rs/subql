use super::{AggAccumulator, SumOutOfRange, Total};
use crate::backend::{
    declared_type_of, Backend, FloatWidth, IntWidth, NoCustom, PgVersion, Postgres, ScalarKind,
    TextWidth,
};
use crate::compiler::sql_shape::HavingFunction;
use crate::{AggHaving, AggValue, HavingOp, HavingSubject, NumericValue};
use bigdecimal::BigDecimal;
use sql_values::postgres::{
    cast_literal, number_constant, number_literal_type, BuiltinType, CastValue, Literal, PgFloat8,
    PgNumeric, PgValue, PgValueRef,
};
use sqlparser_expr_eval::{
    ComparisonOperator, PreparedComparison, TextRules, Truth, Type, Unresolved,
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
    bigint: PreparedComparison,
    #[serde(skip)]
    numeric: PreparedComparison,
    #[serde(skip)]
    float: PreparedComparison,
}

impl GroupHaving {
    pub(crate) fn new<V: PgVersion + 'static>(having: &AggHaving) -> Option<Self> {
        let text = having.threshold.as_str();
        let unsigned = text.strip_prefix('-').unwrap_or(text);
        let constant_type = number_literal_type(unsigned, unsigned.len() != text.len());
        let operator = having.op.comparison();
        let prepare = |left| {
            constant_type.and_then(|right| {
                PreparedComparison::new(
                    &Type::Builtin(left),
                    TextRules::ABSENT,
                    operator,
                    &Type::Builtin(right),
                    TextRules::ABSENT,
                    &Unresolved,
                )
            })
        };
        let (Some(threshold), Ok(constant), Some(bigint), Some(numeric), Some(float)) = (
            ThresholdSignature::new::<V>(text),
            number_constant(text),
            prepare(BuiltinType::Bigint),
            prepare(BuiltinType::Numeric(None)),
            prepare(BuiltinType::DoublePrecision),
        ) else {
            return None;
        };
        let float_constant = match cast_literal(Literal::Number(text), BuiltinType::DoublePrecision)
        {
            Ok(CastValue::Float8(value)) => Some(value),
            _ => None,
        };
        Some(Self {
            subject: having.subject,
            op: having.op,
            threshold,
            constant: PgValue::from(constant),
            float_constant,
            bigint,
            numeric,
            float,
        })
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
                    // Registration reads a condition over an interval column
                    // from the database instead.
                    Total::Interval(_) => Ok(false),
                }
            }
            HavingSubject::Aggregate(function) => match accumulator.value_as(function) {
                AggValue::Avg(Some(NumericValue::Decimal(value))) => self.decimal(&value),
                AggValue::Avg(Some(NumericValue::Double(value)))
                | AggValue::VarPop(Some(value))
                | AggValue::VarSamp(Some(value))
                | AggValue::StddevPop(Some(value))
                | AggValue::StddevSamp(Some(value)) => self.float(value),
                // A group whose aggregate is `NULL`, which no comparison admits.
                _ => Ok(false),
            },
        }
    }

    fn integer(&self, left: i64) -> Result<bool, SumOutOfRange> {
        decide(
            &self.bigint,
            &PgValueRef::Integer(left),
            &PgValueRef::from(&self.constant),
        )
    }

    fn decimal(&self, left: &BigDecimal) -> Result<bool, SumOutOfRange> {
        let left = PgNumeric::try_from(left).map_err(|_| SumOutOfRange)?;
        decide(
            &self.numeric,
            &PgValueRef::Numeric(&left),
            &PgValueRef::from(&self.constant),
        )
    }

    /// `left` against the constant cast once, or against the constant
    /// itself when that cast raises, so that the comparison raises too.
    fn float(&self, left: f64) -> Result<bool, SumOutOfRange> {
        let constant = self
            .float_constant
            .map_or_else(|| PgValueRef::from(&self.constant), PgValueRef::Float8);
        decide(
            &self.float,
            &PgValueRef::Float8(PgFloat8::from(left)),
            &constant,
        )
    }
}

/// Whether `left` against `right` holds under `comparison`.
fn decide(
    comparison: &PreparedComparison,
    left: &PgValueRef<'_>,
    right: &PgValueRef<'_>,
) -> Result<bool, SumOutOfRange> {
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
        let (Some(exact), Some(float)) =
            (sql_values::parse_decimal(text), sql_values::parse_f64(text))
        else {
            return None;
        };
        Some(Self {
            kind: ScalarKind::Builtin(declared_type_of(
                Postgres::<V>::numeric_literal_family(text),
                IntWidth::SixtyFour,
                FloatWidth::Double,
                TextWidth::Varying,
            )),
            exact,
            float,
        })
    }
}

impl serde::Serialize for ThresholdSignature {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serde::Serialize::serialize(&(&self.kind, Some(&self.exact), self.float), serializer)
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
        register_grouped(
            engine,
            &format!("SELECT category, SUM(amount) FROM totals GROUP BY category HAVING SUM(amount) {comparison} {literal}"),
        )
    }

    /// Register the grouped aggregate `sql` on `totals` and seed it with no
    /// groups.
    fn register_grouped(
        engine: &mut SubscriptionEngine<TestEvent<Pg18>, DefaultIds>,
        sql: &str,
    ) -> crate::SubscriptionId {
        let registered = engine
            .register(SubscriptionRequest::new(7, sql))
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

    /// An engine over `totals` with an `amount` column of type `column`, and
    /// the table's id.
    fn engines(
        column: &str,
    ) -> (
        SubscriptionEngine<TestEvent<Pg18>, DefaultIds>,
        crate::TableId,
    ) {
        let database = crate::testdb::database(&format!(
            "CREATE TABLE totals (id INTEGER PRIMARY KEY, category INTEGER, amount {column});"
        ));
        let table = crate::catalog_helpers::table_id::<Postgres>(&database, "totals")
            .expect("the table exists");
        (SubscriptionEngine::new(database), table)
    }

    #[test]
    fn every_aggregate_compares_at_its_result_type() {
        for (column, aggregate, condition, amount, visible) in [
            ("BIGINT", "COUNT(amount)", "> 0", Value::Null, false),
            ("BIGINT", "COUNT(amount)", "> 0", Value::Int(3), true),
            ("BIGINT", "AVG(amount)", "> 2.5", Value::Int(3), true),
            ("BIGINT", "AVG(amount)", "> 3.5", Value::Int(3), false),
            ("BIGINT", "AVG(amount)", "< 1", Value::Null, false),
            (
                "DOUBLE PRECISION",
                "AVG(amount)",
                "> 0.5",
                Value::Float(1.0),
                true,
            ),
            (
                "DOUBLE PRECISION",
                "VAR_POP(amount)",
                ">= 0",
                Value::Float(1.0),
                true,
            ),
            (
                "DOUBLE PRECISION",
                "STDDEV_SAMP(amount)",
                ">= 0",
                Value::Float(1.0),
                false,
            ),
        ] {
            let (mut engine, table) = engines(column);
            register_grouped(
                &mut engine,
                &format!("SELECT category, {aggregate} FROM totals GROUP BY category HAVING {aggregate} {condition}"),
            );
            let output = engine
                .aggregate_updates(&TestEvent::insert(
                    table,
                    vec![Value::Int(1), Value::Int(1), amount],
                ))
                .expect("the comparison folds");
            assert_eq!(output.transitions, []);
            assert_eq!(
                output.updates.len(),
                usize::from(visible),
                "{aggregate} {condition} over {column}"
            );
        }
    }

    #[test]
    fn a_numeric_sum_past_numeric_range_stops_maintenance() {
        let (mut engine, table) = engines("NUMERIC");
        let subscription = register_unseeded(&mut engine, ">", "0");
        let largest = || {
            Value::Decimal(
                sql_values::postgres::PgNumeric::parse("9e131071").expect("the numeric parses"),
            )
        };
        let output = engine
            .aggregate_updates(&TestEvent::insert(
                table,
                vec![Value::Int(1), Value::Int(1), largest()],
            ))
            .expect("one cell folds");
        assert_eq!(output.updates.len(), 1);
        let output = engine
            .aggregate_updates(&TestEvent::insert(
                table,
                vec![Value::Int(2), Value::Int(1), largest()],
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
    fn a_threshold_past_numeric_range_is_read_from_the_database() {
        let (mut engine, _) = engines("BIGINT");
        let registered = engine
            .register(SubscriptionRequest::new(
                7,
                "SELECT category, SUM(amount) FROM totals GROUP BY category HAVING SUM(amount) > 1e200000",
            ))
            .expect("the subscription registers");
        assert!(
            matches!(
                &registered.not_served_because,
                Some(crate::NotServed::UnsupportedSql(message)) if message.contains("1e200000")
            ),
            "{registered:?}"
        );
    }

    #[test]
    fn a_threshold_that_is_not_a_number_builds_no_comparison() {
        let having = crate::AggHaving {
            subject: crate::HavingSubject::RowCount,
            op: crate::HavingOp::Gt,
            threshold: "abc".to_owned(),
        };
        assert!(super::GroupHaving::new::<Pg18>(&having).is_none());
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
