//! Registration and its predicate-normalization cost on fresh engines.

use core::hint::black_box;
use criterion::{criterion_group, criterion_main, BatchSize, Criterion};
use sql_traits::structs::ParserDB;
use sqlparser::ast::Expr;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser_canonicalize::Canonicalizer;
use subql::backend::{Postgres, Value};
use subql::compiler::parser::MAX_TERMS_PER_FILTER;
use subql::testing::{deployment, TestEvent};
use subql::{DefaultIds, SubscriptionEngine, SubscriptionRequest};

type Engine = SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB>;

const TABLE: &str = "CREATE TABLE docs(id INTEGER PRIMARY KEY, owner TEXT, score INTEGER,
    project1 INTEGER, project2 INTEGER, project3 INTEGER, project4 INTEGER);";
const RULE: &str = "owner = current_setting('app.user_id', true)";

/// One registration and the expressions its compiler normalizes.
struct Case {
    name: String,
    schema: String,
    predicate: String,
    terms: Vec<String>,
    read_rule: bool,
}

/// Build an empty engine outside the timed registration.
fn engine(schema: &str) -> Engine {
    SubscriptionEngine::new(deployment::db(schema), PostgreSqlDialect {}).with_translator(
        rls2fga::translator::TranslatorBuilder::new(deployment::with_settings([deployment::set(
            "app.subjects",
        )]))
        .with_min_confidence(rls2fga::types::ConfidenceLevel::B)
        .build(),
    )
}

/// Cover comparisons, policy folding, membership slots and boolean chains.
fn cases() -> Vec<Case> {
    let mut cases = vec![
        Case {
            name: "comparison".into(),
            schema: TABLE.into(),
            predicate: "score > 10".into(),
            terms: Vec::new(),
            read_rule: false,
        },
        Case {
            name: "read_rule".into(),
            schema: format!("{TABLE} ALTER TABLE docs ENABLE ROW LEVEL SECURITY; CREATE POLICY docs_read ON docs FOR ALL USING ({RULE});"),
            predicate: "score > 10".into(),
            terms: Vec::new(),
            read_rule: true,
        },
    ];
    for count in 1..=MAX_TERMS_PER_FILTER {
        let mut schema = TABLE.to_owned();
        schema.extend((1..=count).map(|number| format!("CREATE TABLE members{number}(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));")));
        let terms: Vec<String> = (1..=count)
            .map(|number| format!("project{number} IN (SELECT project_id FROM members{number} WHERE user_id = ANY(string_to_array(current_setting('app.subjects', true), ',')))"))
            .collect();
        cases.push(Case {
            name: format!("membership_{count}"),
            schema,
            predicate: terms.join(" AND "),
            terms,
            read_rule: false,
        });
    }
    cases.push(Case {
        name: "and_or_32".into(),
        schema: TABLE.into(),
        predicate: (0..16)
            .map(|number| format!("(score > {number} OR id = {number})"))
            .collect::<Vec<_>>()
            .join(" AND "),
        terms: Vec::new(),
        read_rule: false,
    });
    cases
}

/// Prepare caller bindings outside the timed registration.
fn request(case: &Case) -> SubscriptionRequest<DefaultIds, Postgres> {
    let mut request =
        SubscriptionRequest::new(1u64, format!("SELECT * FROM docs WHERE {}", case.predicate));
    if case.read_rule {
        request = request.subscriber(Value::String("alice".into()));
    }
    if !case.terms.is_empty() {
        request = request.subjects([Value::String("alice".into())]);
        for number in 1..=case.terms.len() {
            request = request.term_values(
                vec![format!("project{number}")],
                vec![(Value::String("alice".into()), vec![Value::Int(1)])],
            );
        }
    }
    request
}

/// Parse the same predicate trees the registration path normalizes.
fn expression(text: &str) -> Expr {
    Parser::new(&PostgreSqlDialect {})
        .try_with_sql(text)
        .unwrap_or_else(|error| panic!("{error}"))
        .parse_expr()
        .unwrap_or_else(|error| panic!("{error}"))
}

/// Measure normalization calls separately from parsing and engine mutation.
fn registration(criterion: &mut Criterion) {
    let dialect = PostgreSqlDialect {};
    let canonicalizer = Canonicalizer::new(&dialect);
    for case in cases() {
        let registered = engine(&case.schema)
            .register(request(&case))
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            registered
                .served()
                .unwrap_or_else(|| panic!("registration must be served"))
                .read_rule_folded,
            case.read_rule
        );
        criterion.bench_function(&format!("registration/{}", case.name), |bencher| {
            bencher.iter_batched_ref(
                || (engine(&case.schema), Some(request(&case))),
                |(engine, request)| {
                    black_box(
                        engine
                            .register(black_box(
                                request
                                    .take()
                                    .unwrap_or_else(|| panic!("one request per iteration")),
                            ))
                            .unwrap_or_else(|error| panic!("{error}")),
                    );
                },
                BatchSize::SmallInput,
            );
        });
        let mut expressions = vec![expression(&case.predicate)];
        if case.read_rule {
            expressions.push(Expr::BinaryOp {
                left: Box::new(expression(&case.predicate)),
                op: sqlparser::ast::BinaryOperator::And,
                right: Box::new(expression(RULE)),
            });
        }
        if case.terms.len() > 1 {
            expressions.extend(case.terms.iter().map(|term| expression(term)));
        }
        criterion.bench_function(&format!("canonicalization/{}", case.name), |bencher| {
            bencher.iter(|| {
                for expression in &expressions {
                    black_box(
                        canonicalizer
                            .normalize_where_clause(Some(black_box(expression)))
                            .unwrap_or_else(|error| panic!("{error}")),
                    );
                }
            });
        });
    }
}

criterion_group!(benches, registration);
criterion_main!(benches);
