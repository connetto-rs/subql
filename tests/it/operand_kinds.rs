use subql::backend::Postgres;

const DDL: &str =
    "CREATE TABLE t (id INT PRIMARY KEY, a BIGINT, r DOUBLE PRECISION, s TEXT, f BOOLEAN)";

fn served_everywhere(predicate: &str) -> bool {
    let sql = format!("SELECT * FROM t WHERE {predicate}");
    crate::common::semantics::served::<Postgres>(DDL, &sql)
}

/// A number, a boolean or a computed value is not text to subql, on either
/// side of the match.
#[test]
fn a_pattern_match_over_anything_but_text_is_routed() {
    for predicate in [
        "a LIKE '1%'",
        "f LIKE '0'",
        "r LIKE r",
        "'1' LIKE a",
        "(- s) LIKE 'a'",
        "s LIKE (a + 1)",
        "a NOT LIKE '' ESCAPE '!'",
    ] {
        assert!(
            !served_everywhere(predicate),
            "{predicate} is routed on every backend"
        );
    }
}

#[test]
fn a_pattern_match_over_text_is_served() {
    for predicate in ["s LIKE 'a%'", "'x' LIKE s", "s NOT LIKE s", "(s) LIKE NULL"] {
        assert!(
            served_everywhere(predicate),
            "{predicate} is served on PostgreSQL"
        );
    }
}

/// Text or a boolean under arithmetic is routed on every backend.
#[test]
fn arithmetic_over_anything_but_numbers_is_routed() {
    for predicate in [
        "(- s) IS NULL",
        "(- f) IS NULL",
        "('ab' * 'x') IS NOT NULL",
        "(a - s) > 0",
        "(f + 1) = 1",
        "(a * ('1' + 1)) > 0",
    ] {
        assert!(
            !served_everywhere(predicate),
            "{predicate} is routed on every backend"
        );
    }
}

#[test]
fn arithmetic_across_kinds_is_routed() {
    for predicate in [
        "(a + r) IS NULL",
        "(a * r) > 0",
        "(r % r) = 0",
        "(a % r) IS NULL",
        "(r % 2) = 0",
    ] {
        assert!(
            !served_everywhere(predicate),
            "{predicate} is routed on every backend"
        );
    }
}

/// Arithmetic over numeric columns, numbers and `NULL` stays served.
#[test]
fn arithmetic_over_numbers_is_served() {
    for predicate in [
        "(- a) > 0",
        "(a * 2) > r",
        "(a + NULL) IS NULL",
        "(- (a % 3)) = 0",
    ] {
        assert!(
            served_everywhere(predicate),
            "{predicate} is served on every backend"
        );
    }
}
