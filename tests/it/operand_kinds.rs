use subql::backend::Pg18;

const DDL: &str =
    "CREATE TABLE t (id INT PRIMARY KEY, a BIGINT, r DOUBLE PRECISION, s TEXT, f BOOLEAN)";

fn served_everywhere(predicate: &str) -> bool {
    let sql = format!("SELECT * FROM t WHERE {predicate}");
    crate::common::semantics::served::<Pg18>(DDL, &sql)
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
