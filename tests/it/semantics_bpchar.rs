#![allow(clippy::unwrap_used)]

use subql::backend::{Pg18, Postgres, Value};

/// `code` is the padded type under test, `loose` a `varchar`, `free` a
/// `text`, so one schema serves the whole rule.
const PG_DDL: &str = "CREATE TABLE codes (id INT PRIMARY KEY, code CHAR(5), \
                      loose VARCHAR(9), free TEXT)";

/// A `codes` row: `(id, code, loose, free)`, each text cell as given.
fn row(code: &str, loose: &str, free: &str) -> Vec<Value<Postgres>> {
    vec![
        Value::Int(1),
        Value::String(code.to_string()),
        Value::String(loose.to_string()),
        Value::String(free.to_string()),
    ]
}

fn pg_notifies(predicate: &str, cells: Vec<Value<Postgres>>) -> bool {
    crate::common::semantics::notifies::<Pg18>(PG_DDL, "codes", predicate, cells)
}

/// The asymmetric case, measured: `char` against `varchar` ignores the
/// padding on both sides, while `char` against `text` strips only the
/// `char` side, because that is what converting `char` to `text` does.
#[test]
fn char_against_varchar_pads_but_against_text_strips() {
    assert!(
        pg_notifies(
            "SELECT * FROM codes WHERE code = loose",
            row("ab", "ab   ", "")
        ),
        "char against varchar compares as char, so padding is ignored"
    );
    assert!(
        !pg_notifies(
            "SELECT * FROM codes WHERE code = free",
            row("ab", "", "ab   ")
        ),
        "char against text strips the char side and then compares exactly"
    );
    assert!(
        pg_notifies(
            "SELECT * FROM codes WHERE code = free",
            row("ab   ", "", "ab")
        ),
        "so a padded char equals the unpadded text"
    );
}

/// And each bound resolves its own rule, because the two can differ.
///
/// The mutation battery is why this test exists: with both bounds given
/// the lower pair's rule, nothing changed, since the literals in the test
/// above resolve alike. Two columns of different declared types do not.
///
/// Measured on PostgreSQL 16.15 with `free` a `text` holding `ab   `,
/// `loose` a `varchar` holding the same, and `code` a `char(5)` holding
/// `ab`:
///
/// ```text
/// free >= loose                    t    text against varchar is exact
/// free <= code                     f    the char converts to text and loses its padding
/// free BETWEEN loose AND code      f
/// ```
///
/// So the lower bound compares exactly and the upper strips the other
/// side's padding, and a rule resolved once for both answers the wrong
/// one of those.
#[test]
fn each_between_bound_resolves_its_own_rule() {
    let ddl = "CREATE TABLE codes (id INT PRIMARY KEY, code CHAR(5) COLLATE \"C\", \
               loose VARCHAR(9) COLLATE \"C\", free TEXT COLLATE \"C\")";
    let cells = vec![
        Value::<Postgres>::Int(1),
        Value::String("ab   ".to_string()),
        Value::String("ab   ".to_string()),
        Value::String("ab   ".to_string()),
    ];
    assert!(
        !crate::common::semantics::notifies::<Pg18>(
            ddl,
            "codes",
            "SELECT * FROM codes WHERE free BETWEEN loose AND code",
            cells.clone()
        ),
        "measured: PostgreSQL answers false, because the upper bound strips the \
         char's padding while the lower bound compares exactly"
    );
    assert!(
        crate::common::semantics::notifies::<Pg18>(
            ddl,
            "codes",
            "SELECT * FROM codes WHERE free >= loose",
            cells
        ),
        "and the lower bound on its own is true, which is the pair that differs"
    );
}
