#![allow(clippy::unwrap_used)]

use sql_traits::structs::ParserDB;
use sqlparser::dialect::PostgreSqlDialect;
use subql::backend::{Postgres, Value};
use subql::testing::TestEvent;
use subql::{DefaultIds, SubscriptionEngine, SubscriptionRequest};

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
    crate::common::semantics::notifies::<Postgres>(PG_DDL, "codes", predicate, cells)
}

/// The finding: the padding a `char(n)` column carries is not part of its
/// value for comparison.
#[test]
fn char_comparison_ignores_trailing_spaces() {
    assert!(
        pg_notifies(
            "SELECT * FROM codes WHERE code = 'ab'",
            row("ab   ", "", "")
        ),
        "the stored padding is not significant, so the row is in the answer"
    );
    assert!(
        pg_notifies(
            "SELECT * FROM codes WHERE code = 'ab   '",
            row("ab", "", "")
        ),
        "and the literal's own trailing spaces are not significant either"
    );
    assert!(
        !pg_notifies(
            "SELECT * FROM codes WHERE code = 'abx'",
            row("ab   ", "", "")
        ),
        "ignoring padding is not ignoring content"
    );
}

/// Ordering follows the same padding rule, asserted on a `C`-collated
/// column because that is where PostgreSQL orders by byte. Under a locale
/// collation the order is the locale's, which nothing here reproduces, so
/// such a comparison is a database read and is asserted below.
#[test]
fn char_ordering_ignores_trailing_spaces() {
    let ddl = "CREATE TABLE codes (id INT PRIMARY KEY, code CHAR(5) COLLATE \"C\")";
    let notifies = |predicate: &str, code: &str| {
        let cells = vec![Value::<Postgres>::Int(1), Value::String(code.to_string())];
        crate::common::semantics::notifies::<Postgres>(ddl, "codes", predicate, cells)
    };
    assert!(
        !notifies("SELECT * FROM codes WHERE code > 'ab'", "ab   "),
        "the padded value is not above the bound"
    );
    assert!(
        !notifies("SELECT * FROM codes WHERE code < 'ab'", "ab   "),
        "nor below it"
    );
    assert!(
        notifies("SELECT * FROM codes WHERE code < 'ac'", "ab   "),
        "and real content still orders"
    );
}

/// Ordering a `char` column under a locale collation is a database read:
/// the padding rule is reproducible but the order is not, and both have to
/// be for the comparison to be answered in process.
#[test]
fn char_ordering_under_a_locale_collation_is_a_read() {
    let db = ParserDB::parse(&PostgreSqlDialect {}, PG_DDL).expect("DDL parses");
    let mut engine: SubscriptionEngine<TestEvent<Postgres>, DefaultIds, ParserDB> =
        SubscriptionEngine::new(db, PostgreSqlDialect {});
    let registered = engine
        .register(SubscriptionRequest::new(
            1u64,
            "SELECT * FROM codes WHERE code > 'ab'",
        ))
        .expect("a read answers it");
    assert!(
        registered.served().is_none(),
        "byte order does not reproduce the database collation's order"
    );
}

/// The control: `varchar` and `text` keep trailing spaces significant, so
/// the rule must not become a global string rule.
#[test]
fn varchar_and_text_keep_trailing_spaces() {
    assert!(
        !pg_notifies(
            "SELECT * FROM codes WHERE loose = 'ab'",
            row("", "ab   ", "")
        ),
        "a varchar's trailing spaces are part of its value"
    );
    assert!(
        !pg_notifies(
            "SELECT * FROM codes WHERE free = 'ab'",
            row("", "", "ab   ")
        ),
        "and so are a text column's"
    );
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

/// `BETWEEN` applies the padding rule to both of its bounds.
///
/// Two ordered comparisons, so the classification the lower pair
/// resolves is the upper pair's too. It was resolved once and attached
/// once: the upper bound's `ComparisonRef` was built with the lower's
/// left operand and the upper's own facts, and no text rule at all, so
/// it compared the padded bytes while the lower bound compared as the
/// engine does.
///
/// Measured on PostgreSQL 16.15 with a `char(5) COLLATE "C"` column
/// holding `ab`:
///
/// ```text
/// code BETWEEN 'aa' AND 'ab'   t
/// code <= 'ab'                 t     the upper bound alone
/// code >= 'aa'                 t     the lower bound alone
/// code BETWEEN 'ab' AND 'ac'   t
/// ```
///
/// The wire carries the padded `ab   `, so an upper bound comparing
/// bytes answers false where the engine answers true, and the row is
/// dropped.
#[test]
fn between_applies_the_padding_rule_to_both_bounds() {
    let ddl = "CREATE TABLE codes (id INT PRIMARY KEY, code CHAR(5) COLLATE \"C\")";
    let notifies = |predicate: &str, code: &str| {
        let cells = vec![Value::<Postgres>::Int(1), Value::String(code.to_string())];
        crate::common::semantics::notifies::<Postgres>(ddl, "codes", predicate, cells)
    };

    assert!(
        notifies(
            "SELECT * FROM codes WHERE code BETWEEN 'aa' AND 'ab'",
            "ab   "
        ),
        "the upper bound ignores the padding, so the row is in the answer"
    );
    assert!(
        notifies(
            "SELECT * FROM codes WHERE code BETWEEN 'ab' AND 'ac'",
            "ab   "
        ),
        "and so does the lower bound, which already did"
    );
    assert!(
        !notifies(
            "SELECT * FROM codes WHERE code BETWEEN 'aa' AND 'aa'",
            "ab   "
        ),
        "ignoring padding is still not ignoring content"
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
        !crate::common::semantics::notifies::<Postgres>(
            ddl,
            "codes",
            "SELECT * FROM codes WHERE free BETWEEN loose AND code",
            cells.clone()
        ),
        "measured: PostgreSQL answers false, because the upper bound strips the \
         char's padding while the lower bound compares exactly"
    );
    assert!(
        crate::common::semantics::notifies::<Postgres>(
            ddl,
            "codes",
            "SELECT * FROM codes WHERE free >= loose",
            cells
        ),
        "and the lower bound on its own is true, which is the pair that differs"
    );
}
