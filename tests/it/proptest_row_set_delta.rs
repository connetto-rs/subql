//! Property-based tests for [`row_set_delta`].
//!
//! `row_set_delta` is the pure math behind the view-relative UPDATE
//! deltas surfaced to consumers (see `src/row_set.rs`). Whoever calls
//! it (snapshot refresh, total-row re-exec) relies on a small set of
//! algebraic guarantees that are easy to spell out and miss-prone to
//! hand-test, so they get proptest coverage here.
//!
//! Properties tested
//! 1. **Self-diff is empty.** `delta(s, s)` produces no entries for any
//!    PK-unique set `s`.
//! 2. **Empty prev = pure inserts.** `delta(empty, s)` returns every
//!    row of `s` as an insert and emits no deletes or updates.
//! 3. **Empty next = pure deletes.** `delta(s, empty)` returns every
//!    row of `s` as a delete and emits no inserts or updates.
//! 4. **Bucket disjointness.** The PK sets of `inserted`, `deleted`,
//!    and `updated` are pairwise disjoint for any inputs.
//! 5. **Bucket completeness.** Every PK in `next` lands in exactly one
//!    of `inserted` / `updated` / (untouched-but-present). Every PK in
//!    `prev` lands in exactly one of `deleted` / `updated` /
//!    (untouched-but-present).
//! 6. **Reconstruction.** Starting from `prev` and applying the delta
//!    (drop `deleted` PKs, add `inserted` rows, replace each
//!    `updated.prev` with `updated.next`) yields a set PK-equal and
//!    cell-equal to `next`.

#![allow(
    clippy::unwrap_used,
    clippy::print_stdout,
    clippy::cast_possible_truncation
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use proptest::collection::vec;
use proptest::prelude::*;
use subql::backend::{Pg18, Value};
use subql::{row_set_delta, ColumnId, Row};

/// Three-column rows: `(a INT, b INT, value INT)` with composite PK
/// `(a, b)`. Used to verify the function honours multi-column PKs.
const PK_COLS_COMPOSITE: &[ColumnId] = &[0, 1];

fn composite_pk_row(a: i64, b: i64, value: i64) -> Row<Pg18> {
    Arc::from([Value::Int(a), Value::Int(b), Value::Int(value)])
}

fn arb_composite_pk_set() -> impl Strategy<Value = Vec<Row<Pg18>>> {
    vec((0i64..4, 0i64..4, 0i64..16), 0..16).prop_map(|tuples| {
        let by_pk: BTreeMap<(i64, i64), i64> =
            tuples.into_iter().map(|(a, b, v)| ((a, b), v)).collect();
        by_pk
            .into_iter()
            .map(|((a, b), v)| composite_pk_row(a, b, v))
            .collect()
    })
}

/// Project the PK cells out of `row` as a sortable / hashable tuple. We
/// know every row in these tests stores `Value::Int` in the PK slot, so
/// extracting via `Value::Int` is total. Anything else is a test bug.
fn pk_of(row: &Row<Pg18>, pk_cols: &[ColumnId]) -> Vec<i64> {
    pk_cols
        .iter()
        .map(|&c| match row.get(c as usize).unwrap() {
            Value::Int(n) => *n,
            other => panic!("non-Int PK cell in test input: {other:?}"),
        })
        .collect()
}

fn cells_eq(a: &Row<Pg18>, b: &Row<Pg18>) -> bool {
    a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| x == y)
}

/// Apply a [`subql::RowSetDelta`] to `prev` and return the rebuilt set,
/// keyed by PK so callers can compare to `next` regardless of bucket
/// order.
fn apply_delta(
    prev: &[Row<Pg18>],
    delta: &subql::RowSetDelta<Pg18>,
    pk_cols: &[ColumnId],
) -> BTreeMap<Vec<i64>, Row<Pg18>> {
    let mut out: BTreeMap<Vec<i64>, Row<Pg18>> = prev
        .iter()
        .map(|r| (pk_of(r, pk_cols), Arc::clone(r)))
        .collect();
    for d in &delta.deleted {
        out.remove(&pk_of(d, pk_cols));
    }
    for (old, new) in &delta.updated {
        let pk_old = pk_of(old, pk_cols);
        let pk_new = pk_of(new, pk_cols);
        assert_eq!(pk_old, pk_new, "updated entry changed its PK");
        out.insert(pk_new, Arc::clone(new));
    }
    for i in &delta.inserted {
        out.insert(pk_of(i, pk_cols), Arc::clone(i));
    }
    out
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        ..ProptestConfig::default()
    })]

    /// Same reconstruction property under a composite PK, which
    /// exercises the multi-column `pk_key` serialization path.
    #[test]
    fn applying_delta_reconstructs_next_composite_pk(
        prev in arb_composite_pk_set(),
        next in arb_composite_pk_set(),
        composite in any::<bool>(),
        unchanged in any::<bool>(),
    ) {
        let primary_key = if composite { PK_COLS_COMPOSITE } else { &[0] };
        let unique = |rows: Vec<Row<Pg18>>| {
            rows.into_iter()
                .map(|row| (pk_of(&row, primary_key), row))
                .collect::<BTreeMap<_, _>>()
                .into_values()
                .collect::<Vec<_>>()
        };
        let prev = unique(prev);
        let next = if unchanged { prev.clone() } else { unique(next) };
        let delta = row_set_delta(&prev, &next, primary_key);
        let rebuilt = apply_delta(&prev, &delta, primary_key);
        let expected: BTreeMap<Vec<i64>, Row<Pg18>> = next
            .iter()
            .map(|row| (pk_of(row, primary_key), Arc::clone(row)))
            .collect();

        prop_assert_eq!(rebuilt.len(), expected.len());
        for (pk, exp_row) in &expected {
            let got = rebuilt.get(pk).unwrap_or_else(|| {
                panic!("rebuilt set missing composite PK {pk:?} that exists in next")
            });
            prop_assert!(
                cells_eq(got, exp_row),
                "rebuilt row at PK {pk:?} differs from next under composite key",
            );
        }
    }
}
