//! The debounce window, per subscription and per group.

use super::fixtures::*;
use alloc::vec::Vec;

#[test]
fn grouped_debounce_is_scoped_by_group_key_async() {
    let (engine, _) = engine_with_values(Vec::new());
    crate::reexec::test_fixtures::assert_grouped_debounce(engine);
}
