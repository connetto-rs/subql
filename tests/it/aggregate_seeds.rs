//! The fuzz corpus of the aggregate harness holds against its oracle.

use subql::test_harnesses::harness_aggregate_consistency;

const SEEDS: &str = "fuzz/seeds/fuzz_aggregate_consistency";

#[test]
fn every_seed_keeps_the_aggregates_consistent() {
    let mut replayed = 0;
    for entry in std::fs::read_dir(SEEDS).expect("the seeds are checked in") {
        let path = entry.expect("a readable entry").path();
        let seed = std::fs::read(&path).expect("a readable seed");
        let outcome = std::panic::catch_unwind(|| harness_aggregate_consistency(&seed));
        assert!(outcome.is_ok(), "{} breaks the harness", path.display());
        replayed += 1;
    }
    assert!(replayed > 0, "{SEEDS} holds no seed");
}
