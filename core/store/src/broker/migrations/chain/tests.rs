//! The chain rule: the position of a stored version, and one test for each
//! state of a stored chain against a shipped chain.

use super::super::schema_refusal::{NewestAboveBuild, StoredVersions};
use super::super::stored_chain::{stored_chain_in_test, StoredMigration};
use super::*;

/// A stored row that every build serves (`min_compatible_version` 1).
fn stored(version: i64, checksum: u8) -> StoredMigration {
    stored_with_minimum(version, checksum, 1)
}

fn stored_with_minimum(version: i64, checksum: u8, minimum: i64) -> StoredMigration {
    StoredMigration {
        version,
        checksum: vec![checksum],
        min_compatible_version: minimum,
    }
}

fn shipped(version: i64, checksum: u8) -> ShippedMigration {
    ShippedMigration {
        version,
        checksum: vec![checksum],
        min_compatible_version: 1,
    }
}

/// The state of a database that stores `rows`, for a build that ships `shipped`.
fn state_of(rows: &[StoredMigration], shipped: &ShippedChain) -> ChainState {
    classify_chain(&stored_chain_in_test(rows, shipped), shipped)
}

/// The refusal of a chain that is not the chain of the build.
fn not_own(lowest: Vec<i64>, above_build: NewestAboveBuild) -> ChainState {
    ChainState::Refused(ChainRefusal::NotOwnChain {
        content: SchemaContent::OtherVersions {
            versions: StoredVersions {
                lowest,
                above_build,
            },
        },
    })
}

/// A build that ships the versions 1 to `newest`.
fn versions_up_to(newest: i64) -> ShippedChain {
    (2..=newest).fold(ShippedChain::single(shipped(1, 10)), |chain, version| {
        chain.then(shipped(version, 10))
    })
}

/// A build that ships versions 1 and 2.
fn two_versions() -> ShippedChain {
    ShippedChain::single(shipped(1, 10)).then(shipped(2, 20))
}

#[test]
fn a_stored_chain_that_equals_the_shipped_chain_is_current() {
    let state = state_of(&[stored(1, 10), stored(2, 20)], &two_versions());
    assert_eq!(state, ChainState::Current);
}

#[test]
fn a_stored_prefix_of_the_shipped_chain_is_older() {
    let state = state_of(&[stored(1, 10)], &two_versions());
    assert_eq!(
        state,
        ChainState::Refused(ChainRefusal::Older { stored: 1, own: 2 })
    );
}

/// A build whose first version is 2: a stored version 1 is of an older release, also
/// with later versions of that release after it. A version below 1 is of no release.
#[test]
fn a_stored_version_below_the_first_shipped_one_is_of_an_older_release() {
    let build = ShippedChain::single(shipped(2, 20)).then(shipped(3, 30));
    let older = ChainState::Refused(ChainRefusal::BeforeBaseline { stored: 1, own: 3 });
    assert_eq!(state_of(&[stored(1, 10)], &build), older);
    assert_eq!(state_of(&[stored(1, 10), stored(2, 20)], &build), older);
    assert_eq!(
        state_of(&[stored(1, 10), stored_with_minimum(9, 90, 9)], &build),
        older
    );
    assert!(matches!(
        state_of(&[stored(0, 10)], &build),
        ChainState::Refused(ChainRefusal::NotOwnChain { .. })
    ));
}

#[test]
fn a_newer_row_that_raises_the_minimum_above_the_build_refuses_the_build() {
    let state = state_of(
        &[stored(1, 10), stored(2, 20), stored_with_minimum(3, 30, 3)],
        &two_versions(),
    );
    assert_eq!(
        state,
        ChainState::Refused(ChainRefusal::Newer {
            stored: 3,
            own: 2,
            minimum: 3,
        })
    );
}

#[test]
fn a_newer_row_that_keeps_the_minimum_at_the_build_admits_the_build() {
    let state = state_of(
        &[stored(1, 10), stored(2, 20), stored_with_minimum(3, 30, 2)],
        &two_versions(),
    );
    assert_eq!(state, ChainState::CompatibleNewer { stored: 3 });
}

#[test]
fn every_newer_row_must_admit_the_build_and_the_refusal_names_the_highest_minimum() {
    let rows = |second_minimum| {
        vec![
            stored(1, 10),
            stored(2, 20),
            stored_with_minimum(3, 30, 1),
            stored_with_minimum(4, 40, second_minimum),
        ]
    };
    assert_eq!(
        state_of(&rows(2), &two_versions()),
        ChainState::CompatibleNewer { stored: 4 }
    );
    assert_eq!(
        state_of(&rows(4), &two_versions()),
        ChainState::Refused(ChainRefusal::Newer {
            stored: 4,
            own: 2,
            minimum: 4,
        })
    );
}

#[test]
fn newer_rows_do_not_hide_an_edited_row_of_the_shared_prefix() {
    let state = state_of(
        &[stored(1, 11), stored(2, 20), stored_with_minimum(3, 30, 1)],
        &two_versions(),
    );
    assert!(matches!(
        state,
        ChainState::Refused(ChainRefusal::Edited { version: 1, .. })
    ));
}

#[test]
fn newer_rows_above_a_prefix_that_misses_a_shipped_version_are_not_the_chain_of_the_build() {
    let state = state_of(
        &[stored(1, 10), stored_with_minimum(3, 30, 1)],
        &two_versions(),
    );
    assert_eq!(state, not_own(vec![1], NewestAboveBuild::Version(3)));
}

#[test]
fn a_stored_checksum_that_differs_is_edited_and_names_the_lowest_edited_version() {
    let state = state_of(&[stored(1, 11), stored(2, 21)], &two_versions());
    assert_eq!(
        state,
        ChainState::Refused(ChainRefusal::Edited {
            version: 1,
            stored_checksum: vec![11],
            own_checksum: vec![10],
        })
    );
}

#[test]
fn an_edited_row_is_edited_also_when_the_chain_is_older() {
    let state = state_of(&[stored(1, 11)], &two_versions());
    assert!(matches!(
        state,
        ChainState::Refused(ChainRefusal::Edited { version: 1, .. })
    ));
}

#[test]
fn no_stored_row_is_not_the_chain_of_the_build() {
    let state = state_of(&[], &two_versions());
    assert_eq!(state, not_own(Vec::new(), NewestAboveBuild::NoVersion));
}

#[test]
fn stored_versions_with_a_gap_are_not_the_chain_of_the_build() {
    let chain = ShippedChain::single(shipped(1, 10))
        .then(shipped(2, 20))
        .then(shipped(3, 30));
    let state = state_of(&[stored(1, 10), stored(3, 30)], &chain);
    assert_eq!(state, not_own(vec![1, 3], NewestAboveBuild::NoVersion));
}

#[test]
fn a_stored_version_that_the_build_does_not_ship_is_not_the_chain_of_the_build() {
    let state = state_of(&[stored(0, 10)], &two_versions());
    assert!(matches!(
        state,
        ChainState::Refused(ChainRefusal::NotOwnChain { .. })
    ));
}

#[test]
fn a_chain_of_seventy_shipped_migrations_is_current() {
    let rows: Vec<StoredMigration> = (1..=70).map(|version| stored(version, 10)).collect();
    assert_eq!(state_of(&rows, &versions_up_to(70)), ChainState::Current);
}

#[test]
fn only_the_last_of_seventy_rows_raises_the_minimum_and_the_older_build_is_refused() {
    let mut rows: Vec<StoredMigration> = (1..=69).map(|version| stored(version, 10)).collect();
    assert_eq!(
        state_of(&rows, &versions_up_to(2)),
        ChainState::CompatibleNewer { stored: 69 }
    );
    rows.push(stored_with_minimum(70, 10, 70));
    assert_eq!(
        state_of(&rows, &versions_up_to(2)),
        ChainState::Refused(ChainRefusal::Newer {
            stored: 70,
            own: 2,
            minimum: 70,
        })
    );
}

/// The read takes one row more than the build ships, so the list is cut here, and the
/// answer is the one of the whole chain.
#[test]
fn a_chain_with_more_rows_than_the_build_ships_up_to_its_version_is_not_its_chain() {
    let build = ShippedChain::single(shipped(1, 10)).then(shipped(50, 10));
    let rows: Vec<StoredMigration> = (1..=50).map(|version| stored(version, 10)).collect();
    assert_eq!(
        state_of(&rows, &build),
        not_own(vec![1, 2, 3], NewestAboveBuild::NoVersion)
    );
}

#[test]
fn a_shipped_chain_names_the_versions_of_all_its_migrations() {
    assert_eq!(versions_up_to(1).versions(), vec![1]);
    assert_eq!(versions_up_to(3).versions(), vec![1, 2, 3]);
}

#[test]
fn the_newest_shipped_migration_is_the_last_of_the_chain() {
    assert_eq!(two_versions().newest().version, 2);
    assert_eq!(ShippedChain::single(shipped(1, 10)).newest().version, 1);
}

#[test]
#[should_panic(expected = "ascending versions")]
fn a_shipped_chain_refuses_a_version_that_is_not_above_the_last() {
    let _chain = ShippedChain::single(shipped(2, 10)).then(shipped(2, 20));
}
