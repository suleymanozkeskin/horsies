//! The rule of written codes, as a pin.
//!
//! A newer build never writes a code that an admitted older build cannot
//! read: a new variant of a stored-code enum is a code that an older build
//! may meet in a row, so the migration list must raise
//! `min_compatible_version` to the version that ships the variant (the
//! older build then stops instead of misreading the row).
//!
//! The pin states, for each highest minimum of the chain, the variant count
//! of each enum whose codes are stored in a `smallint` column. The test
//! compares the pin of the chain's present minimum with the counts of the
//! build. A variant added with the minimum unchanged fails the test. The
//! way to pass is to ship a migration that raises the minimum and to add a
//! pin entry for that minimum, in the same change. A test cannot read the
//! release history: rewriting the entry of an old minimum is possible and
//! shows in review as a changed number of a pinned release.

use super::*;
use perennial_core_model::catalog::{
    AttemptEndedBy, BuiltInCode, ChildProcessExitKind, EndingTaskPolicy, GraphBuildStage,
    PauseReason, QuarantineReason, RunEndKind, SeatEndCode, WakeUpQueueState, WorkflowEventKind,
    WorkflowOrigin, WorkflowRunState, WorkflowStateChangeCause,
};

/// The variant count of one stored-code enum.
type EnumSize = (&'static str, usize);

/// The sizes of the stored-code enums of this build, in the order of the
/// pin.
fn stored_code_sizes() -> Vec<EnumSize> {
    vec![
        ("BuiltInCode", BuiltInCode::ALL.len()),
        ("QuarantineReason", QuarantineReason::ALL.len()),
        ("RunEndKind", RunEndKind::ALL.len()),
        ("AttemptEndedBy", AttemptEndedBy::ALL.len()),
        ("SeatEndCode", SeatEndCode::ALL.len()),
        ("ChildProcessExitKind", ChildProcessExitKind::ALL.len()),
        ("WorkflowRunState", WorkflowRunState::ALL.len()),
        ("PauseReason", PauseReason::ALL.len()),
        ("WorkflowOrigin", WorkflowOrigin::ALL.len()),
        ("WakeUpQueueState", WakeUpQueueState::ALL.len()),
        ("GraphBuildStage", GraphBuildStage::ALL.len()),
        ("EndingTaskPolicy", EndingTaskPolicy::ALL.len()),
        ("WorkflowEventKind", WorkflowEventKind::ALL.len()),
        (
            "WorkflowStateChangeCause",
            WorkflowStateChangeCause::ALL.len(),
        ),
    ]
}

/// The pin: for each highest `min_compatible_version` of the chain, ascending,
/// the sizes of the stored-code enums that the builds of that minimum write.
const PINNED_SIZES: &[(i64, &[EnumSize])] = &[
    (
        1,
        &[
            // The three DEADLINE_PASSED_* codes are deadline causes only; their texts are still written, as
            // `perennial_error_codes` stores the text.
            ("BuiltInCode", 41),
            ("QuarantineReason", 24),
            ("RunEndKind", 4),
            ("AttemptEndedBy", 10),
            ("SeatEndCode", 30),
            ("ChildProcessExitKind", 5),
            ("WorkflowRunState", 10),
            ("PauseReason", 3),
            ("WorkflowOrigin", 7),
            ("WakeUpQueueState", 4),
            ("GraphBuildStage", 2),
            ("EndingTaskPolicy", 2),
            ("WorkflowEventKind", 11),
            ("WorkflowStateChangeCause", 25),
        ],
    ),
    (
        2,
        &[
            // ATTEMPT_LOST_NOT_HELD_BY_WORKER, ATTEMPT_PASSED_CHILD_MEMORY_LIMIT, ATTEMPT_LOST_BEFORE_BODY_START,
            // ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED, ATTEMPT_LOST_AFTER_BODY_RETURNED, ATTEMPT_LOST_CLIENT_DEFECT and
            // RESULT_ENCODE_RAISED
            ("BuiltInCode", 48),
            ("QuarantineReason", 24),
            ("RunEndKind", 4),
            ("AttemptEndedBy", 10),
            // NOT_HELD_BY_WORKER and MEMORY_LIMIT_ALONE_IN_FRESH_CHILD_PROCESS
            ("SeatEndCode", 32),
            ("ChildProcessExitKind", 5),
            ("WorkflowRunState", 10),
            ("PauseReason", 3),
            ("WorkflowOrigin", 7),
            ("WakeUpQueueState", 4),
            ("GraphBuildStage", 2),
            ("EndingTaskPolicy", 2),
            ("WorkflowEventKind", 11),
            ("WorkflowStateChangeCause", 25),
        ],
    ),
];

/// What differs between the sizes of a build and the pinned sizes, in
/// words; `None` when they are the same. Pure.
fn pin_mismatch(current: &[EnumSize], pinned: &[EnumSize]) -> Option<String> {
    let differing: Vec<String> = current
        .iter()
        .filter_map(|(name, size)| {
            let pinned_size = pinned
                .iter()
                .find(|(pinned_name, _)| pinned_name == name)
                .map(|(_, pinned_size)| *pinned_size);
            match pinned_size {
                Some(pinned_size) if pinned_size == *size => None,
                Some(pinned_size) => {
                    Some(format!("{name} has {size} variants, the pin {pinned_size}"))
                }
                None => Some(format!("{name} has {size} variants and no pin")),
            }
        })
        .collect();
    match (differing.is_empty(), current.len() == pinned.len()) {
        (true, true) => None,
        (true, false) => Some("the pin names an enum that the build does not list".to_owned()),
        (false, _) => Some(differing.join("; ")),
    }
}

#[test]
fn the_stored_code_enums_match_the_pin_of_the_chains_minimum() {
    let minimum = shipped_chain().highest_minimum();
    let pinned = PINNED_SIZES
        .iter()
        .find(|(pinned_minimum, _)| *pinned_minimum == minimum)
        .map(|(_, sizes)| *sizes)
        .unwrap_or_else(|| {
            panic!(
                "the chain's highest min_compatible_version is {minimum}, and the pin has no \
                 entry for it: add the sizes of the stored-code enums for that minimum"
            )
        });
    if let Some(difference) = pin_mismatch(&stored_code_sizes(), pinned) {
        panic!(
            "a stored-code enum changed while the chain's highest min_compatible_version stayed \
             {minimum}: {difference}. A build older than this one cannot read the new code. Ship \
             a migration that raises min_compatible_version to its own version, and add a pin \
             entry for the new minimum."
        );
    }
}

#[test]
fn a_grown_enum_is_a_mismatch_and_a_new_enum_has_no_pin() {
    let (_minimum, pinned) = *PINNED_SIZES.last().expect("the pin has entries");
    let pinned_built_in_codes = pinned[0].1;
    let mut grown = stored_code_sizes();
    grown[0].1 += 1;
    let difference = pin_mismatch(&grown, pinned).expect("a grown enum does not match");
    assert!(
        difference.contains(&format!(
            "BuiltInCode has {} variants, the pin {pinned_built_in_codes}",
            pinned_built_in_codes + 1
        )),
        "{difference}"
    );
    let mut added = stored_code_sizes();
    added.push(("NewCode", 1));
    let difference = pin_mismatch(&added, pinned).expect("an enum with no pin does not match");
    assert!(
        difference.contains("NewCode has 1 variants and no pin"),
        "{difference}"
    );
    assert_eq!(pin_mismatch(&stored_code_sizes(), pinned), None);
}

#[test]
fn the_pin_entries_ascend_by_minimum_and_no_enum_shrinks() {
    for pair in PINNED_SIZES.windows(2) {
        let [(earlier_minimum, earlier), (later_minimum, later)] = pair else {
            unreachable!("windows(2) gives pairs");
        };
        assert!(earlier_minimum < later_minimum, "entries ascend by minimum");
        for (name, size) in *earlier {
            let later_size = later
                .iter()
                .find(|(later_name, _)| later_name == name)
                .map(|(_, later_size)| *later_size)
                .unwrap_or_else(|| panic!("{name} is in an earlier entry and not in a later one"));
            assert!(
                later_size >= *size,
                "{name} shrank between two pinned minimums"
            );
        }
    }
}

#[test]
fn the_chains_highest_minimum_is_the_one_of_its_last_raise() {
    let chain = ShippedChain::single(ShippedMigration {
        version: 1,
        checksum: vec![1],
        min_compatible_version: 1,
    })
    .then(ShippedMigration {
        version: 2,
        checksum: vec![2],
        min_compatible_version: 2,
    })
    .then(ShippedMigration {
        version: 3,
        checksum: vec![3],
        min_compatible_version: 2,
    });
    assert_eq!(chain.highest_minimum(), 2);
    assert_eq!(shipped_chain().highest_minimum(), 2);
}
