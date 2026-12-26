//! The refusal set of each operation of the family.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;

use crate::operations::reads::*;
use crate::operations::CoreOperation;
use crate::refusal::RefusalCode;

fn codes_of(set: &[RefusalCode]) -> HashSet<RefusalCode> {
    set.iter().copied().collect()
}

fn database_codes() -> Vec<RefusalCode> {
    use crate::catalog::{DeployCode, TransientCode};
    TransientCode::ALL
        .iter()
        .map(|code| RefusalCode::from(*code))
        .chain(DeployCode::ALL.iter().map(|code| RefusalCode::from(*code)))
        .collect()
}

/// Every operation of the family with the name of its call and its set.
fn every_set() -> Vec<(&'static str, &'static [RefusalCode])> {
    vec![
        ("ReadTaskState", ReadTaskState::REFUSALS),
        ("ReadWorkflowState", ReadWorkflowState::REFUSALS),
        ("ReadWorkflowDefinition", ReadWorkflowDefinition::REFUSALS),
        ("ReadTaskInput", ReadTaskInput::REFUSALS),
        ("ReadWorkflowInput", ReadWorkflowInput::REFUSALS),
        ("ReadTaskPublished", ReadTaskPublished::REFUSALS),
        ("ReadWorkflowPublished", ReadWorkflowPublished::REFUSALS),
        ("ReadAttempts", ReadAttempts::REFUSALS),
        ("ReadSteps", ReadSteps::REFUSALS),
        ("ReadStep", ReadStep::REFUSALS),
        ("ReadRunEndHooks", ReadRunEndHooks::REFUSALS),
        ("ReadStepEndHooks", ReadStepEndHooks::REFUSALS),
        ("ReadHistory", ReadHistory::REFUSALS),
        ("WaitTaskRun", WaitTaskRun::REFUSALS),
        ("WaitWorkflowRun", WaitWorkflowRun::REFUSALS),
        ("WaitChange", WaitChange::REFUSALS),
        ("WaitChangeAfter", WaitChangeAfter::REFUSALS),
        ("WaitTaskPublished", WaitTaskPublished::REFUSALS),
        ("WaitWorkflowPublished", WaitWorkflowPublished::REFUSALS),
        ("WaitTaskPublishedAfter", WaitTaskPublishedAfter::REFUSALS),
        (
            "WaitWorkflowPublishedAfter",
            WaitWorkflowPublishedAfter::REFUSALS,
        ),
        ("WaitReply", WaitReply::REFUSALS),
        ("WaitOutput", WaitOutput::REFUSALS),
    ]
}

#[test]
fn no_set_lists_a_code_twice() {
    for (name, set) in every_set() {
        assert_eq!(set.len(), codes_of(set).len(), "{name} lists a code twice");
    }
}

#[test]
fn every_set_holds_each_transient_and_each_deploy_code() {
    let database = database_codes();
    for (name, set) in every_set() {
        let held = codes_of(set);
        for code in &database {
            assert!(held.contains(code), "{name} lacks {code:?}");
        }
    }
}

#[test]
fn every_read_of_a_run_holds_the_four_absences_and_the_other_definition() {
    for (name, set) in every_set() {
        if name == "WaitReply" {
            continue;
        }
        let held = codes_of(set);
        for code in [
            RefusalCode::RunNotFound,
            RefusalCode::RunDroppedByRetention,
            RefusalCode::RunDroppedOutsideRetention,
            RefusalCode::RunNotFoundMayStillCommit,
        ] {
            assert!(held.contains(&code), "{name} lacks {code:?}");
        }
        // The read of the definition of a run names no definition.
        assert_eq!(
            held.contains(&RefusalCode::RunOfAnotherDefinition),
            name != "ReadWorkflowDefinition",
            "{name}"
        );
    }
}

#[test]
fn the_reply_wait_holds_the_two_drops_but_no_other_absence() {
    let held = codes_of(WaitReply::REFUSALS);
    assert!(held.contains(&RefusalCode::RunDroppedByRetention));
    assert!(held.contains(&RefusalCode::RunDroppedOutsideRetention));
    assert!(!held.contains(&RefusalCode::RunNotFound));
    assert!(!held.contains(&RefusalCode::RunNotFoundMayStillCommit));
    assert!(held.contains(&RefusalCode::ValueErased));
    assert!(held.contains(&RefusalCode::DurationOutOfRange));
}

#[test]
fn a_state_read_cannot_answer_an_erased_value_and_an_input_read_can() {
    assert!(!codes_of(ReadTaskState::REFUSALS).contains(&RefusalCode::ValueErased));
    assert!(!codes_of(ReadWorkflowState::REFUSALS).contains(&RefusalCode::ValueErased));
    assert!(codes_of(ReadTaskInput::REFUSALS).contains(&RefusalCode::ValueErased));
    assert!(codes_of(ReadWorkflowInput::REFUSALS).contains(&RefusalCode::ValueErased));
}

#[test]
fn only_the_waits_hold_the_duration_code_of_max_wait() {
    for (name, set) in every_set() {
        let is_wait = name.starts_with("Wait");
        assert_eq!(
            codes_of(set).contains(&RefusalCode::DurationOutOfRange),
            is_wait,
            "{name}"
        );
    }
}

#[test]
fn the_end_hooks_of_a_run_hold_no_step_code_and_those_of_a_step_hold_them_all() {
    let run = codes_of(ReadRunEndHooks::REFUSALS);
    let step = codes_of(ReadStepEndHooks::REFUSALS);
    for code in [
        RefusalCode::StepNotInGraph,
        RefusalCode::StepNotRecordedYet,
        RefusalCode::GraphNotBuiltYet,
        RefusalCode::NodeIdOnDurableFunctionRun,
    ] {
        assert!(!run.contains(&code), "{code:?}");
        assert!(step.contains(&code), "{code:?}");
    }
}

#[test]
fn the_token_codes_belong_to_the_waits_that_take_a_token() {
    let after = codes_of(WaitChangeAfter::REFUSALS);
    assert!(after.contains(&RefusalCode::TokenOfAnotherRun));
    assert!(after.contains(&RefusalCode::TextOfAnotherKind));
    let without = codes_of(WaitChange::REFUSALS);
    assert!(!without.contains(&RefusalCode::TokenOfAnotherRun));
    assert!(!without.contains(&RefusalCode::TextOfAnotherKind));
    for set in [
        WaitTaskPublishedAfter::REFUSALS,
        WaitWorkflowPublishedAfter::REFUSALS,
    ] {
        let held = codes_of(set);
        assert!(held.contains(&RefusalCode::TokenOfAnotherRun));
        assert!(held.contains(&RefusalCode::TextOfAnotherKind));
        assert!(held.contains(&RefusalCode::TextOfAnotherDefinition));
        assert!(held.contains(&RefusalCode::PublishedValueNotDeclared));
    }
    for set in [WaitTaskPublished::REFUSALS, WaitWorkflowPublished::REFUSALS] {
        let held = codes_of(set);
        assert!(!held.contains(&RefusalCode::TokenOfAnotherRun));
        assert!(!held.contains(&RefusalCode::TextOfAnotherKind));
        assert!(!held.contains(&RefusalCode::TextOfAnotherDefinition));
        assert!(held.contains(&RefusalCode::PublishedValueNotDeclared));
    }
}

#[test]
fn the_call_name_of_each_operation_is_the_catalog_call() {
    use crate::operations::CallName;
    assert_eq!(ReadTaskState::CALL, CallName::State);
    assert_eq!(ReadWorkflowDefinition::CALL, CallName::State);
    assert_eq!(ReadWorkflowInput::CALL, CallName::Input);
    assert_eq!(ReadTaskPublished::CALL, CallName::Published);
    assert_eq!(ReadAttempts::CALL, CallName::Attempts);
    assert_eq!(ReadSteps::CALL, CallName::Steps);
    assert_eq!(ReadStep::CALL, CallName::Step);
    assert_eq!(ReadRunEndHooks::CALL, CallName::EndHooks);
    assert_eq!(ReadStepEndHooks::CALL, CallName::EndHooks);
    assert_eq!(ReadHistory::CALL, CallName::History);
    assert_eq!(WaitTaskRun::CALL, CallName::Wait);
    assert_eq!(WaitWorkflowRun::CALL, CallName::Wait);
    assert_eq!(WaitChange::CALL, CallName::WaitChange);
    assert_eq!(WaitChangeAfter::CALL, CallName::WaitChange);
    assert_eq!(WaitTaskPublished::CALL, CallName::WaitPublished);
    assert_eq!(WaitWorkflowPublished::CALL, CallName::WaitPublished);
    assert_eq!(WaitTaskPublishedAfter::CALL, CallName::WaitPublished);
    assert_eq!(WaitWorkflowPublishedAfter::CALL, CallName::WaitPublished);
    assert_eq!(WaitReply::CALL, CallName::WaitReply);
    assert_eq!(WaitOutput::CALL, CallName::WaitOutput);
}

#[test]
fn the_reads_of_attempt_app_are_no_wait_operations() {
    fn is_no_wait<O: crate::operations::NoWaitOperation>() {}
    is_no_wait::<ReadTaskState>();
    is_no_wait::<ReadWorkflowState>();
    is_no_wait::<ReadWorkflowDefinition>();
    is_no_wait::<ReadTaskPublished>();
    is_no_wait::<ReadWorkflowPublished>();
}
