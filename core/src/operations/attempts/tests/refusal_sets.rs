//! Tests that the refusal set of each operation is its v9 union: the listed
//! domain codes and the whole of each infrastructure class, once each.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;

use crate::operations::attempts::{PublishFromAttempt, ReadPublishedFromAttempt, WriteOutput};
use crate::operations::CoreOperation;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::refusal::RefusalCode;

/// Every code of the three infrastructure classes.
fn infrastructure() -> HashSet<RefusalCode> {
    let transient = TransientCode::ALL.iter().copied().map(RefusalCode::from);
    let deploy = DeployCode::ALL.iter().copied().map(RefusalCode::from);
    let invalid = InvalidCallCode::ALL.iter().copied().map(RefusalCode::from);
    transient.chain(deploy).chain(invalid).collect()
}

/// The set that `refusals` lists, with a check that no code is listed twice.
fn as_set(refusals: &[RefusalCode]) -> HashSet<RefusalCode> {
    let set: HashSet<RefusalCode> = refusals.iter().copied().collect();
    assert_eq!(set.len(), refusals.len(), "a code is listed twice");
    set
}

fn expected(domain: &[RefusalCode]) -> HashSet<RefusalCode> {
    let mut all = infrastructure();
    all.extend(domain.iter().copied());
    all
}

#[test]
fn the_refusals_of_an_output_write_are_the_invalid_call_class_only() {
    let invalid: HashSet<RefusalCode> = InvalidCallCode::ALL
        .iter()
        .copied()
        .map(RefusalCode::from)
        .collect();
    assert_eq!(as_set(WriteOutput::REFUSALS), invalid);
}

#[test]
fn the_refusals_of_a_publish_are_the_invalid_call_and_deploy_classes() {
    let mut expected: HashSet<RefusalCode> = InvalidCallCode::ALL
        .iter()
        .copied()
        .map(RefusalCode::from)
        .collect();
    expected.extend(DeployCode::ALL.iter().copied().map(RefusalCode::from));
    assert_eq!(as_set(PublishFromAttempt::REFUSALS), expected);
}

#[test]
fn the_refusals_of_a_published_read_are_the_expected_union_of_attempt_read_published() {
    assert_eq!(
        as_set(ReadPublishedFromAttempt::REFUSALS),
        expected(&[RefusalCode::ValueErased])
    );
}
