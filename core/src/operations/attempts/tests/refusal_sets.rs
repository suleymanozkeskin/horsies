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

use crate::catalog::{DeployCode, InvalidCallCode, TransientCode};
use crate::operations::attempts::{PublishFromAttempt, ReadPublishedFromAttempt, WriteOutput};
use crate::operations::CoreOperation;
use crate::refusal::RefusalCode;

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
fn the_refusals_of_an_output_write_are_the_v9_union_of_attempt_output_write() {
    let domain = [
        RefusalCode::AttemptLostClaim,
        RefusalCode::OutputAfterLimit,
        RefusalCode::InlineStepHasNoOutput,
        RefusalCode::OutcomeUnknownCallAgain,
    ];
    assert_eq!(as_set(WriteOutput::REFUSALS), expected(&domain));
}

#[test]
fn the_refusals_of_a_publish_are_the_v9_union_of_attempt_publish() {
    let domain = [
        RefusalCode::AttemptLostClaim,
        RefusalCode::OutcomeUnknownCallAgain,
    ];
    assert_eq!(as_set(PublishFromAttempt::REFUSALS), expected(&domain));
}

#[test]
fn the_refusals_of_a_published_read_are_the_v9_union_of_attempt_read_published() {
    assert_eq!(
        as_set(ReadPublishedFromAttempt::REFUSALS),
        expected(&[RefusalCode::ValueErased])
    );
}
