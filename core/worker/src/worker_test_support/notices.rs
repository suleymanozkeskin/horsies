//! Numbered feed notices for the tests of the event queue and of the
//! handler child: an event that carries one number, so a test tells its
//! events apart and checks their order.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::events::{
    AnyEvent, FeedEventNotice, FeedNotice, TaskEndCauseNotice, TaskRunNotice,
};
use uuid::Uuid;

/// A feed notice of a task run that completed; its run id holds `number`.
pub(crate) fn numbered_notice(number: u32) -> FeedNotice {
    FeedNotice {
        event: FeedEventNotice::TaskRun {
            event: TaskRunNotice::Ended {
                run: Uuid::from_u128(u128::from(number)),
                end: RunEndKind::Completed,
                cause: TaskEndCauseNotice::NoCause,
            },
        },
    }
}

/// The number of a notice that [`numbered_notice`] built.
///
/// # Panics
///
/// When `notice` is not a notice of [`numbered_notice`]: the test mixed
/// another event into its queue.
pub(crate) fn number_of_notice(notice: &FeedNotice) -> u32 {
    match &notice.event {
        FeedEventNotice::TaskRun {
            event: TaskRunNotice::Ended { run, .. },
        } => match u32::try_from(run.as_u128()) {
            Ok(number) => number,
            Err(over) => panic!("the run id of a numbered notice holds a number: {over}"),
        },
        other => panic!("not a numbered notice: {other:?}"),
    }
}

/// The number of each event of `events`, in order.
pub(crate) fn numbers_of_encoded(events: &[crate::worker::telemetry::EncodedEvent]) -> Vec<u32> {
    events
        .iter()
        .map(|encoded| match encoded.event() {
            AnyEvent::FeedNotice(notice) => number_of_notice(notice),
        })
        .collect()
}

/// The number of each event of `events`.
pub(crate) fn numbers_of(events: &[AnyEvent]) -> Vec<u32> {
    events
        .iter()
        .map(|event| match event {
            AnyEvent::FeedNotice(notice) => number_of_notice(notice),
        })
        .collect()
}
