//! The frozen data layouts of the packed feed events: what the `data` of each
//! kind holds beyond its head fields. Big endian. A packed event whose `data`
//! is missing a required fact fails decoding instead of guessing.
//!
//! | kind | data |
//! |---|---|
//! | 1 task run sent | origin 2: schedule name id i32, fire time i64; origin 3: rerun source uuid; origin 4, 5, 7: step i32; origins 1, 6: empty |
//! | 3 attempt superseded | failure error code id i32 |
//! | 4 workflow run started | origin 2: schedule name id i32, fire time i64; origins 3, 5, 6: step i32; origins 1, 4: empty |
//! | 5 signal received | signal name id i32; an end request adds the end of its window i64 |
//! | 6 | retired: a consumed signal is a kind 8 event of the event kind 11 |
//! | 7 wake-up ended | began_at i64, worker i32, steps recorded i32, exit value i32 |
//! | 8 workflow run event | the body of its event kind (the stored event data), then the trailer of 6 bytes that every writer adds: step present u8, step i32, state after u8 (the stored workflow state of a state change event, 0: none) |
//! | 9 child process incident | worker i32, exit value i32, suspect count i16 |
//! | 10 schedule fire refused | refused_at i64, skipped_before i32 |
//! | 11 held call refused | the definition of the call, then the text of its code (the `held_call_refused` module) |
//!
//! The body of a kind 8 event of the event kind 3 (a step change): the
//! generation of the wake-up that wrote it i64, then the stored kind of the
//! step i16.
//!
//! The body of a kind 8 event of the event kinds 8 and 9 (version move refused,
//! moved): the run's version id i32, the moved-to or refused version id i32,
//! then for a refusal at a step or for a buffered signal one more i32.
//!
//! Times are stored microseconds from 2000-01-01 UTC.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

/// The bytes of the trailer of a kind 8 event.
pub(crate) const WORKFLOW_EVENT_TRAILER_BYTES: usize = 6;

/// The facts of the trailer of a kind 8 event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WorkflowEventTrailer {
    pub step: Option<i32>,
    /// The stored workflow state after the event; `None`: not stated.
    pub state_after: Option<u8>,
}

/// The body and the trailer of the data of a kind 8 event: the last
/// [`WORKFLOW_EVENT_TRAILER_BYTES`] bytes are the trailer, every byte before
/// them is the body. `None`: the data is shorter than the trailer. Pure.
pub(crate) fn split_workflow_event_data(data: &[u8]) -> Option<(&[u8], WorkflowEventTrailer)> {
    let body_length = data.len().checked_sub(WORKFLOW_EVENT_TRAILER_BYTES)?;
    let (body, trailer) = data.split_at(body_length);
    let step_present = trailer[0] != 0;
    let step = i32::from_be_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]);
    let state = trailer[5];
    Some((
        body,
        WorkflowEventTrailer {
            step: step_present.then_some(step),
            state_after: (state != 0).then_some(state),
        },
    ))
}

/// The offset of the step kind in the body of a step change event: it follows
/// the generation of the wake-up (8 bytes).
pub(crate) const STEP_CHANGE_KIND_OFFSET: usize = 8;

pub(crate) fn i16_at(data: &[u8], from: usize) -> Option<i16> {
    let bytes: [u8; 2] = data.get(from..from.checked_add(2)?)?.try_into().ok()?;
    Some(i16::from_be_bytes(bytes))
}

pub(crate) fn i32_at(data: &[u8], from: usize) -> Option<i32> {
    let bytes: [u8; 4] = data.get(from..from.checked_add(4)?)?.try_into().ok()?;
    Some(i32::from_be_bytes(bytes))
}
pub(crate) fn time_at(data: &[u8], from: usize) -> Option<DateTime<Utc>> {
    let bytes: [u8; 8] = data.get(from..from.checked_add(8)?)?.try_into().ok()?;
    crate::feed::packed::time_of_stored(i64::from_be_bytes(bytes))
}

pub(crate) fn uuid_at(data: &[u8], from: usize) -> Option<Uuid> {
    Uuid::from_slice(data.get(from..from.checked_add(16)?)?).ok()
}
