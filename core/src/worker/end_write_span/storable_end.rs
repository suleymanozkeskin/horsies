//! The end that takes the place of an attempt end that cannot be stored.
//!
//! An attempt whose end no row can hold would keep its task run begun for as
//! long as its worker lives. Its task run gets a failed end instead, with
//! what can be stored of the reported one and a message that names the cause:
//!
//! | What is refused | The end that takes the place |
//! |---|---|
//! | the result, by the value codec | failed with `WORKER_SERIALIZATION_ERROR`, no retry |
//! | the error data, by the value codec | the reported failure with no error data |
//! | the error code: no definition registers it | failed with `RETURN_TYPE_MISMATCH`: the message holds the code and the message of the reported failure, and its retry stays |
//! | another field | failed with `WORKER_SERIALIZATION_ERROR`, no error data, no exit facts, no retry |
//!
//! Every worker registers the two codes, so no replacement meets the refusal
//! of an unregistered code.
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::terminalization::{EndTaskRunItem, EndTaskRunKind};
use crate::catalog::{AttemptEndedBy, BuiltInCode, SeatEndCode};
use crate::worker::finalize_batch::RowFault;

/// The code of an end whose reported error code is in no registered
/// definition.
const CODE_OF_UNREGISTERED_CODE: &str = BuiltInCode::ReturnTypeMismatch.as_str();

/// The code of an end whose reported content cannot be stored.
const CODE_OF_REFUSED_CONTENT: &str = BuiltInCode::WorkerSerializationError.as_str();

/// The end that takes the place of `item`, an attempt end of its worker that
/// cannot be stored for `fault`; `detail` is the text of the refusal. `None`
/// when `item` holds nothing of what `fault` names, or is no end of an
/// attempt by its worker. A replacement that is refused in its turn can have
/// one of its own: each of them leaves out more of the reported end, up to
/// the last row of the table (module doc). Pure.
pub(super) fn storable_end(
    item: EndTaskRunItem,
    fault: RowFault,
    detail: &str,
) -> Option<EndTaskRunItem> {
    match item.ended_by {
        AttemptEndedBy::Worker => match fault {
            RowFault::ValueRefusedByCodec => without_refused_value(item, detail),
            RowFault::ErrorCodeNotRegistered => with_registered_code(item),
            RowFault::ContentRefused => without_details(&item, detail),
        },
        AttemptEndedBy::Recovery
        | AttemptEndedBy::TaskRunCancel
        | AttemptEndedBy::WorkflowRunEnding
        | AttemptEndedBy::DeadlineExpiry
        | AttemptEndedBy::StoppedByWorkflowCode
        | AttemptEndedBy::TaskRunCancelByRun
        | AttemptEndedBy::RefusedByRunLimit
        | AttemptEndedBy::TaskRunRecordUnreadable
        | AttemptEndedBy::TaskRunBeginRefused => None,
    }
}

/// `item` with no value for the codec to refuse. Pure.
fn without_refused_value(item: EndTaskRunItem, detail: &str) -> Option<EndTaskRunItem> {
    let kind = match item.kind {
        EndTaskRunKind::Completed { result: Some(_) } => EndTaskRunKind::Failed {
            error_code: CODE_OF_REFUSED_CONTENT.to_owned(),
            error_message: Some(format!("the result cannot be stored: {detail}")),
            error_data: None,
            retry: None,
        },
        EndTaskRunKind::Failed {
            error_code,
            error_message,
            error_data: Some(_),
            retry,
        } => EndTaskRunKind::Failed {
            error_code,
            error_message,
            error_data: None,
            retry,
        },
        EndTaskRunKind::Completed { result: None }
        | EndTaskRunKind::Failed {
            error_data: None, ..
        }
        | EndTaskRunKind::Cancelled { .. }
        | EndTaskRunKind::DeadlinePassed { .. } => return None,
    };
    Some(EndTaskRunItem { kind, ..item })
}

/// The failure `item` under a code that every worker registers. `None` for a
/// failure under one of the two codes of this module. Pure.
fn with_registered_code(item: EndTaskRunItem) -> Option<EndTaskRunItem> {
    let kind = match item.kind {
        EndTaskRunKind::Failed {
            error_code,
            error_message,
            error_data: _,
            retry,
        } if error_code != CODE_OF_UNREGISTERED_CODE && error_code != CODE_OF_REFUSED_CONTENT => {
            let reported = match error_message {
                Some(message) => format!("; its message: {message}"),
                None => String::new(),
            };
            EndTaskRunKind::Failed {
                error_code: CODE_OF_UNREGISTERED_CODE.to_owned(),
                error_message: Some(format!(
                    "the attempt failed with the error code {error_code}, which no registered \
                     definition declares{reported}"
                )),
                error_data: None,
                retry,
            }
        }
        EndTaskRunKind::Failed { .. }
        | EndTaskRunKind::Completed { .. }
        | EndTaskRunKind::Cancelled { .. }
        | EndTaskRunKind::DeadlinePassed { .. } => return None,
    };
    Some(EndTaskRunItem { kind, ..item })
}

/// The end that holds only that the attempt of `item` ended and why its
/// reported end cannot be stored. `None` when `item` holds no more than that.
/// Pure.
fn without_details(item: &EndTaskRunItem, detail: &str) -> Option<EndTaskRunItem> {
    let holds_no_more = item.seat_end == Some(SeatEndCode::BodyEnded)
        && item.exit_facts.is_none()
        && matches!(
            &item.kind,
            EndTaskRunKind::Failed {
                error_code,
                error_data: None,
                retry: None,
                ..
            } if error_code == CODE_OF_REFUSED_CONTENT
        );
    match holds_no_more {
        true => None,
        false => Some(EndTaskRunItem {
            seat_end: Some(SeatEndCode::BodyEnded),
            exit_facts: None,
            kind: EndTaskRunKind::Failed {
                error_code: CODE_OF_REFUSED_CONTENT.to_owned(),
                error_message: Some(format!("the end of the attempt cannot be stored: {detail}")),
                error_data: None,
                retry: None,
            },
            ..item.clone()
        }),
    }
}
