//! The end that takes the place of an attempt end that cannot be stored.
//!
//! An attempt whose end no row can hold would keep its task run begun for as
//! long as its worker lives. Its task run gets a failed end instead, with
//! what can be stored of the reported one and a message that names the cause:
//!
//! | What is refused | The end that takes the place |
//! |---|---|
//! | the result, by the value codec | failed with `RESULT_REFUSED_BY_VALUE_CODEC`; the retry policy decides on another attempt |
//! | the error data, by the value codec | the reported failure with no error data |
//! | the error code: no definition registers it | failed with `RETURN_TYPE_MISMATCH`: the message holds the code and the message of the reported failure, and its retry stays |
//! | another field, by the database | failed with `RESULT_REFUSED_BY_DATABASE`, no error data, no exit facts; the retry policy decides on another attempt |
//! | the end of the last row, again | the same end with no retry |
//!
//! Every worker registers the three codes, so no replacement meets the refusal
//! of an unregistered code.
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::worker::finalize_batch::RowFault;
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode, SeatEndCode};
use perennial_core_model::core::task::unstorable_result::StorageRefusedBy;
use perennial_core_store::broker::terminalization::{
    EndTaskRunItem, EndTaskRunKind, EndTaskRunRetry,
};

/// The code of an end whose reported error code is in no registered
/// definition.
const CODE_OF_UNREGISTERED_CODE: &str = BuiltInCode::ReturnTypeMismatch.as_str();

/// The code of an end whose reported result was refused by the value codec.
const CODE_OF_VALUE_CODEC_REFUSAL: &str = BuiltInCode::ResultRefusedByValueCodec.as_str();

/// The code of an end whose reported content was refused by the database.
const CODE_OF_DATABASE_REFUSAL: &str = BuiltInCode::ResultRefusedByDatabase.as_str();

/// The end that takes the place of `item`, an attempt end of its worker that
/// cannot be stored for `fault`; `detail` is the text of the refusal, and
/// `retry` is the retry that the policy admits after the replacement code
/// (`RESULT_REFUSED_BY_VALUE_CODEC` or `RESULT_REFUSED_BY_DATABASE`). `None`
/// when `item` holds nothing of what `fault` names, or is no end of an
/// attempt by its worker. A replacement that is refused in its turn can have
/// one of its own: each of them leaves out more of the reported end, up to
/// the last row of the table (module doc). Pure.
pub(super) fn storable_end(
    item: EndTaskRunItem,
    fault: RowFault,
    detail: &str,
    retry: Option<EndTaskRunRetry>,
) -> Option<EndTaskRunItem> {
    match item.ended_by {
        AttemptEndedBy::Worker => match fault {
            RowFault::ValueRefusedByCodec => without_refused_value(item, detail, retry),
            RowFault::ErrorCodeNotRegistered => with_registered_code(item),
            RowFault::ContentRefused => without_details(&item, detail, retry),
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
fn without_refused_value(
    item: EndTaskRunItem,
    detail: &str,
    retry_after_refusal: Option<EndTaskRunRetry>,
) -> Option<EndTaskRunItem> {
    let kind = match item.kind {
        EndTaskRunKind::Completed { result: Some(_) } => EndTaskRunKind::Failed {
            error_code: CODE_OF_VALUE_CODEC_REFUSAL.to_owned(),
            error_message: Some(StorageRefusedBy::ValueCodec.message(detail)),
            error_data: None,
            retry: retry_after_refusal,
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
/// failure under one of the replacement codes of this module. Pure.
fn with_registered_code(item: EndTaskRunItem) -> Option<EndTaskRunItem> {
    let kind = match item.kind {
        EndTaskRunKind::Failed {
            error_code,
            error_message,
            error_data: _,
            retry,
        } if error_code != CODE_OF_UNREGISTERED_CODE
            && error_code != CODE_OF_VALUE_CODEC_REFUSAL
            && error_code != CODE_OF_DATABASE_REFUSAL =>
        {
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

/// The end that holds only that the attempt of `item` ended, why the database
/// refused its reported end, and `retry`. When `item` is already a bare
/// replacement end, its retry is left out too; `None` when it has none. Pure.
fn without_details(
    item: &EndTaskRunItem,
    detail: &str,
    retry: Option<EndTaskRunRetry>,
) -> Option<EndTaskRunItem> {
    let has_no_details = item.seat_end == Some(SeatEndCode::BodyEnded) && item.exit_facts.is_none();
    let retry = match &item.kind {
        EndTaskRunKind::Failed {
            error_code,
            error_data: None,
            retry: kept,
            ..
        } if has_no_details
            && (error_code == CODE_OF_DATABASE_REFUSAL
                || error_code == CODE_OF_VALUE_CODEC_REFUSAL) =>
        {
            // The end has no other part to leave out.
            (*kept)?;
            None
        }
        EndTaskRunKind::Failed { .. }
        | EndTaskRunKind::Completed { .. }
        | EndTaskRunKind::Cancelled { .. }
        | EndTaskRunKind::DeadlinePassed { .. } => retry,
    };
    Some(EndTaskRunItem {
        seat_end: Some(SeatEndCode::BodyEnded),
        exit_facts: None,
        kind: EndTaskRunKind::Failed {
            error_code: CODE_OF_DATABASE_REFUSAL.to_owned(),
            error_message: Some(StorageRefusedBy::Database.message(detail)),
            error_data: None,
            retry,
        },
        ..*item
    })
}
