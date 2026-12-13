//! The conversion of the errors of the reads and the waits into failures.
//!
//! Each error type of the family has one exhaustive [`RefusalOf`]
//! implementation. The errors that other families share (the value codec, the
//! page request, the output chunk and the published value errors) are
//! converted by the functions here, for the read side only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::history_reads::TaskReadError;
use crate::broker::output_chunks::OutputChunkError;
use crate::broker::published_values::{PublishedValueData, PublishedValueError};
use crate::broker::task_waits::TaskWaitError;
use crate::broker::wait_limit::WaitLimitRefused;
use crate::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowReadError};
use crate::broker::workflow_waits::{ChangeWaitError, WorkflowWaitError};
use crate::catalog::InvalidCallCode;
use crate::core::history::reads::{DecodedValue, PageRequestError, TaskAbsenceReason};
use crate::core::value_codec::{ValueCodecError, ValueCodecRefusalClass};
use crate::operations::reads::answers::PlainValue;
use crate::operations::reads::context::{invalid_call, read_contract_broken};
use crate::operations::CallSite;
use crate::refusal::convert::database::defect;
use crate::refusal::{
    CallField, CoreComponent, DefectCause, Failure, RefusalKind, RefusalOf, StoredWhat,
};
use crate::workflow_engine::hooks::read::EndHooksReadError;
use crate::workflow_engine::signals::ReplyWaitError;

/// The refusal of a wait limit of zero: the argument `max_wait` is out of range.
pub(super) fn wait_limit_failure(refused: WaitLimitRefused) -> Failure {
    match refused {
        WaitLimitRefused::ZeroDuration => invalid_call(
            InvalidCallCode::DurationOutOfRange,
            CallField::MaxWait,
            "max_wait must be above 0",
        ),
    }
}

/// The plain value of a decoded stored value.
///
/// Errors: `ValueErased` for a value whose key is erased.
pub(super) fn plain_of(value: DecodedValue) -> Result<PlainValue, Failure> {
    match value {
        DecodedValue::Decoded(bytes) => Ok(PlainValue::new(bytes)),
        DecodedValue::Erased(erased) => Err(Failure::refused(
            RefusalKind::ValueErased,
            &erased.to_string(),
        )),
    }
}

/// The plain value of a published value row.
///
/// Errors: `ValueErased` for a value whose key is erased.
pub(super) fn plain_of_published(value: PublishedValueData) -> Result<PlainValue, Failure> {
    match value {
        PublishedValueData::Decoded(bytes) => Ok(PlainValue::new(bytes)),
        PublishedValueData::Erased(erased) => Err(Failure::refused(
            RefusalKind::ValueErased,
            &erased.to_string(),
        )),
    }
}

/// The refusal of a run that is not there, for a task run.
pub(super) fn task_absent_failure(reason: TaskAbsenceReason, run: &str) -> Failure {
    let detail = format!("the task run {run} is absent: {reason}");
    match reason {
        TaskAbsenceReason::RunNotFound => Failure::refused(RefusalKind::RunNotFound, &detail),
        TaskAbsenceReason::RunDroppedByRetention => {
            Failure::refused(RefusalKind::RunDroppedByRetention, &detail)
        }
        TaskAbsenceReason::RunNotFoundMayStillCommit => {
            Failure::refused(RefusalKind::RunNotFoundMayStillCommit, &detail)
        }
    }
}

/// The refusal of a run that is not there, for a workflow run.
pub(super) fn workflow_absent_failure(reason: WorkflowAbsenceReason, run: &str) -> Failure {
    let detail = format!("the workflow run {run} is absent: {reason:?}");
    match reason {
        WorkflowAbsenceReason::RunNotFound => Failure::refused(RefusalKind::RunNotFound, &detail),
        WorkflowAbsenceReason::RunDroppedByRetention => {
            Failure::refused(RefusalKind::RunDroppedByRetention, &detail)
        }
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
            Failure::refused(RefusalKind::RunNotFoundMayStillCommit, &detail)
        }
    }
}

/// The failure of a value that the codec refused. The deployment code of a
/// codec refusal is the rule of [`ValueCodecError::refusal_class`]; a refusal
/// over a bound cannot occur on a read.
pub(super) fn codec_failure(error: &ValueCodecError) -> Failure {
    let detail = error.to_string();
    match error.refusal_class() {
        ValueCodecRefusalClass::Erased => Failure::refused(RefusalKind::ValueErased, &detail),
        ValueCodecRefusalClass::Deploy(code) => {
            Failure::refused(RefusalKind::Deploy(code), &detail)
        }
        ValueCodecRefusalClass::BoundExceeded => defect(
            DefectCause::StoredValueCorrupt {
                what: StoredWhat::RowShape,
            },
            CoreComponent::Conversion,
        ),
    }
}

/// The failure of a page request that a list read refused. The code is the
/// rule of [`PageRequestError::invalid_call_code`]; the field is the size, or
/// the cursor.
pub(super) fn page_failure(error: &PageRequestError) -> Failure {
    let field = match error {
        PageRequestError::SizeOutOfRange { .. } => CallField::PageSize,
        PageRequestError::InvalidCursor(_) | PageRequestError::CursorOfAnotherList => {
            CallField::After
        }
    };
    invalid_call(error.invalid_call_code(), field, &error.to_string())
}

/// The failure of a read of output chunks.
fn output_chunk_failure(error: OutputChunkError, site: &CallSite) -> Failure {
    let detail = error.to_string();
    match error {
        OutputChunkError::InvalidAfterSeq { .. } => {
            invalid_call(InvalidCallCode::CountOutOfRange, CallField::After, &detail)
        }
        OutputChunkError::EmptyChunk
        | OutputChunkError::InvalidSequence { .. }
        | OutputChunkError::InvalidAttempt { .. }
        | OutputChunkError::ChunkTooLarge { .. }
        | OutputChunkError::InvalidReadBounds { .. } => read_contract_broken(),
        OutputChunkError::Codec(codec) => codec_failure(&codec),
        OutputChunkError::Broker(broker) => broker.failure(site),
    }
}

/// The failure of a read of a published value.
pub(super) fn published_value_failure(error: PublishedValueError, site: &CallSite) -> Failure {
    match error {
        PublishedValueError::InvalidValueNameId { .. } => read_contract_broken(),
        PublishedValueError::Codec(codec) => codec_failure(&codec),
        PublishedValueError::Broker(broker) => broker.failure(site),
    }
}

impl RefusalOf for TaskReadError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            TaskReadError::Page(page) => page_failure(&page),
            TaskReadError::InvalidTaskName { .. } => {
                invalid_call(InvalidCallCode::NameInvalid, CallField::Task, &detail)
            }
            TaskReadError::InvalidKey { .. } => {
                invalid_call(InvalidCallCode::TextSizeOutOfRange, CallField::Key, &detail)
            }
            TaskReadError::Codec(codec) => codec_failure(&codec),
            TaskReadError::OutputChunk(chunk) => output_chunk_failure(chunk, site),
            TaskReadError::PublishedValue(published) => published_value_failure(published, site),
            TaskReadError::Broker(broker) => broker.failure(site),
        }
    }
}

impl RefusalOf for WorkflowReadError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            WorkflowReadError::Page(page) => page_failure(&page),
            WorkflowReadError::InvalidWorkflowName { .. } => {
                invalid_call(InvalidCallCode::NameInvalid, CallField::Workflow, &detail)
            }
            WorkflowReadError::InvalidKey { .. } => {
                invalid_call(InvalidCallCode::TextSizeOutOfRange, CallField::Key, &detail)
            }
            WorkflowReadError::Codec(codec) => codec_failure(&codec),
            WorkflowReadError::Broker(broker) => broker.failure(site),
        }
    }
}

impl RefusalOf for TaskWaitError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            TaskWaitError::InvalidLimit(refused) => wait_limit_failure(refused),
            TaskWaitError::Read(read) => read.failure(site),
        }
    }
}

impl RefusalOf for WorkflowWaitError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            WorkflowWaitError::InvalidLimit(refused) => wait_limit_failure(refused),
            WorkflowWaitError::Read(read) => read.failure(site),
        }
    }
}

impl RefusalOf for ChangeWaitError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            ChangeWaitError::InvalidLimit(refused) => wait_limit_failure(refused),
            ChangeWaitError::ValueNameNotDeclared { .. } => invalid_call(
                InvalidCallCode::PublishedValueNotDeclared,
                CallField::Published,
                &detail,
            ),
            ChangeWaitError::ReadContract { .. } => read_contract_broken(),
            ChangeWaitError::Broker(broker) => broker.failure(site),
            ChangeWaitError::Read(read) => read.failure(site),
            ChangeWaitError::Published(published) => published_value_failure(published, site),
        }
    }
}

impl RefusalOf for ReplyWaitError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            ReplyWaitError::MaxWaitNotPositive => invalid_call(
                InvalidCallCode::DurationOutOfRange,
                CallField::MaxWait,
                &detail,
            ),
            ReplyWaitError::ReceiverAbsent(WorkflowAbsenceReason::RunDroppedByRetention) => {
                Failure::refused(RefusalKind::RunDroppedByRetention, &detail)
            }
            ReplyWaitError::ReceiverAbsent(
                WorkflowAbsenceReason::RunNotFound
                | WorkflowAbsenceReason::RunNotFoundMayStillCommit,
            )
            | ReplyWaitError::SignalNotFound => read_contract_broken(),
            ReplyWaitError::ReplyNotDecodable(codec) => codec_failure(&codec),
            ReplyWaitError::Broker(broker) => broker.failure(site),
        }
    }
}

impl RefusalOf for EndHooksReadError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            EndHooksReadError::Database(broker) => broker.failure(site),
        }
    }
}
