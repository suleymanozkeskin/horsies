//! The operation `attempt.publish`: the latest value of a declared name of
//! the task run of a running attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::attempts::convert::{
    acknowledged, lost_claim, not_declared, publish_answer,
};
use crate::operations::attempts::facts::{AttemptRun, PublishedBytes, PublishedValueName};
use crate::operations::attempts::refusals::PUBLISH_REFUSALS;
use crate::operations::attempts::scope::{queued_attempt, QueuedOnly};
use crate::operations::{
    AttemptOwnOperation, CallMode, CallName, CallSite, CoreOperation, LostReplyRepair,
    NoWaitOperation, OperationFuture, RelayedCall, StatementAccess,
};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{Failure, RefusalCode, RunId, SubjectTarget};
use perennial_core_store::broker::attempt_writes::{
    resolve_published_value_slot, write_attempt_published_value, PublishedValueSlot,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::published_values::PublishTaskValueRequest;

/// The value `value` under the declared name `name`, published for the task
/// run of `run`.
///
/// The latest publish stays; each publish counts. The same call again after a
/// lost reply (`OutcomeUnknownCallAgain`) sets the same value again. Runs only
/// for a queued attempt: an inline step has no queue entry to publish for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishFromAttempt {
    pub run: AttemptRun,
    pub name: PublishedValueName,
    pub value: PublishedBytes,
}

/// What a conversion knows of this call.
const SITE: CallSite = CallSite {
    call: CallName::Publish,
    access: StatementAccess::Writes,
    lost_reply: LostReplyRepair::CallAgain,
};

impl perennial_core_model::core::operation_form::sealed::Sealed for PublishFromAttempt {}

impl CoreOperation for PublishFromAttempt {
    const CALL: CallName = CallName::Publish;
    const REFUSALS: &'static [RefusalCode] = PUBLISH_REFUSALS;
    type Answer = ();
    const PROGRESS_WRITE_ANSWER: Option<fn() -> ()> = Some(acknowledged);

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::CallAgain
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, ()> {
        Box::pin(publish_value(self, on, mode))
    }
}

impl NoWaitOperation for PublishFromAttempt {}

impl AttemptOwnOperation for PublishFromAttempt {
    fn relayed_call(&self) -> RelayedCall<()> {
        crate::operations::wire::families::attempts::relayed::relayed_call_of(
            self,
            crate::operations::wire::families::attempts::relayed::read_nothing,
        )
    }
}

/// Publishes the value under the fence of the attempt of `mode`.
///
/// Two steps: a read that resolves the name and the registered size limit,
/// then one write that commits the value and the change notice together. A
/// failure of the read writes nothing; a lost reply of the write may hide a
/// committed value, which the same call again sets again.
async fn publish_value(
    operation: PublishFromAttempt,
    on: &Connected,
    mode: CallMode,
) -> Result<(), Failure> {
    let attempt = queued_attempt(
        CallName::Publish,
        mode.origin,
        QueuedOnly::Publish,
        operation.run.run,
    )?;
    let pools = on.open_pools().map_err(|error| error.failure(&SITE))?;
    let slot = resolve_published_value_slot(
        pools.main(),
        on.statement_log(),
        attempt.fence.task_run_id,
        operation.run.retention_class.get(),
        operation.name.as_str(),
    )
    .await
    .map_err(|error| error.failure(&SITE))?;
    let (value_name_id, stored_value_limit) = match slot {
        PublishedValueSlot::Declared {
            value_name_id,
            stored_value_limit,
        } => (value_name_id, Some(stored_value_limit)),
        PublishedValueSlot::RunMissing => {
            return Err(lost_claim("the task run of the attempt does not exist"));
        }
        PublishedValueSlot::NameNotDeclared => return Err(not_declared(&operation.name)),
    };
    let request = PublishTaskValueRequest {
        fence: attempt.fence,
        retention_class_id: operation.run.retention_class.get(),
        value_name_id,
        value: operation.value.into_bytes(),
        codec_root: attempt.tree_root,
        stored_value_limit,
    };
    let outcome = write_attempt_published_value(
        pools.main(),
        on.statement_log(),
        NoticeDrain::Pump(&pools),
        &request,
        Some(on.codec().as_ref()),
    )
    .await
    .map_err(|error| error.failure(&SITE))?;
    publish_answer(outcome)
}
