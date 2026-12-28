//! The repeats of a lost call that had a key, from an app and from a task attempt. Each outcome and each reason set is
//! matched with no wildcard, so a new variant fails this crate.

use perennial::*;

use perennial::sets::*;

use crate::fixtures::*;
use crate::read;

/// Why the repeat of a keyed call has no certain answer either.
fn maybe_keyed_reason(reason: MaybeKeyedReason) {
    reasons!(reason, MaybeKeyedReason::{LostReply, OutcomeUnknowable})
}

/// The repeat of a lost keyed send.
pub async fn repeat_send(
    app: &Client,
    maybe: MaybeKeyedSent<TaskRunRef<Order, Receipt, ChargeError>>,
) {
    let _stored = maybe.to_text();
    match app.repeat(maybe).await {
        KeyedSendOutcome::Sent(answer) => read(answer.run),
        KeyedSendOutcome::AlreadySent(answer) => read(answer.run),
        KeyedSendOutcome::KeyConflict(answer) => read(answer.run),
        KeyedSendOutcome::NotSent(reason) => {
            reasons!(reason, RepeatKeyedSendReason::{RepeatRefusedFirstCallNotCommitted, RunLimitFull, InvalidCall, DeployError})
        }
        KeyedSendOutcome::MaybeKeyedSent(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost keyed send batch.
pub async fn repeat_send_batch(
    app: &Client,
    maybe: MaybeKeyedBatchSent<TaskRunRef<Order, Receipt, ChargeError>>,
) {
    let _stored = maybe.to_text();
    match app.repeat(maybe).await {
        KeyedBatchSendOutcome::KeyedBatchSent(answer) => read(answer.answers),
        KeyedBatchSendOutcome::NotSent(reason) => {
            reasons!(reason, RepeatKeyedBatchSendReason::{RepeatRefusedFirstCallNotCommitted, BatchItemRefused, BatchItemKeyConflict, BatchItemRunLimitFull, InvalidCall, DeployError})
        }
        KeyedBatchSendOutcome::MaybeKeyedBatchSent(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost keyed start.
pub async fn repeat_start(
    app: &Client,
    maybe: MaybeKeyedStarted<DurableRunRef<Order, Receipt, OrderError>>,
) {
    let _stored = maybe.to_text();
    match app.repeat(maybe).await {
        KeyedStartOutcome::Started(answer) => read(answer.run),
        KeyedStartOutcome::AlreadyStarted(answer) => read(answer.run),
        KeyedStartOutcome::KeyConflict(answer) => read(answer.run),
        KeyedStartOutcome::NotStarted(reason) => {
            reasons!(reason, RepeatKeyedStartReason::{RepeatRefusedFirstCallNotCommitted, RunLimitFull, InvalidCall, DeployError})
        }
        KeyedStartOutcome::MaybeKeyedStarted(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost keyed start batch.
pub async fn repeat_start_batch(
    app: &Client,
    maybe: MaybeKeyedBatchStarted<DurableRunRef<Order, Receipt, OrderError>>,
) {
    let _stored = maybe.to_text();
    match app.repeat(maybe).await {
        KeyedBatchStartOutcome::KeyedBatchStarted(answer) => read(answer.answers),
        KeyedBatchStartOutcome::NotStarted(reason) => {
            reasons!(reason, RepeatKeyedBatchStartReason::{RepeatRefusedFirstCallNotCommitted, BatchItemRefused, BatchItemKeyConflict, BatchItemRunLimitFull, InvalidCall, DeployError})
        }
        KeyedBatchStartOutcome::MaybeKeyedBatchStarted(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost signal with a dedup key.
pub async fn repeat_signal<R: Send + 'static>(app: &Client, maybe: MaybeKeyedSignaled<R>) {
    let _stored = maybe.to_text();
    match app.repeat(maybe).await {
        KeyedSignalOutcome::Signaled(answer) => read(answer.run_id),
        KeyedSignalOutcome::NotSignaled(reason) => {
            reasons!(reason, RepeatSignalReason::{RepeatRefusedFirstCallNotCommitted, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, InvalidCall, DeployError})
        }
        KeyedSignalOutcome::MaybeKeyedSignaled(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost keyed send from a task attempt.
pub async fn attempt_repeat_send(
    attempt: &Attempt,
    maybe: MaybeKeyedSent<TaskRunRef<Order, Receipt, ChargeError>>,
) {
    let _stored = maybe.to_text();
    match attempt.app().repeat(maybe).await {
        KeyedSendOutcome::Sent(answer) => read(answer.run),
        KeyedSendOutcome::AlreadySent(answer) => read(answer.run),
        KeyedSendOutcome::KeyConflict(answer) => read(answer.run),
        KeyedSendOutcome::NotSent(reason) => {
            reasons!(reason, NoWaitRepeatKeyedSendReason::{RepeatRefusedFirstCallNotCommitted, RunLimitFull, AttemptLostClaim, InvalidCall, DeployError})
        }
        KeyedSendOutcome::MaybeKeyedSent(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost keyed send batch from a task attempt.
pub async fn attempt_repeat_send_batch(
    attempt: &Attempt,
    maybe: MaybeKeyedBatchSent<TaskRunRef<Order, Receipt, ChargeError>>,
) {
    let _stored = maybe.to_text();
    match attempt.app().repeat(maybe).await {
        KeyedBatchSendOutcome::KeyedBatchSent(answer) => read(answer.answers),
        KeyedBatchSendOutcome::NotSent(reason) => {
            reasons!(reason, NoWaitRepeatKeyedBatchSendReason::{RepeatRefusedFirstCallNotCommitted, BatchItemRefused, BatchItemKeyConflict, BatchItemRunLimitFull, AttemptLostClaim, InvalidCall, DeployError})
        }
        KeyedBatchSendOutcome::MaybeKeyedBatchSent(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost keyed start from a task attempt.
pub async fn attempt_repeat_start(
    attempt: &Attempt,
    maybe: MaybeKeyedStarted<DurableRunRef<Order, Receipt, OrderError>>,
) {
    let _stored = maybe.to_text();
    match attempt.app().repeat(maybe).await {
        KeyedStartOutcome::Started(answer) => read(answer.run),
        KeyedStartOutcome::AlreadyStarted(answer) => read(answer.run),
        KeyedStartOutcome::KeyConflict(answer) => read(answer.run),
        KeyedStartOutcome::NotStarted(reason) => {
            reasons!(reason, NoWaitRepeatKeyedStartReason::{RepeatRefusedFirstCallNotCommitted, RunLimitFull, AttemptLostClaim, InvalidCall, DeployError})
        }
        KeyedStartOutcome::MaybeKeyedStarted(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost keyed start batch from a task attempt.
pub async fn attempt_repeat_start_batch(
    attempt: &Attempt,
    maybe: MaybeKeyedBatchStarted<DurableRunRef<Order, Receipt, OrderError>>,
) {
    let _stored = maybe.to_text();
    match attempt.app().repeat(maybe).await {
        KeyedBatchStartOutcome::KeyedBatchStarted(answer) => read(answer.answers),
        KeyedBatchStartOutcome::NotStarted(reason) => {
            reasons!(reason, NoWaitRepeatKeyedBatchStartReason::{RepeatRefusedFirstCallNotCommitted, BatchItemRefused, BatchItemKeyConflict, BatchItemRunLimitFull, AttemptLostClaim, InvalidCall, DeployError})
        }
        KeyedBatchStartOutcome::MaybeKeyedBatchStarted(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost signal with a dedup key from a task attempt.
pub async fn attempt_repeat_signal<R: Send + 'static>(
    attempt: &Attempt,
    maybe: MaybeKeyedSignaled<R>,
) {
    let _stored = maybe.to_text();
    match attempt.app().repeat(maybe).await {
        KeyedSignalOutcome::Signaled(answer) => read(answer.run_id),
        KeyedSignalOutcome::NotSignaled(reason) => {
            reasons!(reason, NoWaitRepeatSignalReason::{RepeatRefusedFirstCallNotCommitted, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, AttemptLostClaim, InvalidCall, DeployError})
        }
        KeyedSignalOutcome::MaybeKeyedSignaled(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost keyed rerun of a task run.
pub async fn repeat_task_rerun(
    app: &Client,
    maybe: MaybeKeyedRerun<TaskRunRef<Order, Receipt, ChargeError>>,
) {
    let _stored = maybe.to_text();
    match app.repeat(maybe).await {
        KeyedRerunOutcome::Rerun(answer) => read(answer.run),
        KeyedRerunOutcome::AlreadyRerun(answer) => read(answer.run),
        KeyedRerunOutcome::KeyConflict(answer) => read(answer.run),
        KeyedRerunOutcome::NotRerun(reason) => {
            reasons!(reason, RepeatKeyedTaskRerunReason::{RepeatRefusedFirstCallNotCommitted, RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunLimitFull, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, DeployError})
        }
        KeyedRerunOutcome::MaybeKeyedRerun(maybe) => maybe_keyed_reason(maybe.reason),
    }
}

/// The repeat of a lost keyed rerun of a workflow run.
pub async fn repeat_workflow_rerun(
    app: &Client,
    maybe: MaybeKeyedRerun<DurableRunRef<Order, Receipt, OrderError>>,
) {
    let _stored = maybe.to_text();
    match app.repeat(maybe).await {
        KeyedRerunOutcome::Rerun(answer) => read(answer.run),
        KeyedRerunOutcome::AlreadyRerun(answer) => read(answer.run),
        KeyedRerunOutcome::KeyConflict(answer) => read(answer.run),
        KeyedRerunOutcome::NotRerun(reason) => {
            reasons!(reason, RepeatKeyedWorkflowRerunReason::{RepeatRefusedFirstCallNotCommitted, RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, DeployError})
        }
        KeyedRerunOutcome::MaybeKeyedRerun(maybe) => maybe_keyed_reason(maybe.reason),
    }
}
