//! The operations `SendTask` and `SendTaskBatch`: v9 `send`, `send_keyed` and
//! `send_batch` on the client's own pool.
//!
//! The value holds the prepared request: validated, value-codec encoded, with
//! its pre-assigned run ids. Preparing is pure; the write is `apply`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::borrow::Cow;

use crate::broker::enqueue_task::{
    send_task_batch_with_lineage, send_task_with_lineage, NoticeDrain, SendItemOutcome, SendMode,
    SendTaskAnswer, SendTaskBatchAnswer, SendTaskError, SendTaskLineage,
};
use crate::broker::repeat::{
    repeat_task_send_batch_with_lineage, repeat_task_send_with_lineage, OutcomeUnknownTaskSend,
    OutcomeUnknownTaskSendBatch, TextFormError,
};
use crate::catalog::InvalidCallCode;
use crate::client::Connected;
use crate::core::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, PrepareSendConfig, PreparedTaskSend,
    PreparedTaskSendBatch, TaskSendBatch, TaskSendItem,
};
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::sends::made_ids::MadeIds;
use crate::operations::sends::task_send::convert::repeated_answer;
use crate::operations::sends::task_send::made_with::{
    first_try, with_fresh_defaults, FirstTry, MadeWith,
};
use crate::operations::sends::task_send::refusals::{SEND_BATCH_REFUSALS, SEND_REFUSALS};
use crate::operations::{
    sealed, CallCopy, CallMode, CallName, CallOrigin, CallSite, CoreOperation, LostCallKeying,
    LostCallRecord, LostCallText, LostReplyRepair, NoWaitOperation, OperationFuture,
    StatementAccess,
};
use crate::refusal::{
    BoundedRunIds, CallField, Failure, Refusal, RefusalCode, RefusalKind, RefusalOf, RunId,
    SubjectTarget, TaskRunId,
};

/// The send lineage of `origin`: a caller sends with no sender run; a queued
/// attempt or an inline step records its task run as the sender.
fn send_lineage_of(origin: CallOrigin) -> Option<SendTaskLineage> {
    match origin {
        CallOrigin::App => None,
        CallOrigin::Attempt(attempt) => Some(SendTaskLineage::SentByTaskRun {
            task_run_id: attempt.fence.task_run_id,
        }),
        CallOrigin::InlineStep(fence) => Some(SendTaskLineage::SentByTaskRun {
            task_run_id: fence.step_task_run.uuid(),
        }),
    }
}

/// The answer of a send of one item. Panics when the statement answered another number of
/// items: it gives one row for each item, or none.
fn only_answer(answer: SendTaskBatchAnswer) -> SendTaskAnswer {
    match <[SendItemOutcome; 1]>::try_from(answer.items) {
        Ok([item]) => SendTaskAnswer { item },
        Err(items) => panic!("one item was sent, and {} were answered", items.len()),
    }
}

/// The site of the prepare step of a call: it reads and writes nothing.
fn prepare_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The record that repairs a lost call: the runs it may have created and the
/// text of its request.
///
/// Errors: `InvalidCall(ValueTooLarge)` when the text of the request is above
/// the byte cap of the lost call text.
pub(crate) fn lost_call_record(
    call: CallName,
    run_ids: Vec<RunId>,
    text: Result<String, TextFormError>,
    field: CallField,
    keying: LostCallKeying,
) -> Result<LostCallRecord, Failure> {
    let too_large = |detail: &str| {
        Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::ValueTooLarge,
                field,
            },
            detail,
        )
    };
    let text = text.map_err(|error| too_large(&error.to_string()))?;
    let text = LostCallText::new(text).map_err(|error| too_large(&error.to_string()))?;
    let ids = BoundedRunIds::new(run_ids).map_err(|error| too_large(&error.to_string()))?;
    Ok(LostCallRecord::new(call, ids, text, keying))
}

/// One task send (v9 `send` and `send_keyed`, call `SEND`).
#[derive(Debug, Clone)]
pub struct SendTask {
    prepared: PreparedTaskSend,
    /// The defaults of the registry that the send was made with; `None` when its maker
    /// gave every option.
    made_with: Option<MadeWith>,
    lost: LostCallRecord,
    ids: MadeIds,
}

impl SendTask {
    /// Prepares the send of `item`: validates it, digests it, encodes its
    /// input with the codec of `config` and mints its run id when the item has
    /// none. Writes nothing.
    ///
    /// Errors: the refusal that the v9 `send` answers for a call that fails
    /// its boundary check.
    pub(crate) fn prepare(
        item: &TaskSendItem,
        config: &PrepareSendConfig<'_>,
    ) -> Result<Self, Refusal> {
        let site = prepare_site(CallName::Send);
        let refuse = |failure: Failure, target: SubjectTarget| {
            refusal_at_prepare(CallName::Send, target, failure, SEND_REFUSALS)
        };
        let prepared = prepare_task_send(item, config)
            .map_err(|error| refuse(error.failure(&site), SubjectTarget::NoTarget))?;
        Self::of_prepared(prepared)
    }

    /// The send of a prepared request: the repeat of a lost call decodes its
    /// text into one.
    ///
    /// Errors: the invalid-call refusal for a send whose repair text is over
    /// its size bound.
    pub(crate) fn of_prepared(prepared: PreparedTaskSend) -> Result<Self, Refusal> {
        let target = SubjectTarget::Run(RunId::Task(TaskRunId::new(prepared.task_run_id)));
        let text = OutcomeUnknownTaskSend {
            send: prepared.clone(),
        }
        .to_text();
        let lost = lost_call_record(
            CallName::Send,
            vec![RunId::Task(TaskRunId::new(prepared.task_run_id))],
            text,
            CallField::Input,
            LostCallKeying::of_once_keys([&prepared.once]),
        )
        .map_err(|failure| refusal_at_prepare(CallName::Send, target, failure, SEND_REFUSALS))?;
        Ok(Self {
            prepared,
            made_with: None,
            lost,
            ids: MadeIds::now(),
        })
    }

    /// This send, whose left-out options come from `made_with`.
    pub(crate) fn made_with(mut self, made_with: MadeWith) -> Self {
        self.made_with = Some(made_with);
        self
    }

    /// The send of a call that has retried for `age`.
    #[cfg(test)]
    pub(crate) fn retried_for(mut self, age: std::time::Duration) -> Self {
        self.ids = MadeIds::ago(age);
        self
    }

    /// The prepared request.
    pub(crate) fn prepared(&self) -> &PreparedTaskSend {
        &self.prepared
    }

    /// The id of the task run that the send creates.
    pub fn task_run_id(&self) -> TaskRunId {
        TaskRunId::new(self.prepared.task_run_id)
    }

    /// The task name that the send targets.
    pub fn task_name(&self) -> &str {
        &self.prepared.task_name
    }

    fn site(&self) -> CallSite {
        CallSite {
            call: CallName::Send,
            access: StatementAccess::Writes,
            lost_reply: LostReplyRepair::Repeat(self.lost.clone()),
        }
    }
}

impl sealed::Sealed for SendTask {}

impl NoWaitOperation for SendTask {}

impl CoreOperation for SendTask {
    const CALL: CallName = CallName::Send;
    const REFUSALS: &'static [RefusalCode] = SEND_REFUSALS;
    type Answer = SendTaskAnswer;

    /// The key names no run, or a later one, when the run of the lost copy
    /// ended and its window passed.
    const SAME_CALL_AGAIN_RUNS: CallCopy = CallCopy::Repeat;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.task_run_id()))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(self.lost.clone())
    }

    /// Sends the task run in one transaction on the main pool, or, for a
    /// repeat, finds the first copy by the pre-assigned run id. It never
    /// checks the sends and starts rule: the client does.
    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, SendTaskAnswer> {
        Box::pin(async move {
            match mode.copy {
                CallCopy::First => self.apply_first(on, mode.origin).await,
                CallCopy::Repeat => self
                    .apply_repeat(on, mode.origin)
                    .await
                    .map(|(answer, _)| answer),
            }
        })
    }
}

impl SendTask {
    /// Sends the task run. A send whose run id is only old, because the call
    /// retried for long, goes on with no test of the clock.
    async fn apply_first(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<SendTaskAnswer, Failure> {
        let site = self.site();
        let items = std::slice::from_ref(&self.prepared);
        let lineage = send_lineage_of(origin);
        let made_with = self.made_with.as_ref();
        let items = match first_try(on, &site, items, made_with, lineage).await? {
            FirstTry::Sent(answer) => return Ok(only_answer(answer)),
            FirstTry::ByTransaction(items) => items,
        };
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let send = |mode: SendMode| {
            send_task_with_lineage(
                pools.main(),
                on.statement_log(),
                NoticeDrain::Pump(&pools),
                &items[0],
                send_lineage_of(origin),
                mode,
            )
        };
        let sent = match send(SendMode::Fresh).await {
            Err(SendTaskError::ClientClockSkewTooLarge {
                id_time, db_now, ..
            }) if self.ids.are_only_old(id_time, db_now) => send(SendMode::Repeat).await,
            sent => sent,
        };
        sent.map_err(|error| error.failure(&site))
    }

    /// Finds the first copy by the pre-assigned run id, or sends the task run
    /// now as a call from `origin`. Answers the stored answer and whether the
    /// first call had committed.
    ///
    /// Errors: the failure of the repeat (`RepeatRefusedFirstCallNotCommitted`,
    /// `OutcomeUnknowable`, or the failure of the statements).
    pub(crate) async fn apply_repeat(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<(SendTaskAnswer, bool), Failure> {
        let site = self.site();
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let drain = NoticeDrain::Pump(&pools);
        let items = std::slice::from_ref(&self.prepared);
        let items = with_fresh_defaults(on, &site, items, self.made_with.as_ref()).await?;
        let outcome = repeat_task_send_with_lineage(
            pools.main(),
            on.statement_log(),
            drain,
            &items[0],
            send_lineage_of(origin),
        )
        .await
        .map_err(|error| error.failure(&site))?;
        repeated_answer(outcome, &[RunId::Task(self.task_run_id())])
    }
}

/// One task send batch of 1 to 1,000 items (v9 `send_batch`, call
/// `SEND_BATCH`).
#[derive(Debug, Clone)]
pub struct SendTaskBatch {
    prepared: PreparedTaskSendBatch,
    /// As for one send ([`SendTask`]).
    made_with: Option<MadeWith>,
    lost: LostCallRecord,
    ids: MadeIds,
}

impl SendTaskBatch {
    /// Prepares the batch: as [`SendTask::prepare`] for each item, with the
    /// checks that span the items (repeated keys, the total stored size).
    ///
    /// Errors: the refusal that the v9 `send_batch` answers for a call that
    /// fails its boundary check.
    pub(crate) fn prepare(
        batch: &TaskSendBatch,
        config: &PrepareSendConfig<'_>,
    ) -> Result<Self, Refusal> {
        let site = prepare_site(CallName::SendBatch);
        let refuse = |failure: Failure| {
            refusal_at_prepare(
                CallName::SendBatch,
                SubjectTarget::NoTarget,
                failure,
                SEND_BATCH_REFUSALS,
            )
        };
        let prepared =
            prepare_task_send_batch(batch, config).map_err(|error| refuse(error.failure(&site)))?;
        Self::of_prepared(prepared)
    }

    /// The batch of a prepared request: the repeat of a lost call decodes its
    /// text into one.
    ///
    /// Errors: the invalid-call refusal for a batch whose repair text is over
    /// its size bound.
    pub(crate) fn of_prepared(prepared: PreparedTaskSendBatch) -> Result<Self, Refusal> {
        let refuse = |failure: Failure| {
            refusal_at_prepare(
                CallName::SendBatch,
                SubjectTarget::NoTarget,
                failure,
                SEND_BATCH_REFUSALS,
            )
        };
        let ids = prepared
            .items
            .iter()
            .map(|item| RunId::Task(TaskRunId::new(item.task_run_id)))
            .collect();
        let text = OutcomeUnknownTaskSendBatch {
            batch: prepared.clone(),
        }
        .to_text();
        let keying = LostCallKeying::of_once_keys(prepared.items.iter().map(|item| &item.once));
        let lost = lost_call_record(CallName::SendBatch, ids, text, CallField::Items, keying)
            .map_err(refuse)?;
        Ok(Self {
            prepared,
            made_with: None,
            lost,
            ids: MadeIds::now(),
        })
    }

    /// This batch, whose left-out options come from `made_with`.
    pub(crate) fn made_with(mut self, made_with: MadeWith) -> Self {
        self.made_with = Some(made_with);
        self
    }

    /// The batch of a call that has retried for `age`.
    #[cfg(test)]
    pub(crate) fn retried_for(mut self, age: std::time::Duration) -> Self {
        self.ids = MadeIds::ago(age);
        self
    }

    /// The prepared batch.
    pub(crate) fn prepared(&self) -> &PreparedTaskSendBatch {
        &self.prepared
    }

    /// The batch with `items` in place of its own: the same inputs and keys.
    fn prepared_with(&self, items: Cow<'_, [PreparedTaskSend]>) -> PreparedTaskSendBatch {
        PreparedTaskSendBatch {
            items: items.into_owned(),
            total_stored_bytes: self.prepared.total_stored_bytes,
        }
    }

    fn run_ids(&self) -> Vec<RunId> {
        self.prepared
            .items
            .iter()
            .map(|item| RunId::Task(TaskRunId::new(item.task_run_id)))
            .collect()
    }

    fn site(&self) -> CallSite {
        CallSite {
            call: CallName::SendBatch,
            access: StatementAccess::Writes,
            lost_reply: LostReplyRepair::Repeat(self.lost.clone()),
        }
    }
}

impl sealed::Sealed for SendTaskBatch {}

impl NoWaitOperation for SendTaskBatch {}

impl CoreOperation for SendTaskBatch {
    const CALL: CallName = CallName::SendBatch;
    const REFUSALS: &'static [RefusalCode] = SEND_BATCH_REFUSALS;
    type Answer = SendTaskBatchAnswer;

    /// As for one send ([`SendTask`]).
    const SAME_CALL_AGAIN_RUNS: CallCopy = CallCopy::Repeat;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(self.lost.clone())
    }

    /// Sends every item in one transaction on the main pool: every item is
    /// stored or none is. A repeat finds the first copy by the run ids.
    fn apply<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, SendTaskBatchAnswer> {
        Box::pin(async move {
            match mode.copy {
                CallCopy::First => self.apply_first(on, mode.origin).await,
                CallCopy::Repeat => self
                    .apply_repeat(on, mode.origin)
                    .await
                    .map(|(answer, _)| answer),
            }
        })
    }
}

impl SendTaskBatch {
    /// Sends the task runs, as [`SendTask`] sends one.
    async fn apply_first(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<SendTaskBatchAnswer, Failure> {
        let site = self.site();
        let (items, lineage) = (&self.prepared.items, send_lineage_of(origin));
        let items = match first_try(on, &site, items, self.made_with.as_ref(), lineage).await? {
            FirstTry::Sent(answer) => return Ok(answer),
            FirstTry::ByTransaction(items) => items,
        };
        let batch = self.prepared_with(items);
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let send = |mode: SendMode| {
            send_task_batch_with_lineage(
                pools.main(),
                on.statement_log(),
                NoticeDrain::Pump(&pools),
                &batch,
                send_lineage_of(origin),
                mode,
            )
        };
        let sent = match send(SendMode::Fresh).await {
            Err(SendTaskError::ClientClockSkewTooLarge {
                id_time, db_now, ..
            }) if self.ids.are_only_old(id_time, db_now) => send(SendMode::Repeat).await,
            sent => sent,
        };
        sent.map_err(|error| error.failure(&site))
    }

    /// Finds the first copy by the run ids, or sends the task runs now as a
    /// call from `origin`. Answers the stored answer and whether the first
    /// call had committed.
    ///
    /// Errors: as [`SendTask::apply_repeat`].
    pub(crate) async fn apply_repeat(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<(SendTaskBatchAnswer, bool), Failure> {
        let site = self.site();
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let drain = NoticeDrain::Pump(&pools);
        let (items, made_with) = (&self.prepared.items, self.made_with.as_ref());
        let batch = self.prepared_with(with_fresh_defaults(on, &site, items, made_with).await?);
        let outcome = repeat_task_send_batch_with_lineage(
            pools.main(),
            on.statement_log(),
            drain,
            &batch,
            send_lineage_of(origin),
        )
        .await
        .map_err(|error| error.failure(&site))?;
        repeated_answer(outcome, &self.run_ids())
    }
}
