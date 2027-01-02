//! The operations `SendTask` and `SendTaskBatch`: v9 `send`, `send_keyed` and
//! `send_batch` on the client's own pool.
//!
//! The value holds the prepared request: validated, value-codec encoded, with
//! its pre-assigned run ids. Preparing is pure; the write is `apply`.
//!
//! One value is one call with one set of options. The first copy and every
//! repeat write the prepared items of the value, and the lost call record names
//! the same items. A value never takes other options: when the registry no
//! longer gives the options that the process remembered, the value writes
//! nothing and asks its call for a new build ([`OptionsOfSend`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::borrow::Cow;
use std::sync::Arc;

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::dispatch::new_build_asked_where_none_follows;
use crate::operations::operation::Tried;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::sends::made_ids::MadeIds;
use crate::operations::sends::task_send::convert::repeated_answer;
use crate::operations::sends::task_send::made_with::{
    first_copy_statement, repeated, repeated_one, tried_of_repeat_in_call,
    with_the_options_of_the_registry, AfterFirstStatement, ItemsOfFirstCopy, MadeWith,
    OptionsOfSend,
};
use crate::operations::sends::task_send::refusals::{SEND_BATCH_REFUSALS, SEND_REFUSALS};
use crate::operations::{
    CallCopy, CallMode, CallName, CallOrigin, CallSite, CoreOperation, LostCallKeying,
    LostCallRecord, LostCallText, LostReplyRepair, NoWaitOperation, OperationFuture,
    StatementAccess,
};
use perennial_core_db::db::send_defaults_cache::TaskSendDefaults;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::id_texts::{CheckedTextForm, TextFormError};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    BoundedRunIds, CallField, ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure,
    PerennialDefect, Refusal, RefusalCode, RefusalKind, RunId, SubjectTarget, TaskRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::enqueue_task::{
    send_task_batch_with_lineage, send_task_with_lineage, NoticeDrain, SendItemOutcome, SendMode,
    SendTaskAnswer, SendTaskBatchAnswer, SendTaskError, SendTaskLineage,
};
use perennial_core_store::broker::repeat::{
    OptionsOfLostSend, OutcomeUnknownTaskSend, OutcomeUnknownTaskSendBatch, RepeatOutcome,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, PrepareSendConfig, PreparedTaskSend,
    PreparedTaskSendBatch, TaskSendBatch, TaskSendItem,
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
    text: Result<CheckedTextForm, TextFormError>,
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
    let text = LostCallText::of_checked(text);
    let ids = BoundedRunIds::new(run_ids).map_err(|error| too_large(&error.to_string()))?;
    Ok(LostCallRecord::new(call, ids, text, keying))
}

/// One task send (v9 `send` and `send_keyed`, call `SEND`).
#[derive(Debug, Clone)]
pub struct SendTask {
    /// Shared with the group in which the item goes, when it waits for a connection beside
    /// the sends of other calls.
    prepared: Arc<PreparedTaskSend>,
    /// Where the options come from that the call left out. The lost call record
    /// says the same ([`OptionsOfSend::in_the_record`]).
    options: OptionsOfSend,
    lost: LostCallRecord,
    ids: MadeIds,
}

/// The defect of a value that repeats a lost call from its text and ran as a first
/// copy: the call `repeat` runs only the repeat copy of it.
pub(crate) fn repeat_by_text_ran_as_first_copy() -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::RepeatByTextRanAsFirstCopy,
        },
    }
    .raise()
}

impl SendTask {
    /// Prepares the send of `item`, whose maker gave every option and read no registry:
    /// validates it, digests it, encodes its
    /// input with the codec of `config` and mints its run id when the item has
    /// none. Writes nothing. The transaction writes such a send, because a statement needs
    /// the ids of a read.
    ///
    /// Errors: the refusal that the v9 `send` answers for a call that fails
    /// its boundary check.
    pub fn prepare(item: &TaskSendItem, config: &PrepareSendConfig<'_>) -> Result<Self, Refusal> {
        Self::of_prepared(Self::prepared_of(item, config)?)
    }

    /// Prepares the send of `item` as [`SendTask::prepare`] does, with the options that this
    /// call read from the registry as `read`.
    ///
    /// Errors: as [`SendTask::prepare`].
    pub fn prepare_read(
        item: &TaskSendItem,
        config: &PrepareSendConfig<'_>,
        read: TaskSendDefaults,
    ) -> Result<Self, Refusal> {
        let options = OptionsOfSend::ReadForTheCall(read);
        Self::with_options(Self::prepared_of(item, config)?, options, MadeIds::now())
    }

    /// Prepares the send of `item` as [`SendTask::prepare`] does, with left-out
    /// options that the process remembered as `made_with`. The lost call record
    /// of the send says that no statement compared them.
    ///
    /// Errors: as [`SendTask::prepare`].
    pub fn prepare_remembered(
        item: &TaskSendItem,
        config: &PrepareSendConfig<'_>,
        made_with: MadeWith,
    ) -> Result<Self, Refusal> {
        let options = OptionsOfSend::Remembered(made_with);
        Self::with_options(Self::prepared_of(item, config)?, options, MadeIds::now())
    }

    /// The prepared request of `item`.
    ///
    /// Errors: as [`SendTask::prepare`].
    fn prepared_of(
        item: &TaskSendItem,
        config: &PrepareSendConfig<'_>,
    ) -> Result<PreparedTaskSend, Refusal> {
        let site = prepare_site(CallName::Send);
        prepare_task_send(item, config).map_err(|error| {
            refusal_at_prepare(
                CallName::Send,
                SubjectTarget::NoTarget,
                error.failure(&site),
                SEND_REFUSALS,
            )
        })
    }

    /// The send of a prepared request whose maker gave every option ([`SendTask::prepare`]).
    ///
    /// Errors: the invalid-call refusal for a send whose repair text is over
    /// its size bound.
    pub fn of_prepared(prepared: PreparedTaskSend) -> Result<Self, Refusal> {
        Self::with_options(prepared, OptionsOfSend::GivenByTheMaker, MadeIds::now())
    }

    /// The send that the text of a lost call holds: the call `repeat` decodes
    /// the text into one. `options` says whether the process that lost the call
    /// remembered the left-out options.
    ///
    /// Errors: as [`SendTask::of_prepared`].
    pub(crate) fn of_lost_call(
        prepared: PreparedTaskSend,
        options: OptionsOfLostSend,
    ) -> Result<Self, Refusal> {
        Self::with_options(
            prepared,
            OptionsOfSend::of_lost_call(options),
            MadeIds::now(),
        )
    }

    /// The send of `prepared` with the options `options`, whose ids were made at
    /// `ids`, and its lost call record.
    ///
    /// Errors: as [`SendTask::of_prepared`].
    fn with_options(
        prepared: PreparedTaskSend,
        options: OptionsOfSend,
        ids: MadeIds,
    ) -> Result<Self, Refusal> {
        let target = SubjectTarget::Run(RunId::Task(TaskRunId::new(prepared.task_run_id)));
        let text = OutcomeUnknownTaskSend::checked_text_of(&prepared, &options.in_the_record());
        let lost = lost_call_record(
            CallName::Send,
            vec![RunId::Task(TaskRunId::new(prepared.task_run_id))],
            text,
            CallField::Input,
            LostCallKeying::of_once_keys([&prepared.once]),
        )
        .map_err(|failure| refusal_at_prepare(CallName::Send, target, failure, SEND_REFUSALS))?;
        Ok(Self {
            prepared: Arc::new(prepared),
            options,
            lost,
            ids,
        })
    }

    /// The send of a call that has retried for `age`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn retried_for(mut self, age: std::time::Duration) -> Self {
        self.ids = MadeIds::ago(age);
        self
    }

    /// The prepared request.
    pub fn prepared(&self) -> &PreparedTaskSend {
        &self.prepared
    }

    /// What a read of the registry gave for the task of this send. A statement writes its ids
    /// while the registry has its digest. Pure.
    pub(crate) fn read_of_the_registry(&self) -> Option<&TaskSendDefaults> {
        self.options.read_of_the_registry()
    }

    /// The prepared request with the options that the registry gives now, after a statement
    /// that compared remembered ones wrote nothing ([`with_the_options_of_the_registry`]).
    ///
    /// Errors: the failure of the read of the registry. Nothing is written.
    pub(crate) async fn prepared_now(
        &self,
        on: &Connected,
        site: &CallSite,
    ) -> Result<Cow<'_, PreparedTaskSend>, Failure> {
        with_the_options_of_the_registry(on, site, &self.prepared, &self.options).await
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

impl perennial_core_model::core::operation_form::sealed::Sealed for SendTask {}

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

    fn is_write(&self) -> bool {
        true
    }

    /// Sends the task run as [`SendTask::apply_once_into`] does, in a call
    /// that cannot build the send again: a value that was made with remembered
    /// options and asks for a new build is a defect there.
    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, SendTaskAnswer> {
        Box::pin(async move {
            match self.try_once(on, mode).await? {
                Tried::Answered(answer) => Ok(answer),
                Tried::BuildAgain => new_build_asked_where_none_follows(),
            }
        })
    }

    fn apply_ref<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, SendTaskAnswer> {
        Box::pin(async move {
            match self.try_once(on, mode).await? {
                Tried::Answered(answer) => Ok(answer),
                Tried::BuildAgain => new_build_asked_where_none_follows(),
            }
        })
    }

    /// Sends the task run on the main pool, or, for a repeat, finds the first
    /// copy by the pre-assigned run id. It never checks the sends and starts
    /// rule: the client does.
    fn apply_once_into<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
        answer: &'a mut Option<SendTaskAnswer>,
    ) -> OperationFuture<'a, Tried<()>> {
        Box::pin(async move { Ok(self.try_once(on, mode).await?.keep_in(answer)) })
    }

    fn apply_into<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
        answer: &'a mut Option<SendTaskAnswer>,
    ) -> OperationFuture<'a, Tried<()>> {
        Box::pin(async move { Ok(self.try_once(on, mode).await?.keep_in(answer)) })
    }
}

impl SendTask {
    /// One try, as a copy of `mode`.
    async fn try_once(
        &self,
        on: &Connected,
        mode: CallMode,
    ) -> Result<Tried<SendTaskAnswer>, Failure> {
        match mode.copy {
            CallCopy::First => self.apply_first(on, mode.origin).await,
            CallCopy::Repeat => {
                let outcome = self.repeat_outcome(on, mode.origin).await?;
                let run_ids = [RunId::Task(self.task_run_id())];
                tried_of_repeat_in_call(outcome, |outcome| {
                    repeated_answer(outcome, &run_ids).map(|(answer, _committed)| answer)
                })
            }
        }
    }

    /// Sends the task run: with the one statement, else with the transaction.
    ///
    /// A send that was made with remembered options writes them only after a
    /// compare with the registry: by the statement, or, when the statement writes
    /// nothing, by a read before the transaction. When the registry gives other
    /// options, the send writes nothing: the pool forgets the defaults, and the
    /// answer is [`Tried::BuildAgain`] ([`first_copy_statement`]).
    ///
    /// A send whose run id is only old, because the call retried for long, goes
    /// on with no test of the clock.
    async fn apply_first(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<Tried<SendTaskAnswer>, Failure> {
        let site = self.site();
        let items = ItemsOfFirstCopy::One(&self.prepared);
        let Some(first_copy) = self.options.of_the_first_copy() else {
            repeat_by_text_ran_as_first_copy()
        };
        let lineage = send_lineage_of(origin);
        match first_copy_statement(on, &site, items, first_copy, lineage).await? {
            AfterFirstStatement::Written(answer) => Ok(Tried::Answered(only_answer(answer))),
            AfterFirstStatement::NewBuild => Ok(Tried::BuildAgain),
            AfterFirstStatement::Transaction => self
                .send_by_transaction(on, origin)
                .await
                .map(Tried::Answered),
        }
    }

    /// Sends the task run in one transaction on the main pool.
    ///
    /// Errors: the failure of the send. After a lost reply the transaction may
    /// have committed.
    async fn send_by_transaction(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<SendTaskAnswer, Failure> {
        let site = self.site();
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let send = |mode: SendMode| {
            send_task_with_lineage(
                pools.main(),
                on.statement_log(),
                NoticeDrain::Pump(&pools),
                &self.prepared,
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

    /// Finds the first copy by the pre-assigned run id and the options of this
    /// value, or sends the task run now as a call from `origin`. Answers the
    /// stored answer and whether the first call had committed.
    ///
    /// The repeat never takes other options. It looks for the first copy
    /// first. Only when it finds none and its options were remembered, it reads
    /// the registry, and it writes only when the registry still gives them
    /// ([`repeated`]).
    ///
    /// Errors: the failure of the repeat (`RepeatRefusedFirstCallNotCommitted`,
    /// `OutcomeUnknowable`, or the failure of the statements).
    pub(crate) async fn apply_repeat(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<(SendTaskAnswer, bool), Failure> {
        let outcome = self.repeat_outcome(on, origin).await?;
        repeated_answer(outcome, &[RunId::Task(self.task_run_id())])
    }

    /// The outcome of the repeat of this send as a call from `origin`.
    ///
    /// Errors: the failure of the look, of the compare or of the write of the
    /// repeat ([`repeated`]).
    async fn repeat_outcome(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<RepeatOutcome<SendTaskAnswer>, Failure> {
        let site = self.site();
        let lineage = send_lineage_of(origin);
        repeated_one(on, &site, &self.prepared, lineage, &self.options).await
    }
}

/// One task send batch of 1 to 1,000 items (v9 `send_batch`, call
/// `SEND_BATCH`).
#[derive(Debug, Clone)]
pub struct SendTaskBatch {
    prepared: PreparedTaskSendBatch,
    /// As for one send ([`SendTask`]).
    options: OptionsOfSend,
    lost: LostCallRecord,
    ids: MadeIds,
}

impl SendTaskBatch {
    /// Prepares the batch: as [`SendTask::prepare`] for each item, with the
    /// checks that span the items (repeated keys, the total stored size).
    ///
    /// Errors: the refusal that the v9 `send_batch` answers for a call that
    /// fails its boundary check.
    pub fn prepare(batch: &TaskSendBatch, config: &PrepareSendConfig<'_>) -> Result<Self, Refusal> {
        Self::of_prepared(Self::prepared_of(batch, config)?)
    }

    /// Prepares the batch as [`SendTaskBatch::prepare`] does, with the options that this call
    /// read from the registry as `read`.
    ///
    /// Errors: as [`SendTaskBatch::prepare`].
    pub fn prepare_read(
        batch: &TaskSendBatch,
        config: &PrepareSendConfig<'_>,
        read: TaskSendDefaults,
    ) -> Result<Self, Refusal> {
        let options = OptionsOfSend::ReadForTheCall(read);
        Self::with_options(Self::prepared_of(batch, config)?, options, MadeIds::now())
    }

    /// Prepares the batch as [`SendTaskBatch::prepare`] does, with left-out
    /// options that the process remembered as `made_with`. The lost call record
    /// of the batch says that no statement compared them.
    ///
    /// Errors: as [`SendTaskBatch::prepare`].
    pub fn prepare_remembered(
        batch: &TaskSendBatch,
        config: &PrepareSendConfig<'_>,
        made_with: MadeWith,
    ) -> Result<Self, Refusal> {
        let options = OptionsOfSend::Remembered(made_with);
        Self::with_options(Self::prepared_of(batch, config)?, options, MadeIds::now())
    }

    /// The prepared request of `batch`.
    ///
    /// Errors: as [`SendTaskBatch::prepare`].
    fn prepared_of(
        batch: &TaskSendBatch,
        config: &PrepareSendConfig<'_>,
    ) -> Result<PreparedTaskSendBatch, Refusal> {
        let site = prepare_site(CallName::SendBatch);
        prepare_task_send_batch(batch, config).map_err(|error| {
            refusal_at_prepare(
                CallName::SendBatch,
                SubjectTarget::NoTarget,
                error.failure(&site),
                SEND_BATCH_REFUSALS,
            )
        })
    }

    /// The batch of a prepared request whose maker gave every option
    /// ([`SendTaskBatch::prepare`]).
    ///
    /// Errors: the invalid-call refusal for a batch whose repair text is over
    /// its size bound.
    pub fn of_prepared(prepared: PreparedTaskSendBatch) -> Result<Self, Refusal> {
        Self::with_options(prepared, OptionsOfSend::GivenByTheMaker, MadeIds::now())
    }

    /// The batch that the text of a lost call holds: the call `repeat` decodes
    /// the text into one. `options` says whether the process that lost the call
    /// remembered the left-out options.
    ///
    /// Errors: as [`SendTaskBatch::of_prepared`].
    pub(crate) fn of_lost_call(
        prepared: PreparedTaskSendBatch,
        options: OptionsOfLostSend,
    ) -> Result<Self, Refusal> {
        Self::with_options(
            prepared,
            OptionsOfSend::of_lost_call(options),
            MadeIds::now(),
        )
    }

    /// The batch of `prepared` with the options `options`, whose ids were made
    /// at `ids`, and its lost call record.
    ///
    /// Errors: as [`SendTaskBatch::of_prepared`].
    fn with_options(
        prepared: PreparedTaskSendBatch,
        options: OptionsOfSend,
        ids: MadeIds,
    ) -> Result<Self, Refusal> {
        let refuse = |failure: Failure| {
            refusal_at_prepare(
                CallName::SendBatch,
                SubjectTarget::NoTarget,
                failure,
                SEND_BATCH_REFUSALS,
            )
        };
        let run_ids = prepared
            .items
            .iter()
            .map(|item| RunId::Task(TaskRunId::new(item.task_run_id)))
            .collect();
        let text =
            OutcomeUnknownTaskSendBatch::checked_text_of(&prepared, &options.in_the_record());
        let keying = LostCallKeying::of_once_keys(prepared.items.iter().map(|item| &item.once));
        let lost = lost_call_record(CallName::SendBatch, run_ids, text, CallField::Items, keying)
            .map_err(refuse)?;
        Ok(Self {
            prepared,
            options,
            lost,
            ids,
        })
    }

    /// The batch of a call that has retried for `age`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn retried_for(mut self, age: std::time::Duration) -> Self {
        self.ids = MadeIds::ago(age);
        self
    }

    /// The prepared batch.
    pub fn prepared(&self) -> &PreparedTaskSendBatch {
        &self.prepared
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

impl perennial_core_model::core::operation_form::sealed::Sealed for SendTaskBatch {}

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

    fn is_write(&self) -> bool {
        true
    }

    /// Sends the task runs as [`SendTaskBatch::apply_once_into`] does, in a
    /// call that cannot build the batch again: as for one send ([`SendTask`]).
    fn apply<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, SendTaskBatchAnswer> {
        Box::pin(async move {
            match self.try_once(on, mode).await? {
                Tried::Answered(answer) => Ok(answer),
                Tried::BuildAgain => new_build_asked_where_none_follows(),
            }
        })
    }

    fn apply_ref<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, SendTaskBatchAnswer> {
        Box::pin(async move {
            match self.try_once(on, mode).await? {
                Tried::Answered(answer) => Ok(answer),
                Tried::BuildAgain => new_build_asked_where_none_follows(),
            }
        })
    }

    /// Sends every item on the main pool: every item is stored or none is. A
    /// repeat finds the first copy by the run ids.
    fn apply_once_into<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
        answer: &'a mut Option<SendTaskBatchAnswer>,
    ) -> OperationFuture<'a, Tried<()>> {
        Box::pin(async move { Ok(self.try_once(on, mode).await?.keep_in(answer)) })
    }

    fn apply_into<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
        answer: &'a mut Option<SendTaskBatchAnswer>,
    ) -> OperationFuture<'a, Tried<()>> {
        Box::pin(async move { Ok(self.try_once(on, mode).await?.keep_in(answer)) })
    }
}

impl SendTaskBatch {
    /// One try, as a copy of `mode`.
    async fn try_once(
        &self,
        on: &Connected,
        mode: CallMode,
    ) -> Result<Tried<SendTaskBatchAnswer>, Failure> {
        match mode.copy {
            CallCopy::First => self.apply_first(on, mode.origin).await,
            CallCopy::Repeat => {
                let outcome = self.repeat_outcome(on, mode.origin).await?;
                let run_ids = self.run_ids();
                tried_of_repeat_in_call(outcome, |outcome| {
                    repeated_answer(outcome, &run_ids).map(|(answer, _committed)| answer)
                })
            }
        }
    }

    /// Sends the task runs, as [`SendTask`] sends one: a batch that was made
    /// with remembered options writes them only after a compare with the
    /// registry, and asks for a new build when the registry gives other options.
    async fn apply_first(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<Tried<SendTaskBatchAnswer>, Failure> {
        let site = self.site();
        let items = ItemsOfFirstCopy::Batch(&self.prepared.items);
        let Some(first_copy) = self.options.of_the_first_copy() else {
            repeat_by_text_ran_as_first_copy()
        };
        let lineage = send_lineage_of(origin);
        match first_copy_statement(on, &site, items, first_copy, lineage).await? {
            AfterFirstStatement::Written(answer) => Ok(Tried::Answered(answer)),
            AfterFirstStatement::NewBuild => Ok(Tried::BuildAgain),
            AfterFirstStatement::Transaction => self
                .send_by_transaction(on, origin)
                .await
                .map(Tried::Answered),
        }
    }

    /// Sends the task runs in one transaction on the main pool.
    ///
    /// Errors: the failure of the send. After a lost reply the transaction may
    /// have committed.
    async fn send_by_transaction(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<SendTaskBatchAnswer, Failure> {
        let site = self.site();
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let send = |mode: SendMode| {
            send_task_batch_with_lineage(
                pools.main(),
                on.statement_log(),
                NoticeDrain::Pump(&pools),
                &self.prepared,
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

    /// Finds the first copy by the run ids and the options of this value, or
    /// sends the task runs now as a call from `origin`. Answers the stored
    /// answer and whether the first call had committed.
    ///
    /// Errors: as [`SendTask::apply_repeat`].
    pub(crate) async fn apply_repeat(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<(SendTaskBatchAnswer, bool), Failure> {
        let outcome = self.repeat_outcome(on, origin).await?;
        repeated_answer(outcome, &self.run_ids())
    }

    /// The outcome of the repeat of this batch as a call from `origin`.
    ///
    /// Errors: as [`SendTask::repeat_outcome`].
    async fn repeat_outcome(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<RepeatOutcome<SendTaskBatchAnswer>, Failure> {
        let site = self.site();
        let lineage = send_lineage_of(origin);
        repeated(on, &site, &self.prepared, lineage, &self.options).await
    }
}
