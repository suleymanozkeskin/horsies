//! The calls of the client that write runs: sends, starts, signals, reruns, repeat and serve. Each builds its request
//! (`wire`), runs it through the [`Link`](crate::link::Link) and maps the answer and the refusal to the v10 types.
//!
//! A reason of the call's own set goes to `NotSent`, `NotStarted`, `NotSignaled` or `NotRerun`. A lost reply goes to the
//! `Maybe…` of the call. A key conflict is an answer on `Ok`.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use perennial_core::client::CancellationToken;
use perennial_core::operations::repeat::{Repeat, RepeatedAnswer};
use perennial_core::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use perennial_core::operations::sends::task_send::{SendItemOutcome, SendTask, SendTaskBatch};
use perennial_core::operations::sends::workflow_start::{StartWorkflow, StartWorkflowBatch};
use perennial_core::operations::wire::families::repeat::RepeatRequest;
use perennial_core::refusal::Refusal as CoreRefusal;
use perennial_core::telemetry::labels::CallResult;

use crate::client::{Client, LogFormat};
use crate::code_sets::*;
use crate::definitions::{Once, PerennialError, Queue, SignalCall, StartCall, TaskCall, Value};
use crate::link::CallRunner;
use crate::outcomes::*;
use crate::producer_metrics;
use crate::reasons::*;
use crate::refusal_map::{AnyRefusal, FromAnyRefusal, RefusalForm, any_refusal, from_any};
use crate::registry::CallSpecs;
use crate::run_ops::{RepeatOps, SignalFacts};
use crate::runs::*;
use crate::wire;

/// A call that is awaited later, with no bound on its output.
pub(crate) type BoxedCall<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// ---------------------------------------------------------------------------------------------------------------------
// The refusal of a write
// ---------------------------------------------------------------------------------------------------------------------

/// The refusal of a write, split by what the caller does with it.
pub(crate) enum Split<N> {
    /// A reason of the call's own set.
    Reason(N),
    /// The key names a run of another call; `existing` is that run.
    KeyConflict(RunId),
    /// The reply was lost; the core named the runs that the call may have made and gave the text for `repeat`.
    Lost {
        reply: LostReply<RepairByRepeat>,
        run_ids: Vec<RunId>,
    },
    /// The reply was lost; the same call again (the key) is the repair, and the core named no run.
    LostSameCall,
}

/// Splits `refusal`. A refusal that the set `N` does not list is a defect of the core.
pub(crate) fn split<N: FromAnyRefusal>(refusal: CoreRefusal) -> Split<N> {
    match any_refusal(refusal).form() {
        RefusalForm::KeyConflict { existing } => Split::KeyConflict(existing),
        RefusalForm::LostReplyRepeatable { reply, lost_call } => Split::Lost {
            reply,
            run_ids: lost_call.run_ids,
        },
        RefusalForm::LostReplySameCall(_) => Split::LostSameCall,
        other @ (RefusalForm::ScheduleNameTaken
        | RefusalForm::LostReplyReadsTheState(_)
        | RefusalForm::CoreOnly(_)
        | RefusalForm::Reason(_)) => Split::Reason(from_any(other.into())),
    }
}

/// The reason `N` for a call that the client refused before it reached the core.
pub(crate) fn reason_of_invalid<N: FromAnyRefusal>(invalid: InvalidCall) -> N {
    from_any(AnyRefusal::InvalidCall(invalid))
}

/// The lost reply of a keyed call: the same call again repairs it.
pub(crate) fn same_call_reply(reply: LostReply<RepairByRepeat>) -> LostReply<RepairBySameCall> {
    reply.into_same_call()
}

fn lost_run_missing(call: &str) -> ! {
    crate::link::defect(
        call.to_owned(),
        "the core gave a lost reply with no run for a write that makes runs".to_owned(),
    )
}

fn unexpected_split(call: &str, what: &str) -> ! {
    crate::link::defect(
        call.to_owned(),
        format!("the core answered {what}, which this call does not list"),
    )
}

fn task_ref_of<In: Value, T: Value, E: PerennialError>(
    name: &str,
    id: &RunId,
) -> TaskRunRef<In, T, E> {
    match id {
        RunId::Task(id) => TaskRunRef::of_parts(id.clone(), name.to_owned()),
        RunId::Workflow(id) => crate::link::defect(
            "send".to_owned(),
            format!("the core named the workflow run {id} as the run of a task call"),
        ),
    }
}

pub(crate) fn task_ref_of_core<In: Value, T: Value, E: PerennialError>(
    name: &str,
    id: uuid::Uuid,
) -> TaskRunRef<In, T, E> {
    task_ref_of(
        name,
        &RunId::Task(TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
            id,
        ))),
    )
}

/// A call with no key answered the run of an earlier call: the core does that only for a key.
pub(crate) fn replayed_without_a_key(call: &str) -> ! {
    crate::link::defect(
        call.to_owned(),
        "a call with no key answered the run of an earlier call".to_owned(),
    )
}

/// The item of a keyed send: this call made its run, or an earlier, equal send did.
fn keyed_sent_of<In: Value, T: Value, E: PerennialError>(
    name: &str,
    outcome: &SendItemOutcome,
) -> KeyedBatchItemSent<TaskRunRef<In, T, E>> {
    match outcome {
        SendItemOutcome::Sent { task_run_id, .. } => KeyedBatchItemSent::Sent(Sent {
            run: task_ref_of_core(name, *task_run_id),
        }),
        SendItemOutcome::Replayed { task_run_id, .. } => {
            KeyedBatchItemSent::AlreadySent(AlreadySent {
                run: task_ref_of_core(name, *task_run_id),
            })
        }
    }
}

/// The item of a send with no key. The core names an earlier run only for a key, so another answer is a defect.
fn sent_of<In: Value, T: Value, E: PerennialError>(
    name: &str,
    outcome: &SendItemOutcome,
) -> Sent<TaskRunRef<In, T, E>> {
    sent_without_a_key(keyed_sent_of(name, outcome), "send")
}

/// The item `item` of the call `call`, which has no key.
fn sent_without_a_key<R>(item: KeyedBatchItemSent<R>, call: &str) -> Sent<R> {
    match item {
        KeyedBatchItemSent::Sent(sent) => sent,
        KeyedBatchItemSent::AlreadySent(_) => replayed_without_a_key(call),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Producer metric label mapping
// ---------------------------------------------------------------------------------------------------------------------

fn task_labels(
    specs: &CallSpecs,
    name: &'static str,
    queue_override: Option<&Queue>,
) -> (&'static str, &'static str) {
    match specs.task(name) {
        Some(spec) => (
            spec.name,
            queue_override.map(Queue::name).unwrap_or(spec.queue_name),
        ),
        None => (
            producer_metrics::UNREGISTERED_NAME,
            producer_metrics::UNKNOWN_QUEUE,
        ),
    }
}

fn batch_task_labels<In: Value, T: Value, E: PerennialError>(
    specs: &CallSpecs,
    items: &[(&TaskCall<In, T, E>, Option<&Once>)],
) -> (&'static str, &'static str) {
    let Some((first, _)) = items.first() else {
        return (
            producer_metrics::UNREGISTERED_NAME,
            producer_metrics::UNKNOWN_QUEUE,
        );
    };
    let Some(spec) = specs.task(first.task_name()) else {
        return (
            producer_metrics::UNREGISTERED_NAME,
            producer_metrics::UNKNOWN_QUEUE,
        );
    };
    let mut only_queue: Option<&'static str> = None;
    for (call, _) in items {
        let q = call
            .options()
            .queue
            .as_ref()
            .map(Queue::name)
            .unwrap_or(spec.queue_name);
        match only_queue {
            None => only_queue = Some(q),
            Some(prev) if prev == q => {}
            Some(_) => return (spec.name, producer_metrics::UNKNOWN_QUEUE),
        }
    }
    (spec.name, only_queue.unwrap_or(spec.queue_name))
}

fn workflow_label(specs: &CallSpecs, name: &'static str, version: u16) -> &'static str {
    specs
        .workflow(name, version)
        .map(|spec| spec.name)
        .unwrap_or(producer_metrics::UNREGISTERED_NAME)
}

/// The reason of a send or a start that wrote nothing.
pub(crate) trait CountedReason: FromAnyRefusal {
    /// The value that the producer metrics count for it.
    fn call_result(&self) -> CallResult;
}

macro_rules! counted_reasons {
    ($($set:ident { $($reason:ident => $result:ident,)* })*) => {$(
        impl CountedReason for $set {
            fn call_result(&self) -> CallResult {
                match self {
                    $($set::$reason(_) => CallResult::$result,)*
                }
            }
        }
    )*};
}

counted_reasons! {
    SendReason {
        InvalidCall => InvalidCall,
        RunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
    }
    BatchSendReason {
        BatchItemRefused => InvalidCall,
        InvalidCall => InvalidCall,
        BatchItemRunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
    }
    KeyedSendReason {
        InvalidCall => InvalidCall,
        RunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
    }
    KeyedBatchSendReason {
        BatchItemRefused => InvalidCall,
        InvalidCall => InvalidCall,
        BatchItemRunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
        BatchItemKeyConflict => KeyConflict,
    }
    StartReason {
        InvalidCall => InvalidCall,
        RunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
    }
    BatchStartReason {
        BatchItemRefused => InvalidCall,
        InvalidCall => InvalidCall,
        BatchItemRunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
    }
    KeyedStartReason {
        InvalidCall => InvalidCall,
        RunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
    }
    KeyedBatchStartReason {
        BatchItemRefused => InvalidCall,
        InvalidCall => InvalidCall,
        BatchItemRunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
        BatchItemKeyConflict => KeyConflict,
    }
    NoWaitSendReason {
        InvalidCall => InvalidCall,
        RunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
        AttemptLostClaim => AttemptLostClaim,
    }
    NoWaitBatchSendReason {
        BatchItemRefused => InvalidCall,
        InvalidCall => InvalidCall,
        BatchItemRunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
        AttemptLostClaim => AttemptLostClaim,
    }
    NoWaitKeyedSendReason {
        InvalidCall => InvalidCall,
        RunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
        AttemptLostClaim => AttemptLostClaim,
    }
    NoWaitKeyedBatchSendReason {
        BatchItemRefused => InvalidCall,
        InvalidCall => InvalidCall,
        BatchItemRunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
        BatchItemKeyConflict => KeyConflict,
        AttemptLostClaim => AttemptLostClaim,
    }
    NoWaitStartReason {
        InvalidCall => InvalidCall,
        RunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
        AttemptLostClaim => AttemptLostClaim,
    }
    NoWaitBatchStartReason {
        BatchItemRefused => InvalidCall,
        InvalidCall => InvalidCall,
        BatchItemRunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
        AttemptLostClaim => AttemptLostClaim,
    }
    NoWaitKeyedStartReason {
        InvalidCall => InvalidCall,
        RunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
        AttemptLostClaim => AttemptLostClaim,
    }
    NoWaitKeyedBatchStartReason {
        BatchItemRefused => InvalidCall,
        InvalidCall => InvalidCall,
        BatchItemRunLimitFull => RunLimitFull,
        DeployError => DeployError,
        TransientError => TransientError,
        BatchItemKeyConflict => KeyConflict,
        AttemptLostClaim => AttemptLostClaim,
    }
}

fn result_of_send_outcome<R, N: CountedReason, M>(outcome: &SendOutcome<R, N, M>) -> CallResult {
    match outcome {
        SendOutcome::Sent(_) => CallResult::Ok,
        SendOutcome::NotSent(reason) => reason.call_result(),
        SendOutcome::MaybeSent(_) => CallResult::LostReply,
    }
}

fn result_of_keyed_send_outcome<R, N: CountedReason, M>(
    outcome: &KeyedSendOutcome<R, N, M>,
) -> CallResult {
    match outcome {
        KeyedSendOutcome::Sent(_) | KeyedSendOutcome::AlreadySent(_) => CallResult::Ok,
        KeyedSendOutcome::KeyConflict(_) => CallResult::KeyConflict,
        KeyedSendOutcome::NotSent(reason) => reason.call_result(),
        KeyedSendOutcome::MaybeKeyedSent(_) => CallResult::LostReply,
    }
}

fn result_of_batch_send_outcome<R, N: CountedReason, M>(
    outcome: &BatchSendOutcome<R, N, M>,
) -> CallResult {
    match outcome {
        BatchSendOutcome::BatchSent(_) => CallResult::Ok,
        BatchSendOutcome::NotSent(reason) => reason.call_result(),
        BatchSendOutcome::MaybeBatchSent(_) => CallResult::LostReply,
    }
}

fn result_of_keyed_batch_send_outcome<R, N: CountedReason, M>(
    outcome: &KeyedBatchSendOutcome<R, N, M>,
) -> CallResult {
    match outcome {
        KeyedBatchSendOutcome::KeyedBatchSent(_) => CallResult::Ok,
        KeyedBatchSendOutcome::NotSent(reason) => reason.call_result(),
        KeyedBatchSendOutcome::MaybeKeyedBatchSent(_) => CallResult::LostReply,
    }
}

fn result_of_start_outcome<R, N: CountedReason, M>(outcome: &StartOutcome<R, N, M>) -> CallResult {
    match outcome {
        StartOutcome::Started(_) => CallResult::Ok,
        StartOutcome::NotStarted(reason) => reason.call_result(),
        StartOutcome::MaybeStarted(_) => CallResult::LostReply,
    }
}

fn result_of_keyed_start_outcome<R, N: CountedReason, M>(
    outcome: &KeyedStartOutcome<R, N, M>,
) -> CallResult {
    match outcome {
        KeyedStartOutcome::Started(_) | KeyedStartOutcome::AlreadyStarted(_) => CallResult::Ok,
        KeyedStartOutcome::KeyConflict(_) => CallResult::KeyConflict,
        KeyedStartOutcome::NotStarted(reason) => reason.call_result(),
        KeyedStartOutcome::MaybeKeyedStarted(_) => CallResult::LostReply,
    }
}

fn result_of_batch_start_outcome<R, N: CountedReason, M>(
    outcome: &BatchStartOutcome<R, N, M>,
) -> CallResult {
    match outcome {
        BatchStartOutcome::BatchStarted(_) => CallResult::Ok,
        BatchStartOutcome::NotStarted(reason) => reason.call_result(),
        BatchStartOutcome::MaybeBatchStarted(_) => CallResult::LostReply,
    }
}

fn result_of_keyed_batch_start_outcome<R, N: CountedReason, M>(
    outcome: &KeyedBatchStartOutcome<R, N, M>,
) -> CallResult {
    match outcome {
        KeyedBatchStartOutcome::KeyedBatchStarted(_) => CallResult::Ok,
        KeyedBatchStartOutcome::NotStarted(reason) => reason.call_result(),
        KeyedBatchStartOutcome::MaybeKeyedBatchStarted(_) => CallResult::LostReply,
    }
}

fn finish_send<In: Value, T: Value, E: PerennialError, N: CountedReason>(
    task_label: &'static str,
    queue_label: &'static str,
    started_at: Instant,
    outcome: SendOutcome<TaskRunRef<In, T, E>, N>,
) -> SendOutcome<TaskRunRef<In, T, E>, N> {
    producer_metrics::record_task_send(
        task_label,
        queue_label,
        result_of_send_outcome(&outcome),
        started_at,
    );
    outcome
}

fn finish_keyed_send<In: Value, T: Value, E: PerennialError, N: CountedReason>(
    task_label: &'static str,
    queue_label: &'static str,
    started_at: Instant,
    outcome: KeyedSendOutcome<TaskRunRef<In, T, E>, N>,
) -> KeyedSendOutcome<TaskRunRef<In, T, E>, N> {
    producer_metrics::record_task_send(
        task_label,
        queue_label,
        result_of_keyed_send_outcome(&outcome),
        started_at,
    );
    outcome
}

fn finish_start<R, N: CountedReason>(
    workflow_name: &'static str,
    started_at: Instant,
    outcome: StartOutcome<R, N>,
) -> StartOutcome<R, N> {
    producer_metrics::record_workflow_start(
        workflow_name,
        result_of_start_outcome(&outcome),
        started_at,
    );
    outcome
}

fn finish_keyed_start<R, N: CountedReason>(
    workflow_name: &'static str,
    started_at: Instant,
    outcome: KeyedStartOutcome<R, N>,
) -> KeyedStartOutcome<R, N> {
    producer_metrics::record_workflow_start(
        workflow_name,
        result_of_keyed_start_outcome(&outcome),
        started_at,
    );
    outcome
}

// ---------------------------------------------------------------------------------------------------------------------
// send, send_keyed, send_batch, send_batch_keyed
// ---------------------------------------------------------------------------------------------------------------------

/// `Client::send`, `NoWaitApp::send` and the recorded send of a workflow context.
pub(crate) async fn send<In: Value, T: Value, E: PerennialError, N: CountedReason>(
    runner: &CallRunner,
    specs: &CallSpecs,
    call: TaskCall<In, T, E>,
) -> SendOutcome<TaskRunRef<In, T, E>, N> {
    let started_at = Instant::now();
    let name = call.task_name();
    let (task_label, queue_label) = task_labels(specs, name, call.options().queue.as_ref());
    let outcome = match wire::send_task_request(specs, &call, None, CallName::Send) {
        Ok(request) => send_result(
            name,
            runner
                .run::<SendTask>(request)
                .await
                .map(|answer| answer.item)
                .map_err(split::<N>),
        ),
        Err(invalid) => SendOutcome::NotSent(reason_of_invalid(invalid)),
    };
    finish_send(task_label, queue_label, started_at, outcome)
}

fn first_run<'a>(ids: &'a [RunId], call: &str) -> &'a RunId {
    match ids.first() {
        Some(first) => first,
        None => lost_run_missing(call),
    }
}

/// `Client::send_keyed`, `NoWaitApp::send_keyed` and the recorded keyed send.
pub(crate) async fn send_keyed<In: Value, T: Value, E: PerennialError, N: CountedReason>(
    runner: &CallRunner,
    specs: &CallSpecs,
    call: TaskCall<In, T, E>,
    key: Once,
) -> KeyedSendOutcome<TaskRunRef<In, T, E>, N> {
    let started_at = Instant::now();
    let name = call.task_name();
    let (task_label, queue_label) = task_labels(specs, name, call.options().queue.as_ref());
    let outcome = match wire::send_task_request(specs, &call, Some(&key), CallName::Send) {
        Ok(request) => send_keyed_result(
            name,
            runner
                .run::<SendTask>(request)
                .await
                .map(|answer| answer.item)
                .map_err(split::<N>),
        ),
        Err(invalid) => KeyedSendOutcome::NotSent(reason_of_invalid(invalid)),
    };
    finish_keyed_send(task_label, queue_label, started_at, outcome)
}

/// `Client::send_batch` and `NoWaitApp::send_batch`.
pub(crate) async fn send_batch<In: Value, T: Value, E: PerennialError, N: CountedReason>(
    runner: &CallRunner,
    specs: &CallSpecs,
    calls: Vec<TaskCall<In, T, E>>,
) -> BatchSendOutcome<TaskRunRef<In, T, E>, N> {
    let started_at = Instant::now();
    let items: Vec<(&TaskCall<In, T, E>, Option<&Once>)> =
        calls.iter().map(|call| (call, None)).collect();
    let (task_label, queue_label) = batch_task_labels(specs, &items);
    let outcome = batch_send_outcome(send_batch_of(runner, specs, &items).await);
    producer_metrics::record_task_send(
        task_label,
        queue_label,
        result_of_batch_send_outcome(&outcome),
        started_at,
    );
    outcome
}

/// `Client::send_batch_keyed` and `NoWaitApp::send_batch_keyed`.
pub(crate) async fn send_batch_keyed<In: Value, T: Value, E: PerennialError, N: CountedReason>(
    runner: &CallRunner,
    specs: &CallSpecs,
    items: Vec<(TaskCall<In, T, E>, Once)>,
) -> KeyedBatchSendOutcome<TaskRunRef<In, T, E>, N> {
    let started_at = Instant::now();
    let refs: Vec<(&TaskCall<In, T, E>, Option<&Once>)> =
        items.iter().map(|(call, key)| (call, Some(key))).collect();
    let (task_label, queue_label) = batch_task_labels(specs, &refs);
    let outcome = batch_send_keyed_outcome(send_batch_of(runner, specs, &refs).await);
    producer_metrics::record_task_send(
        task_label,
        queue_label,
        result_of_keyed_batch_send_outcome(&outcome),
        started_at,
    );
    outcome
}

/// How a batch was refused.
enum BatchRefused<R, N> {
    Reason(N),
    Lost {
        reply: LostReply<RepairByRepeat>,
        runs: Vec<R>,
    },
    LostSameCall,
}

async fn send_batch_of<In: Value, T: Value, E: PerennialError, N: FromAnyRefusal>(
    runner: &CallRunner,
    specs: &CallSpecs,
    items: &[(&TaskCall<In, T, E>, Option<&Once>)],
) -> Result<Vec<KeyedBatchItemSent<TaskRunRef<In, T, E>>>, BatchRefused<TaskRunRef<In, T, E>, N>> {
    let request = match wire::send_task_batch_request(specs, items) {
        Ok(request) => request,
        Err(refused) => return Err(BatchRefused::Reason(from_any(refused.into()))),
    };
    let name = match items.first() {
        Some((first, _)) => first.task_name(),
        None => crate::link::defect(
            "send_batch".to_owned(),
            "a batch request was built from no item".to_owned(),
        ),
    };
    match runner.run::<SendTaskBatch>(request).await {
        Ok(answer) => Ok(answer
            .items
            .iter()
            .map(|item| keyed_sent_of(name, item))
            .collect()),
        Err(refusal) => Err(match split::<N>(refusal) {
            Split::Reason(reason) => BatchRefused::Reason(reason),
            Split::Lost { reply, run_ids } => BatchRefused::Lost {
                reply,
                runs: run_ids.iter().map(|id| task_ref_of(name, id)).collect(),
            },
            Split::LostSameCall => BatchRefused::LostSameCall,
            Split::KeyConflict(_) => unexpected_split("send_batch", "a key conflict"),
        }),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// start, start_keyed, start_batch, start_batch_keyed
// ---------------------------------------------------------------------------------------------------------------------

/// The item of a keyed start: this call made its run, or an earlier, equal start did.
fn keyed_started_of<S: StartCall>(
    call: &S,
    outcome: &perennial_core::operations::sends::workflow_start::StartWorkflowItemOutcome,
) -> KeyedBatchItemStarted<S::Run> {
    use perennial_core::operations::sends::workflow_start::StartWorkflowItemOutcome as Item;
    match outcome {
        Item::Started {
            workflow_run_id, ..
        } => KeyedBatchItemStarted::Started(Started {
            run: call.run_of(WorkflowRunId::of_core(
                perennial_core::refusal::WorkflowRunId::new(*workflow_run_id),
            )),
        }),
        Item::Replayed {
            workflow_run_id, ..
        } => KeyedBatchItemStarted::AlreadyStarted(AlreadyStarted {
            run: call.run_of(WorkflowRunId::of_core(
                perennial_core::refusal::WorkflowRunId::new(*workflow_run_id),
            )),
        }),
    }
}

/// The item of a start with no key. The core names an earlier run only for a key, so another answer is a defect.
fn started_of<S: StartCall>(
    call: &S,
    outcome: &perennial_core::operations::sends::workflow_start::StartWorkflowItemOutcome,
) -> Started<S::Run> {
    started_without_a_key(keyed_started_of(call, outcome), "start")
}

/// The item `item` of the call `call`, which has no key.
fn started_without_a_key<R>(item: KeyedBatchItemStarted<R>, call: &str) -> Started<R> {
    match item {
        KeyedBatchItemStarted::Started(started) => started,
        KeyedBatchItemStarted::AlreadyStarted(_) => replayed_without_a_key(call),
    }
}

fn workflow_id_of(call: &str, id: &RunId) -> WorkflowRunId {
    match id {
        RunId::Workflow(id) => id.clone(),
        RunId::Task(id) => crate::link::defect(
            call.to_owned(),
            format!("the core named the task run {id} as the run of a workflow call"),
        ),
    }
}

/// `Client::start`, `NoWaitApp::start` and the recorded start of a workflow context.
pub(crate) async fn start<S: StartCall, N: CountedReason>(
    runner: &CallRunner,
    specs: &CallSpecs,
    call: S,
) -> StartOutcome<S::Run, N> {
    let started_at = Instant::now();
    let parts = call.start_parts();
    let wf_label = workflow_label(specs, parts.name, parts.version);
    let outcome = match wire::start_workflow_request(specs, &call, None, CallName::Start) {
        Ok(request) => start_result(
            &call,
            runner
                .run::<StartWorkflow>(request)
                .await
                .map(|answered| answered.answer.item)
                .map_err(split::<N>),
        ),
        Err(invalid) => StartOutcome::NotStarted(reason_of_invalid(invalid)),
    };
    finish_start(wf_label, started_at, outcome)
}

/// `Client::start_keyed`, `NoWaitApp::start_keyed` and the recorded keyed start.
pub(crate) async fn start_keyed<S: StartCall, N: CountedReason>(
    runner: &CallRunner,
    specs: &CallSpecs,
    call: S,
    key: Once,
) -> KeyedStartOutcome<S::Run, N> {
    let started_at = Instant::now();
    let parts = call.start_parts();
    let wf_label = workflow_label(specs, parts.name, parts.version);
    let outcome = match wire::start_workflow_request(specs, &call, Some(&key), CallName::Start) {
        Ok(request) => start_keyed_result(
            &call,
            runner
                .run::<StartWorkflow>(request)
                .await
                .map(|answered| answered.answer.item)
                .map_err(split::<N>),
        ),
        Err(invalid) => KeyedStartOutcome::NotStarted(reason_of_invalid(invalid)),
    };
    finish_keyed_start(wf_label, started_at, outcome)
}

/// `Client::start_batch` and `NoWaitApp::start_batch`.
pub(crate) async fn start_batch<S: StartCall, N: CountedReason>(
    runner: &CallRunner,
    specs: &CallSpecs,
    calls: Vec<S>,
) -> BatchStartOutcome<S::Run, N> {
    let started_at = Instant::now();
    let wf_label = calls
        .first()
        .map(|call| {
            let parts = call.start_parts();
            workflow_label(specs, parts.name, parts.version)
        })
        .unwrap_or(producer_metrics::UNREGISTERED_NAME);
    let items: Vec<(&S, Option<&Once>)> = calls.iter().map(|call| (call, None)).collect();
    let outcome = batch_start_outcome(start_batch_of(runner, specs, &items).await);
    producer_metrics::record_workflow_start(
        wf_label,
        result_of_batch_start_outcome(&outcome),
        started_at,
    );
    outcome
}

/// `Client::start_batch_keyed` and `NoWaitApp::start_batch_keyed`.
pub(crate) async fn start_batch_keyed<S: StartCall, N: CountedReason>(
    runner: &CallRunner,
    specs: &CallSpecs,
    items: Vec<(S, Once)>,
) -> KeyedBatchStartOutcome<S::Run, N> {
    let started_at = Instant::now();
    let wf_label = items
        .first()
        .map(|(call, _)| {
            let parts = call.start_parts();
            workflow_label(specs, parts.name, parts.version)
        })
        .unwrap_or(producer_metrics::UNREGISTERED_NAME);
    let refs: Vec<(&S, Option<&Once>)> =
        items.iter().map(|(call, key)| (call, Some(key))).collect();
    let outcome = batch_start_keyed_outcome(start_batch_of(runner, specs, &refs).await);
    producer_metrics::record_workflow_start(
        wf_label,
        result_of_keyed_batch_start_outcome(&outcome),
        started_at,
    );
    outcome
}

async fn start_batch_of<S: StartCall, N: FromAnyRefusal>(
    runner: &CallRunner,
    specs: &CallSpecs,
    items: &[(&S, Option<&Once>)],
) -> Result<Vec<KeyedBatchItemStarted<S::Run>>, BatchRefused<S::Run, N>> {
    let request = match wire::start_workflow_batch_request(specs, items) {
        Ok(request) => request,
        Err(refused) => return Err(BatchRefused::Reason(from_any(refused.into()))),
    };
    let first = match items.first() {
        Some((first, _)) => *first,
        None => crate::link::defect(
            "start_batch".to_owned(),
            "a batch request was built from no item".to_owned(),
        ),
    };
    match runner.run::<StartWorkflowBatch>(request).await {
        Ok(answered) => Ok(answered
            .answer
            .items
            .iter()
            .map(|item| keyed_started_of(first, item))
            .collect()),
        Err(refusal) => Err(match split::<N>(refusal) {
            Split::Reason(reason) => BatchRefused::Reason(reason),
            Split::Lost { reply, run_ids } => BatchRefused::Lost {
                reply,
                runs: run_ids
                    .iter()
                    .map(|id| first.run_of(workflow_id_of("start_batch", id)))
                    .collect(),
            },
            Split::LostSameCall => BatchRefused::LostSameCall,
            Split::KeyConflict(_) => unexpected_split("start_batch", "a key conflict"),
        }),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// signal, signal_or_start
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) fn signal_delivery_of(delivery: perennial_core::host::SignalDelivery) -> SignalDelivery {
    match delivery {
        perennial_core::host::SignalDelivery::Delivered => SignalDelivery::Delivered,
        perennial_core::host::SignalDelivery::Buffered => SignalDelivery::Buffered,
    }
}

pub(crate) fn signaled_of<R>(answer: perennial_core::host::SignalSendAnswer) -> Signaled<R> {
    signaled_with_retention(
        answer,
        perennial_core::operations::wire::families::sends::values::LocationRetentionWire::Forever,
    )
}

/// The answer of a signal send, with the retention of the receiving run (a reply wait names its leaves by it).
pub(crate) fn signaled_with_retention<R>(
    answer: perennial_core::host::SignalSendAnswer,
    retention: perennial_core::operations::wire::families::sends::values::LocationRetentionWire,
) -> Signaled<R> {
    use perennial_core::host::SignalSendAnswer as Core;
    match answer {
        Core::Accepted {
            delivery,
            buffered,
            sent,
            ..
        } => {
            let delivery = signal_delivery_of(delivery);
            Signaled::of_core(sent, delivery, Some(buffered), retention)
        }
        Core::AlreadyApplied {
            delivery,
            buffered,
            sent,
            ..
        } => Signaled::of_core(sent, signal_delivery_of(delivery), buffered, retention),
        Core::Duplicate { sent, .. } => {
            Signaled::of_core(sent, SignalDelivery::Duplicate, None, retention)
        }
    }
}

/// `Client::signal`, `NoWaitApp::signal` and the recorded signal of a workflow context.
pub(crate) async fn signal<
    W: WorkflowRef,
    P: Value,
    R: Send + 'static,
    K: SignalRepair,
    N: FromAnyRefusal,
>(
    runner: &CallRunner,
    run: &W,
    signal: SignalCall<P, R, K>,
) -> K::Outcome<R, N> {
    let request = match wire::signal_workflow_request(run.id(), run.named_workflow(), signal) {
        Ok(request) => request,
        Err(invalid) => {
            return K::outcome_of(SignalFacts::NotSignaled(reason_of_invalid(invalid)));
        }
    };
    signal_result::<W, R, K, N>(
        run,
        runner
            .run::<SignalWorkflow>(request)
            .await
            .map_err(split::<N>),
    )
}

/// `Client::signal_or_start` and `NoWaitApp::signal_or_start`.
pub(crate) async fn signal_or_start<
    S: StartCall,
    P: Value,
    R: Send + 'static,
    K: SignalRepair,
    N: FromAnyRefusal,
>(
    runner: &CallRunner,
    specs: &CallSpecs,
    call: S,
    key: Once,
    signal: SignalCall<P, R, K>,
) -> SignalOrStartOutcome<S::Run, R, N, LostReply<K>> {
    let request = match wire::signal_or_start_request(specs, &call, &key, signal) {
        Ok(request) => request,
        Err(invalid) => {
            return SignalOrStartOutcome::NotSignaledOrStarted(reason_of_invalid(invalid));
        }
    };
    signal_or_start_result(
        &call,
        runner
            .run::<SignalOrStartWorkflow>(request)
            .await
            .map_err(split::<N>),
    )
}

/// The facts of a `signal_or_start` or of its repeat, as an outcome; `ref_of` makes the ref of a run of the workflow.
fn signal_or_start_of<W, R, N, M>(
    ref_of: impl Fn(WorkflowRunId) -> W,
    answer: perennial_core::host::SignalOrStartAnswer,
) -> SignalOrStartOutcome<W, R, N, M> {
    use perennial_core::host::SignalOrStartAnswer as Core;
    let retention =
        perennial_core::operations::wire::families::sends::values::RetentionWire::Forever;
    let run_of = |id: uuid::Uuid| {
        ref_of(WorkflowRunId::of_core(
            perennial_core::refusal::WorkflowRunId::new(id),
        ))
    };
    match answer {
        Core::StartedWithSignal {
            workflow_run_id,
            delivery,
            buffered,
            sent,
            ..
        } => {
            let delivery = signal_delivery_of(delivery);
            SignalOrStartOutcome::StartedWithSignal(StartedWithSignal {
                run: run_of(workflow_run_id),
                sent: Signaled::of_core(sent, delivery, Some(buffered), retention.into()),
            })
        }
        Core::StartedByEarlierCopy {
            workflow_run_id,
            delivery,
            buffered,
            sent,
            ..
        } => {
            let delivery = signal_delivery_of(delivery);
            SignalOrStartOutcome::StartedWithSignal(StartedWithSignal {
                run: run_of(workflow_run_id),
                sent: Signaled::of_core(sent, delivery, buffered, retention.into()),
            })
        }
        Core::SignaledOpenRun {
            workflow_run_id,
            signal,
            ..
        } => SignalOrStartOutcome::SignaledOpenRun(SignaledOpenRun {
            run: run_of(workflow_run_id),
            sent: signaled_of(signal),
        }),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Where a Maybe is placed: one conversion function per answer family
// ---------------------------------------------------------------------------------------------------------------------
//
// Every write answers through one of the functions below (the keyed and the unkeyed form of a family sit side by side).
// Each gives the flat outcome enum of its verb: the facts `Sent`, `NotSent` and `MaybeSent` are variants of one enum,
// and no `Result` hides the Maybe. A refusal that the family does not list is a defect of the core.

/// Send: the answer of the core, or its refusal, as the outcome of `send`.
pub(crate) fn send_result<In: Value, T: Value, E: PerennialError, N>(
    name: &str,
    raw: Result<SendItemOutcome, Split<N>>,
) -> SendOutcome<TaskRunRef<In, T, E>, N> {
    match raw {
        Ok(item) => SendOutcome::Sent(sent_of(name, &item)),
        Err(split) => match split {
            Split::Reason(reason) => SendOutcome::NotSent(reason),
            Split::Lost { reply, run_ids } => SendOutcome::MaybeSent(MaybeSent {
                run: task_ref_of(name, first_run(&run_ids, "send")),
                reason: reply,
            }),
            Split::KeyConflict(_) => unexpected_split("send", "a key conflict"),
            Split::LostSameCall => {
                unexpected_split("send", "a lost reply with the same call as its repair")
            }
        },
    }
}

/// Send, keyed: the answer of the core, or its refusal, as the outcome of `send_keyed`.
pub(crate) fn send_keyed_result<In: Value, T: Value, E: PerennialError, N>(
    name: &str,
    raw: Result<SendItemOutcome, Split<N>>,
) -> KeyedSendOutcome<TaskRunRef<In, T, E>, N> {
    match raw {
        Ok(item) => match keyed_sent_of(name, &item) {
            KeyedBatchItemSent::Sent(sent) => KeyedSendOutcome::Sent(sent),
            KeyedBatchItemSent::AlreadySent(already) => KeyedSendOutcome::AlreadySent(already),
        },
        Err(split) => match split {
            Split::Reason(reason) => KeyedSendOutcome::NotSent(reason),
            Split::KeyConflict(existing) => KeyedSendOutcome::KeyConflict(KeyConflict {
                run: task_ref_of(name, &existing),
            }),
            Split::Lost { reply, run_ids } => KeyedSendOutcome::MaybeKeyedSent(MaybeKeyedSent {
                run: task_ref_of(name, first_run(&run_ids, "send_keyed")),
                reason: same_call_reply(reply),
            }),
            Split::LostSameCall => lost_run_missing("send_keyed"),
        },
    }
}

/// Send batch: the answer of the core, or how its refusal is placed.
fn batch_send_outcome<R: RunRef, N>(
    raw: Result<Vec<KeyedBatchItemSent<R>>, BatchRefused<R, N>>,
) -> BatchSendOutcome<R, N> {
    match raw {
        Ok(items) => BatchSendOutcome::BatchSent(BatchSent {
            answers: items
                .into_iter()
                .map(|item| sent_without_a_key(item, "send_batch"))
                .collect(),
        }),
        Err(BatchRefused::Reason(reason)) => BatchSendOutcome::NotSent(reason),
        Err(BatchRefused::Lost { reply, runs }) => {
            BatchSendOutcome::MaybeBatchSent(MaybeBatchSent {
                runs,
                reason: reply,
            })
        }
        Err(BatchRefused::LostSameCall) => unexpected_split(
            "send_batch",
            "a lost reply with the same call as its repair",
        ),
    }
}

/// Send batch, keyed: the answer of the core, or how its refusal is placed.
fn batch_send_keyed_outcome<R: RunRef, N>(
    raw: Result<Vec<KeyedBatchItemSent<R>>, BatchRefused<R, N>>,
) -> KeyedBatchSendOutcome<R, N> {
    match raw {
        Ok(answers) => KeyedBatchSendOutcome::KeyedBatchSent(KeyedBatchSent { answers }),
        Err(BatchRefused::Reason(reason)) => KeyedBatchSendOutcome::NotSent(reason),
        Err(BatchRefused::Lost { reply, runs }) => {
            KeyedBatchSendOutcome::MaybeKeyedBatchSent(MaybeKeyedBatchSent {
                runs,
                reason: same_call_reply(reply),
            })
        }
        Err(BatchRefused::LostSameCall) => lost_run_missing("send_batch_keyed"),
    }
}

/// Start: the answer of the core, or its refusal, as the outcome of `start`.
pub(crate) fn start_result<S: StartCall, N>(
    call: &S,
    raw: Result<
        perennial_core::operations::sends::workflow_start::StartWorkflowItemOutcome,
        Split<N>,
    >,
) -> StartOutcome<S::Run, N> {
    match raw {
        Ok(item) => StartOutcome::Started(started_of(call, &item)),
        Err(split) => match split {
            Split::Reason(reason) => StartOutcome::NotStarted(reason),
            Split::Lost { reply, run_ids } => StartOutcome::MaybeStarted(MaybeStarted {
                run: call.run_of(workflow_id_of("start", first_run(&run_ids, "start"))),
                reason: reply,
            }),
            Split::KeyConflict(_) => unexpected_split("start", "a key conflict"),
            Split::LostSameCall => {
                unexpected_split("start", "a lost reply with the same call as its repair")
            }
        },
    }
}

/// Start, keyed: the answer of the core, or its refusal, as the outcome of `start_keyed`.
pub(crate) fn start_keyed_result<S: StartCall, N>(
    call: &S,
    raw: Result<
        perennial_core::operations::sends::workflow_start::StartWorkflowItemOutcome,
        Split<N>,
    >,
) -> KeyedStartOutcome<S::Run, N> {
    match raw {
        Ok(item) => match keyed_started_of(call, &item) {
            KeyedBatchItemStarted::Started(started) => KeyedStartOutcome::Started(started),
            KeyedBatchItemStarted::AlreadyStarted(already) => {
                KeyedStartOutcome::AlreadyStarted(already)
            }
        },
        Err(split) => match split {
            Split::Reason(reason) => KeyedStartOutcome::NotStarted(reason),
            Split::KeyConflict(existing) => KeyedStartOutcome::KeyConflict(KeyConflict {
                run: call.run_of(workflow_id_of("start_keyed", &existing)),
            }),
            Split::Lost { reply, run_ids } => {
                KeyedStartOutcome::MaybeKeyedStarted(MaybeKeyedStarted {
                    run: call.run_of(workflow_id_of(
                        "start_keyed",
                        first_run(&run_ids, "start_keyed"),
                    )),
                    reason: same_call_reply(reply),
                })
            }
            Split::LostSameCall => lost_run_missing("start_keyed"),
        },
    }
}

/// Start batch: the answer of the core, or how its refusal is placed.
fn batch_start_outcome<R: RunRef, N>(
    raw: Result<Vec<KeyedBatchItemStarted<R>>, BatchRefused<R, N>>,
) -> BatchStartOutcome<R, N> {
    match raw {
        Ok(items) => BatchStartOutcome::BatchStarted(BatchStarted {
            answers: items
                .into_iter()
                .map(|item| started_without_a_key(item, "start_batch"))
                .collect(),
        }),
        Err(BatchRefused::Reason(reason)) => BatchStartOutcome::NotStarted(reason),
        Err(BatchRefused::Lost { reply, runs }) => {
            BatchStartOutcome::MaybeBatchStarted(MaybeBatchStarted {
                runs,
                reason: reply,
            })
        }
        Err(BatchRefused::LostSameCall) => unexpected_split(
            "start_batch",
            "a lost reply with the same call as its repair",
        ),
    }
}

/// Start batch, keyed: the answer of the core, or how its refusal is placed.
fn batch_start_keyed_outcome<R: RunRef, N>(
    raw: Result<Vec<KeyedBatchItemStarted<R>>, BatchRefused<R, N>>,
) -> KeyedBatchStartOutcome<R, N> {
    match raw {
        Ok(answers) => KeyedBatchStartOutcome::KeyedBatchStarted(KeyedBatchStarted { answers }),
        Err(BatchRefused::Reason(reason)) => KeyedBatchStartOutcome::NotStarted(reason),
        Err(BatchRefused::Lost { reply, runs }) => {
            KeyedBatchStartOutcome::MaybeKeyedBatchStarted(MaybeKeyedBatchStarted {
                runs,
                reason: same_call_reply(reply),
            })
        }
        Err(BatchRefused::LostSameCall) => lost_run_missing("start_batch_keyed"),
    }
}

/// Signal: the answer of the core, or its refusal, as the outcome of `signal`.
pub(crate) fn signal_result<W: WorkflowRef, R: Send + 'static, K: SignalRepair, N>(
    run: &W,
    raw: Result<perennial_core::host::SignalSendAnswer, Split<N>>,
) -> K::Outcome<R, N> {
    K::outcome_of(match raw {
        Ok(answer) => SignalFacts::Signaled(signaled_of(answer)),
        Err(Split::Reason(reason)) => SignalFacts::NotSignaled(reason),
        Err(Split::Lost { reply, .. }) => SignalFacts::Lost {
            run_id: run.id().clone(),
            reply,
        },
        Err(Split::LostSameCall) => {
            unexpected_split("signal", "a lost reply with no text of the lost call")
        }
        Err(Split::KeyConflict(_)) => unexpected_split("signal", "a key conflict"),
    })
}

/// Signal or start: the answer of the core, or its refusal, as the outcome of `signal_or_start`.
pub(crate) fn signal_or_start_result<S: StartCall, R, K: SignalRepair, N>(
    call: &S,
    raw: Result<perennial_core::host::SignalOrStartAnswer, Split<N>>,
) -> SignalOrStartOutcome<S::Run, R, N, LostReply<K>> {
    match raw {
        Ok(answer) => signal_or_start_of(|id| call.run_of(id), answer),
        Err(split) => match split {
            Split::Reason(reason) => SignalOrStartOutcome::NotSignaledOrStarted(reason),
            Split::KeyConflict(_) => unexpected_split("signal_or_start", "a key conflict"),
            Split::Lost { reply, run_ids } => {
                SignalOrStartOutcome::MaybeSignaledOrStarted(MaybeSignaledOrStarted {
                    run: call.run_of(workflow_id_of(
                        "signal_or_start",
                        first_run(&run_ids, "signal_or_start"),
                    )),
                    reason: reply.retyped_checked("signal_or_start"),
                    reply: std::marker::PhantomData,
                })
            }
            Split::LostSameCall => lost_run_missing("signal_or_start"),
        },
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// repeat
// ---------------------------------------------------------------------------------------------------------------------

/// Runs the stored lost call `text` again through the core. The answer is the answer of the first call when it had
/// committed, else the answer of the same call applied now.
pub(crate) async fn repeat_text(
    runner: &CallRunner,
    text: &str,
) -> Result<RepeatedAnswer, CoreRefusal> {
    let request = match wire::Args::new()
        .user_value("lost", text.as_bytes())
        .read::<RepeatRequest>(CallName::Repeat)
    {
        Ok(request) => request,
        Err(invalid) => crate::link::defect(
            "repeat".to_owned(),
            format!("the text of a lost call does not read: {invalid:?}"),
        ),
    };
    runner
        .run::<Repeat>(request)
        .await
        .map(|repaired| repaired.answer)
}

/// The text of a lost call, which a `Maybe…` of a repeatable call always holds.
pub(crate) fn lost_text_of<K>(reply: &LostReply<K>) -> &str {
    match reply.lost_text() {
        Some(text) => text,
        None => crate::link::defect(
            "repeat".to_owned(),
            "a lost call that repeat can repair always carries the text of the core".to_owned(),
        ),
    }
}

fn unexpected_repeat(call: &str, answer: &RepeatedAnswer) -> ! {
    crate::link::defect(
        call.to_owned(),
        format!("the repeat of the lost call answered another call: {answer:?}"),
    )
}

/// The reason of a repeat that did not give the answer of the first call.
pub(crate) fn repeat_refusal<N: FromAnyRefusal>(
    call: &str,
    refusal: CoreRefusal,
) -> Result<N, MaybeReason> {
    repeat_refusal_form(call, any_refusal(refusal).form())
}

/// The reason of a repeat whose refusal has the form `form` and names no key conflict.
fn repeat_refusal_form<N: FromAnyRefusal>(call: &str, form: RefusalForm) -> Result<N, MaybeReason> {
    match form {
        RefusalForm::LostReplyRepeatable { reply, .. } => Err(MaybeReason::LostReply(reply)),
        RefusalForm::Reason(AnyRefusal::OutcomeUnknowable(found)) => {
            Err(MaybeReason::OutcomeUnknowable(found))
        }
        RefusalForm::KeyConflict { .. } | RefusalForm::LostReplySameCall(_) => {
            unexpected_split(call, "a key conflict or a same-call lost reply")
        }
        other @ (RefusalForm::ScheduleNameTaken
        | RefusalForm::LostReplyReadsTheState(_)
        | RefusalForm::CoreOnly(_)
        | RefusalForm::Reason(_)) => Ok(from_any(other.into())),
    }
}

fn task_id_of_item(call: &str, outcome: &SendItemOutcome) -> RunId {
    let id = match outcome {
        SendItemOutcome::Sent { task_run_id, .. } => *task_run_id,
        SendItemOutcome::Replayed { .. } => replayed_without_a_key(call),
    };
    RunId::Task(TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
        id,
    )))
}

fn workflow_id_of_item(
    outcome: &perennial_core::operations::sends::workflow_start::StartWorkflowItemOutcome,
) -> RunId {
    use perennial_core::operations::sends::workflow_start::StartWorkflowItemOutcome as Item;
    let id = match outcome {
        Item::Started {
            workflow_run_id, ..
        } => *workflow_run_id,
        Item::Replayed { .. } => replayed_without_a_key("repeat"),
    };
    RunId::Workflow(WorkflowRunId::of_core(
        perennial_core::refusal::WorkflowRunId::new(id),
    ))
}

fn template_of<'a, R>(runs: &'a [R], call: &str) -> &'a R {
    match runs.first() {
        Some(first) => first,
        None => crate::link::defect(call.to_owned(), "a lost batch names no run".to_owned()),
    }
}

/// The repeat of a lost send (`Client::repeat`, `NoWaitApp::repeat`, the recorded repeat).
pub(crate) async fn repeat_sent<R: RunRef, N: FromAnyRefusal>(
    runner: &CallRunner,
    maybe: MaybeSent<R, LostReply>,
) -> SendOutcome<R, N, MaybeReason> {
    match repeat_text(runner, lost_text_of(&maybe.reason)).await {
        Ok(RepeatedAnswer::TaskSend(sent)) => SendOutcome::Sent(Sent {
            run: maybe.run.with_run(&task_id_of_item("repeat", &sent.item)),
        }),
        Ok(answer) => unexpected_repeat("repeat", &answer),
        Err(refusal) => match repeat_refusal::<N>("repeat", refusal) {
            Ok(reason) => SendOutcome::NotSent(reason),
            Err(reason) => SendOutcome::MaybeSent(MaybeSent {
                run: maybe.run,
                reason,
            }),
        },
    }
}

impl<R: RunRef, N: FromAnyRefusal> RepeatOps<SendOutcome<R, N, MaybeReason>>
    for MaybeSent<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, SendOutcome<R, N, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move { repeat_sent(runner, self).await })
    }
}

impl<R: RunRef, N: FromAnyRefusal> RepeatOps<BatchSendOutcome<R, N, MaybeReason>>
    for MaybeBatchSent<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, BatchSendOutcome<R, N, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_text(runner, lost_text_of(&self.reason)).await {
                Ok(RepeatedAnswer::TaskSendBatch(batch)) => {
                    let template = template_of(&self.runs, "repeat");
                    BatchSendOutcome::BatchSent(BatchSent {
                        answers: batch
                            .items
                            .iter()
                            .map(|item| Sent {
                                run: template.with_run(&task_id_of_item("repeat", item)),
                            })
                            .collect(),
                    })
                }
                Ok(answer) => unexpected_repeat("repeat", &answer),
                Err(refusal) => match repeat_refusal::<N>("repeat", refusal) {
                    Ok(reason) => BatchSendOutcome::NotSent(reason),
                    Err(reason) => BatchSendOutcome::MaybeBatchSent(MaybeBatchSent {
                        runs: self.runs,
                        reason,
                    }),
                },
            }
        })
    }
}

/// The repeat of a lost start (`Client::repeat`, `NoWaitApp::repeat`, the recorded repeat).
pub(crate) async fn repeat_started<R: RunRef, N: FromAnyRefusal>(
    runner: &CallRunner,
    maybe: MaybeStarted<R, LostReply>,
) -> StartOutcome<R, N, MaybeReason> {
    match repeat_text(runner, lost_text_of(&maybe.reason)).await {
        Ok(RepeatedAnswer::WorkflowStart(started)) => StartOutcome::Started(Started {
            run: maybe
                .run
                .with_run(&workflow_id_of_item(&started.answer.item)),
        }),
        Ok(answer) => unexpected_repeat("repeat", &answer),
        Err(refusal) => match repeat_refusal::<N>("repeat", refusal) {
            Ok(reason) => StartOutcome::NotStarted(reason),
            Err(reason) => StartOutcome::MaybeStarted(MaybeStarted {
                run: maybe.run,
                reason,
            }),
        },
    }
}

impl<R: RunRef, N: FromAnyRefusal> RepeatOps<StartOutcome<R, N, MaybeReason>>
    for MaybeStarted<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, StartOutcome<R, N, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move { repeat_started(runner, self).await })
    }
}

impl<R: RunRef, N: FromAnyRefusal> RepeatOps<BatchStartOutcome<R, N, MaybeReason>>
    for MaybeBatchStarted<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, BatchStartOutcome<R, N, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_text(runner, lost_text_of(&self.reason)).await {
                Ok(RepeatedAnswer::WorkflowStartBatch(batch)) => {
                    let template = template_of(&self.runs, "repeat");
                    BatchStartOutcome::BatchStarted(BatchStarted {
                        answers: batch
                            .answer
                            .items
                            .iter()
                            .map(|item| Started {
                                run: template.with_run(&workflow_id_of_item(item)),
                            })
                            .collect(),
                    })
                }
                Ok(answer) => unexpected_repeat("repeat", &answer),
                Err(refusal) => match repeat_refusal::<N>("repeat", refusal) {
                    Ok(reason) => BatchStartOutcome::NotStarted(reason),
                    Err(reason) => BatchStartOutcome::MaybeBatchStarted(MaybeBatchStarted {
                        runs: self.runs,
                        reason,
                    }),
                },
            }
        })
    }
}

/// The repeat of a lost signal (`Client::repeat`, `NoWaitApp::repeat`, the recorded repeat).
pub(crate) async fn repeat_signaled<R: Send + 'static, N: FromAnyRefusal>(
    runner: &CallRunner,
    maybe: MaybeSignaled<R, LostReply>,
) -> SignalOutcome<R, N, MaybeReason> {
    match repeat_text(runner, lost_text_of(&maybe.reason)).await {
        Ok(RepeatedAnswer::Signal(sent)) => SignalOutcome::Signaled(signaled_of(sent)),
        Ok(answer) => unexpected_repeat("repeat", &answer),
        Err(refusal) => match repeat_refusal::<N>("repeat", refusal) {
            Ok(reason) => SignalOutcome::NotSignaled(reason),
            Err(reason) => SignalOutcome::MaybeSignaled(MaybeSignaled {
                run_id: maybe.run_id,
                reason,
                reply: std::marker::PhantomData,
            }),
        },
    }
}

impl<R: Send + 'static, N: FromAnyRefusal> RepeatOps<SignalOutcome<R, N, MaybeReason>>
    for MaybeSignaled<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, SignalOutcome<R, N, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move { repeat_signaled(runner, self).await })
    }
}

/// The repeat of a lost `signal_or_start` (`Client::repeat`, `NoWaitApp::repeat`).
async fn repeat_signaled_or_started<W: WorkflowRef, R: Send + 'static, N: FromAnyRefusal>(
    runner: &CallRunner,
    maybe: MaybeSignaledOrStarted<W, R, LostReply>,
) -> SignalOrStartOutcome<W, R, N, MaybeReason> {
    let refusal = match repeat_text(runner, lost_text_of(&maybe.reason)).await {
        Ok(RepeatedAnswer::SignalOrStart(answer)) => {
            return signal_or_start_of(|id| maybe.run.with_run(&RunId::Workflow(id)), answer);
        }
        Ok(answer) => unexpected_repeat("repeat", &answer),
        Err(refusal) => refusal,
    };
    match any_refusal(refusal).form() {
        RefusalForm::KeyConflict { .. } => unexpected_split("repeat", "a key conflict"),
        other @ (RefusalForm::LostReplyRepeatable { .. }
        | RefusalForm::LostReplySameCall(_)
        | RefusalForm::LostReplyReadsTheState(_)
        | RefusalForm::ScheduleNameTaken
        | RefusalForm::CoreOnly(_)
        | RefusalForm::Reason(_)) => match repeat_refusal_form::<N>("repeat", other) {
            Ok(reason) => SignalOrStartOutcome::NotSignaledOrStarted(reason),
            Err(reason) => SignalOrStartOutcome::MaybeSignaledOrStarted(MaybeSignaledOrStarted {
                run: maybe.run,
                reason,
                reply: std::marker::PhantomData,
            }),
        },
    }
}

impl<W: WorkflowRef, R: Send + 'static, N: FromAnyRefusal>
    RepeatOps<SignalOrStartOutcome<W, R, N, MaybeReason>>
    for MaybeSignaledOrStarted<W, R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, SignalOrStartOutcome<W, R, N, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move { repeat_signaled_or_started(runner, self).await })
    }
}

impl<R: RunRef> RepeatOps<RerunOutcome<R, R::RepeatRerunReason, MaybeReason>>
    for MaybeRerun<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, RerunOutcome<R, R::RepeatRerunReason, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(repeat_rerun::<R, R::RepeatRerunReason>(runner, self))
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// repeat of a call with a key: the key can name the run of an earlier call
// ---------------------------------------------------------------------------------------------------------------------

/// Why the repeat of a call with a key did not give the answer of the call.
enum KeyedRepeatRefused<N> {
    Reason(N),
    /// The key names a run of another request.
    KeyConflict(RunId),
    Maybe(MaybeKeyedReason),
}

/// Repeats the lost call of `reply`, which had a key.
async fn repeat_keyed<N: FromAnyRefusal>(
    runner: &CallRunner,
    reply: &LostReply<RepairBySameCall>,
) -> Result<RepeatedAnswer, KeyedRepeatRefused<N>> {
    let refusal = match repeat_text(runner, lost_text_of(reply)).await {
        Ok(answer) => return Ok(answer),
        Err(refusal) => refusal,
    };
    Err(match split::<KeyedRepeatReason<N>>(refusal) {
        Split::Reason(KeyedRepeatReason::Not(reason)) => KeyedRepeatRefused::Reason(reason),
        Split::Reason(KeyedRepeatReason::Unknowable(found)) => {
            KeyedRepeatRefused::Maybe(MaybeKeyedReason::OutcomeUnknowable(found))
        }
        Split::KeyConflict(existing) => KeyedRepeatRefused::KeyConflict(existing),
        Split::Lost { reply, .. } => {
            KeyedRepeatRefused::Maybe(MaybeKeyedReason::LostReply(reply.into_same_call()))
        }
        Split::LostSameCall => {
            unexpected_split("repeat", "a lost reply with no text of the lost call")
        }
    })
}

/// A refusal of a repeat that is no lost reply: a reason of the call, or the record that could tell is gone.
enum KeyedRepeatReason<N> {
    Not(N),
    Unknowable(OutcomeUnknowable),
}

impl<N: FromAnyRefusal> FromAnyRefusal for KeyedRepeatReason<N> {
    fn from_any(any: AnyRefusal) -> Result<Self, AnyRefusal> {
        match N::from_any(any) {
            Ok(reason) => Ok(KeyedRepeatReason::Not(reason)),
            Err(other) => OutcomeUnknowable::from_any(other).map(KeyedRepeatReason::Unknowable),
        }
    }
}

/// The run of an item of a send with a key.
fn keyed_sent_run<R: RunRef>(template: &R, item: &SendItemOutcome) -> KeyedBatchItemSent<R> {
    match item {
        SendItemOutcome::Sent { task_run_id, .. } => KeyedBatchItemSent::Sent(Sent {
            run: template.with_run(&task_run(*task_run_id)),
        }),
        SendItemOutcome::Replayed { task_run_id, .. } => {
            KeyedBatchItemSent::AlreadySent(AlreadySent {
                run: template.with_run(&task_run(*task_run_id)),
            })
        }
    }
}

/// The run of an item of a start with a key.
fn keyed_started_run<R: RunRef>(
    template: &R,
    item: &perennial_core::operations::sends::workflow_start::StartWorkflowItemOutcome,
) -> KeyedBatchItemStarted<R> {
    use perennial_core::operations::sends::workflow_start::StartWorkflowItemOutcome as Item;
    match item {
        Item::Started {
            workflow_run_id, ..
        } => KeyedBatchItemStarted::Started(Started {
            run: template.with_run(&workflow_run(*workflow_run_id)),
        }),
        Item::Replayed {
            workflow_run_id, ..
        } => KeyedBatchItemStarted::AlreadyStarted(AlreadyStarted {
            run: template.with_run(&workflow_run(*workflow_run_id)),
        }),
    }
}

impl<R: RunRef, N: FromAnyRefusal> RepeatOps<KeyedSendOutcome<R, N, MaybeKeyedReason>>
    for MaybeKeyedSent<R, LostReply<RepairBySameCall>>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, KeyedSendOutcome<R, N, MaybeKeyedReason>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_keyed::<N>(runner, &self.reason).await {
                Ok(RepeatedAnswer::TaskSend(answer)) => {
                    match keyed_sent_run(&self.run, &answer.item) {
                        KeyedBatchItemSent::Sent(made) => KeyedSendOutcome::Sent(made),
                        KeyedBatchItemSent::AlreadySent(already) => {
                            KeyedSendOutcome::AlreadySent(already)
                        }
                    }
                }
                Ok(answer) => unexpected_repeat("repeat", &answer),
                Err(KeyedRepeatRefused::Reason(reason)) => KeyedSendOutcome::NotSent(reason),
                Err(KeyedRepeatRefused::KeyConflict(existing)) => {
                    KeyedSendOutcome::KeyConflict(KeyConflict {
                        run: self.run.with_run(&existing),
                    })
                }
                Err(KeyedRepeatRefused::Maybe(reason)) => {
                    KeyedSendOutcome::MaybeKeyedSent(MaybeKeyedSent {
                        run: self.run,
                        reason,
                    })
                }
            }
        })
    }
}

impl<R: RunRef, N: FromAnyRefusal> RepeatOps<KeyedStartOutcome<R, N, MaybeKeyedReason>>
    for MaybeKeyedStarted<R, LostReply<RepairBySameCall>>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, KeyedStartOutcome<R, N, MaybeKeyedReason>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_keyed::<N>(runner, &self.reason).await {
                Ok(RepeatedAnswer::WorkflowStart(answer)) => {
                    match keyed_started_run(&self.run, &answer.answer.item) {
                        KeyedBatchItemStarted::Started(made) => KeyedStartOutcome::Started(made),
                        KeyedBatchItemStarted::AlreadyStarted(already) => {
                            KeyedStartOutcome::AlreadyStarted(already)
                        }
                    }
                }
                Ok(answer) => unexpected_repeat("repeat", &answer),
                Err(KeyedRepeatRefused::Reason(reason)) => KeyedStartOutcome::NotStarted(reason),
                Err(KeyedRepeatRefused::KeyConflict(existing)) => {
                    KeyedStartOutcome::KeyConflict(KeyConflict {
                        run: self.run.with_run(&existing),
                    })
                }
                Err(KeyedRepeatRefused::Maybe(reason)) => {
                    KeyedStartOutcome::MaybeKeyedStarted(MaybeKeyedStarted {
                        run: self.run,
                        reason,
                    })
                }
            }
        })
    }
}

impl<R: RunRef, N: FromAnyRefusal> RepeatOps<KeyedBatchSendOutcome<R, N, MaybeKeyedReason>>
    for MaybeKeyedBatchSent<R, LostReply<RepairBySameCall>>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, KeyedBatchSendOutcome<R, N, MaybeKeyedReason>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_keyed::<N>(runner, &self.reason).await {
                Ok(RepeatedAnswer::TaskSendBatch(batch)) => {
                    let template = template_of(&self.runs, "repeat");
                    KeyedBatchSendOutcome::KeyedBatchSent(KeyedBatchSent {
                        answers: batch
                            .items
                            .iter()
                            .map(|item| keyed_sent_run(template, item))
                            .collect(),
                    })
                }
                Ok(answer) => unexpected_repeat("repeat", &answer),
                Err(KeyedRepeatRefused::Reason(reason)) => KeyedBatchSendOutcome::NotSent(reason),
                Err(KeyedRepeatRefused::KeyConflict(_)) => {
                    unexpected_split("repeat", "a key conflict that names no item of the batch")
                }
                Err(KeyedRepeatRefused::Maybe(reason)) => {
                    KeyedBatchSendOutcome::MaybeKeyedBatchSent(MaybeKeyedBatchSent {
                        runs: self.runs,
                        reason,
                    })
                }
            }
        })
    }
}

impl<R: RunRef, N: FromAnyRefusal> RepeatOps<KeyedBatchStartOutcome<R, N, MaybeKeyedReason>>
    for MaybeKeyedBatchStarted<R, LostReply<RepairBySameCall>>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, KeyedBatchStartOutcome<R, N, MaybeKeyedReason>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_keyed::<N>(runner, &self.reason).await {
                Ok(RepeatedAnswer::WorkflowStartBatch(batch)) => {
                    let template = template_of(&self.runs, "repeat");
                    KeyedBatchStartOutcome::KeyedBatchStarted(KeyedBatchStarted {
                        answers: batch
                            .answer
                            .items
                            .iter()
                            .map(|item| keyed_started_run(template, item))
                            .collect(),
                    })
                }
                Ok(answer) => unexpected_repeat("repeat", &answer),
                Err(KeyedRepeatRefused::Reason(reason)) => {
                    KeyedBatchStartOutcome::NotStarted(reason)
                }
                Err(KeyedRepeatRefused::KeyConflict(_)) => {
                    unexpected_split("repeat", "a key conflict that names no item of the batch")
                }
                Err(KeyedRepeatRefused::Maybe(reason)) => {
                    KeyedBatchStartOutcome::MaybeKeyedBatchStarted(MaybeKeyedBatchStarted {
                        runs: self.runs,
                        reason,
                    })
                }
            }
        })
    }
}

impl<R: Send + 'static, N: FromAnyRefusal> RepeatOps<KeyedSignalOutcome<R, N, MaybeKeyedReason>>
    for MaybeKeyedSignaled<R, LostReply<RepairBySameCall>>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, KeyedSignalOutcome<R, N, MaybeKeyedReason>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_keyed::<N>(runner, &self.reason).await {
                Ok(RepeatedAnswer::Signal(sent)) => KeyedSignalOutcome::Signaled(signaled_of(sent)),
                Ok(answer) => unexpected_repeat("repeat", &answer),
                Err(KeyedRepeatRefused::Reason(reason)) => KeyedSignalOutcome::NotSignaled(reason),
                Err(KeyedRepeatRefused::KeyConflict(_)) => {
                    unexpected_split("repeat", "a key conflict of a signal")
                }
                Err(KeyedRepeatRefused::Maybe(reason)) => {
                    KeyedSignalOutcome::MaybeKeyedSignaled(MaybeKeyedSignaled {
                        run_id: self.run_id,
                        reason,
                        reply: std::marker::PhantomData,
                    })
                }
            }
        })
    }
}

impl<R: RunRef> RepeatOps<KeyedRerunOutcome<R, R::RepeatKeyedRerunReason, MaybeKeyedReason>>
    for MaybeKeyedRerun<R, LostReply<RepairBySameCall>>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, KeyedRerunOutcome<R, R::RepeatKeyedRerunReason, MaybeKeyedReason>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_keyed::<R::RepeatKeyedRerunReason>(runner, &self.reason).await {
                Ok(answer) => match rerun_run_of(&rerun_facts_of(answer)) {
                    (id, false) => KeyedRerunOutcome::Rerun(Rerun {
                        run: self.run.with_run(&id),
                    }),
                    (id, true) => KeyedRerunOutcome::AlreadyRerun(AlreadyRerun {
                        run: self.run.with_run(&id),
                    }),
                },
                Err(KeyedRepeatRefused::Reason(reason)) => KeyedRerunOutcome::NotRerun(reason),
                Err(KeyedRepeatRefused::KeyConflict(existing)) => {
                    KeyedRerunOutcome::KeyConflict(KeyConflict {
                        run: self.run.with_run(&existing),
                    })
                }
                Err(KeyedRepeatRefused::Maybe(reason)) => {
                    KeyedRerunOutcome::MaybeKeyedRerun(MaybeKeyedRerun {
                        run: self.run,
                        reason,
                    })
                }
            }
        })
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// rerun, rerun_keyed
// ---------------------------------------------------------------------------------------------------------------------

/// The new run and the flag of a rerun, from the answer of the core.
pub(crate) enum RerunFacts {
    Task(perennial_core::operations::sends::task_send::TaskRerunAnswer),
    Workflow(perennial_core::operations::sends::workflow_start::WorkflowRerunAnswer),
}

/// The run of a rerun with no key. The core names an earlier run only for a key, so another answer is a defect.
fn unkeyed_rerun_of(facts: &RerunFacts) -> RunId {
    match rerun_run_of(facts) {
        (id, false) => id,
        (_, true) => replayed_without_a_key("rerun"),
    }
}

/// The run that a rerun made (or found by its key), and whether the key found a run.
pub(crate) fn rerun_run_of(facts: &RerunFacts) -> (RunId, bool) {
    use perennial_core::operations::sends::task_send::TaskRerunAnswer as Task;
    use perennial_core::operations::sends::workflow_start::WorkflowRerunAnswer as Workflow;
    match facts {
        RerunFacts::Task(Task::Enqueued {
            new_task_run_id, ..
        }) => (task_run(*new_task_run_id), false),
        RerunFacts::Task(Task::KeyReplayed {
            existing_task_run_id,
            ..
        }) => (task_run(*existing_task_run_id), true),
        RerunFacts::Task(Task::AlreadyApplied {
            new_task_run_id,
            replayed,
            ..
        }) => (task_run(*new_task_run_id), *replayed),
        RerunFacts::Task(Task::Refused(refused)) => crate::link::defect(
            "rerun".to_owned(),
            format!("a task rerun answered a refusal inside an Ok answer: {refused:?}"),
        ),
        RerunFacts::Workflow(Workflow::Started {
            workflow_run_id, ..
        }) => (workflow_run(*workflow_run_id), false),
        RerunFacts::Workflow(Workflow::KeyReplayed {
            workflow_run_id, ..
        }) => (workflow_run(*workflow_run_id), true),
        RerunFacts::Workflow(Workflow::AlreadyApplied {
            workflow_run_id,
            replayed,
        }) => (workflow_run(*workflow_run_id), *replayed),
    }
}

fn task_run(id: uuid::Uuid) -> RunId {
    RunId::Task(TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
        id,
    )))
}

fn workflow_run(id: uuid::Uuid) -> RunId {
    RunId::Workflow(WorkflowRunId::of_core(
        perennial_core::refusal::WorkflowRunId::new(id),
    ))
}

/// Runs the rerun of `source` (a task run or a workflow run) through the core. The request carries what the ref of the
/// source names: the core refuses a run of another definition (`RunOfAnotherDefinition`).
async fn run_rerun<R: RunRef>(
    client: &Client,
    source: &R,
    key: Option<&Once>,
    reason: &str,
) -> Result<RerunFacts, Result<InvalidCall, CoreRefusal>> {
    use perennial_core::operations::sends::task_send::RerunTaskRun;
    use perennial_core::operations::sends::workflow_start::RerunWorkflowRun;
    match source.to_run_id() {
        RunId::Task(id) => {
            let request =
                wire::rerun_task_request(&id, key, reason, source.rerun_task_name()).map_err(Ok)?;
            match client.shared.link.run::<RerunTaskRun>(request).await {
                Ok(answer) => Ok(RerunFacts::Task(answer)),
                Err(refusal) => Err(Err(refusal)),
            }
        }
        RunId::Workflow(id) => {
            let request = wire::rerun_workflow_request(
                &id,
                key,
                reason,
                source.rerun_workflow_target(),
                source.rerun_workflow_form(),
            )
            .map_err(Ok)?;
            match client.shared.link.run::<RerunWorkflowRun>(request).await {
                Ok(answer) => Ok(RerunFacts::Workflow(answer.answer)),
                Err(refusal) => Err(Err(refusal)),
            }
        }
    }
}

/// `Client::rerun` of `source`, whose reasons are `N`.
pub(crate) async fn rerun<R: RunRef, N: FromAnyRefusal>(
    client: &Client,
    source: &R,
    reason: &str,
) -> RerunOutcome<R, N> {
    match run_rerun(client, source, None, reason).await {
        Ok(facts) => {
            let id = unkeyed_rerun_of(&facts);
            RerunOutcome::Rerun(Rerun {
                run: source.with_run(&id),
            })
        }
        Err(Ok(invalid)) => RerunOutcome::NotRerun(reason_of_invalid(invalid)),
        Err(Err(refusal)) => match split::<N>(refusal) {
            Split::Reason(reason) => RerunOutcome::NotRerun(reason),
            Split::Lost { reply, run_ids } => RerunOutcome::MaybeRerun(MaybeRerun {
                run: source.with_run(first_run(&run_ids, "rerun")),
                reason: reply,
            }),
            Split::KeyConflict(_) => unexpected_split("rerun", "a key conflict"),
            Split::LostSameCall => {
                unexpected_split("rerun", "a lost reply with the same call as its repair")
            }
        },
    }
}

/// `Client::rerun_keyed` of `source`, whose reasons are `N`.
pub(crate) async fn rerun_keyed<R: RunRef, N: FromAnyRefusal>(
    client: &Client,
    source: &R,
    key: Once,
    reason: &str,
) -> KeyedRerunOutcome<R, N> {
    match run_rerun(client, source, Some(&key), reason).await {
        Ok(facts) => match rerun_run_of(&facts) {
            (id, false) => KeyedRerunOutcome::Rerun(Rerun {
                run: source.with_run(&id),
            }),
            (id, true) => KeyedRerunOutcome::AlreadyRerun(AlreadyRerun {
                run: source.with_run(&id),
            }),
        },
        Err(Ok(invalid)) => KeyedRerunOutcome::NotRerun(reason_of_invalid(invalid)),
        Err(Err(refusal)) => match split::<N>(refusal) {
            Split::Reason(reason) => KeyedRerunOutcome::NotRerun(reason),
            Split::KeyConflict(existing) => KeyedRerunOutcome::KeyConflict(KeyConflict {
                run: source.with_run(&existing),
            }),
            Split::Lost { reply, run_ids } => KeyedRerunOutcome::MaybeKeyedRerun(MaybeKeyedRerun {
                run: source.with_run(first_run(&run_ids, "rerun_keyed")),
                reason: same_call_reply(reply),
            }),
            Split::LostSameCall => lost_run_missing("rerun_keyed"),
        },
    }
}

/// The facts of a rerun, from the answer of its repeat.
fn rerun_facts_of(answer: RepeatedAnswer) -> RerunFacts {
    match answer {
        RepeatedAnswer::TaskRerun(answer) => RerunFacts::Task(answer),
        RepeatedAnswer::WorkflowRerun(answer) => RerunFacts::Workflow(answer.answer),
        other @ (RepeatedAnswer::TaskSend(_)
        | RepeatedAnswer::TaskSendBatch(_)
        | RepeatedAnswer::WorkflowStart(_)
        | RepeatedAnswer::WorkflowStartBatch(_)
        | RepeatedAnswer::Signal(_)
        | RepeatedAnswer::SignalOrStart(_)) => unexpected_repeat("repeat", &other),
    }
}

/// The repeat of a lost rerun of `maybe.run`, whose reasons are `N`.
pub(crate) async fn repeat_rerun<R: RunRef, N: FromAnyRefusal>(
    runner: &CallRunner,
    maybe: MaybeRerun<R, LostReply>,
) -> RerunOutcome<R, N, MaybeReason> {
    match repeat_text(runner, lost_text_of(&maybe.reason)).await {
        Ok(answer) => {
            let facts = rerun_facts_of(answer);
            let id = unkeyed_rerun_of(&facts);
            RerunOutcome::Rerun(Rerun {
                run: maybe.run.with_run(&id),
            })
        }
        Err(refusal) => match repeat_refusal::<N>("repeat", refusal) {
            Ok(reason) => RerunOutcome::NotRerun(reason),
            Err(reason) => RerunOutcome::MaybeRerun(MaybeRerun {
                run: maybe.run,
                reason,
            }),
        },
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// serve
// ---------------------------------------------------------------------------------------------------------------------

/// The log format of `client`, as the core names it. Pure.
fn core_log_format(client: &Client) -> perennial_core::telemetry::logs::LogFormat {
    match client.shared.logs {
        LogFormat::Text => perennial_core::telemetry::logs::LogFormat::Text,
        LogFormat::Json => perennial_core::telemetry::logs::LogFormat::Json,
    }
}

/// Installs the log output of a worker process and of its child processes: standard error, in the log format of
/// `client`. Gives `false` when the process already had a log output; that output stays.
fn install_worker_logs(client: &Client) -> bool {
    perennial_core::telemetry::logs::install_global_stderr(core_log_format(client))
}

/// Installs the log output of the command `check --live`: the warnings and the errors of the core on standard error,
/// in the log format of `client`. Gives `false` when the process already had a log output; that output stays.
pub(crate) fn install_check_logs(client: &Client) -> bool {
    perennial_core::telemetry::logs::install_global_stderr_of_command(core_log_format(client))
}

/// Serves the child of a worker when this process is one: a worker starts each child process as the same binary with
/// child arguments, and `Client::create` keeps that child until this call. The call installs the log output, runs the
/// child host with the notice handlers of `client`, and ends the process with the exit status of the child host, so
/// it does not return. In a process that is no child it returns at once and does nothing.
pub(crate) fn serve_pending_child(client: &Client) {
    let Some(pending) = client.shared.host.take_pending_child() else {
        return;
    };
    let _installed = install_worker_logs(client);
    let handlers = client.shared.host.take_notice_handlers();
    crate::child::serve_child(pending, handlers, client.shared.link.core().served_app());
}

/// Whether a `serve` of this process runs.
static SERVE_RUNS: AtomicBool = AtomicBool::new(false);

/// The place of the one running `serve` of this process. It ends when the value drops: `serve` returned or panicked, or
/// its future was dropped.
struct RunningServe;

impl RunningServe {
    /// Takes the place. A child of a worker runs the program of the worker again, and a second `serve` in it would run a
    /// worker of its own, so a program serves one client at a time. A `serve` that runs already is a defect (a panic with
    /// `PerennialDefect`); that one goes on.
    fn begin() -> RunningServe {
        if SERVE_RUNS.swap(true, Ordering::AcqRel) {
            crate::link::defect(
                "app.serve".to_owned(),
                "a worker of this program runs already: serve one app for each process".to_owned(),
            );
        }
        RunningServe
    }
}

impl Drop for RunningServe {
    fn drop(&mut self) {
        SERVE_RUNS.store(false, Ordering::Release);
    }
}

/// The stop-signal listener task of one running `serve`. Dropping it aborts the task, so a `serve` that returns,
/// panics, or has its future dropped does not leave the listener running.
struct StopSignalTask(tokio::task::JoinHandle<()>);

impl Drop for StopSignalTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Runs the worker of `client` until a stop signal (`SIGINT` or `SIGTERM`) or a drain request. In a child process of
/// a worker it serves the child and does not return ([`serve_pending_child`]). One `serve` runs in a process at a time
/// ([`RunningServe::begin`]).
pub(crate) async fn serve(client: &Client) -> Result<WorkerStopped, ServeReason> {
    let _running = RunningServe::begin();
    serve_pending_child(client);
    let _installed = install_worker_logs(client);
    let stop = CancellationToken::new();
    let signals = StopSignalTask(tokio::spawn(wait_for_stop_signal(stop.clone())));
    let served = crate::link::with_defects(client.shared.link.core().serve(stop)).await;
    drop(signals);
    match served {
        Ok(stopped) => Ok(WorkerStopped {
            cause: match stopped.cause {
                perennial_core::client::WorkerStopCause::StopSignal => WorkerStopCause::StopSignal,
                perennial_core::client::WorkerStopCause::DrainRequest => {
                    WorkerStopCause::DrainRequest
                }
            },
            stopped_at: stopped.stopped_at,
        }),
        Err(refusal) => Err(crate::refusal_map::refusal_of(refusal)),
    }
}

#[cfg(unix)]
async fn wait_for_stop_signal(stop: CancellationToken) {
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut interrupt), Ok(mut terminate)) = (
        signal(SignalKind::interrupt()),
        signal(SignalKind::terminate()),
    ) else {
        return;
    };
    tokio::select! {
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
    }
    stop.cancel();
}

#[cfg(not(unix))]
async fn wait_for_stop_signal(stop: CancellationToken) {
    if tokio::signal::ctrl_c().await.is_ok() {
        stop.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reasons::Reason;

    type EncodedRun = TaskRunRef<EncodedValue, EncodedValue, crate::definitions::NoError>;

    fn run_id(seed: u128) -> RunId {
        RunId::Task(TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
            uuid::Uuid::from_u128(seed),
        )))
    }

    fn lost_reply(retry: RetryCondition) -> LostReply<RepairByRepeat> {
        LostReply::new(
            ReasonSubject {
                call: CallName::Send,
                target: None,
            },
            "reply lost".to_owned(),
            retry,
        )
    }

    fn defect_cause(call: impl FnOnce() + std::panic::UnwindSafe) -> String {
        let payload = std::panic::catch_unwind(call).expect_err("a defect");
        payload
            .downcast::<crate::PerennialDefect>()
            .expect("a PerennialDefect")
            .cause
    }

    #[test]
    fn a_key_conflict_of_a_keyed_send_is_the_key_conflict_outcome_with_the_run_of_the_other_call() {
        let answer = send_keyed_result::<
            EncodedValue,
            EncodedValue,
            crate::definitions::NoError,
            KeyedSendReason,
        >("charge", Err(Split::KeyConflict(run_id(7))));
        match answer {
            KeyedSendOutcome::KeyConflict(conflict) => {
                let existing: &EncodedRun = &conflict.run;
                assert_eq!(existing.id().to_string(), run_id_text(7));
            }
            other => panic!("a key conflict is an answer on Ok, got {other:?}"),
        }
    }

    fn run_id_text(seed: u128) -> String {
        match run_id(seed) {
            RunId::Task(id) => id.to_string(),
            RunId::Workflow(id) => id.to_string(),
        }
    }

    #[test]
    fn a_reason_of_the_call_goes_to_not_sent_and_keeps_its_code() {
        let invalid = crate::wire::invalid_call(
            CallName::Send,
            InvalidCallCode::InputRefused,
            "input",
            "bad",
        );
        let reason = reason_of_invalid::<SendReason>(invalid);
        let code = reason.code();
        let answer =
            send_result::<EncodedValue, EncodedValue, crate::definitions::NoError, SendReason>(
                "charge",
                Err(Split::Reason(reason)),
            );
        match answer {
            SendOutcome::NotSent(reason) => assert_eq!(reason.code(), code),
            other => panic!("a reason of the call goes to NotSent, got {other:?}"),
        }
    }

    #[test]
    fn a_second_serve_of_the_process_is_a_defect_until_the_first_one_ended() {
        let first = RunningServe::begin();
        let cause = defect_cause(|| {
            let _second = RunningServe::begin();
        });
        assert_eq!(
            cause,
            "a worker of this program runs already: serve one app for each process"
        );
        drop(first);
        let _again = RunningServe::begin();
    }

    #[tokio::test]
    async fn dropping_a_future_holding_stop_signal_task_aborts_the_task() {
        struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);

        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();

        let fut = async move {
            let _signals = StopSignalTask(tokio::spawn(async move {
                let _guard = NotifyOnDrop(Some(dropped_tx));
                let _ = started_tx.send(());
                std::future::pending::<()>().await;
            }));
            std::future::pending::<()>().await;
        };

        let mut fut = Box::pin(fut);
        std::future::poll_fn(|cx| {
            let poll = fut.as_mut().poll(cx);
            assert!(poll.is_pending(), "wrapper future stays pending");
            std::task::Poll::Ready(())
        })
        .await;

        // Confirm the spawned task is actually running and parked before dropping `fut`.
        tokio::time::timeout(std::time::Duration::from_secs(2), started_rx)
            .await
            .expect("spawned task starts within timeout")
            .expect("started sender is not dropped before sending");

        drop(fut);

        tokio::time::timeout(std::time::Duration::from_secs(2), dropped_rx)
            .await
            .expect("stop signal task is aborted when its wrapper future is dropped")
            .expect("drop guard sends before the oneshot sender is dropped");
    }

    #[test]
    fn a_key_conflict_for_a_send_without_key_is_a_defect_of_the_core_that_names_the_call() {
        let cause = defect_cause(|| {
            let _ =
                send_result::<EncodedValue, EncodedValue, crate::definitions::NoError, SendReason>(
                    "charge",
                    Err(Split::KeyConflict(run_id(1))),
                );
        });
        assert!(cause.contains("key conflict"), "{cause}");
    }

    #[test]
    fn the_lost_reply_of_a_keyed_send_is_repaired_by_the_same_call_with_the_run_that_it_named() {
        let split = Split::Lost {
            reply: lost_reply(RetryCondition::SameCallAgain),
            run_ids: vec![run_id(9)],
        };
        match send_keyed_result::<
            EncodedValue,
            EncodedValue,
            crate::definitions::NoError,
            KeyedSendReason,
        >("charge", Err(split))
        {
            KeyedSendOutcome::MaybeKeyedSent(maybe) => {
                assert_eq!(maybe.reason.retry(), RetryCondition::SameCallAgain);
                assert_eq!(maybe.run.id().to_string(), run_id_text(9));
            }
            other => panic!("a lost reply of a keyed send is MaybeSent, got {other:?}"),
        }
    }

    #[test]
    fn the_lost_reply_of_a_send_without_key_is_repaired_only_by_repeat() {
        let split = Split::Lost {
            reply: lost_reply(RetryCondition::OnlyAsRepeat),
            run_ids: vec![run_id(9)],
        };
        match send_result::<EncodedValue, EncodedValue, crate::definitions::NoError, SendReason>(
            "charge",
            Err(split),
        ) {
            SendOutcome::MaybeSent(maybe) => {
                assert_eq!(maybe.reason.retry(), RetryCondition::OnlyAsRepeat);
            }
            other => panic!("a lost reply of a send is MaybeSent, got {other:?}"),
        }
    }

    #[test]
    fn producer_metrics_record_send_and_start_outcomes_with_catalog_labels() {
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
        use std::collections::BTreeMap;

        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        opentelemetry::global::set_meter_provider(provider.clone());

        let started_at = Instant::now();
        let ok_send: SendOutcome<_> = SendOutcome::Sent(Sent {
            run: task_ref_of::<EncodedValue, EncodedValue, crate::definitions::NoError>(
                "charge",
                &run_id(1),
            ),
        });
        let _ = finish_send("charge", "payments", started_at, ok_send);

        let invalid = crate::wire::invalid_call(
            CallName::Send,
            InvalidCallCode::InputRefused,
            "input",
            "bad",
        );
        let refused = reason_of_invalid::<SendReason>(invalid);
        let refused_send =
            send_result::<EncodedValue, EncodedValue, crate::definitions::NoError, SendReason>(
                "charge",
                Err(Split::Reason(refused)),
            );
        let _ = finish_send("charge", "payments", started_at, refused_send);

        let limit_send =
            send_result::<EncodedValue, EncodedValue, crate::definitions::NoError, SendReason>(
                "charge",
                Err(Split::Reason(SendReason::RunLimitFull(RunLimitFull {
                    limit: "payments".to_owned(),
                    max_open: 1,
                    subject: ReasonSubject {
                        call: CallName::Send,
                        target: None,
                    },
                    detail: "full".to_owned(),
                }))),
            );
        let _ = finish_send("charge", "payments", started_at, limit_send);

        let lost_send =
            send_result::<EncodedValue, EncodedValue, crate::definitions::NoError, SendReason>(
                "charge",
                Err(Split::Lost {
                    reply: lost_reply(RetryCondition::OnlyAsRepeat),
                    run_ids: vec![run_id(9)],
                }),
            );
        let _ = finish_send("charge", "payments", started_at, lost_send);

        let conflict_send = send_keyed_result::<
            EncodedValue,
            EncodedValue,
            crate::definitions::NoError,
            KeyedSendReason,
        >("charge", Err(Split::KeyConflict(run_id(7))));
        let _ = finish_keyed_send("charge", "payments", started_at, conflict_send);

        let wf_id = WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
            uuid::Uuid::from_u128(11),
        ));
        let ok_start: StartOutcome<_> = StartOutcome::Started(Started {
            run: DurableRunRef::<EncodedValue, EncodedValue, crate::definitions::NoError>::of_parts(
                wf_id.clone(),
                "order".to_owned(),
                1,
            ),
        });
        let _ = finish_start("order", started_at, ok_start);

        let lost_start = StartOutcome::<
            DurableRunRef<EncodedValue, EncodedValue, crate::definitions::NoError>,
        >::MaybeStarted(MaybeStarted {
            run: DurableRunRef::of_parts(wf_id, "order".to_owned(), 1),
            reason: lost_reply(RetryCondition::OnlyAsRepeat),
        });
        let _ = finish_start("order", started_at, lost_start);

        provider.force_flush().expect("flush succeeds");
        let finished = exporter
            .get_finished_metrics()
            .expect("finished metrics readable");

        let expected_bounds: Vec<f64> = perennial_core::telemetry::catalog::COMPACT_BUCKET_BOUNDS
            .iter()
            .map(std::time::Duration::as_secs_f64)
            .collect();

        let mut sent_counts: BTreeMap<Vec<(String, String)>, u64> = BTreeMap::new();
        let mut send_dur_counts: BTreeMap<Vec<(String, String)>, u64> = BTreeMap::new();
        let mut started_counts: BTreeMap<Vec<(String, String)>, u64> = BTreeMap::new();
        let mut start_dur_counts: BTreeMap<Vec<(String, String)>, u64> = BTreeMap::new();

        for rm in &finished {
            for sm in rm.scope_metrics() {
                for m in sm.metrics() {
                    match (m.name(), m.data()) {
                        ("perennial.task.sent", AggregatedMetrics::U64(MetricData::Sum(sum))) => {
                            assert_eq!(m.unit(), "1");
                            for dp in sum.data_points() {
                                let mut attrs: Vec<(String, String)> = dp
                                    .attributes()
                                    .map(|kv| {
                                        (kv.key.as_str().to_owned(), kv.value.as_str().into_owned())
                                    })
                                    .collect();
                                attrs.sort();
                                *sent_counts.entry(attrs).or_default() += dp.value();
                            }
                        }
                        (
                            "perennial.task.send.duration",
                            AggregatedMetrics::F64(MetricData::Histogram(hist)),
                        ) => {
                            assert_eq!(m.unit(), "s");
                            for dp in hist.data_points() {
                                assert_eq!(dp.bounds().collect::<Vec<_>>(), expected_bounds);
                                let mut attrs: Vec<(String, String)> = dp
                                    .attributes()
                                    .map(|kv| {
                                        (kv.key.as_str().to_owned(), kv.value.as_str().into_owned())
                                    })
                                    .collect();
                                attrs.sort();
                                *send_dur_counts.entry(attrs).or_default() += dp.count();
                            }
                        }
                        (
                            "perennial.workflow.started",
                            AggregatedMetrics::U64(MetricData::Sum(sum)),
                        ) => {
                            assert_eq!(m.unit(), "1");
                            for dp in sum.data_points() {
                                let mut attrs: Vec<(String, String)> = dp
                                    .attributes()
                                    .map(|kv| {
                                        (kv.key.as_str().to_owned(), kv.value.as_str().into_owned())
                                    })
                                    .collect();
                                attrs.sort();
                                *started_counts.entry(attrs).or_default() += dp.value();
                            }
                        }
                        (
                            "perennial.workflow.start.duration",
                            AggregatedMetrics::F64(MetricData::Histogram(hist)),
                        ) => {
                            assert_eq!(m.unit(), "s");
                            for dp in hist.data_points() {
                                assert_eq!(dp.bounds().collect::<Vec<_>>(), expected_bounds);
                                let mut attrs: Vec<(String, String)> = dp
                                    .attributes()
                                    .map(|kv| {
                                        (kv.key.as_str().to_owned(), kv.value.as_str().into_owned())
                                    })
                                    .collect();
                                attrs.sort();
                                *start_dur_counts.entry(attrs).or_default() += dp.count();
                            }
                        }
                        _ => {}
                    }
                }
            }
        }

        let send_key = |result: &str| {
            vec![
                ("perennial.queue".to_owned(), "payments".to_owned()),
                ("perennial.result".to_owned(), result.to_owned()),
                ("perennial.task.name".to_owned(), "charge".to_owned()),
            ]
        };
        assert_eq!(
            sent_counts,
            BTreeMap::from([
                (send_key("ok"), 1),
                (send_key("INVALID_CALL"), 1),
                (send_key("RUN_LIMIT_FULL"), 1),
                (send_key("LOST_REPLY"), 1),
                (send_key("KEY_CONFLICT"), 1),
            ])
        );
        assert_eq!(
            send_dur_counts,
            BTreeMap::from([(
                vec![("perennial.queue".to_owned(), "payments".to_owned())],
                5
            )])
        );

        let start_key = |result: &str| {
            vec![
                ("perennial.result".to_owned(), result.to_owned()),
                ("perennial.workflow.name".to_owned(), "order".to_owned()),
            ]
        };
        assert_eq!(
            started_counts,
            BTreeMap::from([(start_key("ok"), 1), (start_key("LOST_REPLY"), 1)])
        );
        assert_eq!(
            start_dur_counts,
            BTreeMap::from([(
                vec![("perennial.workflow.name".to_owned(), "order".to_owned())],
                2
            )])
        );

        let _ = provider.shutdown();
    }
}
