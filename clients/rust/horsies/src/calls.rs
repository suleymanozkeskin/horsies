//! The calls of the client that write runs: sends, starts, signals, reruns, repeat and serve. Each builds its request
//! (`wire`), runs it through the [`Link`](crate::link::Link) and maps the answer and the refusal to the v10 types.
//!
//! A reason of the call's own set goes to `NotSent`, `NotStarted`, `NotSignaled` or `NotRerun`. A lost reply goes to the
//! `Maybe…` of the call. A key conflict is an answer on `Ok`.

use std::future::Future;
use std::pin::Pin;

use horsies_core::client::CancellationToken;
use horsies_core::operations::repeat::{FirstCall, Repeat, RepeatedAnswer};
use horsies_core::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use horsies_core::operations::sends::task_send::{SendItemOutcome, SendTask, SendTaskBatch};
use horsies_core::operations::sends::workflow_start::{StartWorkflow, StartWorkflowBatch};
use horsies_core::operations::wire::families::repeat::RepeatRequest;
use horsies_core::refusal::Refusal as CoreRefusal;

use crate::client::Client;
use crate::code_sets::*;
use crate::definitions::{HorsiesError, Once, SignalCall, StartCall, TaskCall, Value};
use crate::outcomes::*;
use crate::reasons::*;
use crate::refusal_map::{any_refusal, from_any, AnyRefusal, FromAnyRefusal};
use crate::run_ops::{RepeatOps, RunOps};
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
    Lost { reply: LostReply<RepairByRepeat>, run_ids: Vec<RunId> },
    /// The reply was lost; the same call again (the key) is the repair, and the core named no run.
    LostSameCall(LostReply<RepairBySameCall>),
}

/// Splits `refusal`. A refusal that the set `N` does not list is a defect of the core.
pub(crate) fn split<N: FromAnyRefusal>(refusal: CoreRefusal) -> Split<N> {
    match any_refusal(refusal) {
        AnyRefusal::KeyConflict { existing } => Split::KeyConflict(existing),
        AnyRefusal::LostReplyRepeatable { reply, lost_call } => Split::Lost { reply, run_ids: lost_call.run_ids },
        AnyRefusal::LostReplySameCall(reply) => Split::LostSameCall(reply),
        other => Split::Reason(from_any(other)),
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
    // WAITS FOR CORE (the lost reply's retry by key): a lost reply of a keyed write names no run yet.
    crate::link::defect(
        call.to_owned(),
        "the core gave a lost reply of a keyed write with no run id (waits for the core package of the lost reply's retry by key)"
            .to_owned(),
    )
}

fn unexpected_split(call: &str, what: &str) -> ! {
    crate::link::defect(call.to_owned(), format!("the core answered {what}, which this call does not list"))
}

fn task_ref_of<In: Value, T: Value, E: HorsiesError>(name: &str, id: &RunId) -> TaskRunRef<In, T, E> {
    match id {
        RunId::Task(id) => TaskRunRef::of_parts(id.clone(), name.to_owned()).with_codec(RefCodec::typed()),
        RunId::Workflow(id) => crate::link::defect(
            "send".to_owned(),
            format!("the core named the workflow run {id} as the run of a task call"),
        ),
    }
}

fn task_ref_of_core<In: Value, T: Value, E: HorsiesError>(name: &str, id: uuid::Uuid) -> TaskRunRef<In, T, E> {
    task_ref_of(name, &RunId::Task(TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id))))
}

fn sent_of<In: Value, T: Value, E: HorsiesError>(name: &str, outcome: &SendItemOutcome) -> Sent<TaskRunRef<In, T, E>> {
    let (id, already_sent) = match outcome {
        SendItemOutcome::Sent { task_run_id, .. } => (*task_run_id, false),
        SendItemOutcome::Replayed { task_run_id, .. } => (*task_run_id, true),
    };
    Sent { run: task_ref_of_core(name, id), already_sent }
}

// ---------------------------------------------------------------------------------------------------------------------
// send, send_keyed, send_batch, send_batch_keyed
// ---------------------------------------------------------------------------------------------------------------------

/// `Client::send`.
pub(crate) async fn send<In: Value, T: Value, E: HorsiesError>(
    client: &Client,
    call: TaskCall<In, T, E>,
) -> Result<Sent<TaskRunRef<In, T, E>>, SendError<TaskRunRef<In, T, E>>> {
    let name = call.task_name();
    let request = match wire::send_task_request(&client.shared.specs, &call, None, CallName::Send) {
        Ok(request) => request,
        Err(invalid) => return Err(SendError::NotSent(reason_of_invalid(invalid))),
    };
    match client.shared.link.run::<SendTask>(request).await {
        Ok(answer) => Ok(sent_of(name, &answer.item)),
        Err(refusal) => Err(match split::<SendReason>(refusal) {
            Split::Reason(reason) => SendError::NotSent(reason),
            Split::Lost { reply, run_ids } => SendError::MaybeSent(MaybeSent {
                run: task_ref_of(name, first_run(&run_ids, "send")),
                reason: reply,
            }),
            Split::KeyConflict(_) => unexpected_split("send", "a key conflict"),
            Split::LostSameCall(_) => unexpected_split("send", "a lost reply with the same call as its repair"),
        }),
    }
}

fn first_run<'a>(ids: &'a [RunId], call: &str) -> &'a RunId {
    match ids.first() {
        Some(first) => first,
        None => lost_run_missing(call),
    }
}

/// `Client::send_keyed`.
pub(crate) async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
    client: &Client,
    call: TaskCall<In, T, E>,
    key: Once,
) -> Result<KeyedSent<TaskRunRef<In, T, E>>, SendError<TaskRunRef<In, T, E>, KeyedSendReason, LostReply<RepairBySameCall>>> {
    let name = call.task_name();
    let request = match wire::send_task_request(&client.shared.specs, &call, Some(&key), CallName::Send) {
        Ok(request) => request,
        Err(invalid) => return Err(SendError::NotSent(reason_of_invalid(invalid))),
    };
    match client.shared.link.run::<SendTask>(request).await {
        Ok(answer) => Ok(KeyedSent::Sent(sent_of(name, &answer.item))),
        Err(refusal) => match split::<KeyedSendReason>(refusal) {
            Split::Reason(reason) => Err(SendError::NotSent(reason)),
            Split::KeyConflict(existing) => {
                Ok(KeyedSent::KeyConflict(KeyConflict { run: task_ref_of(name, &existing) }))
            }
            Split::Lost { reply, run_ids } => Err(SendError::MaybeSent(MaybeSent {
                run: task_ref_of(name, first_run(&run_ids, "send_keyed")),
                reason: same_call_reply(reply),
            })),
            Split::LostSameCall(_) => lost_run_missing("send_keyed"),
        },
    }
}

/// `Client::send_batch`.
pub(crate) async fn send_batch<In: Value, T: Value, E: HorsiesError>(
    client: &Client,
    calls: Vec<TaskCall<In, T, E>>,
) -> Result<BatchSent<TaskRunRef<In, T, E>>, BatchSendError<TaskRunRef<In, T, E>>> {
    let items: Vec<(&TaskCall<In, T, E>, Option<&Once>)> = calls.iter().map(|call| (call, None)).collect();
    send_batch_of(client, &items).await.map_err(|refused| match refused {
        BatchRefused::Reason(reason) => BatchSendError::NotSent(reason),
        BatchRefused::Lost { reply, runs } => {
            BatchSendError::MaybeBatchSent(MaybeBatchSent { runs, reason: reply })
        }
        BatchRefused::LostSameCall(_) => unexpected_split("send_batch", "a lost reply with the same call as its repair"),
    })
}

/// `Client::send_batch_keyed`.
pub(crate) async fn send_batch_keyed<In: Value, T: Value, E: HorsiesError>(
    client: &Client,
    items: Vec<(TaskCall<In, T, E>, Once)>,
) -> Result<
    BatchSent<TaskRunRef<In, T, E>>,
    BatchSendError<TaskRunRef<In, T, E>, KeyedBatchSendReason, LostReply<RepairBySameCall>>,
> {
    let refs: Vec<(&TaskCall<In, T, E>, Option<&Once>)> = items.iter().map(|(call, key)| (call, Some(key))).collect();
    send_batch_of(client, &refs).await.map_err(|refused| match refused {
        BatchRefused::Reason(reason) => BatchSendError::NotSent(reason),
        BatchRefused::Lost { reply, runs } => {
            BatchSendError::MaybeBatchSent(MaybeBatchSent { runs, reason: same_call_reply(reply) })
        }
        BatchRefused::LostSameCall(_) => lost_run_missing("send_batch_keyed"),
    })
}

/// How a batch was refused.
enum BatchRefused<R, N> {
    Reason(N),
    Lost { reply: LostReply<RepairByRepeat>, runs: Vec<R> },
    LostSameCall(LostReply<RepairBySameCall>),
}

async fn send_batch_of<In: Value, T: Value, E: HorsiesError, N: FromAnyRefusal>(
    client: &Client,
    items: &[(&TaskCall<In, T, E>, Option<&Once>)],
) -> Result<BatchSent<TaskRunRef<In, T, E>>, BatchRefused<TaskRunRef<In, T, E>, N>> {
    let request = match wire::send_task_batch_request(&client.shared.specs, items) {
        Ok(request) => request,
        Err(invalid) => return Err(BatchRefused::Reason(reason_of_invalid(invalid))),
    };
    let name = match items.first() {
        Some((first, _)) => first.task_name(),
        None => crate::link::defect("send_batch".to_owned(), "a batch request was built from no item".to_owned()),
    };
    match client.shared.link.run::<SendTaskBatch>(request).await {
        Ok(answer) => Ok(BatchSent { answers: answer.items.iter().map(|item| sent_of(name, item)).collect() }),
        Err(refusal) => Err(match split::<N>(refusal) {
            Split::Reason(reason) => BatchRefused::Reason(reason),
            Split::Lost { reply, run_ids } => BatchRefused::Lost {
                reply,
                runs: run_ids.iter().map(|id| task_ref_of(name, id)).collect(),
            },
            Split::LostSameCall(reply) => BatchRefused::LostSameCall(reply),
            Split::KeyConflict(_) => unexpected_split("send_batch", "a key conflict"),
        }),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// start, start_keyed, start_batch, start_batch_keyed
// ---------------------------------------------------------------------------------------------------------------------

fn started_of<S: StartCall>(call: &S, outcome: &horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome) -> Started<S::Run> {
    use horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome as Item;
    let (id, already_started) = match outcome {
        Item::Started { workflow_run_id, .. } => (*workflow_run_id, false),
        Item::Replayed { workflow_run_id, .. } => (*workflow_run_id, true),
    };
    Started { run: call.run_of(WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id))), already_started }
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

/// `Client::start`.
pub(crate) async fn start<S: StartCall>(client: &Client, call: S) -> Result<Started<S::Run>, StartError<S::Run>> {
    let request = match wire::start_workflow_request(&client.shared.specs, &call, None, CallName::Start) {
        Ok(request) => request,
        Err(invalid) => return Err(StartError::NotStarted(reason_of_invalid(invalid))),
    };
    match client.shared.link.run::<StartWorkflow>(request).await {
        Ok(answered) => Ok(started_of(&call, &answered.answer.item)),
        Err(refusal) => Err(match split::<StartReason>(refusal) {
            Split::Reason(reason) => StartError::NotStarted(reason),
            Split::Lost { reply, run_ids } => StartError::MaybeStarted(MaybeStarted {
                run: call.run_of(workflow_id_of("start", first_run(&run_ids, "start"))),
                reason: reply,
            }),
            Split::KeyConflict(_) => unexpected_split("start", "a key conflict"),
            Split::LostSameCall(_) => unexpected_split("start", "a lost reply with the same call as its repair"),
        }),
    }
}

/// `Client::start_keyed`.
pub(crate) async fn start_keyed<S: StartCall>(
    client: &Client,
    call: S,
    key: Once,
) -> Result<KeyedStarted<S::Run>, StartError<S::Run, KeyedStartReason, LostReply<RepairBySameCall>>> {
    let request = match wire::start_workflow_request(&client.shared.specs, &call, Some(&key), CallName::Start) {
        Ok(request) => request,
        Err(invalid) => return Err(StartError::NotStarted(reason_of_invalid(invalid))),
    };
    match client.shared.link.run::<StartWorkflow>(request).await {
        Ok(answered) => Ok(KeyedStarted::Started(started_of(&call, &answered.answer.item))),
        Err(refusal) => match split::<KeyedStartReason>(refusal) {
            Split::Reason(reason) => Err(StartError::NotStarted(reason)),
            Split::KeyConflict(existing) => Ok(KeyedStarted::KeyConflict(KeyConflict {
                run: call.run_of(workflow_id_of("start_keyed", &existing)),
            })),
            Split::Lost { reply, run_ids } => Err(StartError::MaybeStarted(MaybeStarted {
                run: call.run_of(workflow_id_of("start_keyed", first_run(&run_ids, "start_keyed"))),
                reason: same_call_reply(reply),
            })),
            Split::LostSameCall(_) => lost_run_missing("start_keyed"),
        },
    }
}

/// `Client::start_batch`.
pub(crate) async fn start_batch<S: StartCall>(
    client: &Client,
    calls: Vec<S>,
) -> Result<BatchStarted<S::Run>, BatchStartError<S::Run>> {
    let items: Vec<(&S, Option<&Once>)> = calls.iter().map(|call| (call, None)).collect();
    start_batch_of(client, &items).await.map_err(|refused| match refused {
        BatchRefused::Reason(reason) => BatchStartError::NotStarted(reason),
        BatchRefused::Lost { reply, runs } => {
            BatchStartError::MaybeBatchStarted(MaybeBatchStarted { runs, reason: reply })
        }
        BatchRefused::LostSameCall(_) => unexpected_split("start_batch", "a lost reply with the same call as its repair"),
    })
}

/// `Client::start_batch_keyed`.
pub(crate) async fn start_batch_keyed<S: StartCall>(
    client: &Client,
    items: Vec<(S, Once)>,
) -> Result<BatchStarted<S::Run>, BatchStartError<S::Run, KeyedBatchStartReason, LostReply<RepairBySameCall>>> {
    let refs: Vec<(&S, Option<&Once>)> = items.iter().map(|(call, key)| (call, Some(key))).collect();
    start_batch_of(client, &refs).await.map_err(|refused| match refused {
        BatchRefused::Reason(reason) => BatchStartError::NotStarted(reason),
        BatchRefused::Lost { reply, runs } => {
            BatchStartError::MaybeBatchStarted(MaybeBatchStarted { runs, reason: same_call_reply(reply) })
        }
        BatchRefused::LostSameCall(_) => lost_run_missing("start_batch_keyed"),
    })
}

async fn start_batch_of<S: StartCall, N: FromAnyRefusal>(
    client: &Client,
    items: &[(&S, Option<&Once>)],
) -> Result<BatchStarted<S::Run>, BatchRefused<S::Run, N>> {
    let request = match wire::start_workflow_batch_request(&client.shared.specs, items) {
        Ok(request) => request,
        Err(invalid) => return Err(BatchRefused::Reason(reason_of_invalid(invalid))),
    };
    let first = match items.first() {
        Some((first, _)) => *first,
        None => crate::link::defect("start_batch".to_owned(), "a batch request was built from no item".to_owned()),
    };
    match client.shared.link.run::<StartWorkflowBatch>(request).await {
        Ok(answered) => Ok(BatchStarted {
            answers: answered.answer.items.iter().map(|item| started_of(first, item)).collect(),
        }),
        Err(refusal) => Err(match split::<N>(refusal) {
            Split::Reason(reason) => BatchRefused::Reason(reason),
            Split::Lost { reply, run_ids } => BatchRefused::Lost {
                reply,
                runs: run_ids.iter().map(|id| first.run_of(workflow_id_of("start_batch", id))).collect(),
            },
            Split::LostSameCall(reply) => BatchRefused::LostSameCall(reply),
            Split::KeyConflict(_) => unexpected_split("start_batch", "a key conflict"),
        }),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// signal, signal_or_start
// ---------------------------------------------------------------------------------------------------------------------

fn signal_delivery_of(delivery: horsies_core::host::SignalDelivery) -> SignalDelivery {
    match delivery {
        horsies_core::host::SignalDelivery::Delivered => SignalDelivery::Delivered,
        horsies_core::host::SignalDelivery::Buffered => SignalDelivery::Buffered,
    }
}

pub(crate) fn signaled_of<R>(answer: horsies_core::host::SignalSendAnswer) -> Signaled<R> {
    use horsies_core::host::SignalSendAnswer as Core;
    let retention = horsies_core::operations::wire::families::sends::values::RetentionWire::Forever;
    match answer {
        Core::Accepted { delivery, buffered, sent, .. } => {
            let delivery = signal_delivery_of(delivery);
            let buffered = matches!(delivery, SignalDelivery::Buffered).then_some(buffered);
            Signaled::of_core(sent, delivery, buffered, retention)
        }
        Core::AlreadyApplied { delivery, buffered, sent, .. } => {
            Signaled::of_core(sent, signal_delivery_of(delivery), buffered, retention)
        }
        Core::Duplicate { sent, .. } => Signaled::of_core(sent, SignalDelivery::Duplicate, None, retention),
    }
}

/// `Client::signal`.
pub(crate) async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: LostReplyRepair>(
    client: &Client,
    run: &W,
    signal: SignalCall<P, R, K>,
) -> Result<Signaled<R>, SignalError<R, SignalReason, LostReply<K>>> {
    let name = run.definition_name();
    let request = match wire::signal_workflow_request(run.id(), name, signal) {
        Ok(request) => request,
        Err(invalid) => return Err(SignalError::NotSignaled(reason_of_invalid(invalid))),
    };
    match client.shared.link.run::<SignalWorkflow>(request).await {
        Ok(answer) => Ok(signaled_of(answer)),
        Err(refusal) => Err(match split::<SignalReason>(refusal) {
            Split::Reason(reason) => SignalError::NotSignaled(reason),
            Split::Lost { reply, .. } => SignalError::MaybeSignaled(MaybeSignaled {
                run: run.id().clone(),
                reason: reply.retyped(),
                reply: std::marker::PhantomData,
            }),
            Split::LostSameCall(reply) => SignalError::MaybeSignaled(MaybeSignaled {
                run: run.id().clone(),
                reason: reply.retyped(),
                reply: std::marker::PhantomData,
            }),
            Split::KeyConflict(_) => unexpected_split("signal", "a key conflict"),
        }),
    }
}

/// `Client::signal_or_start`.
pub(crate) async fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: LostReplyRepair>(
    client: &Client,
    call: S,
    key: Once,
    signal: SignalCall<P, R, K>,
) -> Result<SignaledOrStarted<S::Run, R>, SignalOrStartError<S::Run, R>> {
    let request = match wire::signal_or_start_request(&client.shared.specs, &call, &key, signal) {
        Ok(request) => request,
        Err(invalid) => return Err(SignalOrStartError::NotSignaledOrStarted(reason_of_invalid(invalid))),
    };
    match client.shared.link.run::<SignalOrStartWorkflow>(request).await {
        Ok(answer) => Ok(signal_or_start_of(&call, answer)),
        Err(refusal) => match split::<SignalOrStartReason>(refusal) {
            Split::Reason(reason) => Err(SignalOrStartError::NotSignaledOrStarted(reason)),
            Split::KeyConflict(existing) => Ok(SignaledOrStarted::KeyConflict(KeyConflict {
                run: call.run_of(workflow_id_of("signal_or_start", &existing)),
            })),
            Split::Lost { reply, run_ids } => Err(SignalOrStartError::MaybeSignaledOrStarted(MaybeSignaledOrStarted {
                run: call.run_of(workflow_id_of("signal_or_start", first_run(&run_ids, "signal_or_start"))),
                reason: same_call_reply(reply),
                reply: std::marker::PhantomData,
            })),
            Split::LostSameCall(_) => lost_run_missing("signal_or_start"),
        },
    }
}

fn signal_or_start_of<S: StartCall, R>(call: &S, answer: horsies_core::host::SignalOrStartAnswer) -> SignaledOrStarted<S::Run, R> {
    use horsies_core::host::SignalOrStartAnswer as Core;
    let retention = horsies_core::operations::wire::families::sends::values::RetentionWire::Forever;
    let run_of = |id: uuid::Uuid| call.run_of(WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id)));
    match answer {
        Core::StartedWithSignal { workflow_run_id, delivery, buffered, sent, .. } => {
            let delivery = signal_delivery_of(delivery);
            let buffered = matches!(delivery, SignalDelivery::Buffered).then_some(buffered);
            SignaledOrStarted::StartedWithSignal(StartedWithSignal {
                run: run_of(workflow_run_id),
                sent: Signaled::of_core(sent, delivery, buffered, retention),
            })
        }
        Core::SignaledOpenRun { workflow_run_id, signal, .. } => SignaledOrStarted::SignaledOpenRun(SignaledOpenRun {
            run: run_of(workflow_run_id),
            sent: signaled_of(signal),
        }),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// repeat
// ---------------------------------------------------------------------------------------------------------------------

/// The answer of a repeat, read by the call that was lost.
pub(crate) struct Repeated {
    pub(crate) answer: RepeatedAnswer,
    pub(crate) first_call: FirstCall,
}

/// Runs the stored lost call `text` again through the core.
pub(crate) async fn repeat_text(client: &Client, text: &str) -> Result<Repeated, CoreRefusal> {
    let request = match wire::Args::new().user_value("lost", text.as_bytes()).read::<RepeatRequest>(CallName::Repeat) {
        Ok(request) => request,
        Err(invalid) => crate::link::defect(
            "repeat".to_owned(),
            format!("the text of a lost call does not read: {invalid:?}"),
        ),
    };
    client
        .shared
        .link
        .run::<Repeat>(request)
        .await
        .map(|answer| Repeated { answer: answer.answer, first_call: answer.first_call })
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
    crate::link::defect(call.to_owned(), format!("the repeat of the lost call answered another call: {answer:?}"))
}

/// The reason of a repeat that did not give the answer of the first call.
pub(crate) fn repeat_refusal<N: FromAnyRefusal>(call: &str, refusal: CoreRefusal) -> Result<N, MaybeReason> {
    match any_refusal(refusal) {
        AnyRefusal::LostReplyRepeatable { reply, .. } => Err(MaybeReason::LostReply(reply)),
        AnyRefusal::OutcomeUnknowable(found) => Err(MaybeReason::OutcomeUnknowable(found)),
        AnyRefusal::KeyConflict { .. } | AnyRefusal::LostReplySameCall(_) => {
            unexpected_split(call, "a key conflict or a same-call lost reply")
        }
        other => Ok(from_any(other)),
    }
}

fn first_call_was_committed(first_call: FirstCall) -> bool {
    match first_call {
        FirstCall::Committed => true,
        FirstCall::AppliedByRepeat => false,
    }
}

fn task_id_of_item(call: &str, outcome: &SendItemOutcome) -> RunId {
    let id = match outcome {
        SendItemOutcome::Sent { task_run_id, .. } | SendItemOutcome::Replayed { task_run_id, .. } => *task_run_id,
    };
    let _ = call;
    RunId::Task(TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id)))
}

fn workflow_id_of_item(outcome: &horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome) -> RunId {
    use horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome as Item;
    let id = match outcome {
        Item::Started { workflow_run_id, .. } | Item::Replayed { workflow_run_id, .. } => *workflow_run_id,
    };
    RunId::Workflow(WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id)))
}

fn template_of<'a, R>(runs: &'a [R], call: &str) -> &'a R {
    match runs.first() {
        Some(first) => first,
        None => crate::link::defect(call.to_owned(), "a lost batch names no run".to_owned()),
    }
}

impl<R: RunRef> RepeatOps<Result<Sent<R>, SendError<R, RepeatSendReason, MaybeReason>>> for MaybeSent<R, LostReply> {
    fn repeat_with<'a>(self, client: &'a Client) -> BoxedCall<'a, Result<Sent<R>, SendError<R, RepeatSendReason, MaybeReason>>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_text(client, lost_text_of(&self.reason)).await {
                Ok(Repeated { answer: RepeatedAnswer::TaskSend(sent), first_call }) => Ok(Sent {
                    run: self.run.with_run(&task_id_of_item("repeat", &sent.item)),
                    already_sent: first_call_was_committed(first_call),
                }),
                Ok(Repeated { answer, .. }) => unexpected_repeat("repeat", &answer),
                Err(refusal) => Err(match repeat_refusal::<RepeatSendReason>("repeat", refusal) {
                    Ok(reason) => SendError::NotSent(reason),
                    Err(reason) => SendError::MaybeSent(MaybeSent { run: self.run, reason }),
                }),
            }
        })
    }
}

impl<R: RunRef> RepeatOps<Result<BatchSent<R>, BatchSendError<R, RepeatBatchSendReason, MaybeReason>>> for MaybeBatchSent<R, LostReply> {
    fn repeat_with<'a>(
        self,
        client: &'a Client,
    ) -> BoxedCall<'a, Result<BatchSent<R>, BatchSendError<R, RepeatBatchSendReason, MaybeReason>>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_text(client, lost_text_of(&self.reason)).await {
                Ok(Repeated { answer: RepeatedAnswer::TaskSendBatch(batch), first_call }) => {
                    let template = template_of(&self.runs, "repeat");
                    let committed = first_call_was_committed(first_call);
                    Ok(BatchSent {
                        answers: batch
                            .items
                            .iter()
                            .map(|item| Sent { run: template.with_run(&task_id_of_item("repeat", item)), already_sent: committed })
                            .collect(),
                    })
                }
                Ok(Repeated { answer, .. }) => unexpected_repeat("repeat", &answer),
                Err(refusal) => Err(match repeat_refusal::<RepeatBatchSendReason>("repeat", refusal) {
                    Ok(reason) => BatchSendError::NotSent(reason),
                    Err(reason) => BatchSendError::MaybeBatchSent(MaybeBatchSent { runs: self.runs, reason }),
                }),
            }
        })
    }
}

impl<R: RunRef> RepeatOps<Result<Started<R>, StartError<R, RepeatStartReason, MaybeReason>>> for MaybeStarted<R, LostReply> {
    fn repeat_with<'a>(self, client: &'a Client) -> BoxedCall<'a, Result<Started<R>, StartError<R, RepeatStartReason, MaybeReason>>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_text(client, lost_text_of(&self.reason)).await {
                Ok(Repeated { answer: RepeatedAnswer::WorkflowStart(started), first_call }) => Ok(Started {
                    run: self.run.with_run(&workflow_id_of_item(&started.answer.item)),
                    already_started: first_call_was_committed(first_call),
                }),
                Ok(Repeated { answer, .. }) => unexpected_repeat("repeat", &answer),
                Err(refusal) => Err(match repeat_refusal::<RepeatStartReason>("repeat", refusal) {
                    Ok(reason) => StartError::NotStarted(reason),
                    Err(reason) => StartError::MaybeStarted(MaybeStarted { run: self.run, reason }),
                }),
            }
        })
    }
}

impl<R: RunRef> RepeatOps<Result<BatchStarted<R>, BatchStartError<R, RepeatBatchStartReason, MaybeReason>>> for MaybeBatchStarted<R, LostReply> {
    fn repeat_with<'a>(
        self,
        client: &'a Client,
    ) -> BoxedCall<'a, Result<BatchStarted<R>, BatchStartError<R, RepeatBatchStartReason, MaybeReason>>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_text(client, lost_text_of(&self.reason)).await {
                Ok(Repeated { answer: RepeatedAnswer::WorkflowStartBatch(batch), first_call }) => {
                    let template = template_of(&self.runs, "repeat");
                    let committed = first_call_was_committed(first_call);
                    Ok(BatchStarted {
                        answers: batch
                            .answer
                            .items
                            .iter()
                            .map(|item| Started { run: template.with_run(&workflow_id_of_item(item)), already_started: committed })
                            .collect(),
                    })
                }
                Ok(Repeated { answer, .. }) => unexpected_repeat("repeat", &answer),
                Err(refusal) => Err(match repeat_refusal::<RepeatBatchStartReason>("repeat", refusal) {
                    Ok(reason) => BatchStartError::NotStarted(reason),
                    Err(reason) => BatchStartError::MaybeBatchStarted(MaybeBatchStarted { runs: self.runs, reason }),
                }),
            }
        })
    }
}

impl<R: Send + 'static> RepeatOps<Result<Signaled<R>, SignalError<R, RepeatSignalReason, MaybeReason>>> for MaybeSignaled<R, LostReply> {
    fn repeat_with<'a>(self, client: &'a Client) -> BoxedCall<'a, Result<Signaled<R>, SignalError<R, RepeatSignalReason, MaybeReason>>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_text(client, lost_text_of(&self.reason)).await {
                Ok(Repeated { answer: RepeatedAnswer::Signal(sent), .. }) => Ok(signaled_of(sent)),
                Ok(Repeated { answer, .. }) => unexpected_repeat("repeat", &answer),
                Err(refusal) => Err(match repeat_refusal::<RepeatSignalReason>("repeat", refusal) {
                    Ok(reason) => SignalError::NotSignaled(reason),
                    Err(reason) => SignalError::MaybeSignaled(MaybeSignaled {
                        run: self.run,
                        reason,
                        reply: std::marker::PhantomData,
                    }),
                }),
            }
        })
    }
}

impl<R: RunRef> RepeatOps<Result<Rerun<R>, RerunError<R, R::RepeatRerunReason, MaybeReason>>> for MaybeRerun<R, LostReply> {
    fn repeat_with<'a>(
        self,
        client: &'a Client,
    ) -> BoxedCall<'a, Result<Rerun<R>, RerunError<R, R::RepeatRerunReason, MaybeReason>>>
    where
        Self: 'a,
    {
        Box::pin(repeat_rerun::<R, R::RepeatRerunReason>(client, self))
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// rerun, rerun_keyed
// ---------------------------------------------------------------------------------------------------------------------

/// The new run and the flag of a rerun, from the answer of the core.
pub(crate) enum RerunFacts {
    Task(horsies_core::operations::sends::task_send::TaskRerunAnswer),
    Workflow(horsies_core::operations::sends::workflow_start::WorkflowRerunAnswer),
}

/// The run that a rerun made (or found by its key), and whether the key found a run.
pub(crate) fn rerun_run_of(facts: &RerunFacts) -> (RunId, bool) {
    use horsies_core::operations::sends::task_send::TaskRerunAnswer as Task;
    use horsies_core::operations::sends::workflow_start::WorkflowRerunAnswer as Workflow;
    match facts {
        RerunFacts::Task(Task::Enqueued { new_task_run_id, .. }) => (task_run(*new_task_run_id), false),
        RerunFacts::Task(Task::KeyReplayed { existing_task_run_id, .. }) => (task_run(*existing_task_run_id), true),
        RerunFacts::Task(Task::AlreadyApplied { new_task_run_id, replayed, .. }) => (task_run(*new_task_run_id), *replayed),
        RerunFacts::Task(Task::Refused(refused)) => crate::link::defect(
            "rerun".to_owned(),
            format!("a task rerun answered a refusal inside an Ok answer: {refused:?}"),
        ),
        RerunFacts::Workflow(Workflow::Started { workflow_run_id, .. }) => (workflow_run(*workflow_run_id), false),
        RerunFacts::Workflow(Workflow::KeyReplayed { workflow_run_id, .. }) => (workflow_run(*workflow_run_id), true),
        RerunFacts::Workflow(Workflow::AlreadyApplied { workflow_run_id, replayed }) => {
            (workflow_run(*workflow_run_id), *replayed)
        }
    }
}

fn task_run(id: uuid::Uuid) -> RunId {
    RunId::Task(TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id)))
}

fn workflow_run(id: uuid::Uuid) -> RunId {
    RunId::Workflow(WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id)))
}

/// Runs the rerun of `source` (a task run or a workflow run) through the core.
pub(crate) async fn run_rerun(
    client: &Client,
    source: &RunId,
    key: Option<&Once>,
    reason: &str,
) -> Result<RerunFacts, Result<InvalidCall, CoreRefusal>> {
    use horsies_core::operations::sends::task_send::RerunTaskRun;
    use horsies_core::operations::sends::workflow_start::RerunWorkflowRun;
    match source {
        RunId::Task(id) => {
            let request = wire::rerun_task_request(id, key, reason).map_err(Ok)?;
            match client.shared.link.run::<RerunTaskRun>(request).await {
                Ok(answer) => Ok(RerunFacts::Task(answer)),
                Err(refusal) => Err(Err(refusal)),
            }
        }
        RunId::Workflow(id) => {
            let request = wire::rerun_workflow_request(id, key, reason).map_err(Ok)?;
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
) -> Result<Rerun<R>, RerunError<R, N>> {
    match run_rerun(client, &source.to_run_id(), None, reason).await {
        Ok(facts) => {
            let (id, already_rerun) = rerun_run_of(&facts);
            Ok(Rerun { run: source.with_run(&id), already_rerun })
        }
        Err(Ok(invalid)) => Err(RerunError::NotRerun(reason_of_invalid(invalid))),
        Err(Err(refusal)) => Err(match split::<N>(refusal) {
            Split::Reason(reason) => RerunError::NotRerun(reason),
            Split::Lost { reply, run_ids } => RerunError::MaybeRerun(MaybeRerun {
                run: source.with_run(first_run(&run_ids, "rerun")),
                reason: reply,
            }),
            Split::KeyConflict(_) => unexpected_split("rerun", "a key conflict"),
            Split::LostSameCall(_) => unexpected_split("rerun", "a lost reply with the same call as its repair"),
        }),
    }
}

/// `Client::rerun_keyed` of `source`, whose reasons are `N`.
pub(crate) async fn rerun_keyed<R: RunRef, N: FromAnyRefusal>(
    client: &Client,
    source: &R,
    key: Once,
    reason: &str,
) -> Result<KeyedRerun<R>, RerunError<R, N, LostReply<RepairBySameCall>>> {
    match run_rerun(client, &source.to_run_id(), Some(&key), reason).await {
        Ok(facts) => {
            let (id, already_rerun) = rerun_run_of(&facts);
            Ok(KeyedRerun::Rerun(Rerun { run: source.with_run(&id), already_rerun }))
        }
        Err(Ok(invalid)) => Err(RerunError::NotRerun(reason_of_invalid(invalid))),
        Err(Err(refusal)) => match split::<N>(refusal) {
            Split::Reason(reason) => Err(RerunError::NotRerun(reason)),
            Split::KeyConflict(existing) => Ok(KeyedRerun::KeyConflict(KeyConflict { run: source.with_run(&existing) })),
            Split::Lost { reply, run_ids } => Err(RerunError::MaybeRerun(MaybeRerun {
                run: source.with_run(first_run(&run_ids, "rerun_keyed")),
                reason: same_call_reply(reply),
            })),
            Split::LostSameCall(_) => lost_run_missing("rerun_keyed"),
        },
    }
}

/// The repeat of a lost rerun of `maybe.run`, whose reasons are `N`.
pub(crate) async fn repeat_rerun<R: RunRef, N: FromAnyRefusal>(
    client: &Client,
    maybe: MaybeRerun<R, LostReply>,
) -> Result<Rerun<R>, RerunError<R, N, MaybeReason>> {
    match repeat_text(client, lost_text_of(&maybe.reason)).await {
        Ok(Repeated { answer, first_call }) => {
            let facts = match answer {
                RepeatedAnswer::TaskRerun(answer) => RerunFacts::Task(answer),
                RepeatedAnswer::WorkflowRerun(answer) => RerunFacts::Workflow(answer.answer),
                other => unexpected_repeat("repeat", &other),
            };
            let (id, _) = rerun_run_of(&facts);
            Ok(Rerun { run: maybe.run.with_run(&id), already_rerun: first_call_was_committed(first_call) })
        }
        Err(refusal) => Err(match repeat_refusal::<N>("repeat", refusal) {
            Ok(reason) => RerunError::NotRerun(reason),
            Err(reason) => RerunError::MaybeRerun(MaybeRerun { run: maybe.run, reason }),
        }),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// serve
// ---------------------------------------------------------------------------------------------------------------------

/// Runs the worker of `client` until a stop signal (`SIGINT` or `SIGTERM`) or a drain request.
pub(crate) async fn serve(client: &Client) -> Result<WorkerStopped, ServeReason> {
    let pending = client.shared.host.take_pending_child();
    if let Some(pending) = pending {
        let handlers = client.shared.host.take_notice_handlers();
        crate::child::serve_child(pending, handlers);
    }
    let stop = CancellationToken::new();
    let signals = tokio::spawn(wait_for_stop_signal(stop.clone()));
    let served = crate::link::with_defects(client.shared.link.core().serve(stop)).await;
    signals.abort();
    match served {
        Ok(stopped) => Ok(WorkerStopped {
            cause: match stopped.cause {
                horsies_core::client::WorkerStopCause::StopSignal => WorkerStopCause::StopSignal,
                horsies_core::client::WorkerStopCause::DrainRequest => WorkerStopCause::DrainRequest,
            },
            stopped_at: stopped.stopped_at,
        }),
        Err(refusal) => Err(crate::refusal_map::refusal_of(refusal)),
    }
}

#[cfg(unix)]
async fn wait_for_stop_signal(stop: CancellationToken) {
    use tokio::signal::unix::{signal, SignalKind};
    let (Ok(mut interrupt), Ok(mut terminate)) = (signal(SignalKind::interrupt()), signal(SignalKind::terminate()))
    else {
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
