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
use crate::link::CallRunner;
use crate::outcomes::*;
use crate::reasons::*;
use crate::refusal_map::{AnyRefusal, FromAnyRefusal, any_refusal, from_any};
use crate::registry::CallSpecs;
use crate::run_ops::RepeatOps;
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
    LostSameCall(LostReply<RepairBySameCall>),
}

/// Splits `refusal`. A refusal that the set `N` does not list is a defect of the core.
pub(crate) fn split<N: FromAnyRefusal>(refusal: CoreRefusal) -> Split<N> {
    match any_refusal(refusal) {
        AnyRefusal::KeyConflict { existing } => Split::KeyConflict(existing),
        AnyRefusal::LostReplyRepeatable { reply, lost_call } => Split::Lost {
            reply,
            run_ids: lost_call.run_ids,
        },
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

fn task_ref_of<In: Value, T: Value, E: HorsiesError>(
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

pub(crate) fn task_ref_of_core<In: Value, T: Value, E: HorsiesError>(
    name: &str,
    id: uuid::Uuid,
) -> TaskRunRef<In, T, E> {
    task_ref_of(
        name,
        &RunId::Task(TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(
            id,
        ))),
    )
}

fn sent_of<In: Value, T: Value, E: HorsiesError>(
    name: &str,
    outcome: &SendItemOutcome,
) -> Sent<TaskRunRef<In, T, E>> {
    let (id, already_sent) = match outcome {
        SendItemOutcome::Sent { task_run_id, .. } => (*task_run_id, false),
        SendItemOutcome::Replayed { task_run_id, .. } => (*task_run_id, true),
    };
    Sent {
        run: task_ref_of_core(name, id),
        already_sent,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// send, send_keyed, send_batch, send_batch_keyed
// ---------------------------------------------------------------------------------------------------------------------

/// `Client::send`, `NoWaitApp::send` and the recorded send of a workflow context.
pub(crate) async fn send<In: Value, T: Value, E: HorsiesError>(
    runner: &CallRunner,
    specs: &CallSpecs,
    call: TaskCall<In, T, E>,
) -> SendOutcome<TaskRunRef<In, T, E>> {
    let name = call.task_name();
    let request = match wire::send_task_request(specs, &call, None, CallName::Send) {
        Ok(request) => request,
        Err(invalid) => return SendOutcome::NotSent(reason_of_invalid(invalid)),
    };
    send_result(
        name,
        runner
            .run::<SendTask>(request)
            .await
            .map(|answer| answer.item)
            .map_err(split::<SendReason>),
    )
}

fn first_run<'a>(ids: &'a [RunId], call: &str) -> &'a RunId {
    match ids.first() {
        Some(first) => first,
        None => lost_run_missing(call),
    }
}

/// `Client::send_keyed`, `NoWaitApp::send_keyed` and the recorded keyed send.
pub(crate) async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
    runner: &CallRunner,
    specs: &CallSpecs,
    call: TaskCall<In, T, E>,
    key: Once,
) -> KeyedSendOutcome<TaskRunRef<In, T, E>> {
    let name = call.task_name();
    let request = match wire::send_task_request(specs, &call, Some(&key), CallName::Send) {
        Ok(request) => request,
        Err(invalid) => return KeyedSendOutcome::NotSent(reason_of_invalid(invalid)),
    };
    send_keyed_result(
        name,
        runner
            .run::<SendTask>(request)
            .await
            .map(|answer| answer.item)
            .map_err(split::<KeyedSendReason>),
    )
}

/// `Client::send_batch` and `NoWaitApp::send_batch`.
pub(crate) async fn send_batch<In: Value, T: Value, E: HorsiesError>(
    runner: &CallRunner,
    specs: &CallSpecs,
    calls: Vec<TaskCall<In, T, E>>,
) -> BatchSendOutcome<TaskRunRef<In, T, E>> {
    let items: Vec<(&TaskCall<In, T, E>, Option<&Once>)> =
        calls.iter().map(|call| (call, None)).collect();
    batch_send_outcome(send_batch_of(runner, specs, &items).await)
}

/// `Client::send_batch_keyed` and `NoWaitApp::send_batch_keyed`.
pub(crate) async fn send_batch_keyed<In: Value, T: Value, E: HorsiesError>(
    runner: &CallRunner,
    specs: &CallSpecs,
    items: Vec<(TaskCall<In, T, E>, Once)>,
) -> BatchSendOutcome<TaskRunRef<In, T, E>, KeyedBatchSendReason, LostReply<RepairBySameCall>> {
    let refs: Vec<(&TaskCall<In, T, E>, Option<&Once>)> =
        items.iter().map(|(call, key)| (call, Some(key))).collect();
    batch_send_keyed_outcome(send_batch_of(runner, specs, &refs).await)
}

/// How a batch was refused.
enum BatchRefused<R, N> {
    Reason(N),
    Lost {
        reply: LostReply<RepairByRepeat>,
        runs: Vec<R>,
    },
    LostSameCall(LostReply<RepairBySameCall>),
}

async fn send_batch_of<In: Value, T: Value, E: HorsiesError, N: FromAnyRefusal>(
    runner: &CallRunner,
    specs: &CallSpecs,
    items: &[(&TaskCall<In, T, E>, Option<&Once>)],
) -> Result<BatchSent<TaskRunRef<In, T, E>>, BatchRefused<TaskRunRef<In, T, E>, N>> {
    let request = match wire::send_task_batch_request(specs, items) {
        Ok(request) => request,
        Err(invalid) => return Err(BatchRefused::Reason(reason_of_invalid(invalid))),
    };
    let name = match items.first() {
        Some((first, _)) => first.task_name(),
        None => crate::link::defect(
            "send_batch".to_owned(),
            "a batch request was built from no item".to_owned(),
        ),
    };
    match runner.run::<SendTaskBatch>(request).await {
        Ok(answer) => Ok(BatchSent {
            answers: answer
                .items
                .iter()
                .map(|item| sent_of(name, item))
                .collect(),
        }),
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

fn started_of<S: StartCall>(
    call: &S,
    outcome: &horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome,
) -> Started<S::Run> {
    use horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome as Item;
    let (id, already_started) = match outcome {
        Item::Started {
            workflow_run_id, ..
        } => (*workflow_run_id, false),
        Item::Replayed {
            workflow_run_id, ..
        } => (*workflow_run_id, true),
    };
    Started {
        run: call.run_of(WorkflowRunId::of_core(
            horsies_core::refusal::WorkflowRunId::new(id),
        )),
        already_started,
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
pub(crate) async fn start<S: StartCall>(
    runner: &CallRunner,
    specs: &CallSpecs,
    call: S,
) -> StartOutcome<S::Run> {
    let request = match wire::start_workflow_request(specs, &call, None, CallName::Start) {
        Ok(request) => request,
        Err(invalid) => return StartOutcome::NotStarted(reason_of_invalid(invalid)),
    };
    start_result(
        &call,
        runner
            .run::<StartWorkflow>(request)
            .await
            .map(|answered| answered.answer.item)
            .map_err(split::<StartReason>),
    )
}

/// `Client::start_keyed`, `NoWaitApp::start_keyed` and the recorded keyed start.
pub(crate) async fn start_keyed<S: StartCall>(
    runner: &CallRunner,
    specs: &CallSpecs,
    call: S,
    key: Once,
) -> KeyedStartOutcome<S::Run> {
    let request = match wire::start_workflow_request(specs, &call, Some(&key), CallName::Start) {
        Ok(request) => request,
        Err(invalid) => return KeyedStartOutcome::NotStarted(reason_of_invalid(invalid)),
    };
    start_keyed_result(
        &call,
        runner
            .run::<StartWorkflow>(request)
            .await
            .map(|answered| answered.answer.item)
            .map_err(split::<KeyedStartReason>),
    )
}

/// `Client::start_batch` and `NoWaitApp::start_batch`.
pub(crate) async fn start_batch<S: StartCall>(
    runner: &CallRunner,
    specs: &CallSpecs,
    calls: Vec<S>,
) -> BatchStartOutcome<S::Run> {
    let items: Vec<(&S, Option<&Once>)> = calls.iter().map(|call| (call, None)).collect();
    batch_start_outcome(start_batch_of(runner, specs, &items).await)
}

/// `Client::start_batch_keyed` and `NoWaitApp::start_batch_keyed`.
pub(crate) async fn start_batch_keyed<S: StartCall>(
    runner: &CallRunner,
    specs: &CallSpecs,
    items: Vec<(S, Once)>,
) -> BatchStartOutcome<S::Run, KeyedBatchStartReason, LostReply<RepairBySameCall>> {
    let refs: Vec<(&S, Option<&Once>)> =
        items.iter().map(|(call, key)| (call, Some(key))).collect();
    batch_start_keyed_outcome(start_batch_of(runner, specs, &refs).await)
}

async fn start_batch_of<S: StartCall, N: FromAnyRefusal>(
    runner: &CallRunner,
    specs: &CallSpecs,
    items: &[(&S, Option<&Once>)],
) -> Result<BatchStarted<S::Run>, BatchRefused<S::Run, N>> {
    let request = match wire::start_workflow_batch_request(specs, items) {
        Ok(request) => request,
        Err(invalid) => return Err(BatchRefused::Reason(reason_of_invalid(invalid))),
    };
    let first = match items.first() {
        Some((first, _)) => *first,
        None => crate::link::defect(
            "start_batch".to_owned(),
            "a batch request was built from no item".to_owned(),
        ),
    };
    match runner.run::<StartWorkflowBatch>(request).await {
        Ok(answered) => Ok(BatchStarted {
            answers: answered
                .answer
                .items
                .iter()
                .map(|item| started_of(first, item))
                .collect(),
        }),
        Err(refusal) => Err(match split::<N>(refusal) {
            Split::Reason(reason) => BatchRefused::Reason(reason),
            Split::Lost { reply, run_ids } => BatchRefused::Lost {
                reply,
                runs: run_ids
                    .iter()
                    .map(|id| first.run_of(workflow_id_of("start_batch", id)))
                    .collect(),
            },
            Split::LostSameCall(reply) => BatchRefused::LostSameCall(reply),
            Split::KeyConflict(_) => unexpected_split("start_batch", "a key conflict"),
        }),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// signal, signal_or_start
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) fn signal_delivery_of(delivery: horsies_core::host::SignalDelivery) -> SignalDelivery {
    match delivery {
        horsies_core::host::SignalDelivery::Delivered => SignalDelivery::Delivered,
        horsies_core::host::SignalDelivery::Buffered => SignalDelivery::Buffered,
    }
}

pub(crate) fn signaled_of<R>(answer: horsies_core::host::SignalSendAnswer) -> Signaled<R> {
    signaled_with_retention(
        answer,
        horsies_core::operations::wire::families::sends::values::RetentionWire::Forever,
    )
}

/// The answer of a signal send, with the retention of the receiving run (a reply wait names its leaves by it).
pub(crate) fn signaled_with_retention<R>(
    answer: horsies_core::host::SignalSendAnswer,
    retention: horsies_core::operations::wire::families::sends::values::RetentionWire,
) -> Signaled<R> {
    use horsies_core::host::SignalSendAnswer as Core;
    match answer {
        Core::Accepted {
            delivery,
            buffered,
            sent,
            ..
        } => {
            let delivery = signal_delivery_of(delivery);
            let buffered = matches!(delivery, SignalDelivery::Buffered).then_some(buffered);
            Signaled::of_core(sent, delivery, buffered, retention)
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
pub(crate) async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: LostReplyRepair>(
    runner: &CallRunner,
    run: &W,
    signal: SignalCall<P, R, K>,
) -> SignalOutcome<R, SignalReason, LostReply<K>> {
    let name = run.definition_name();
    let request = match wire::signal_workflow_request(run.id(), name, signal) {
        Ok(request) => request,
        Err(invalid) => return SignalOutcome::NotSignaled(reason_of_invalid(invalid)),
    };
    signal_result(
        run,
        runner
            .run::<SignalWorkflow>(request)
            .await
            .map_err(split::<SignalReason>),
    )
}

/// `Client::signal_or_start`, `NoWaitApp::signal_or_start` and the recorded call of a workflow context.
pub(crate) async fn signal_or_start<
    S: StartCall,
    P: Value,
    R: Send + 'static,
    K: LostReplyRepair,
>(
    runner: &CallRunner,
    specs: &CallSpecs,
    call: S,
    key: Once,
    signal: SignalCall<P, R, K>,
) -> SignalOrStartOutcome<S::Run, R> {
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
            .map_err(split::<SignalOrStartReason>),
    )
}

fn signal_or_start_of<S: StartCall, R>(
    call: &S,
    answer: horsies_core::host::SignalOrStartAnswer,
) -> SignaledOrStarted<S::Run, R> {
    use horsies_core::host::SignalOrStartAnswer as Core;
    let retention = horsies_core::operations::wire::families::sends::values::RetentionWire::Forever;
    let run_of = |id: uuid::Uuid| {
        call.run_of(WorkflowRunId::of_core(
            horsies_core::refusal::WorkflowRunId::new(id),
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
            let buffered = matches!(delivery, SignalDelivery::Buffered).then_some(buffered);
            SignaledOrStarted::StartedWithSignal(StartedWithSignal {
                run: run_of(workflow_run_id),
                sent: Signaled::of_core(sent, delivery, buffered, retention),
            })
        }
        Core::SignaledOpenRun {
            workflow_run_id,
            signal,
            ..
        } => SignaledOrStarted::SignaledOpenRun(SignaledOpenRun {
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
pub(crate) fn send_result<In: Value, T: Value, E: HorsiesError>(
    name: &str,
    raw: Result<SendItemOutcome, Split<SendReason>>,
) -> SendOutcome<TaskRunRef<In, T, E>> {
    match raw {
        Ok(item) => SendOutcome::Sent(sent_of(name, &item)),
        Err(split) => match split {
            Split::Reason(reason) => SendOutcome::NotSent(reason),
            Split::Lost { reply, run_ids } => SendOutcome::MaybeSent(MaybeSent {
                run: task_ref_of(name, first_run(&run_ids, "send")),
                reason: reply,
            }),
            Split::KeyConflict(_) => unexpected_split("send", "a key conflict"),
            Split::LostSameCall(_) => {
                unexpected_split("send", "a lost reply with the same call as its repair")
            }
        },
    }
}

/// Send, keyed: the answer of the core, or its refusal, as the outcome of `send_keyed`.
pub(crate) fn send_keyed_result<In: Value, T: Value, E: HorsiesError>(
    name: &str,
    raw: Result<SendItemOutcome, Split<KeyedSendReason>>,
) -> KeyedSendOutcome<TaskRunRef<In, T, E>> {
    match raw {
        Ok(item) => KeyedSendOutcome::Sent(sent_of(name, &item)),
        Err(split) => match split {
            Split::Reason(reason) => KeyedSendOutcome::NotSent(reason),
            Split::KeyConflict(existing) => KeyedSendOutcome::KeyConflict(KeyConflict {
                run: task_ref_of(name, &existing),
            }),
            Split::Lost { reply, run_ids } => KeyedSendOutcome::MaybeSent(MaybeSent {
                run: task_ref_of(name, first_run(&run_ids, "send_keyed")),
                reason: same_call_reply(reply),
            }),
            Split::LostSameCall(_) => lost_run_missing("send_keyed"),
        },
    }
}

/// Send batch: the answer of the core, or how its refusal is placed.
fn batch_send_outcome<R: RunRef>(
    raw: Result<BatchSent<R>, BatchRefused<R, BatchSendReason>>,
) -> BatchSendOutcome<R> {
    match raw {
        Ok(sent) => BatchSendOutcome::BatchSent(sent),
        Err(BatchRefused::Reason(reason)) => BatchSendOutcome::NotSent(reason),
        Err(BatchRefused::Lost { reply, runs }) => {
            BatchSendOutcome::MaybeBatchSent(MaybeBatchSent {
                runs,
                reason: reply,
            })
        }
        Err(BatchRefused::LostSameCall(_)) => unexpected_split(
            "send_batch",
            "a lost reply with the same call as its repair",
        ),
    }
}

/// Send batch, keyed: the answer of the core, or how its refusal is placed.
fn batch_send_keyed_outcome<R: RunRef>(
    raw: Result<BatchSent<R>, BatchRefused<R, KeyedBatchSendReason>>,
) -> BatchSendOutcome<R, KeyedBatchSendReason, LostReply<RepairBySameCall>> {
    match raw {
        Ok(sent) => BatchSendOutcome::BatchSent(sent),
        Err(BatchRefused::Reason(reason)) => BatchSendOutcome::NotSent(reason),
        Err(BatchRefused::Lost { reply, runs }) => {
            BatchSendOutcome::MaybeBatchSent(MaybeBatchSent {
                runs,
                reason: same_call_reply(reply),
            })
        }
        Err(BatchRefused::LostSameCall(_)) => lost_run_missing("send_batch_keyed"),
    }
}

/// Start: the answer of the core, or its refusal, as the outcome of `start`.
pub(crate) fn start_result<S: StartCall>(
    call: &S,
    raw: Result<
        horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome,
        Split<StartReason>,
    >,
) -> StartOutcome<S::Run> {
    match raw {
        Ok(item) => StartOutcome::Started(started_of(call, &item)),
        Err(split) => match split {
            Split::Reason(reason) => StartOutcome::NotStarted(reason),
            Split::Lost { reply, run_ids } => StartOutcome::MaybeStarted(MaybeStarted {
                run: call.run_of(workflow_id_of("start", first_run(&run_ids, "start"))),
                reason: reply,
            }),
            Split::KeyConflict(_) => unexpected_split("start", "a key conflict"),
            Split::LostSameCall(_) => {
                unexpected_split("start", "a lost reply with the same call as its repair")
            }
        },
    }
}

/// Start, keyed: the answer of the core, or its refusal, as the outcome of `start_keyed`.
pub(crate) fn start_keyed_result<S: StartCall>(
    call: &S,
    raw: Result<
        horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome,
        Split<KeyedStartReason>,
    >,
) -> KeyedStartOutcome<S::Run> {
    match raw {
        Ok(item) => KeyedStartOutcome::Started(started_of(call, &item)),
        Err(split) => match split {
            Split::Reason(reason) => KeyedStartOutcome::NotStarted(reason),
            Split::KeyConflict(existing) => KeyedStartOutcome::KeyConflict(KeyConflict {
                run: call.run_of(workflow_id_of("start_keyed", &existing)),
            }),
            Split::Lost { reply, run_ids } => KeyedStartOutcome::MaybeStarted(MaybeStarted {
                run: call.run_of(workflow_id_of(
                    "start_keyed",
                    first_run(&run_ids, "start_keyed"),
                )),
                reason: same_call_reply(reply),
            }),
            Split::LostSameCall(_) => lost_run_missing("start_keyed"),
        },
    }
}

/// Start batch: the answer of the core, or how its refusal is placed.
fn batch_start_outcome<R: RunRef>(
    raw: Result<BatchStarted<R>, BatchRefused<R, BatchStartReason>>,
) -> BatchStartOutcome<R> {
    match raw {
        Ok(started) => BatchStartOutcome::BatchStarted(started),
        Err(BatchRefused::Reason(reason)) => BatchStartOutcome::NotStarted(reason),
        Err(BatchRefused::Lost { reply, runs }) => {
            BatchStartOutcome::MaybeBatchStarted(MaybeBatchStarted {
                runs,
                reason: reply,
            })
        }
        Err(BatchRefused::LostSameCall(_)) => unexpected_split(
            "start_batch",
            "a lost reply with the same call as its repair",
        ),
    }
}

/// Start batch, keyed: the answer of the core, or how its refusal is placed.
fn batch_start_keyed_outcome<R: RunRef>(
    raw: Result<BatchStarted<R>, BatchRefused<R, KeyedBatchStartReason>>,
) -> BatchStartOutcome<R, KeyedBatchStartReason, LostReply<RepairBySameCall>> {
    match raw {
        Ok(started) => BatchStartOutcome::BatchStarted(started),
        Err(BatchRefused::Reason(reason)) => BatchStartOutcome::NotStarted(reason),
        Err(BatchRefused::Lost { reply, runs }) => {
            BatchStartOutcome::MaybeBatchStarted(MaybeBatchStarted {
                runs,
                reason: same_call_reply(reply),
            })
        }
        Err(BatchRefused::LostSameCall(_)) => lost_run_missing("start_batch_keyed"),
    }
}

/// Signal: the answer of the core, or its refusal, as the outcome of `signal`.
pub(crate) fn signal_result<W: WorkflowRef, R: Send + 'static, K: LostReplyRepair>(
    run: &W,
    raw: Result<horsies_core::host::SignalSendAnswer, Split<SignalReason>>,
) -> SignalOutcome<R, SignalReason, LostReply<K>> {
    match raw {
        Ok(answer) => SignalOutcome::Signaled(signaled_of(answer)),
        Err(split) => match split {
            Split::Reason(reason) => SignalOutcome::NotSignaled(reason),
            Split::Lost { reply, .. } => SignalOutcome::MaybeSignaled(MaybeSignaled {
                run: run.id().clone(),
                reason: reply.retyped(),
                reply: std::marker::PhantomData,
            }),
            Split::LostSameCall(reply) => SignalOutcome::MaybeSignaled(MaybeSignaled {
                run: run.id().clone(),
                reason: reply.retyped(),
                reply: std::marker::PhantomData,
            }),
            Split::KeyConflict(_) => unexpected_split("signal", "a key conflict"),
        },
    }
}

/// Signal or start: the answer of the core, or its refusal, as the outcome of `signal_or_start`.
pub(crate) fn signal_or_start_result<S: StartCall, R>(
    call: &S,
    raw: Result<horsies_core::host::SignalOrStartAnswer, Split<SignalOrStartReason>>,
) -> SignalOrStartOutcome<S::Run, R> {
    match raw {
        Ok(answer) => match signal_or_start_of(call, answer) {
            SignaledOrStarted::SignaledOpenRun(signaled) => {
                SignalOrStartOutcome::SignaledOpenRun(signaled)
            }
            SignaledOrStarted::StartedWithSignal(started) => {
                SignalOrStartOutcome::StartedWithSignal(started)
            }
            SignaledOrStarted::KeyConflict(conflict) => SignalOrStartOutcome::KeyConflict(conflict),
        },
        Err(split) => match split {
            Split::Reason(reason) => SignalOrStartOutcome::NotSignaledOrStarted(reason),
            Split::KeyConflict(existing) => SignalOrStartOutcome::KeyConflict(KeyConflict {
                run: call.run_of(workflow_id_of("signal_or_start", &existing)),
            }),
            Split::Lost { reply, run_ids } => {
                SignalOrStartOutcome::MaybeSignaledOrStarted(MaybeSignaledOrStarted {
                    run: call.run_of(workflow_id_of(
                        "signal_or_start",
                        first_run(&run_ids, "signal_or_start"),
                    )),
                    reason: same_call_reply(reply),
                    reply: std::marker::PhantomData,
                })
            }
            Split::LostSameCall(_) => lost_run_missing("signal_or_start"),
        },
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
pub(crate) async fn repeat_text(runner: &CallRunner, text: &str) -> Result<Repeated, CoreRefusal> {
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
    runner.run::<Repeat>(request).await.map(|answer| Repeated {
        answer: answer.answer,
        first_call: answer.first_call,
    })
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
        SendItemOutcome::Sent { task_run_id, .. }
        | SendItemOutcome::Replayed { task_run_id, .. } => *task_run_id,
    };
    let _ = call;
    RunId::Task(TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(
        id,
    )))
}

fn workflow_id_of_item(
    outcome: &horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome,
) -> RunId {
    use horsies_core::operations::sends::workflow_start::StartWorkflowItemOutcome as Item;
    let id = match outcome {
        Item::Started {
            workflow_run_id, ..
        }
        | Item::Replayed {
            workflow_run_id, ..
        } => *workflow_run_id,
    };
    RunId::Workflow(WorkflowRunId::of_core(
        horsies_core::refusal::WorkflowRunId::new(id),
    ))
}

fn template_of<'a, R>(runs: &'a [R], call: &str) -> &'a R {
    match runs.first() {
        Some(first) => first,
        None => crate::link::defect(call.to_owned(), "a lost batch names no run".to_owned()),
    }
}

/// The repeat of a lost send (`Client::repeat`, `NoWaitApp::repeat`, the recorded repeat).
pub(crate) async fn repeat_sent<R: RunRef>(
    runner: &CallRunner,
    maybe: MaybeSent<R, LostReply>,
) -> SendOutcome<R, RepeatSendReason, MaybeReason> {
    match repeat_text(runner, lost_text_of(&maybe.reason)).await {
        Ok(Repeated {
            answer: RepeatedAnswer::TaskSend(sent),
            first_call,
        }) => SendOutcome::Sent(Sent {
            run: maybe.run.with_run(&task_id_of_item("repeat", &sent.item)),
            already_sent: first_call_was_committed(first_call),
        }),
        Ok(Repeated { answer, .. }) => unexpected_repeat("repeat", &answer),
        Err(refusal) => match repeat_refusal::<RepeatSendReason>("repeat", refusal) {
            Ok(reason) => SendOutcome::NotSent(reason),
            Err(reason) => SendOutcome::MaybeSent(MaybeSent {
                run: maybe.run,
                reason,
            }),
        },
    }
}

impl<R: RunRef> RepeatOps<SendOutcome<R, RepeatSendReason, MaybeReason>>
    for MaybeSent<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, SendOutcome<R, RepeatSendReason, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move { repeat_sent(runner, self).await })
    }
}

impl<R: RunRef> RepeatOps<BatchSendOutcome<R, RepeatBatchSendReason, MaybeReason>>
    for MaybeBatchSent<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, BatchSendOutcome<R, RepeatBatchSendReason, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_text(runner, lost_text_of(&self.reason)).await {
                Ok(Repeated {
                    answer: RepeatedAnswer::TaskSendBatch(batch),
                    first_call,
                }) => {
                    let template = template_of(&self.runs, "repeat");
                    let committed = first_call_was_committed(first_call);
                    BatchSendOutcome::BatchSent(BatchSent {
                        answers: batch
                            .items
                            .iter()
                            .map(|item| Sent {
                                run: template.with_run(&task_id_of_item("repeat", item)),
                                already_sent: committed,
                            })
                            .collect(),
                    })
                }
                Ok(Repeated { answer, .. }) => unexpected_repeat("repeat", &answer),
                Err(refusal) => match repeat_refusal::<RepeatBatchSendReason>("repeat", refusal) {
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
pub(crate) async fn repeat_started<R: RunRef>(
    runner: &CallRunner,
    maybe: MaybeStarted<R, LostReply>,
) -> StartOutcome<R, RepeatStartReason, MaybeReason> {
    match repeat_text(runner, lost_text_of(&maybe.reason)).await {
        Ok(Repeated {
            answer: RepeatedAnswer::WorkflowStart(started),
            first_call,
        }) => StartOutcome::Started(Started {
            run: maybe
                .run
                .with_run(&workflow_id_of_item(&started.answer.item)),
            already_started: first_call_was_committed(first_call),
        }),
        Ok(Repeated { answer, .. }) => unexpected_repeat("repeat", &answer),
        Err(refusal) => match repeat_refusal::<RepeatStartReason>("repeat", refusal) {
            Ok(reason) => StartOutcome::NotStarted(reason),
            Err(reason) => StartOutcome::MaybeStarted(MaybeStarted {
                run: maybe.run,
                reason,
            }),
        },
    }
}

impl<R: RunRef> RepeatOps<StartOutcome<R, RepeatStartReason, MaybeReason>>
    for MaybeStarted<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, StartOutcome<R, RepeatStartReason, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move { repeat_started(runner, self).await })
    }
}

impl<R: RunRef> RepeatOps<BatchStartOutcome<R, RepeatBatchStartReason, MaybeReason>>
    for MaybeBatchStarted<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, BatchStartOutcome<R, RepeatBatchStartReason, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            match repeat_text(runner, lost_text_of(&self.reason)).await {
                Ok(Repeated {
                    answer: RepeatedAnswer::WorkflowStartBatch(batch),
                    first_call,
                }) => {
                    let template = template_of(&self.runs, "repeat");
                    let committed = first_call_was_committed(first_call);
                    BatchStartOutcome::BatchStarted(BatchStarted {
                        answers: batch
                            .answer
                            .items
                            .iter()
                            .map(|item| Started {
                                run: template.with_run(&workflow_id_of_item(item)),
                                already_started: committed,
                            })
                            .collect(),
                    })
                }
                Ok(Repeated { answer, .. }) => unexpected_repeat("repeat", &answer),
                Err(refusal) => match repeat_refusal::<RepeatBatchStartReason>("repeat", refusal) {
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
pub(crate) async fn repeat_signaled<R: Send + 'static>(
    runner: &CallRunner,
    maybe: MaybeSignaled<R, LostReply>,
) -> SignalOutcome<R, RepeatSignalReason, MaybeReason> {
    match repeat_text(runner, lost_text_of(&maybe.reason)).await {
        Ok(Repeated {
            answer: RepeatedAnswer::Signal(sent),
            ..
        }) => SignalOutcome::Signaled(signaled_of(sent)),
        Ok(Repeated { answer, .. }) => unexpected_repeat("repeat", &answer),
        Err(refusal) => match repeat_refusal::<RepeatSignalReason>("repeat", refusal) {
            Ok(reason) => SignalOutcome::NotSignaled(reason),
            Err(reason) => SignalOutcome::MaybeSignaled(MaybeSignaled {
                run: maybe.run,
                reason,
                reply: std::marker::PhantomData,
            }),
        },
    }
}

impl<R: Send + 'static> RepeatOps<SignalOutcome<R, RepeatSignalReason, MaybeReason>>
    for MaybeSignaled<R, LostReply>
{
    fn repeat_with<'a>(
        self,
        runner: &'a CallRunner,
    ) -> BoxedCall<'a, SignalOutcome<R, RepeatSignalReason, MaybeReason>>
    where
        Self: 'a,
    {
        Box::pin(async move { repeat_signaled(runner, self).await })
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
    RunId::Task(TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(
        id,
    )))
}

fn workflow_run(id: uuid::Uuid) -> RunId {
    RunId::Workflow(WorkflowRunId::of_core(
        horsies_core::refusal::WorkflowRunId::new(id),
    ))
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
) -> RerunOutcome<R, N> {
    match run_rerun(client, &source.to_run_id(), None, reason).await {
        Ok(facts) => {
            let (id, already_rerun) = rerun_run_of(&facts);
            RerunOutcome::Rerun(Rerun {
                run: source.with_run(&id),
                already_rerun,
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
            Split::LostSameCall(_) => {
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
    match run_rerun(client, &source.to_run_id(), Some(&key), reason).await {
        Ok(facts) => {
            let (id, already_rerun) = rerun_run_of(&facts);
            KeyedRerunOutcome::Rerun(Rerun {
                run: source.with_run(&id),
                already_rerun,
            })
        }
        Err(Ok(invalid)) => KeyedRerunOutcome::NotRerun(reason_of_invalid(invalid)),
        Err(Err(refusal)) => match split::<N>(refusal) {
            Split::Reason(reason) => KeyedRerunOutcome::NotRerun(reason),
            Split::KeyConflict(existing) => KeyedRerunOutcome::KeyConflict(KeyConflict {
                run: source.with_run(&existing),
            }),
            Split::Lost { reply, run_ids } => KeyedRerunOutcome::MaybeRerun(MaybeRerun {
                run: source.with_run(first_run(&run_ids, "rerun_keyed")),
                reason: same_call_reply(reply),
            }),
            Split::LostSameCall(_) => lost_run_missing("rerun_keyed"),
        },
    }
}

/// The repeat of a lost rerun of `maybe.run`, whose reasons are `N`.
pub(crate) async fn repeat_rerun<R: RunRef, N: FromAnyRefusal>(
    runner: &CallRunner,
    maybe: MaybeRerun<R, LostReply>,
) -> RerunOutcome<R, N, MaybeReason> {
    match repeat_text(runner, lost_text_of(&maybe.reason)).await {
        Ok(Repeated { answer, first_call }) => {
            let facts = match answer {
                RepeatedAnswer::TaskRerun(answer) => RerunFacts::Task(answer),
                RepeatedAnswer::WorkflowRerun(answer) => RerunFacts::Workflow(answer.answer),
                other => unexpected_repeat("repeat", &other),
            };
            let (id, _) = rerun_run_of(&facts);
            RerunOutcome::Rerun(Rerun {
                run: maybe.run.with_run(&id),
                already_rerun: first_call_was_committed(first_call),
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
                horsies_core::client::WorkerStopCause::DrainRequest => {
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
        RunId::Task(TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(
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
            .downcast::<crate::HorsiesDefect>()
            .expect("a HorsiesDefect")
            .cause
    }

    #[test]
    fn a_key_conflict_of_a_keyed_send_is_the_key_conflict_outcome_with_the_run_of_the_other_call() {
        let answer = send_keyed_result::<EncodedValue, EncodedValue, crate::definitions::NoError>(
            "charge",
            Err(Split::KeyConflict(run_id(7))),
        );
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
        let answer = send_result::<EncodedValue, EncodedValue, crate::definitions::NoError>(
            "charge",
            Err(Split::Reason(reason)),
        );
        match answer {
            SendOutcome::NotSent(reason) => assert_eq!(reason.code(), code),
            other => panic!("a reason of the call goes to NotSent, got {other:?}"),
        }
    }

    #[test]
    fn a_key_conflict_for_a_send_without_key_is_a_defect_of_the_core_that_names_the_call() {
        let cause = defect_cause(|| {
            let _ = send_result::<EncodedValue, EncodedValue, crate::definitions::NoError>(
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
        match send_keyed_result::<EncodedValue, EncodedValue, crate::definitions::NoError>(
            "charge",
            Err(split),
        ) {
            KeyedSendOutcome::MaybeSent(maybe) => {
                assert_eq!(maybe.reason.retry(), RetryCondition::SameCallAgain);
                assert_eq!(maybe.run.id().to_string(), run_id_text(9));
            }
            other => panic!("a lost reply of a keyed send is MaybeSent, got {other:?}"),
        }
    }

    #[test]
    fn a_malformed_pattern_refusal_is_the_invalid_call_of_schedule_create_and_change() {
        let invalid = crate::wire::invalid_call(
            CallName::CreateSchedule,
            InvalidCallCode::TextFormMalformed,
            "pattern",
            "invalid schedule pattern: interval must be at least 1 second",
        );
        match reason_of_invalid::<ScheduleCreateReason>(invalid) {
            ScheduleCreateReason::InvalidCall(reason) => {
                assert_eq!(reason.code, ScheduleCreateInvalid::TextFormMalformed);
                assert_eq!(reason.field, "pattern");
                assert_eq!(
                    reason.code.text(),
                    "TEXT_FORM_MALFORMED",
                    "the code text of the refusal"
                );
            }
            other => panic!("a malformed pattern is an InvalidCall, got {other:?}"),
        }
        let invalid = crate::wire::invalid_call(
            CallName::ChangeSchedule,
            InvalidCallCode::TextFormMalformed,
            "pattern",
            "invalid schedule pattern: interval must be at least 1 second",
        );
        match reason_of_invalid::<ScheduleChangeReason>(invalid) {
            ScheduleChangeReason::InvalidCall(reason) => {
                assert_eq!(reason.code, ScheduleChangeInvalid::TextFormMalformed);
                assert_eq!(reason.field, "pattern");
            }
            other => panic!("a malformed pattern is an InvalidCall, got {other:?}"),
        }
    }

    #[test]
    fn the_lost_reply_of_a_send_without_key_is_repaired_only_by_repeat() {
        let split = Split::Lost {
            reply: lost_reply(RetryCondition::OnlyAsRepeat),
            run_ids: vec![run_id(9)],
        };
        match send_result::<EncodedValue, EncodedValue, crate::definitions::NoError>(
            "charge",
            Err(split),
        ) {
            SendOutcome::MaybeSent(maybe) => {
                assert_eq!(maybe.reason.retry(), RetryCondition::OnlyAsRepeat);
            }
            other => panic!("a lost reply of a send is MaybeSent, got {other:?}"),
        }
    }
}
