//! The calls of a caller transaction and of an outbox transaction: each runs the caller operation of the core on the
//! route of its transaction and gives the parts of the v10 answer (the run, or the text of the held call).
//! The wrappers of the two transaction types in `client.rs` build the answers from these parts.

use perennial_core::operations::caller::signals::{
    SignalInCallerAnswer, SignalOrStartWorkflowInCaller, SignalWorkflowInCaller,
};
use perennial_core::operations::caller::task_send::{
    CallerBatchAnswer, CallerRerunAnswer, CallerSendAnswer, RerunTaskRunInCaller,
    SendTaskBatchInCaller, SendTaskInCaller,
};
use perennial_core::operations::caller::workflow_start::{
    CallerStartAnswer, CallerStartBatchAnswer, HeldCallAnswer, RerunWorkflowRunInCaller,
    StartWorkflowBatchInCaller, StartWorkflowInCaller,
};
use perennial_core::operations::caller::{
    CallerBatchOutcome, CallerRerunOutcome, CallerSendOutcome, CallerWorkflowRerunOutcome,
    DeferredCallRecord,
};
use perennial_core::operations::wire::families::caller::InCaller;
use perennial_core::operations::wire::families::caller::database::CallerDatabaseWire;

use crate::calls::reason_of_invalid;
use crate::client::CallerConnection;
use crate::definitions::{Once, PerennialError, SignalCall, StartCall, TaskCall, Value};
use crate::reasons::CallName;
use crate::reasons::RunId;
use crate::refusal_map::{AnyRefusal, FromAnyRefusal, from_any, refusal_of};
use crate::runs::{RunRef, TaskRunId, TaskRunRef, WorkflowRef, WorkflowRunId};
use crate::wire;

fn task_run_of(id: uuid::Uuid) -> TaskRunId {
    TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(id))
}

fn workflow_run_of(id: uuid::Uuid) -> WorkflowRunId {
    WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(id))
}

// ---------------------------------------------------------------------------------------------------------------------
// The route of a call: the caller's connection through the client, or the transaction of a database step
// ---------------------------------------------------------------------------------------------------------------------

/// Where the caller operations of a transaction run: on the caller's own connection (through the client), or on the
/// transaction of a database step (through its service loop).
pub(crate) enum Route<'a, C: CallerConnection> {
    Client {
        shared: &'a crate::client_shared::ClientShared,
        connection: &'a mut C,
    },
    Step {
        specs: &'a crate::registry::CallSpecs,
        requests: &'a crate::step_connection::StepRequests,
    },
}

impl<C: CallerConnection> Route<'_, C> {
    pub(crate) fn specs(&self) -> &crate::registry::CallSpecs {
        match self {
            Route::Client { shared, .. } => &shared.specs,
            Route::Step { specs, .. } => specs,
        }
    }

    pub(crate) async fn run<O>(
        &mut self,
        request: O::Request,
    ) -> Result<O::Answer, perennial_core::refusal::Refusal>
    where
        O: perennial_core::operations::wire::operation::WireCallerOperation + 'static,
        O::Request: 'static,
        O::Answer: Send + Sync + 'static,
    {
        match self {
            Route::Client { shared, connection } => {
                let mut adapter = crate::caller_adapter::ConnectionAdapter(&mut **connection);
                shared.link.run_caller::<O, _>(request, &mut adapter).await
            }
            Route::Step { requests, .. } => requests.run_caller::<O>(request).await,
        }
    }

    /// The request `request` that the client built for the call `call`, or the reason of the refusal that the client
    /// made itself. A call that the client refuses leaves the transaction able only to roll back, as a call that the
    /// core refuses.
    async fn accepted<R, E, N>(&mut self, call: CallName, request: Result<R, E>) -> Result<R, N>
    where
        AnyRefusal: From<E>,
        N: FromAnyRefusal,
    {
        match request {
            Ok(request) => Ok(request),
            Err(refused) => {
                self.end_refused_call(call).await;
                Err(from_any(AnyRefusal::from(refused)))
            }
        }
    }

    /// Makes the transaction able only to roll back, because the client refused `call` itself.
    async fn end_refused_call(&mut self, call: CallName) {
        match self {
            Route::Client { shared, connection } => {
                let mut adapter = crate::caller_adapter::ConnectionAdapter(&mut **connection);
                shared
                    .link
                    .end_call_refused_by_client(call, &mut adapter)
                    .await;
            }
            Route::Step { requests, .. } => requests.refuse_commit().await,
        }
    }
}

fn held_text(record: &DeferredCallRecord) -> String {
    crate::link::text_of(record.to_text())
}

/// The ids of the runs that a held call names, in order. A send or a start pre-assigns each run, so each entry holds
/// the id of its run.
fn record_run_ids(record: &DeferredCallRecord) -> Vec<uuid::Uuid> {
    record.run_entries.iter().map(|entry| entry.id()).collect()
}

fn one_run(call: &str, record: &DeferredCallRecord) -> uuid::Uuid {
    match record_run_ids(record).first() {
        Some(id) => *id,
        None => crate::link::defect(
            call.to_owned(),
            "the held call names no pre-assigned run".to_owned(),
        ),
    }
}

fn task_ref_of_id<In, T, E>(name: &str, id: uuid::Uuid) -> TaskRunRef<In, T, E> {
    TaskRunRef::of_parts(task_run_of(id), name.to_owned())
}

fn sent_id(outcome: &perennial_core::operations::sends::task_send::SendItemOutcome) -> uuid::Uuid {
    use perennial_core::operations::sends::task_send::SendItemOutcome;
    match outcome {
        SendItemOutcome::Sent { task_run_id, .. }
        | SendItemOutcome::Replayed { task_run_id, .. } => *task_run_id,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Sends
// ---------------------------------------------------------------------------------------------------------------------

/// An unkeyed send of the Perennial database, written in the caller's transaction.
pub(crate) async fn send_written<
    C: CallerConnection,
    In: Value,
    T: Value,
    E: PerennialError,
    N: FromAnyRefusal,
>(
    route: &mut Route<'_, C>,
    call: &TaskCall<In, T, E>,
) -> Result<TaskRunRef<In, T, E>, N> {
    let request = wire::send_task_request(route.specs(), call, None, CallName::Send);
    let request = route.accepted::<_, _, N>(CallName::Send, request).await?;
    match route
        .run::<SendTaskInCaller>(InCaller {
            database: CallerDatabaseWire::Engine,
            call: request,
        })
        .await
    {
        Ok(CallerSendAnswer::Engine(CallerSendOutcome::Written { outcome, .. })) => {
            Ok(task_ref_of_id(call.task_name(), sent_id(&outcome)))
        }
        Ok(other) => crate::link::defect(
            "tx.now().send".to_owned(),
            format!("an unkeyed perennial-database send returned a held answer: {other:?}"),
        ),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// A send held for the relay: the run that it pre-assigns and the text of the held call.
pub(crate) async fn send_held<
    C: CallerConnection,
    In: Value,
    T: Value,
    E: PerennialError,
    N: FromAnyRefusal,
>(
    route: &mut Route<'_, C>,
    database: CallerDatabaseWire,
    call: &TaskCall<In, T, E>,
    key: Option<&Once>,
) -> Result<(TaskRunRef<In, T, E>, String), N> {
    let request = wire::send_task_request(route.specs(), call, key, CallName::Send);
    let request = route.accepted::<_, _, N>(CallName::Send, request).await?;
    match route
        .run::<SendTaskInCaller>(InCaller {
            database,
            call: request,
        })
        .await
    {
        Ok(CallerSendAnswer::Engine(CallerSendOutcome::Deferred { call: record, .. }))
        | Ok(CallerSendAnswer::Engine(CallerSendOutcome::Written { call: record, .. }))
        | Ok(CallerSendAnswer::Queued { call: record }) => Ok((
            task_ref_of_id(call.task_name(), one_run("tx.after_commit().send", &record)),
            held_text(&record),
        )),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// An unkeyed send batch of the Perennial database, written in the caller's transaction.
pub(crate) async fn send_batch_written<
    C: CallerConnection,
    In: Value,
    T: Value,
    E: PerennialError,
    N: FromAnyRefusal,
>(
    route: &mut Route<'_, C>,
    calls: &[(&TaskCall<In, T, E>, Option<&Once>)],
) -> Result<Vec<TaskRunRef<In, T, E>>, N> {
    let name = calls.first().map_or("", |(call, _)| call.task_name());
    let request = wire::send_task_batch_request(route.specs(), calls);
    let request = route
        .accepted::<_, _, N>(CallName::SendBatch, request)
        .await?;
    match route
        .run::<SendTaskBatchInCaller>(InCaller {
            database: CallerDatabaseWire::Engine,
            call: request,
        })
        .await
    {
        Ok(CallerBatchAnswer::Engine(CallerBatchOutcome::Written { answer, .. })) => Ok(answer
            .items
            .iter()
            .map(|item| task_ref_of_id(name, sent_id(item)))
            .collect()),
        Ok(other) => crate::link::defect(
            "tx.now().send_batch".to_owned(),
            format!("an unkeyed perennial-database batch returned a held answer: {other:?}"),
        ),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// A send batch held for the relay: the pre-assigned runs and the text of the held call.
pub(crate) async fn send_batch_held<
    C: CallerConnection,
    In: Value,
    T: Value,
    E: PerennialError,
    N: FromAnyRefusal,
>(
    route: &mut Route<'_, C>,
    database: CallerDatabaseWire,
    calls: &[(&TaskCall<In, T, E>, Option<&Once>)],
) -> Result<(Vec<TaskRunRef<In, T, E>>, String), N> {
    let name = calls.first().map_or("", |(call, _)| call.task_name());
    let request = wire::send_task_batch_request(route.specs(), calls);
    let request = route
        .accepted::<_, _, N>(CallName::SendBatch, request)
        .await?;
    match route
        .run::<SendTaskBatchInCaller>(InCaller {
            database,
            call: request,
        })
        .await
    {
        Ok(CallerBatchAnswer::Queued { call: record })
        | Ok(CallerBatchAnswer::Engine(CallerBatchOutcome::Deferred { call: record, .. }))
        | Ok(CallerBatchAnswer::Engine(CallerBatchOutcome::Written { call: record, .. })) => {
            let runs = record_run_ids(&record)
                .into_iter()
                .map(|id| task_ref_of_id(name, id))
                .collect();
            Ok((runs, held_text(&record)))
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Starts and signals
// ---------------------------------------------------------------------------------------------------------------------

/// The answer of the core to one start on the route `route`.
async fn start_answer<C: CallerConnection, S: StartCall, N: FromAnyRefusal>(
    route: &mut Route<'_, C>,
    database: CallerDatabaseWire,
    call: &S,
    key: Option<&Once>,
) -> Result<CallerStartAnswer, N> {
    let request = wire::start_workflow_request(route.specs(), call, key, CallName::Start);
    let request = route.accepted::<_, _, N>(CallName::Start, request).await?;
    route
        .run::<StartWorkflowInCaller>(InCaller {
            database,
            call: request,
        })
        .await
        .map_err(refusal_of)
}

/// An unkeyed start of the Perennial database, written in the caller's transaction.
pub(crate) async fn start_written<C: CallerConnection, S: StartCall, N: FromAnyRefusal>(
    route: &mut Route<'_, C>,
    call: &S,
) -> Result<S::Run, N> {
    match start_answer::<C, S, N>(route, CallerDatabaseWire::Engine, call, None).await? {
        CallerStartAnswer::Written { start, .. } => {
            Ok(call.run_of(workflow_run_of(start.workflow_run_id)))
        }
        CallerStartAnswer::Held(held) => crate::link::defect(
            "tx.now().start".to_owned(),
            format!("an unkeyed perennial-database start returned a held answer: {held:?}"),
        ),
    }
}

/// A start held for the relay: the run that it pre-assigns and the text of the held call.
pub(crate) async fn start_held<C: CallerConnection, S: StartCall, N: FromAnyRefusal>(
    route: &mut Route<'_, C>,
    database: CallerDatabaseWire,
    call: &S,
    key: Option<&Once>,
) -> Result<(S::Run, String), N> {
    match start_answer::<C, S, N>(route, database, call, key).await? {
        CallerStartAnswer::Held(HeldCallAnswer::SameDatabase { call: record, .. })
        | CallerStartAnswer::Held(HeldCallAnswer::AppOutbox { call: record }) => {
            let run = call.run_of(workflow_run_of(one_run("tx.after_commit().start", &record)));
            Ok((run, held_text(&record)))
        }
        CallerStartAnswer::Written { start, .. } => crate::link::defect(
            "tx.after_commit().start".to_owned(),
            format!("a held start returned a written answer: {start:?}"),
        ),
    }
}

/// The answer of the core to one start batch on the route `route`, with the first call, whose workflow all items have.
async fn start_batch_answer<'s, C: CallerConnection, S: StartCall, N: FromAnyRefusal>(
    route: &mut Route<'_, C>,
    database: CallerDatabaseWire,
    calls: &[(&'s S, Option<&Once>)],
) -> Result<(&'s S, CallerStartBatchAnswer), N> {
    // The request refuses an empty batch before the first item is read.
    let request = wire::start_workflow_batch_request(route.specs(), calls);
    let request = route
        .accepted::<_, _, N>(CallName::StartBatch, request)
        .await?;
    let first = match calls.first() {
        Some((first, _)) => *first,
        None => crate::link::defect(
            "start_batch in a caller transaction".to_owned(),
            "a batch request was built from no item".to_owned(),
        ),
    };
    let answer = route
        .run::<StartWorkflowBatchInCaller>(InCaller {
            database,
            call: request,
        })
        .await
        .map_err(refusal_of::<N>)?;
    Ok((first, answer))
}

/// An unkeyed start batch of the Perennial database, written in the caller's transaction: the runs in item order.
pub(crate) async fn start_batch_written<C: CallerConnection, S: StartCall, N: FromAnyRefusal>(
    route: &mut Route<'_, C>,
    calls: &[(&S, Option<&Once>)],
) -> Result<Vec<S::Run>, N> {
    match start_batch_answer::<C, S, N>(route, CallerDatabaseWire::Engine, calls).await? {
        (first, CallerStartBatchAnswer::Written { starts, .. }) => Ok(starts
            .iter()
            .map(|start| first.run_of(workflow_run_of(start.workflow_run_id)))
            .collect()),
        (_, CallerStartBatchAnswer::Held(held)) => crate::link::defect(
            "tx.now().start_batch".to_owned(),
            format!("an unkeyed perennial-database batch returned a held answer: {held:?}"),
        ),
    }
}

/// A start batch held for the relay: the pre-assigned runs and the text of the held call.
pub(crate) async fn start_batch_held<C: CallerConnection, S: StartCall, N: FromAnyRefusal>(
    route: &mut Route<'_, C>,
    database: CallerDatabaseWire,
    calls: &[(&S, Option<&Once>)],
) -> Result<(Vec<S::Run>, String), N> {
    match start_batch_answer::<C, S, N>(route, database, calls).await? {
        (
            first,
            CallerStartBatchAnswer::Held(
                HeldCallAnswer::SameDatabase { call: record, .. }
                | HeldCallAnswer::AppOutbox { call: record },
            ),
        ) => {
            let runs = record_run_ids(&record)
                .into_iter()
                .map(|id| first.run_of(workflow_run_of(id)))
                .collect();
            Ok((runs, held_text(&record)))
        }
        (_, CallerStartBatchAnswer::Written { starts, .. }) => crate::link::defect(
            "tx.after_commit().start_batch".to_owned(),
            format!("a held start batch returned a written answer: {starts:?}"),
        ),
    }
}

/// A signal held for the relay: the text of the held call.
pub(crate) async fn signal_held<
    C: CallerConnection,
    W: WorkflowRef,
    P: Value,
    R,
    K,
    N: FromAnyRefusal,
>(
    route: &mut Route<'_, C>,
    database: CallerDatabaseWire,
    run: &W,
    signal: SignalCall<P, R, K>,
) -> Result<String, N> {
    let request = wire::signal_workflow_request(run.id(), run.named_workflow(), signal);
    let request = route.accepted::<_, _, N>(CallName::Signal, request).await?;
    match route
        .run::<SignalWorkflowInCaller>(InCaller {
            database,
            call: request,
        })
        .await
    {
        Ok(SignalInCallerAnswer::Held(held)) => Ok(held_text(&held.call)),
        Ok(SignalInCallerAnswer::Outboxed { call }) => Ok(held_text(&call)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// A `signal_or_start` held for the relay: the run that it pre-assigns and the text of the held call.
pub(crate) async fn signal_or_start_held<
    C: CallerConnection,
    S: StartCall,
    P: Value,
    R,
    K,
    N: FromAnyRefusal,
>(
    route: &mut Route<'_, C>,
    database: CallerDatabaseWire,
    call: &S,
    key: &Once,
    signal: SignalCall<P, R, K>,
) -> Result<(S::Run, String), N> {
    let request = wire::signal_or_start_request(route.specs(), call, key, signal);
    let request = route
        .accepted::<_, _, N>(CallName::SignalOrStart, request)
        .await?;
    match route
        .run::<SignalOrStartWorkflowInCaller>(InCaller {
            database,
            call: request,
        })
        .await
    {
        Ok(HeldCallAnswer::SameDatabase { call: record, .. })
        | Ok(HeldCallAnswer::AppOutbox { call: record }) => {
            let run = call.run_of(workflow_run_of(one_run(
                "tx.after_commit().signal_or_start",
                &record,
            )));
            Ok((run, held_text(&record)))
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Reruns
// ---------------------------------------------------------------------------------------------------------------------

/// An unkeyed rerun of the Perennial database, written in the caller's transaction.
pub(crate) async fn rerun_written<C: CallerConnection, R: RunRef, N: FromAnyRefusal>(
    route: &mut Route<'_, C>,
    source: &R,
    reason: &str,
) -> Result<R, N> {
    match source.to_run_id() {
        RunId::Task(id) => {
            let request = wire::rerun_task_request(&id, None, reason, source.rerun_task_name());
            let request = route.accepted::<_, _, N>(CallName::Rerun, request).await?;
            match route
                .run::<RerunTaskRunInCaller>(InCaller {
                    database: CallerDatabaseWire::Engine,
                    call: request,
                })
                .await
            {
                Ok(CallerRerunAnswer::Engine(CallerRerunOutcome::Written { outcome, .. })) => {
                    Ok(source.with_run(&RunId::Task(task_run_of(sent_id(&outcome)))))
                }
                Ok(other) => crate::link::defect(
                    "tx.now().rerun".to_owned(),
                    format!(
                        "an unkeyed perennial-database task rerun returned a non-inline answer: {other:?}"
                    ),
                ),
                Err(refusal) => Err(refusal_of(refusal)),
            }
        }
        RunId::Workflow(id) => {
            let request = wire::rerun_workflow_request(
                &id,
                None,
                reason,
                source.rerun_workflow_target(),
                source.rerun_workflow_form(),
            );
            let request = route.accepted::<_, _, N>(CallName::Rerun, request).await?;
            match route
                .run::<RerunWorkflowRunInCaller>(InCaller {
                    database: CallerDatabaseWire::Engine,
                    call: request,
                })
                .await
            {
                Ok(CallerWorkflowRerunOutcome::Written {
                    workflow_run_id, ..
                }) => Ok(source.with_run(&RunId::Workflow(workflow_run_of(workflow_run_id)))),
                Ok(other) => crate::link::defect(
                    "tx.now().rerun".to_owned(),
                    format!(
                        "an unkeyed perennial-database workflow rerun returned a non-inline answer: {other:?}"
                    ),
                ),
                Err(refusal) => Err(refusal_of(refusal)),
            }
        }
    }
}

/// A rerun held for the relay: the run that it pre-assigns and the text of the held call.
pub(crate) async fn rerun_held<C: CallerConnection, R: RunRef, N: FromAnyRefusal>(
    route: &mut Route<'_, C>,
    database: CallerDatabaseWire,
    source: &R,
    key: Option<&Once>,
    reason: &str,
) -> Result<(R, String), N> {
    match source.to_run_id() {
        RunId::Task(id) => {
            let request = wire::rerun_task_request(&id, key, reason, source.rerun_task_name());
            let request = route.accepted::<_, _, N>(CallName::Rerun, request).await?;
            match route
                .run::<RerunTaskRunInCaller>(InCaller {
                    database,
                    call: request,
                })
                .await
            {
                Ok(CallerRerunAnswer::Engine(CallerRerunOutcome::Deferred { call, .. }))
                | Ok(CallerRerunAnswer::Engine(CallerRerunOutcome::Written { call, .. }))
                | Ok(CallerRerunAnswer::Queued { call, .. }) => {
                    let run = source.with_run(&RunId::Task(task_run_of(one_run(
                        "tx.after_commit().rerun",
                        &call,
                    ))));
                    Ok((run, held_text(&call)))
                }
                Ok(CallerRerunAnswer::Engine(CallerRerunOutcome::Refused(refused))) => {
                    crate::link::defect(
                        "tx.after_commit().rerun".to_owned(),
                        format!(
                            "a task rerun in a caller transaction returned Refused inside an Ok answer: {refused:?}"
                        ),
                    )
                }
                Err(refusal) => Err(refusal_of(refusal)),
            }
        }
        RunId::Workflow(id) => {
            let request = wire::rerun_workflow_request(
                &id,
                key,
                reason,
                source.rerun_workflow_target(),
                source.rerun_workflow_form(),
            );
            let request = route.accepted::<_, _, N>(CallName::Rerun, request).await?;
            match route
                .run::<RerunWorkflowRunInCaller>(InCaller {
                    database,
                    call: request,
                })
                .await
            {
                Ok(CallerWorkflowRerunOutcome::Held { call, .. })
                | Ok(CallerWorkflowRerunOutcome::Deferred { call })
                | Ok(CallerWorkflowRerunOutcome::Written { call, .. }) => {
                    let run = source.with_run(&RunId::Workflow(workflow_run_of(one_run(
                        "tx.after_commit().rerun",
                        &call,
                    ))));
                    Ok((run, held_text(&call)))
                }
                Err(refusal) => Err(refusal_of(refusal)),
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// held_answer
// ---------------------------------------------------------------------------------------------------------------------

/// Reads the apply of the held call `call`: the flat outcome of its own verb. The core gives the applied outcome of
/// the verb, or the refusal that the apply stored; `held_answer` itself answers the state of the call while it is not
/// applied.
pub(crate) async fn held_answer<D: crate::outcomes::HeldCall>(
    link: &crate::link::Link,
    call: &D,
) -> Result<crate::outcomes::HeldAnswer<D::ApplyOutcome>, crate::code_sets::HeldAnswerReadReason> {
    use crate::held_apply::AppliedOrRefused;
    use crate::outcomes::HeldAnswer;
    use perennial_core::operations::sends::keyed::{CallAnswer as CoreCallAnswer, CallAnswerState};
    use perennial_core::operations::wire::families::sends::requests::CallAnswerRequest;
    let text = call.to_string();
    let call_text = match wire::text(CallName::HeldAnswer, "call", &text) {
        Ok(text) => text,
        Err(invalid) => return Err(reason_of_invalid(invalid)),
    };
    let runner = crate::link::CallRunner::client(link.clone());
    match link
        .run::<CoreCallAnswer>(CallAnswerRequest { call: call_text })
        .await
    {
        Ok(CallAnswerState::Applied(outcome)) => Ok(HeldAnswer::Resolved(
            call.decode_apply(&runner, AppliedOrRefused::Applied(outcome))
                .await,
        )),
        Ok(CallAnswerState::NotYetApplied) => Ok(HeldAnswer::CallNotYetApplied),
        Ok(CallAnswerState::NotCommittedYet) => Ok(HeldAnswer::CallNotCommittedYet),
        Ok(CallAnswerState::NotCommitted) => Ok(HeldAnswer::CallNotCommitted),
        // A refusal of the call itself (transient, deployment, an invalid text) is the reason of `held_answer`; every
        // other refusal is the refusal that the apply stored, and the outcome of the verb reads it.
        Err(refusal) => match crate::code_sets::HeldAnswerReadReason::from_any(
            crate::refusal_map::any_refusal(refusal),
        ) {
            Ok(reason) => Err(reason),
            Err(stored) => Ok(HeldAnswer::Resolved(
                call.decode_apply(&runner, AppliedOrRefused::Refused(stored))
                    .await,
            )),
        },
    }
}
