//! Calls of the async client, its caller transaction, its sub-surfaces and its configuration.

use std::time::Duration;

use horsies::NoError;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use horsies::{
    AppDatabase, AttemptFailureCode, BatchError, BatchItem, CallAnswer, CallAnswerError,
    CallApplyRefusal, CancelScope, Cap, ChangeWaitError, CheckProblemCode, ChildProcessStart,
    ChildStartFailure, Client, Cluster, CodecContext, CodecFailure, CommandError, Config, Database,
    DatabaseStepTask, Decoded, DeployCode, DrainError, DurableFunction, EndHooks, FeedError,
    FeedRead, FeedReadError, FeedStart, Fire, FireRefusalCode, Graph, IncidentSuspects,
    InfrastructureRefusal, InvalidConfig, IsolatedProcesses, KeyedSendError, KeyedTaskRerunError,
    KeyedWorkflowRerunError, LimitKey, LimitRole, LiveCheck, LogFormat, MetricsEndpoint,
    NodeOutcome, Once, OperatorCommandError, OutputPosition, OutputRead, OutputWaitError,
    PageRequest, QuarantineId, QuarantineReason, ReadRefusal, Refusal, RefusalCode, RelayWake,
    RepeatRefusal, ReplayCouldNotTestReason, ReplyWaitError, ReplyWaitRefusal, Retention,
    RetryCondition, RunEndKind, RunFilter, RunningSteps, ScheduleChangeError, ScheduleCreateError,
    ScheduleFireError, SchedulePattern, SchedulePauseError, ScheduleReadError, Scheduler,
    SendError, ServiceRefusal, SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses,
    SignalError, SignalOrStartError, StateChangeCause, StateWaitError, StepOutcome, StepReadError,
    StepsReadError, Task, TaskRerunError, TaskRunEndCause, TaskRunRef, TaskRunStateCode,
    TaskTransactionRerunError, TaskWaitError, Telemetry, TransactionBatchError,
    TransactionCallError, ValueCodec, ValueReadError, Worker, WorkerId, WorkflowPolicy,
    WorkflowRerunError, WorkflowRunEndCause, WorkflowRunId, WorkflowRunRef, WorkflowRunStateCode,
    WorkflowTransactionRerunError, WorkflowWaitError,
};
use horsies::{CommandApplied, ParentCpu, ReplayStopStep, TelemetryState, WorkerEntry};

use crate::definition_calls::registry;
use crate::fixtures::*;

/// A value codec of the tests.
pub struct TestCodec;

impl ValueCodec for TestCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Result<Vec<u8>, CodecFailure> {
        let _ = (context.role, &context.root);
        Ok(data.to_vec())
    }
    fn decode(&self, data: &[u8], context: &CodecContext) -> Result<Decoded, CodecFailure> {
        Ok(Decoded::Bytes(data.to_vec()))
    }
}

fn start_child_process() -> Result<(), ChildStartFailure> {
    Ok(())
}

/// Every setting of the database, with every default changed once.
pub fn cluster() -> Cluster {
    Cluster::new()
        .stored_value_limit_bytes(1 << 20)
        .repeat_records(Duration::from_secs(86_400))
        .worker_snapshots(Duration::from_secs(86_400))
        .incident_records(Duration::from_secs(86_400))
        .batches_at_once(2)
        .lock_entries_for_other_apps(10)
        .cluster_cap(Cap::at_most(100))
}

/// Every configuration builder, with every default changed once.
pub fn config(url: &str) -> Config {
    let shared_async = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: 8,
        max_drain_time: Duration::from_secs(10),
    })
    .database_step_connections(2)
    .recycle_after_count(1_000)
    .recycle_above_memory_bytes(1 << 30);
    let shared_thread = SharedThreadProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: 4,
        max_drain_time: Duration::from_secs(10),
    })
    .database_step_connections(1)
    .recycle_after_count(100)
    .recycle_above_memory_bytes(1 << 30);
    let isolated = IsolatedProcesses::new(2)
        .recycle_after_count(10)
        .recycle_above_memory_bytes(1 << 30);
    let policy = WorkflowPolicy::new(3)
        .wake_up_time_limit(Duration::from_secs(30))
        .wake_up_time_slice(Duration::from_secs(5))
        .linger(Duration::from_secs(1));
    let worker = Worker::new("w")
        .shared_async(shared_async)
        .shared_thread(shared_thread)
        .isolated(isolated)
        .workflows(policy)
        .prefetch_buffer(4)
        .child_process_start(ChildProcessStart::new(
            start_child_process,
            Duration::from_secs(5),
        ))
        .claim_lease(Duration::from_secs(30))
        .beat_interval(Duration::from_secs(5))
        .self_stop_after(Duration::from_secs(20))
        .liveness_margin(Duration::from_secs(5))
        .shutdown_wait_limit(Duration::from_secs(60))
        .parent_cpu(ParentCpu::OwnCore);
    let database = Database::new(url)
        .pool_size(2)
        .acquire_timeout(Duration::from_secs(5))
        .recycle_after(Duration::from_secs(600))
        .tcp_user_timeout(Duration::from_secs(10))
        .pooler_session_url(url);
    let telemetry = Telemetry::new()
        .logs(LogFormat::Json)
        .metrics(MetricsEndpoint::new(9_100))
        .otlp_trace_endpoint("http://otel:4317");
    let _defaults = (
        Cluster::default(),
        Scheduler::default(),
        Telemetry::default(),
    );
    Config::new(database)
        .worker(worker)
        .scheduler(Scheduler::new().check_interval(Duration::from_secs(2)))
        .app_database(
            AppDatabase::new("orders", url, RelayWake::ListenOnDatabaseUrl).schema("horsies"),
        )
        .telemetry(telemetry)
        .value_codec(TestCodec)
        .refuse_sends_and_starts()
}

pub fn create(url: &str) -> Option<Client> {
    match Client::create(
        registry(Order {
            account: "a".to_string(),
            cents: 1,
        }),
        config(url),
    ) {
        Ok(app) => Some(app),
        Err(InvalidConfig { problems, .. }) => {
            let _ = problems.first().map(|problem| {
                (
                    problem.code.as_text(),
                    problem.severity,
                    &problem.subject,
                    &problem.detail,
                )
            });
            None
        }
    }
}

pub async fn sends(app: &Client, order: Order) {
    match app.send(Charge::call(order.clone())).await {
        Ok(sent) => {}
        Err(refusal) => {
            refusals!(refusal, SendError::{RunLimitFull, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    match app
        .send_keyed(
            Charge::call(order.clone()),
            Once::new("c", Duration::from_secs(60)),
        )
        .await
    {
        Ok(sent) => {}
        Err(KeyedSendError::OutcomeUnknown(lost)) => match app.repeat(lost).await {
            Ok(repaired) => {}
            Err(horsies::RepeatError::Refused(refused)) => refusals!(refused, RepeatRefusal::{
                KeyConflict, KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, BatchItemRefused,
                BatchItemRunLimitFull, SignalBufferFull, SignalDedupKeyConflict, SignalRefusedWorkflowRunEnding,
                RunAlreadyEnded, CommandOnOwnRun, CancelRefusedTaskRunning,
                TaskRunIsStepOfWorkflowRun, CommandNotAllowedInState, NotQuarantined, QuarantineNotCurrent,
                GraphRunRefusesEndRequest, VersionMoveOfGraphRun, VersionMoveChangesRunLimit,
                VersionMoveDropsBufferedSignal, ScheduleNameTaken, ScheduleOwnedByCode, ScheduleWasRemoved,
                FireTimeTakenByAnotherRun, IdRangeClosed, WorkerNotFound, WorkerAlreadyDeclaredDead,
                RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, Refused
            }),
            Err(refusal) => {}
        },
        Err(refusal) => {
            refusals!(refusal, KeyedSendError::{KeyConflict, RunLimitFull, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    let _ = (
        app.start(Fulfill::call(order.clone())).await,
        app.start_keyed(
            Batch::call(vec![order.clone()]),
            Once::new("b", Duration::ZERO),
        )
        .await,
    );
    let items = vec![
        BatchItem::new(Charge::call(order.clone())),
        BatchItem::keyed(Charge::call(order.clone()), Once::new("i", Duration::ZERO)),
    ];
    match app.send_batch(items).await {
        Ok(sent) => {
            let _ = sent.answers;
        }
        Err(refusal) => {
            refusals!(refusal, BatchError::{BatchItemRefused, BatchItemRunLimitFull, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    let _ = app
        .start_batch(vec![BatchItem::new(Fulfill::call(order.clone()))])
        .await;
    match app
        .signal_or_start(
            Fulfill::call(order.clone()),
            Once::new("s", Duration::ZERO),
            APPROVAL.with(Approval { approved: false }),
        )
        .await
    {
        Ok(done) => {}
        Err(refusal) => refusals!(refusal, SignalOrStartError::{
            KeyConflict, KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull,
            SignalBufferFull, SignalDedupKeyConflict, OutcomeUnknown, InvalidCall, DeployError, TransientError
        }),
    }
    match app.run_for_key(Charge::definition(), "c").await {
        Ok(Some(keyed)) => {
            let _: (TaskRunRef<Order, Receipt, ChargeError>, Option<RunEndKind>) =
                (keyed.run, keyed.end);
        }
        Ok(None) => {}
        Err(refusal) => {}
    }
}

pub async fn reruns(
    app: &Client,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    workflow_run: WorkflowRunRef<Order, Receipt, OrderError>,
) {
    match app.rerun(&task_run, "retry by hand").await {
        Ok(sent) => {
            let _: TaskRunRef<Order, Receipt, ChargeError> = sent.run;
        }
        Err(refusal) => refusals!(refusal, TaskRerunError::{
            RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunLimitFull, OutcomeUnknown, Refused
        }),
    }
    match app
        .rerun_keyed(&task_run, Once::new("rt", Duration::ZERO), "retry")
        .await
    {
        Ok(sent) => {
            let _: TaskRunRef<Order, Receipt, ChargeError> = sent.run;
        }
        Err(refusal) => refusals!(refusal, KeyedTaskRerunError::{
            RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, KeyConflict, RunLimitFull, OutcomeUnknown, Refused
        }),
    }
    match app.rerun(&workflow_run, "retry by hand").await {
        Ok(started) => {
            let _: WorkflowRunRef<Order, Receipt, OrderError> = started.run;
        }
        Err(refusal) => refusals!(refusal, WorkflowRerunError::{
            RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, OutcomeUnknown, Refused
        }),
    }
    match app
        .rerun_keyed(&workflow_run, Once::new("r", Duration::ZERO), "retry")
        .await
    {
        Ok(started) => {
            let _: WorkflowRunRef<Order, Receipt, OrderError> = started.run;
        }
        Err(refusal) => refusals!(refusal, KeyedWorkflowRerunError::{
            RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, KeyConflict, RunLimitFull,
            OutcomeUnknown, Refused
        }),
    }
}

pub async fn signals(app: &Client, run: WorkflowRunRef<Order, Receipt, OrderError>) {
    match app
        .signal(
            &run,
            NUDGE.with(Nudge {
                text: "x".to_string(),
            }),
        )
        .await
    {
        Ok(sent) => {
            let _ = (sent.run, sent.delivery, sent.buffered);
        }
        Err(refusal) => refusals!(refusal, SignalError::{
            RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition,
            SignalRefusedWorkflowRunEnding, RunAlreadyEnded, SignalBufferFull, SignalDedupKeyConflict,
            OutcomeUnknown, InvalidCall, DeployError, TransientError
        }),
    }
    let sent = match app
        .signal(
            &run,
            APPROVAL_OF_ORDER.with_match_key(Approval { approved: true }, "a"),
        )
        .await
    {
        Ok(sent) => sent,
        Err(refusal) => return,
    };
    match app.wait_reply(&sent, Duration::from_secs(5)).await {
        Ok(ack) => {
            let _: bool = ack.accepted;
        }
        Err(ReplyWaitError::ReplyNotComing(not_coming)) => {
            let _ = (not_coming.cause, not_coming.receiver_end);
        }
        Err(ReplyWaitError::WaitTimedOut(timed_out)) => {
            let _: WorkflowRunStateCode = timed_out.state;
        }
        Err(ReplyWaitError::ValueErased(erased)) => {}
        Err(ReplyWaitError::Refused(refusal)) => {
            refusals!(refusal, ReplyWaitRefusal::{RunDroppedByRetention, InvalidCall, DeployError, TransientError})
        }
    }
}

pub async fn caller_transaction(
    app: &Client,
    connection: &mut TestConnection,
    order: Order,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    workflow_run: WorkflowRunRef<Order, Receipt, OrderError>,
) {
    {
        let mut outbox = app.transaction_in(connection, "orders");
        let _ = outbox.connection();
        let _: Result<horsies::DeferredCall<horsies::Sent<_>>, TransactionCallError> = outbox
            .after_commit()
            .send(Charge::call(order.clone()))
            .await;
        let _ = outbox.after_commit().rerun(&workflow_run, "outbox").await;
    }
    let mut tx = app.transaction(connection);
    let _ = tx.connection();
    match tx.now().send(Charge::call(order.clone())).await {
        Ok(sent) => {}
        Err(refusal) => {
            refusals!(refusal, TransactionCallError::{CallerTransactionFailed, InvalidCall, DeployError, TransientError})
        }
    }
    let _: Result<horsies::DeferredCall<horsies::Started<_>>, TransactionCallError> =
        tx.after_commit().start(Fulfill::call(order.clone())).await;
    let _ = tx
        .after_commit()
        .send_keyed(Charge::call(order.clone()), Once::new("s", Duration::ZERO))
        .await
        .map(|call| call.to_text());
    let _ = tx
        .after_commit()
        .signal(
            &workflow_run,
            NUDGE.with(Nudge {
                text: "x".to_string(),
            }),
        )
        .await;
    let _ = tx
        .after_commit()
        .signal_or_start(
            Fulfill::call(order.clone()),
            Once::new("o", Duration::ZERO),
            NUDGE.with(Nudge {
                text: "y".to_string(),
            }),
        )
        .await;
    match tx.now().rerun(&task_run, "again").await {
        Ok(sent) => {
            let _: TaskRunRef<Order, Receipt, ChargeError> = sent.run;
        }
        Err(refusal) => refusals!(refusal, TaskTransactionRerunError::{
            RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunNotFound,
            RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, CallerTransactionFailed,
            InvalidCall, DeployError, TransientError
        }),
    }
    match tx.now().rerun(&workflow_run, "again").await {
        Ok(started) => {
            let _: WorkflowRunRef<Order, Receipt, OrderError> = started.run;
        }
        Err(refusal) => refusals!(refusal, WorkflowTransactionRerunError::{
            RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunNotFound,
            RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, CallerTransactionFailed,
            InvalidCall, DeployError, TransientError
        }),
    }
    let _ = (
        tx.after_commit()
            .rerun_keyed(&task_run, Once::new("rk1", Duration::ZERO), "keyed")
            .await,
        tx.after_commit()
            .rerun_keyed(&workflow_run, Once::new("rk2", Duration::ZERO), "keyed")
            .await,
    );
    match tx.now().send_batch(vec![Charge::call(order.clone())]).await {
        Ok(sent) => {
            let _ = sent.answers;
        }
        Err(refusal) => {
            refusals!(refusal, TransactionBatchError::{BatchItemRefused, CallerTransactionFailed, InvalidCall, DeployError, TransientError})
        }
    }
    match tx
        .after_commit()
        .send_batch_keyed(vec![(
            Charge::call(order.clone()),
            Once::new("bk", Duration::ZERO),
        )])
        .await
    {
        Ok(call) => {}
        Err(refusal) => {
            refusals!(refusal, TransactionBatchError::{BatchItemRefused, CallerTransactionFailed, InvalidCall, DeployError, TransientError})
        }
    }
    let _ = tx
        .after_commit()
        .start_batch(vec![BatchItem::new(Fulfill::call(order.clone()))])
        .await;
    let call = match tx
        .after_commit()
        .start_keyed(Fulfill::call(order), Once::new("t", Duration::ZERO))
        .await
    {
        Ok(call) => call,
        Err(refusal) => return,
    };
    match app.call_answer(&call).await {
        Ok(CallAnswer::Applied(started)) => {}
        Ok(CallAnswer::NotCommittedYet) => {}
        Ok(CallAnswer::NotYetApplied) => {}
        Ok(CallAnswer::NotCommitted) => {}
        Err(CallAnswerError::Refused(refused)) => refusals!(refused, CallApplyRefusal::{
            KeyConflict, RunLimitFull, RunNotFound, RunDroppedByRetention, RunOfAnotherDefinition,
            SignalRefusedWorkflowRunEnding, RunAlreadyEnded, SignalBufferFull, SignalDedupKeyConflict,
            KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, BatchItemRefused, BatchItemRunLimitFull,
            RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, IdRangeClosed, InvalidCall,
            RunNotFoundMayStillCommit, ValueErased
        }),
        Err(refusal) => {
            refusals!(refusal, CallAnswerError::{Refused, ApplyRefused, OutcomeUnknowable, DeployError, TransientError})
        }
    }
}

pub async fn waits_and_reads(
    app: &Client,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    workflow_run: WorkflowRunRef<Order, Receipt, OrderError>,
    token: horsies::ChangeToken,
) {
    match app.wait(&task_run, Duration::from_secs(5)).await {
        Ok(receipt) => {}
        Err(TaskWaitError::Failed(ChargeError::CardDeclined { code })) => {}
        Err(TaskWaitError::Failed(ChargeError::GatewayTimeout)) => {}
        Err(TaskWaitError::BuiltInFailure(failure)) => {}
        Err(TaskWaitError::Cancelled(cancelled)) => {}
        Err(TaskWaitError::DeadlinePassed(passed)) => {}
        Err(TaskWaitError::WaitTimedOut(timed_out)) => {
            let _: TaskRunStateCode = timed_out.state;
        }
        Err(TaskWaitError::ValueErased(erased)) => {}
        Err(TaskWaitError::Refused(refusal)) => refusals!(refusal, ReadRefusal::{
            RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError
        }),
    }
    match app.wait(&workflow_run, Duration::from_secs(5)).await {
        Ok(receipt) => {}
        Err(WorkflowWaitError::Failed(OrderError::Rejected(reason))) => {}
        Err(WorkflowWaitError::BuiltInFailure(failure)) => {}
        Err(WorkflowWaitError::Cancelled(cancelled)) => {}
        Err(WorkflowWaitError::DeadlinePassed(passed)) => {}
        Err(WorkflowWaitError::EndJoinNotMet(not_met)) => {}
        Err(WorkflowWaitError::WaitTimedOut(timed_out)) => {
            let _: WorkflowRunStateCode = timed_out.state;
        }
        Err(WorkflowWaitError::ValueErased(erased)) => {}
        Err(WorkflowWaitError::Refused(refusal)) => {}
    }
    match app.wait_change(&workflow_run, Duration::from_secs(5)).await {
        Ok(seen) => {
            let _ = (seen.value.state, seen.token, seen.skipped);
        }
        Err(StateWaitError::WaitTimedOut(timed_out)) => {}
        Err(StateWaitError::Refused(refusal)) => {}
    }
    match app
        .wait_change_after(&workflow_run, &token, Duration::from_secs(5))
        .await
    {
        Ok(seen) => {}
        Err(ChangeWaitError::WaitTimedOut(timed_out)) => {}
        Err(ChangeWaitError::TokenOfAnotherRun(other)) => {}
        Err(ChangeWaitError::Refused(refusal)) => {}
    }
    match app
        .wait_published(&task_run, PROGRESS, Duration::from_secs(5))
        .await
    {
        Ok(seen) => {}
        Err(OutputWaitError::WaitTimedOut(timed_out)) => {}
        Err(OutputWaitError::ValueErased(erased)) => {}
        Err(OutputWaitError::Refused(refusal)) => {}
    }
    let _ = app
        .wait_published_after(&workflow_run, STAGE, &token, Duration::from_secs(5))
        .await;
    match app
        .wait_output(
            &task_run,
            Some(OutputPosition {
                attempt: 1,
                number: 0,
            }),
            Duration::from_secs(5),
        )
        .await
    {
        Ok(OutputRead::Chunks {
            attempt,
            chunks,
            end_marker,
        }) => {
            let _ = chunks.first().map(|chunk| (chunk.number, chunk.data.len()));
        }
        Ok(OutputRead::Done { end }) => {}
        Err(OutputWaitError::WaitTimedOut(timed_out)) => {}
        Err(OutputWaitError::ValueErased(erased)) => {}
        Err(OutputWaitError::Refused(refusal)) => {}
    }
    match app.state(&task_run).await {
        Ok(state) => {
            let _ = (
                state.state,
                state.task_name,
                state.queue,
                state.origin,
                state.sent_at,
                state.due_at,
                state.deadline,
                state.idempotency_key,
                state.operation_key,
                state.priority,
                state.limit_place,
                state.trace_id,
                state.end,
            );
        }
        Err(refusal) => {}
    }
    match app.state(&workflow_run).await {
        Ok(state) => {
            let _ = (
                state.state,
                state.workflow_name,
                state.form,
                state.allowed_commands,
                state.workflow_version,
                state.origin,
                state.started_at,
                state.due_at,
                state.deadline,
                state.limit_place,
                state.idempotency_key,
                state.pause_reason,
                state.end_requested_at,
                state.end_window_ends_at,
                state.pending_version_move,
                state.trace_id,
                state.end,
            );
            if let Some(quarantine) = state.quarantine {
                let _ = (
                    quarantine.id,
                    quarantine.reason,
                    quarantine.detail,
                    quarantine.since,
                );
            }
        }
        Err(refusal) => {}
    }
    match app.input(&workflow_run).await {
        Ok(order) => {
            let _: Order = order;
        }
        Err(refusal) => refusals!(refusal, ValueReadError::{ValueErased, Refused}),
    }
    match app.published(&task_run, PROGRESS).await {
        Ok(Some(percent)) => {}
        Ok(None) => {}
        Err(refusal) => {}
    }
    match app.attempts(&task_run).await {
        Ok(attempts) => {
            for attempt in attempts {
                let _ = (
                    attempt.number,
                    attempt.worker,
                    attempt.claims,
                    attempt.claimed_at,
                    attempt.began_at,
                    attempt.ended_how,
                    attempt.exit_kind,
                    attempt.exit_value,
                );
                match attempt.end {
                    Some(horsies::AttemptEnd::Completed { ended_at }) => {}
                    Some(horsies::AttemptEnd::Failed { error, ended_at }) => {}
                    Some(horsies::AttemptEnd::EndedByHorsies {
                        code,
                        ended_by,
                        ended_at,
                    }) => {}
                    Some(horsies::AttemptEnd::Cancelled {
                        cause,
                        ended_at,
                        ended_how,
                        exit_kind,
                        exit_value,
                    }) => {}
                    Some(horsies::AttemptEnd::ReleasedAtDrain { released_at }) => {}
                    None => {}
                }
            }
        }
        Err(refusal) => {}
    }
    match app.steps(&workflow_run, PageRequest::first(100)).await {
        Ok(page) => {
            let _ = (page.items, page.next_page);
        }
        Err(refusal) => refusals!(refusal, StepsReadError::{GraphNotBuiltYet, Refused}),
    }
    match app
        .step(&workflow_run, "charge_0", Charge::definition())
        .await
    {
        Ok(step) => {
            let _ = (
                step.facts.number,
                step.facts.state,
                step.facts.node,
                step.facts.kind,
                step.facts.run,
                step.facts.recorded_at,
                step.facts.end,
            );
            let _: Option<NodeOutcome<Receipt, ChargeError>> = step.outcome;
        }
        Err(refusal) => {
            refusals!(refusal, StepReadError::{StepNotInGraph, StepNotRecordedYet, GraphNotBuiltYet, Refused})
        }
    }
    let _ = app.step(&workflow_run, 1, Ledger::definition()).await;
    if let Ok(child_step) = app.step(&workflow_run, 2, Fulfill::definition()).await {
        let _: Option<StepOutcome<Receipt, OrderError>> = child_step.outcome;
    }
    match app.end_hooks(&workflow_run).await {
        Ok(EndHooks::Started(runs)) => {}
        Ok(EndHooks::SubjectNotEnded) => {}
        Err(refusal) => {}
    }
    match app.step_end_hooks(&workflow_run, 3).await {
        Ok(EndHooks::Started(runs)) => {}
        Ok(EndHooks::SubjectNotEnded) => {}
        Err(StepReadError::StepNotInGraph(refused)) => {}
        Err(StepReadError::StepNotRecordedYet(refused)) => {}
        Err(StepReadError::GraphNotBuiltYet(refused)) => {}
        Err(StepReadError::Refused(refusal)) => {
            let _: ReadRefusal = refusal;
        }
    }
    if let Err(StepReadError::Refused(refusal)) =
        app.step(&workflow_run, 1, Ledger::definition()).await
    {
        match refusal {
            ValueReadError::ValueErased(erased) => {}
            ValueReadError::Refused(refusal) => {}
        }
    }
    match app.history(&workflow_run, PageRequest::first(50)).await {
        Ok(page) => {
            for (at, event) in page.items {
                let _: DateTime<Utc> = at;
                match event {
                    horsies::WorkflowRunEvent::Started {
                        run,
                        workflow_name,
                        workflow_version,
                        origin,
                    } => {}
                    horsies::WorkflowRunEvent::Ended { run, end, cause } => {}
                    horsies::WorkflowRunEvent::SignalAccepted {
                        run,
                        signal,
                        delivery,
                    } => {}
                    horsies::WorkflowRunEvent::SignalConsumed { run, signal, step } => {}
                    horsies::WorkflowRunEvent::SignalNotConsumedAtEnd { run, signal } => {}
                    horsies::WorkflowRunEvent::WakeUpEnded {
                        run,
                        began_at,
                        ended_at,
                        steps_recorded,
                        ended_how,
                        exit_kind,
                        exit_value,
                        generation,
                        worker,
                    } => {
                        let _: horsies::WakeUpEndCode = ended_how;
                    }
                    horsies::WorkflowRunEvent::StateChanged { run, state, cause } => {
                        if let horsies::StateChangeCause::RefusedByRunLimit = cause {}
                    }
                    horsies::WorkflowRunEvent::Quarantined {
                        run,
                        quarantine_id,
                        reason,
                        since,
                    } => {}
                    horsies::WorkflowRunEvent::CommandApplied {
                        run,
                        command,
                        reason,
                        issued_by,
                    } => {}
                    horsies::WorkflowRunEvent::EndRequested {
                        run,
                        window_ends_at,
                        reason,
                    } => {}
                    horsies::WorkflowRunEvent::EndHookNotStarted {
                        run,
                        step,
                        hook,
                        code,
                    } => {}
                    horsies::WorkflowRunEvent::ChildStepKeptRunning { run, step, child } => {}
                    horsies::WorkflowRunEvent::StepRecorded {
                        run,
                        step,
                        kind,
                        state,
                    } => {}
                    horsies::WorkflowRunEvent::DuplicateInboxItemDropped { run, item_kind } => {}
                    horsies::WorkflowRunEvent::VersionMoved { run, version } => {}
                    horsies::WorkflowRunEvent::VersionMoveRefused {
                        run,
                        version,
                        detail,
                    } => {}
                }
            }
        }
        Err(refusal) => {}
    }
}

pub async fn commands(
    app: &Client,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    workflow_run: WorkflowRunRef<Order, Receipt, OrderError>,
    graph_run: WorkflowRunRef<Vec<Order>, Receipt, NoError>,
    quarantine: QuarantineId,
) {
    match app
        .cancel(&task_run, CancelScope::OnlyIfNotRunning, "no longer needed")
        .await
    {
        Ok(CommandApplied::Applied { applied_at }) => {
            let _ = applied_at;
        }
        Ok(CommandApplied::AlreadyInTargetState) => {}
        Err(refusal) => {
            refusals!(refusal, CommandError::{RunAlreadyEnded, Command, OutcomeUnknown, Refused})
        }
    }
    let _ = (
        app.cancel(&workflow_run, RunningSteps::StopRunningSteps, "operator")
            .await,
        app.cancel(
            &graph_run,
            RunningSteps::LetRunningStepsFinish,
            "graceful stop of a graph",
        )
        .await,
        app.pause(&workflow_run, "pause").await,
        app.resume(&workflow_run, "resume").await,
        app.unblock(&workflow_run, &quarantine, "fixed").await,
        app.fail(&workflow_run, RunningSteps::StopRunningSteps, "give up")
            .await,
        app.move_to_version(&workflow_run, 2, "migrate").await,
    );
    match app
        .request_end(&workflow_run, Duration::from_secs(600), "shutdown")
        .await
    {
        Ok(recorded) => {
            let _ = (recorded.window_ends_at, recorded.earlier_request_kept);
        }
        Err(CommandError::Command(horsies::RequestEndRefusal::GraphRunRefusesEndRequest(
            refused,
        ))) => {}
        Err(refusal) => {}
    }
}

pub async fn schedules(app: &Client, order: Order, at: DateTime<Utc>) {
    let schedules = app.schedules();
    match schedules
        .create(
            "tenant",
            Fulfill::call(order.clone()),
            SchedulePattern::daily(3, 30),
            Tz::UTC,
            1,
            Some(Retention::days(30)),
            None,
            None,
            "enabled",
        )
        .await
    {
        Ok(created) => {
            let _ = created.first_fire_at;
        }
        Err(refusal) => {
            refusals!(refusal, ScheduleCreateError::{ScheduleNameTaken, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    match schedules
        .change(
            "tenant",
            Charge::call(order),
            SchedulePattern::hourly(5, 0),
            Tz::Europe__Berlin,
            2,
            Some(Retention::days(7)),
            Some(Duration::from_secs(60)),
            Some(5),
            "changed",
        )
        .await
    {
        Ok(applied) => {}
        Err(refusal) => {
            refusals!(refusal, ScheduleChangeError::{ScheduleOwnedByCode, ScheduleWasRemoved, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    let _ = schedules.remove("tenant", "removed").await;
    match schedules.pause("tenant", "maintenance").await {
        Ok(applied) => {}
        Err(refusal) => {
            refusals!(refusal, SchedulePauseError::{ScheduleWasRemoved, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    let _ = schedules.resume("tenant", "back").await;
    match schedules.fire("tenant", at, "by hand").await {
        Ok(fired) => {
            let _ = (
                fired.fire_time,
                fired.run,
                fired.skipped_before,
                fired.already_fired,
            );
        }
        Err(refusal) => {
            refusals!(refusal, ScheduleFireError::{FireTimeTakenByAnotherRun, RunLimitFull, IdRangeClosed, ScheduleWasRemoved, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    match schedules.state("tenant").await {
        Ok(state) => {
            let _ = (state.state, state.owner, state.target, state.next_fire_at);
        }
        Err(refusal) => {
            refusals!(refusal, ScheduleReadError::{ScheduleWasRemoved, InvalidCall, DeployError, TransientError})
        }
    }
    if let Ok(page) = schedules
        .fires("tenant", Some(at), None, PageRequest::first(10))
        .await
    {
        for fire in page.items {
            match fire {
                Fire::Fired(fired) => {
                    let _ = fired.already_fired;
                }
                Fire::Refused(refused) => match refused.code {
                    FireRefusalCode::IdRangeClosed => {}
                    FireRefusalCode::RunLimitFull => {}
                    FireRefusalCode::QueueNotServedForTaskMode => {}
                    FireRefusalCode::ValueOverRegisteredLimit => {}
                    FireRefusalCode::FireTimeTakenByAnotherRun => {}
                },
            }
        }
    }
}

pub async fn queues_limits_feed(
    app: &Client,
    position: horsies::FeedPosition,
    cursor: horsies::PageCursor,
) {
    match app.queues().state("payments").await {
        Ok(state) => {
            let _ = (state.state, state.waiting, state.claimed);
        }
        Err(refusal) => {
            refusals!(refusal, InfrastructureRefusal::{InvalidCall, DeployError, TransientError})
        }
    }
    match app.queues().pause("payments", "incident").await {
        Ok(applied) => {}
        Err(refusal) => {
            refusals!(refusal, OperatorCommandError::{OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    let _ = app.queues().resume("payments", "over").await;
    match app.limits().set_max_open("per_account", 10, "peak").await {
        Ok(changed) => {
            let _ = (changed.max_open, changed.holders_above);
        }
        Err(refusal) => {}
    }
    if let Ok(state) = app.limits().state("per_account").await {
        let _ = (state.max_open, state.initial_max_open, state.when_full);
    }
    if let Ok(page) = app
        .limits()
        .list_runs(
            "per_account",
            LimitKey::Text("acme"),
            Some(LimitRole::HoldsPlace),
            PageRequest::first(10),
        )
        .await
    {
        let _: horsies::FeedPosition = page.position;
    }
    let _ = (
        app.limits()
            .list_runs(
                "per_account",
                LimitKey::All,
                None,
                PageRequest::after(cursor.clone(), 10),
            )
            .await,
        app.limits()
            .list_runs(
                "per_account",
                LimitKey::Int(42),
                Some(LimitRole::WaitsForPlace),
                PageRequest::first(10),
            )
            .await,
        app.limits()
            .list_runs(
                "per_account",
                LimitKey::CreatedByNoRun,
                None,
                PageRequest::first(10),
            )
            .await,
    );
    match app
        .feed()
        .register(
            "audit",
            FeedStart::After(position.clone()),
            Duration::from_secs(86_400),
        )
        .await
    {
        Ok(registered) => {
            let _ = (registered.position, registered.already_registered);
        }
        Err(refusal) => {
            refusals!(refusal, FeedError::{OutcomeUnknownCallAgain, InvalidCall, DeployError, TransientError})
        }
    }
    let _ = (
        app.feed()
            .register("other", FeedStart::Now, Duration::from_secs(60))
            .await,
        app.feed()
            .register("old", FeedStart::Oldest, Duration::from_secs(60))
            .await,
    );
    match app
        .feed()
        .read("audit", &position, Duration::from_secs(20))
        .await
    {
        Ok(FeedRead::Window {
            events,
            last_position,
        }) => {
            for event in events {
                match event.event {
                    horsies::FeedEvent::TaskRun(horsies::TaskRunEvent::Sent {
                        run,
                        task_name,
                        origin,
                    }) => {}
                    horsies::FeedEvent::TaskRun(horsies::TaskRunEvent::Ended {
                        run,
                        end,
                        cause,
                    }) => match cause {
                        Some(TaskRunEndCause::DeclaredError(declared)) => {
                            let _: String = declared.code;
                        }
                        Some(TaskRunEndCause::StoppedAtStopRequest) => {}
                        Some(
                            TaskRunEndCause::BuiltIn(_)
                            | TaskRunEndCause::Cancel(_)
                            | TaskRunEndCause::Deadline(_),
                        )
                        | None => {}
                    },
                    horsies::FeedEvent::TaskRun(horsies::TaskRunEvent::AttemptSuperseded {
                        run,
                        attempt,
                        code,
                    }) => match code {
                        AttemptFailureCode::DeclaredError(declared) => {
                            let _: String = declared.code;
                        }
                        AttemptFailureCode::BuiltIn(_) => {}
                    },
                    horsies::FeedEvent::WorkflowRun(event) => {}
                    horsies::FeedEvent::ChildProcessIncident {
                        incident_id,
                        worker,
                        execution_mode,
                        exit_kind,
                        exit_value,
                        suspect_count,
                        suspects,
                    } => match suspects {
                        IncidentSuspects::Groups(groups) => {
                            let _ = groups.len();
                        }
                        IncidentSuspects::DroppedByRetention => {}
                    },
                    horsies::FeedEvent::ScheduleFireRefused { schedule, fire } => {
                        let _ = fire.code;
                    }
                    horsies::FeedEvent::HeldCallRefused {
                        call_id,
                        verb,
                        run,
                        definition,
                        item,
                        code,
                        refused_at,
                    } => match code {
                        horsies::HeldCallRefusalCode::Reason(_) => {}
                        horsies::HeldCallRefusalCode::Deploy(_) => {}
                        horsies::HeldCallRefusalCode::InvalidCall(_) => {}
                    },
                }
            }
        }
        Ok(FeedRead::Empty { position }) => {}
        Err(refusal) => {
            refusals!(refusal, FeedReadError::{FeedGap, FeedReaderNotRegistered, FeedPositionAheadOfReader, OutcomeUnknownCallAgain, InvalidCall, DeployError, TransientError})
        }
    }
    if let Ok(removed) = app.feed().unregister("audit").await {
        let _ = removed.already_absent;
    }
    match app.feed().current_position().await {
        Ok(_pos) => {}
        Err(refusal) => refusals!(refusal, ServiceRefusal::{DeployError, TransientError}),
    }
}

fn on_event(event: &horsies::FeedEvent) {}

pub async fn ops(app: Client, worker: WorkerId, at: DateTime<Utc>) {
    let ops = app.ops();
    let filters: [RunFilter; 5] = [
        RunFilter::open_task_runs()
            .definition(Charge::definition())
            .states(&[horsies::TaskRunOpenCode::Running])
            .into(),
        RunFilter::open_workflow_runs()
            .definition(Fulfill::definition())
            .states(&[horsies::OpenWorkflowRunState::Paused])
            .into(),
        RunFilter::quarantined_workflow_runs()
            .name("fulfill")
            .reasons(&[QuarantineReason::WorkflowCodeRaised])
            .before(at)
            .into(),
        RunFilter::ended_task_runs()
            .ends(horsies::NOT_COMPLETED_ENDS)
            .into(),
        RunFilter::ended_workflow_runs(horsies::ChildRuns::LeftOut)
            .ends(&[RunEndKind::Failed])
            .definition(Batch::definition())
            .into(),
    ];
    for filter in filters {
        if let Ok(page) = ops.list_runs(filter, PageRequest::first(100)).await {
            let _: (horsies::FeedPosition, Option<horsies::PageCursor>) =
                (page.position, page.next_page);
            for run in page.items {
                let _ = (
                    run.run,
                    run.name,
                    run.workflow_version,
                    run.state,
                    run.sent_at,
                    run.end,
                    run.quarantine,
                );
            }
        }
    }
    match ops.health().await {
        Ok(report) => {
            let _ = report.workers.first().map(|entry| match entry {
                WorkerEntry::Reported(w) => (
                    w.id.clone(),
                    w.profile.clone(),
                    w.state,
                    w.hostname.clone(),
                    w.pid,
                    w.telemetry_state,
                    w.seats_down,
                    w.child_process_count,
                ),
                WorkerEntry::WithoutSnapshot {
                    id,
                    state,
                    started_at,
                    last_beat_at,
                } => (
                    id.clone(),
                    None,
                    *state,
                    String::new(),
                    0,
                    TelemetryState::Off,
                    0,
                    0,
                ),
            });
            let _ = report
                .checks
                .first()
                .map(|check| (check.name, check.status, check.detail.clone()));
        }
        Err(refusal) => refusals!(refusal, ServiceRefusal::{DeployError, TransientError}),
    }
    match ops.drain_worker(&worker, "deploy").await {
        Ok(applied) => {}
        Err(refusal) => {
            refusals!(refusal, DrainError::{WorkerNotFound, WorkerAlreadyDeclaredDead, OutcomeUnknown, InvalidCall, DeployError, TransientError})
        }
    }
    if let Ok(registered) = ops.registered_workflow("fulfill", Some(1)).await {
        let _ = registered.versions.first().map(|version| {
            (
                version.version,
                version.queue.clone(),
                version.execution,
                version.registered_at,
            )
        });
    }
    let _ = ops.database_time().await;
    match ops.check_live().await {
        Ok(LiveCheck::Passed(passed, _installation)) => {}
        Ok(LiveCheck::Problems(problems, _installation)) => {}
        Err(refusal) => refusals!(refusal, ServiceRefusal::{DeployError, TransientError}),
    }
    if let Ok(report) = ops.replay_test(1_000).await {
        let _ = (report.clean(), report.tested, report.not_tested);
        let _ = report.groups.first().map(|group| {
            (
                group.workflow_name.clone(),
                group.workflow_version,
                group.first_difference.clone(),
                group.runs.len(),
                group.total,
            )
        });
        let _ = report.could_not_test.first().map(|group| {
            let reason = match group.reason {
                ReplayCouldNotTestReason::NoBodyInThisBuild => "no body",
                ReplayCouldNotTestReason::ReadFailed => "read failed",
                ReplayCouldNotTestReason::RunEndedDuringTest => "run ended",
                ReplayCouldNotTestReason::BodyNewSegmentRefused => "new segment refused",
                ReplayCouldNotTestReason::BodyWorkflowFailed => "workflow failed",
                ReplayCouldNotTestReason::BodyCallInvalid => "call invalid",
                ReplayCouldNotTestReason::BodyCallDeferred => "call deferred",
                ReplayCouldNotTestReason::RecordUnreadable => "record unreadable",
            };
            let step = match group.step {
                ReplayStopStep::NoStepReached => None,
                ReplayStopStep::Step(number) => Some(number),
            };
            (
                group.workflow_name.clone(),
                group.workflow_version,
                step,
                reason,
                group.runs.len(),
                group.total,
            )
        });
    }
    ops.on_notice(on_event);
    let link: Result<TraceLink, horsies::InvalidCall<horsies::ParseInvalid>> =
        "https://traces.example.com/{trace_id}".parse();
    let link = link.unwrap_or_else(|_| unreachable!());
    let _: String = link.to_string();
    let ui = ops
        .web_ui(false)
        .trace_link(&link)
        .style_sheet_url("/brand.css");
    let answer = ui
        .handle(WebUiRequest {
            method: "POST".to_owned(),
            headers: vec![("x-horsies-intent".to_owned(), "command".to_owned())],
            body: b"{}".to_vec(),
            base_path: "/ops".to_owned(),
            ..WebUiRequest::get("/ops/api/meta")
        })
        .await;
    let _: (u16, Vec<(String, String)>, Vec<u8>) = (answer.status, answer.headers, answer.body);
    let filter = RunFilter::children_of(&Fulfill::ref_of(
        horsies::WorkflowRunId::parse("x").unwrap_or_else(|_| unreachable!()),
    ));
    match app.serve().await {
        Ok(stopped) => {
            let _ = (stopped.cause, stopped.stopped_at);
        }
        Err(refusal) => {}
    }
    app.close().await;
}

pub fn more_filters(
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    workflow_run: WorkflowRunRef<Order, Receipt, OrderError>,
) -> [RunFilter; 3] {
    [
        RunFilter::steps_of(&workflow_run),
        RunFilter::reruns_of(&task_run),
        RunFilter::reruns_of(&workflow_run),
    ]
}

/// A workflow run end cause names every form, `BuiltIn` included; the run limit key refusals are `InvalidCall` codes.
pub fn workflow_end_cause_and_limit_key_codes(
    cause: WorkflowRunEndCause,
    code: horsies::InvalidCallCode,
) -> &'static str {
    let key_refusal = match code {
        horsies::InvalidCallCode::RunLimitHasNoKeyField => "no key field",
        horsies::InvalidCallCode::RunLimitNotKeyedByCreatingRun => "not keyed by creating run",
        _ => "",
    };
    match cause {
        WorkflowRunEndCause::BuiltIn(_) => key_refusal,
        WorkflowRunEndCause::Failure(_)
        | WorkflowRunEndCause::Cancel(_)
        | WorkflowRunEndCause::Deadline(_)
        | WorkflowRunEndCause::DeclaredError(_) => "",
    }
}

/// A cancel that lifts the quarantine of a run quarantined while ending has two causes, one per source.
pub fn quarantine_lift_is_cancel(cause: StateChangeCause) -> bool {
    matches!(
        cause,
        StateChangeCause::QuarantineLiftedByOperatorCancel
            | StateChangeCause::QuarantineLiftedByRunCancel
    )
}

/// `Once::forever(key)` names an ended run: only another key can start a run. The answer has `ended_run`, no window end.
pub async fn signal_or_start_key_kept_forever(
    app: &Client,
    order: Order,
) -> Option<(WorkflowRunId, RetryCondition, RefusalCode)> {
    match app
        .signal_or_start(
            Fulfill::call(order),
            Once::new("k", Duration::from_secs(60)),
            NUDGE.with(Nudge {
                text: "n".to_string(),
            }),
        )
        .await
    {
        Err(SignalOrStartError::KeyRunEndedKeyKeptForever(kept)) => Some((
            kept.ended_run.clone(),
            Refusal::retry(&kept),
            Refusal::code(&kept),
        )),
        Err(
            SignalOrStartError::KeyConflict(_)
            | SignalOrStartError::KeyRunEnding(_)
            | SignalOrStartError::KeyRunEndedInsideWindow(_)
            | SignalOrStartError::RunLimitFull(_)
            | SignalOrStartError::SignalBufferFull(_)
            | SignalOrStartError::SignalDedupKeyConflict(_)
            | SignalOrStartError::OutcomeUnknown(_)
            | SignalOrStartError::InvalidCall(_)
            | SignalOrStartError::DeployError(_)
            | SignalOrStartError::TransientError(_),
        ) => None,
        Ok(_) => None,
    }
}

/// The four sibling codes split from a merged cause; each has its own variant.
pub fn split_check_codes(code: CheckProblemCode) -> &'static str {
    match code {
        CheckProblemCode::NodeValueNotRequiredByWaitsFor => "value not required",
        CheckProblemCode::QuorumNotAboveZero => "quorum zero",
        CheckProblemCode::PoolerSessionUrlEqualsDatabaseUrl => "session url",
        CheckProblemCode::DurationNotWholeMicroseconds => "microseconds",
        _ => "",
    }
}

/// The three definition-shape codes that `check` gives; none of them is a `DeployCode` any more.
pub fn definition_shape_check_codes(code: CheckProblemCode) -> &'static str {
    match code {
        CheckProblemCode::WorkerServesNoQueue => "no queue",
        CheckProblemCode::EndHookTargetNotQueuedTask => "target",
        CheckProblemCode::WorkflowFormMismatch => "form",
        _ => "",
    }
}

/// A transient failure before the caller's statements: retry `Later`; the caller's transaction is untouched.
pub async fn caller_transaction_transient(
    app: &Client,
    connection: &mut TestConnection,
    order: Order,
) -> Option<RetryCondition> {
    let mut tx = app.transaction(connection);
    match tx.now().send(Charge::call(order)).await {
        Err(TransactionCallError::TransientError(transient)) => Some(Refusal::retry(&transient)),
        Err(
            TransactionCallError::CallerTransactionFailed(_)
            | TransactionCallError::InvalidCall(_)
            | TransactionCallError::DeployError(_),
        ) => None,
        Ok(_) => None,
    }
}

/// An unreadable connection setting and a refused libpq variable are a `DeployCode` each; the four live-check codes name what the check cannot read or accept.
pub fn settings_and_live_check_codes(code: DeployCode, check: CheckProblemCode) -> &'static str {
    let settings = match code {
        DeployCode::DatabaseConnectionSettingsUnreadable => "settings",
        DeployCode::DatabaseConnectionVariableRefused => "variable",
        _ => "",
    };
    match check {
        CheckProblemCode::GraphBuilderRemovedWithUnbuiltRuns => "builder removed",
        CheckProblemCode::AppDatabaseIsHorsiesDatabase
        | CheckProblemCode::AppDatabaseUnreadable
        | CheckProblemCode::AppDatabaseRelayWithoutListen => "app database",
        CheckProblemCode::ServerConnectionLimitUnreadable => "connection limit",
        _ => settings,
    }
}
