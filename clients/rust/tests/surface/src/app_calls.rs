//! Calls of the async client: its configuration, writes, repairs, reruns, signals, caller transactions, waits, reads,
//! commands and sub-surfaces. Each outcome and each reason set is matched with no wildcard, so a new variant fails this
//! crate.

use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use perennial::sets::*;
use perennial::*;

use crate::blocking_calls::Reconcile;
use crate::definition_calls::registry;
use crate::fixtures::*;
use crate::{read, read_reason};

/// A value codec that keeps the bytes as they are.
pub struct PlainCodec;

impl ValueCodec for PlainCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Result<Vec<u8>, CodecFailure> {
        let _known = (context.role, context.root.to_string());
        Ok(data.to_vec())
    }
    fn decode(&self, data: &[u8], _context: &CodecContext) -> Result<Decoded, CodecFailure> {
        match data {
            [] => Ok(Decoded::KeyDestroyed),
            [0, ..] => Err(CodecFailure {
                message: "the text has no key id".to_owned(),
            }),
            bytes => Ok(Decoded::Bytes(bytes.to_vec())),
        }
    }
}

fn start_child_process() -> Result<(), ChildStartFailure> {
    Ok(())
}

/// Every setting of the database.
pub fn cluster() -> Cluster {
    let day = Duration::from_secs(86_400);
    Cluster::new()
        .stored_value_limit(StoredValueLimit::AtMostBytes(1 << 20))
        .repeat_records(day)
        .worker_snapshots(day)
        .incident_records(day)
        .batches_at_once(2)
        .lock_entries_for_other_apps(10)
        .cluster_cap(Cap::AtMost(100))
}

/// A worker with every group of child processes and every setting.
pub fn worker() -> Worker {
    let spec = SharedProcessSpec {
        count: 1,
        seats_per_process: 8,
        max_drain_time: Duration::from_secs(10),
    };
    let shared_async = SharedAsyncProcesses::new(spec.clone())
        .database_step_connections(2)
        .recycle_after_count(1_000)
        .recycle_above_memory_bytes(1 << 30);
    let shared_thread = SharedThreadProcesses::new(spec)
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
    Worker::new("w")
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
        .parent_cpu(ParentCpu::OwnCore)
}

/// Every setting of a client.
pub fn config(url: &str) -> Config {
    let database = Database::new(url)
        .pool_size(2)
        .acquire_timeout(Duration::from_secs(5))
        .recycle_after(Duration::from_secs(600))
        .tcp_user_timeout(Duration::from_secs(10))
        .pooler_session_url(url)
        .log_statements(true);
    let telemetry = Telemetry::new()
        .logs(LogFormat::Json)
        .metrics(MetricsEndpoint::new(9_100).host("0.0.0.0"))
        .otlp_trace_endpoint("http://otel:4317");
    let orders =
        AppDatabase::new("orders", url, RelayWake::ListenOnDatabaseUrl).schema("perennial");
    let billing = AppDatabase::new("billing", url, RelayWake::Poll(Duration::from_secs(1)));
    Config::new(database)
        .give_up_after(Duration::from_secs(2))
        .worker(worker())
        .scheduler(Scheduler::new().check_interval(Duration::from_secs(2)))
        .app_database(orders)
        .app_database(billing)
        .telemetry(telemetry)
        .value_codec(PlainCodec)
        .refuse_sends_and_starts()
}

pub fn create(order: Order, url: &str) -> Result<Client, InvalidConfig> {
    let app = Client::create(registry(order), config(url))?;
    Ok(app.with_give_up_after(Duration::ZERO))
}

fn once(key: &str) -> Once {
    Once::keep(key, Duration::from_secs(60))
}

/// The sends of a client, and the repair of a lost one.
pub async fn sends(app: &Client, order: Order) {
    match app.send(Charge::call(order.clone())).await {
        SendOutcome::Sent(sent) => {
            let _run: TaskRunRef<Order, Receipt, ChargeError> = sent.run;
        }
        SendOutcome::NotSent(reason) => {
            reasons!(reason, SendReason::{InvalidCall, RunLimitFull, DeployError, TransientError})
        }
        SendOutcome::MaybeSent(maybe) => repair_send(app, maybe).await,
    }
    match app.send_keyed(Charge::call(order.clone()), once("c")).await {
        KeyedSendOutcome::Sent(sent) => read(sent.run),
        KeyedSendOutcome::AlreadySent(already) => read(already.run),
        KeyedSendOutcome::KeyConflict(conflict) => read(conflict.run),
        KeyedSendOutcome::NotSent(reason) => {
            reasons!(reason, KeyedSendReason::{InvalidCall, RunLimitFull, DeployError, TransientError})
        }
        KeyedSendOutcome::MaybeKeyedSent(maybe) => read((maybe.run, maybe.reason.retry())),
    }
    match app.send_batch(vec![Charge::call(order.clone())]).await {
        BatchSendOutcome::BatchSent(sent) => read(sent.answers),
        BatchSendOutcome::NotSent(reason) => {
            reasons!(reason, BatchSendReason::{BatchItemRefused, BatchItemRunLimitFull, InvalidCall, DeployError, TransientError})
        }
        BatchSendOutcome::MaybeBatchSent(maybe) => match app.repeat(maybe).await {
            BatchSendOutcome::BatchSent(sent) => read(sent.answers),
            BatchSendOutcome::NotSent(reason) => {
                reasons!(reason, RepeatBatchSendReason::{RepeatRefusedFirstCallNotCommitted, BatchItemRefused, BatchItemRunLimitFull, InvalidCall, DeployError})
            }
            BatchSendOutcome::MaybeBatchSent(maybe) => maybe_reason(maybe.reason),
        },
    }
    let items = vec![(Charge::call(order), once("i"))];
    match app.send_batch_keyed(items).await {
        KeyedBatchSendOutcome::KeyedBatchSent(sent) => read(sent.answers),
        KeyedBatchSendOutcome::NotSent(reason) => {
            reasons!(reason, KeyedBatchSendReason::{BatchItemRefused, BatchItemKeyConflict, BatchItemRunLimitFull, InvalidCall, DeployError, TransientError})
        }
        KeyedBatchSendOutcome::MaybeKeyedBatchSent(maybe) => read(maybe.runs),
    }
}

async fn repair_send(app: &Client, maybe: MaybeSent<TaskRunRef<Order, Receipt, ChargeError>>) {
    let _stored = maybe.to_text();
    match app.repeat(maybe).await {
        SendOutcome::Sent(sent) => read(sent.run),
        SendOutcome::NotSent(reason) => {
            reasons!(reason, RepeatSendReason::{RepeatRefusedFirstCallNotCommitted, RunLimitFull, InvalidCall, DeployError})
        }
        SendOutcome::MaybeSent(maybe) => maybe_reason(maybe.reason),
    }
}

/// Why a repair has no certain answer either.
fn maybe_reason(reason: MaybeReason) {
    match reason {
        MaybeReason::LostReply(lost) => read(lost.detail),
        MaybeReason::OutcomeUnknowable(unknowable) => read(unknowable.run_ids),
    }
}

/// The starts of a client.
pub async fn starts(app: &Client, order: Order) {
    match app.start(Fulfill::call(order.clone())).await {
        StartOutcome::Started(started) => {
            let _run: DurableRunRef<Order, Receipt, OrderError> = started.run;
        }
        StartOutcome::NotStarted(reason) => {
            reasons!(reason, StartReason::{InvalidCall, RunLimitFull, DeployError, TransientError})
        }
        StartOutcome::MaybeStarted(maybe) => match app.repeat(maybe).await {
            StartOutcome::Started(started) => read(started.run),
            StartOutcome::NotStarted(reason) => {
                reasons!(reason, RepeatStartReason::{RepeatRefusedFirstCallNotCommitted, RunLimitFull, InvalidCall, DeployError})
            }
            StartOutcome::MaybeStarted(maybe) => maybe_reason(maybe.reason),
        },
    }
    match app
        .start_keyed(Batch::call(vec![order.clone()]), once("b"))
        .await
    {
        KeyedStartOutcome::Started(started) => {
            let _run: GraphRunRef<Vec<Order>, Receipt> = started.run;
        }
        KeyedStartOutcome::AlreadyStarted(already) => read(already.run),
        KeyedStartOutcome::KeyConflict(conflict) => read(conflict.run),
        KeyedStartOutcome::NotStarted(reason) => {
            reasons!(reason, KeyedStartReason::{InvalidCall, RunLimitFull, DeployError, TransientError})
        }
        KeyedStartOutcome::MaybeKeyedStarted(maybe) => read(maybe.run),
    }
    match app.start_batch(vec![Fulfill::call(order.clone())]).await {
        BatchStartOutcome::BatchStarted(started) => read(started.answers),
        BatchStartOutcome::NotStarted(reason) => {
            reasons!(reason, BatchStartReason::{BatchItemRefused, BatchItemRunLimitFull, InvalidCall, DeployError, TransientError})
        }
        BatchStartOutcome::MaybeBatchStarted(maybe) => match app.repeat(maybe).await {
            BatchStartOutcome::BatchStarted(started) => read(started.answers),
            BatchStartOutcome::NotStarted(reason) => {
                reasons!(reason, RepeatBatchStartReason::{RepeatRefusedFirstCallNotCommitted, BatchItemRefused, BatchItemRunLimitFull, InvalidCall, DeployError})
            }
            BatchStartOutcome::MaybeBatchStarted(maybe) => maybe_reason(maybe.reason),
        },
    }
    let items = vec![(Reconcile::call(order), once("i"))];
    match app.start_batch_keyed(items).await {
        KeyedBatchStartOutcome::KeyedBatchStarted(started) => read(started.answers),
        KeyedBatchStartOutcome::NotStarted(reason) => {
            reasons!(reason, KeyedBatchStartReason::{BatchItemRefused, BatchItemKeyConflict, BatchItemRunLimitFull, InvalidCall, DeployError, TransientError})
        }
        KeyedBatchStartOutcome::MaybeKeyedBatchStarted(maybe) => read(maybe.runs),
    }
}

/// The signals of a client, and the wait for a reply.
pub async fn signals(app: &Client, order: Order, run: DurableRunRef<Order, Receipt, OrderError>) {
    let approval = APPROVAL_OF_ORDER.with_match_key(Approval { approved: true }, "a");
    match app.signal(&run, approval).await {
        SignalOutcome::Signaled(signaled) => reply(app, &signaled).await,
        SignalOutcome::NotSignaled(reason) => {
            reasons!(reason, SignalReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, InvalidCall, DeployError, TransientError})
        }
        SignalOutcome::MaybeSignaled(maybe) => match app.repeat(maybe).await {
            SignalOutcome::Signaled(signaled) => read(signaled.run_id),
            SignalOutcome::NotSignaled(reason) => {
                reasons!(reason, RepeatSignalReason::{RepeatRefusedFirstCallNotCommitted, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, InvalidCall, DeployError})
            }
            SignalOutcome::MaybeSignaled(maybe) => maybe_reason(maybe.reason),
        },
    }
    let undeduped = NUDGE.with(Nudge {
        text: "x".to_owned(),
    });
    let answer = app
        .signal_or_start(Fulfill::call(order.clone()), once("r"), undeduped)
        .await;
    if let SignalOrStartOutcome::MaybeSignaledOrStarted(maybe) = answer {
        match app.repeat(maybe).await {
            SignalOrStartOutcome::SignaledOpenRun(signaled) => read(signaled.run),
            SignalOrStartOutcome::StartedWithSignal(started) => read(started.run),
            SignalOrStartOutcome::NotSignaledOrStarted(reason) => {
                reasons!(reason, RepeatSignalOrStartReason::{RepeatRefusedFirstCallNotCommitted, KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, InvalidCall, DeployError})
            }
            SignalOrStartOutcome::MaybeSignaledOrStarted(maybe) => maybe_reason(maybe.reason),
        }
    }
    let nudge = NUDGE
        .with(Nudge {
            text: "x".to_owned(),
        })
        .dedup_key("n-1");
    match app
        .signal_or_start(Fulfill::call(order), once("s"), nudge)
        .await
    {
        SignalOrStartOutcome::SignaledOpenRun(signaled) => {
            read((signaled.run, signaled.sent.run_id))
        }
        SignalOrStartOutcome::StartedWithSignal(started) => {
            read((started.run, started.sent.run_id))
        }
        SignalOrStartOutcome::NotSignaledOrStarted(reason) => {
            reasons!(reason, SignalOrStartReason::{KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, InvalidCall, DeployError, TransientError})
        }
        SignalOrStartOutcome::MaybeSignaledOrStarted(maybe) => read(maybe.run),
    }
}

async fn reply(app: &Client, signaled: &Signaled<Ack>) {
    let _known = (&signaled.run_id, signaled.buffered);
    match signaled.delivery {
        SignalDelivery::Delivered | SignalDelivery::Buffered | SignalDelivery::Duplicate => {}
    }
    match app.wait_reply(signaled, Duration::from_secs(5)).await {
        Ok(ReplyWaitAnswer::Replied(ack)) => read(ack.accepted),
        Ok(ReplyWaitAnswer::ReplyNotComing(not_coming)) => match not_coming.cause {
            ReplyNotComingCause::SignalNotConsumed | ReplyNotComingCause::ConsumedWithNoReply => {}
        },
        Ok(ReplyWaitAnswer::StillOpen(open)) => read(open.state),
        Err(reason) => {
            reasons!(reason, ReplyWaitReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, ValueErased, InvalidCall, DeployError, TransientError})
        }
    }
}

/// The reruns of a client, by the kind of the source run.
pub async fn reruns(
    app: &Client,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    workflow_run: DurableRunRef<Order, Receipt, OrderError>,
) {
    match app.rerun(&task_run, "retry by hand").await {
        RerunOutcome::Rerun(rerun) => {
            let _run: TaskRunRef<Order, Receipt, ChargeError> = rerun.run;
        }
        RerunOutcome::NotRerun(reason) => {
            reasons!(reason, TaskRerunReason::{RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunLimitFull, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
        RerunOutcome::MaybeRerun(maybe) => match app.repeat(maybe).await {
            RerunOutcome::Rerun(rerun) => read(rerun.run),
            RerunOutcome::NotRerun(reason) => {
                reasons!(reason, RepeatTaskRerunReason::{RepeatRefusedFirstCallNotCommitted, RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunLimitFull, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, DeployError})
            }
            RerunOutcome::MaybeRerun(maybe) => maybe_reason(maybe.reason),
        },
    }
    match app.rerun_keyed(&task_run, once("rt"), "retry").await {
        KeyedRerunOutcome::Rerun(rerun) => read(rerun.run),
        KeyedRerunOutcome::AlreadyRerun(already) => read(already.run),
        KeyedRerunOutcome::KeyConflict(conflict) => read(conflict.run),
        KeyedRerunOutcome::NotRerun(reason) => {
            reasons!(reason, KeyedTaskRerunReason::{RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunLimitFull, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
        KeyedRerunOutcome::MaybeKeyedRerun(maybe) => read(maybe.run),
    }
    match app.rerun(&workflow_run, "retry by hand").await {
        RerunOutcome::Rerun(rerun) => read(rerun.run),
        RerunOutcome::NotRerun(reason) => {
            reasons!(reason, WorkflowRerunReason::{RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
        RerunOutcome::MaybeRerun(maybe) => match app.repeat(maybe).await {
            RerunOutcome::Rerun(rerun) => read(rerun.run),
            RerunOutcome::NotRerun(reason) => {
                reasons!(reason, RepeatWorkflowRerunReason::{RepeatRefusedFirstCallNotCommitted, RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, DeployError})
            }
            RerunOutcome::MaybeRerun(maybe) => maybe_reason(maybe.reason),
        },
    }
    match app.rerun_keyed(&workflow_run, once("rw"), "retry").await {
        KeyedRerunOutcome::Rerun(rerun) => read(rerun.run),
        KeyedRerunOutcome::AlreadyRerun(already) => read(already.run),
        KeyedRerunOutcome::KeyConflict(conflict) => read(conflict.run),
        KeyedRerunOutcome::NotRerun(reason) => {
            reasons!(reason, KeyedWorkflowRerunReason::{RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
        KeyedRerunOutcome::MaybeKeyedRerun(maybe) => read(maybe.run),
    }
}

/// The calls that a transaction on the Perennial database writes in itself.
pub async fn transaction_now(
    app: &Client,
    connection: &mut TestConnection,
    order: Order,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    workflow_run: DurableRunRef<Order, Receipt, OrderError>,
) {
    let mut tx = app.transaction(connection);
    let _rows = tx.connection().execute("SELECT 1", &[]).await;
    match tx.now().send(Charge::call(order.clone())).await {
        Ok(sent) => read(sent.run),
        Err(reason) => {
            reasons!(reason, TxSendReason::{CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    match tx.now().send_batch(vec![Charge::call(order.clone())]).await {
        Ok(sent) => read(sent.runs),
        Err(reason) => {
            reasons!(reason, TxBatchSendReason::{BatchItemRefused, CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    match tx.now().start(Fulfill::call(order.clone())).await {
        Ok(started) => read(started.run),
        Err(reason) => {
            reasons!(reason, TxStartReason::{CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    match tx.now().start_batch(vec![Fulfill::call(order)]).await {
        Ok(started) => read(started.runs),
        Err(reason) => {
            reasons!(reason, TxBatchStartReason::{BatchItemRefused, CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    match tx.now().rerun(&task_run, "again").await {
        Ok(rerun) => read(rerun.run),
        Err(reason) => {
            reasons!(reason, TxTaskRerunReason::{RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    match tx.now().rerun(&workflow_run, "again").await {
        Ok(rerun) => read(rerun.run),
        Err(reason) => {
            reasons!(reason, TxWorkflowRerunReason::{RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
}

/// The calls that a transaction on the Perennial database holds until its commit.
pub async fn transaction_after_commit(
    app: &Client,
    connection: &mut TestConnection,
    order: Order,
    run: DurableRunRef<Order, Receipt, OrderError>,
) {
    let mut tx = app.transaction(connection);
    match tx
        .after_commit()
        .send_keyed(Charge::call(order.clone()), once("s"))
        .await
    {
        Ok(held) => read((held.run, held.call.to_string())),
        Err(reason) => {
            reasons!(reason, TxKeyedSendReason::{CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    let items = vec![(Charge::call(order.clone()), once("bk"))];
    match tx.after_commit().send_batch_keyed(items).await {
        Ok(held) => read((held.runs, held.call.to_string())),
        Err(reason) => {
            reasons!(reason, TxKeyedBatchSendReason::{BatchItemRefused, CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    match tx
        .after_commit()
        .start_keyed(Fulfill::call(order.clone()), once("t"))
        .await
    {
        Ok(held) => read((held.run, held.call.to_string())),
        Err(reason) => {
            reasons!(reason, TxKeyedStartReason::{CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    let items = vec![(Fulfill::call(order.clone()), once("sk"))];
    let _held = tx.after_commit().start_batch_keyed(items).await;
    let nudge = Nudge {
        text: "x".to_owned(),
    };
    match tx
        .after_commit()
        .signal(&run, NUDGE.with(nudge.clone()))
        .await
    {
        Ok(held) => read(held.call.to_string()),
        Err(reason) => {
            reasons!(reason, TxSignalReason::{CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    let start = Fulfill::call(order);
    match tx
        .after_commit()
        .signal_or_start(start, once("o"), NUDGE.with(nudge))
        .await
    {
        Ok(held) => read((held.run, held.call.to_string())),
        Err(reason) => {
            reasons!(reason, TxSignalOrStartReason::{CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    match tx
        .after_commit()
        .rerun_keyed(&run, once("rk"), "keyed")
        .await
    {
        Ok(held) => read((held.run, held.call.to_string())),
        Err(reason) => {
            reasons!(reason, TxKeyedRerunReason::{RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
}

async fn held_start(app: &Client, call: &HeldStart<DurableRunRef<Order, Receipt, OrderError>>) {
    match app.held_answer(call).await {
        Ok(HeldAnswer::Resolved(StartOutcome::Started(started))) => read(started.run),
        Ok(HeldAnswer::Resolved(StartOutcome::NotStarted(reason))) => {
            reasons!(reason, HeldNewRunReason::{RunLimitFull, IdRangeClosed, ValueErased, ApplyRefused})
        }
        Ok(HeldAnswer::Resolved(StartOutcome::MaybeStarted(maybe))) => read(maybe.reason.run_ids),
        Ok(HeldAnswer::CallNotCommittedYet) => {}
        Ok(HeldAnswer::CallNotYetApplied) => {}
        Ok(HeldAnswer::CallNotCommitted) => {}
        Err(reason) => {
            reasons!(reason, HeldAnswerReadReason::{InvalidCall, DeployError, TransientError})
        }
    }
}

/// The outcome of the apply of a held call, when Perennial applied it.
async fn resolved<D: HeldCall>(app: &Client, call: &D) -> Option<D::ApplyOutcome> {
    match app.held_answer(call).await {
        Ok(HeldAnswer::Resolved(outcome)) => Some(outcome),
        Ok(
            HeldAnswer::CallNotCommittedYet
            | HeldAnswer::CallNotYetApplied
            | HeldAnswer::CallNotCommitted,
        ) => None,
        Err(reason) => {
            read(reason.to_string());
            None
        }
    }
}

/// The outcome of each kind of held call, read back from its stored text.
pub async fn stored_held_answers(app: &Client, held: &AnyHeldCall) {
    read(held.id());
    match held {
        AnyHeldCall::Send(call) => match resolved(app, call).await {
            None => {}
            Some(SendOutcome::Sent(sent)) => read(sent.run),
            Some(SendOutcome::NotSent(reason)) => {
                reasons!(reason, HeldNewRunReason::{RunLimitFull, IdRangeClosed, ValueErased, ApplyRefused})
            }
            Some(SendOutcome::MaybeSent(maybe)) => read(maybe.reason.run_ids),
        },
        AnyHeldCall::SendKeyed(call) => match resolved(app, call).await {
            None => {}
            Some(KeyedSendOutcome::Sent(sent)) => read(sent.run),
            Some(KeyedSendOutcome::AlreadySent(already)) => read(already.run),
            Some(KeyedSendOutcome::KeyConflict(conflict)) => read(conflict.run),
            Some(KeyedSendOutcome::NotSent(reason)) => read_reason(&reason),
            Some(KeyedSendOutcome::MaybeKeyedSent(maybe)) => read(maybe.reason.run_ids),
        },
        AnyHeldCall::SendBatch(call) => match resolved(app, call).await {
            None => {}
            Some(BatchSendOutcome::BatchSent(sent)) => read(sent.answers),
            Some(BatchSendOutcome::NotSent(reason)) => {
                reasons!(reason, HeldBatchReason::{BatchItemRunLimitFull, IdRangeClosed, ValueErased, ApplyRefused})
            }
            Some(BatchSendOutcome::MaybeBatchSent(maybe)) => read(maybe.reason.run_ids),
        },
        AnyHeldCall::SendBatchKeyed(call) => match resolved(app, call).await {
            None => {}
            Some(KeyedBatchSendOutcome::KeyedBatchSent(sent)) => read(sent.answers),
            Some(KeyedBatchSendOutcome::NotSent(reason)) => {
                reasons!(reason, HeldKeyedBatchReason::{BatchItemKeyConflict, BatchItemRunLimitFull, IdRangeClosed, ValueErased, ApplyRefused})
            }
            Some(KeyedBatchSendOutcome::MaybeKeyedBatchSent(maybe)) => read(maybe.reason.run_ids),
        },
        AnyHeldCall::Start(call) => read(resolved(app, call).await),
        AnyHeldCall::StartKeyed(call) => read(resolved(app, call).await),
        AnyHeldCall::StartBatch(call) => read(resolved(app, call).await),
        AnyHeldCall::StartBatchKeyed(call) => read(resolved(app, call).await),
        AnyHeldCall::Signal(call) => match resolved(app, call).await {
            None => {}
            Some(SignalOutcome::Signaled(signaled)) => read(signaled.run_id),
            Some(SignalOutcome::NotSignaled(reason)) => {
                reasons!(reason, HeldSignalReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, RunAlreadyEnded, SignalRefusedWorkflowRunEnding, SignalBufferFull, SignalDedupKeyConflict, ValueErased, ApplyRefused})
            }
            Some(SignalOutcome::MaybeSignaled(maybe)) => read(maybe.reason.run_ids),
        },
        AnyHeldCall::SignalOrStart(call) => match resolved(app, call).await {
            None => {}
            Some(SignalOrStartOutcome::SignaledOpenRun(signaled)) => read(signaled.run),
            Some(SignalOrStartOutcome::StartedWithSignal(started)) => read(started.run),
            Some(SignalOrStartOutcome::NotSignaledOrStarted(reason)) => {
                reasons!(reason, HeldSignalOrStartReason::{KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, SignalBufferFull, SignalDedupKeyConflict, IdRangeClosed, ValueErased, ApplyRefused});
            }
            Some(SignalOrStartOutcome::MaybeSignaledOrStarted(maybe)) => {
                read(maybe.reason.run_ids);
            }
        },
        AnyHeldCall::RerunTask(call) => match resolved(app, call).await {
            None => {}
            Some(RerunOutcome::Rerun(rerun)) => read(rerun.run),
            Some(RerunOutcome::NotRerun(reason)) => {
                reasons!(reason, HeldRerunReason::{RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunOfAnotherDefinition, IdRangeClosed, ApplyRefused})
            }
            Some(RerunOutcome::MaybeRerun(maybe)) => read(maybe.reason.run_ids),
        },
        AnyHeldCall::RerunWorkflow(call) => read(resolved(app, call).await),
        AnyHeldCall::RerunKeyedTask(call) => match resolved(app, call).await {
            None => {}
            Some(KeyedRerunOutcome::Rerun(rerun)) => read(rerun.run),
            Some(KeyedRerunOutcome::AlreadyRerun(already)) => read(already.run),
            Some(KeyedRerunOutcome::KeyConflict(conflict)) => read(conflict.run),
            Some(KeyedRerunOutcome::NotRerun(reason)) => {
                reasons!(reason, HeldKeyedRerunReason::{RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunOfAnotherDefinition, IdRangeClosed, ValueErased, ApplyRefused})
            }
            Some(KeyedRerunOutcome::MaybeKeyedRerun(maybe)) => read(maybe.reason.run_ids),
        },
        AnyHeldCall::RerunKeyedWorkflow(call) => read(resolved(app, call).await),
    }
}

/// The calls of a transaction on an app database: each one is held.
pub async fn outbox(
    app: &Client,
    connection: &mut TestConnection,
    order: Order,
    run: DurableRunRef<Order, Receipt, OrderError>,
) {
    let mut tx = app.transaction_in(connection, "orders");
    let _rows = tx.connection().query("SELECT 1", &[]).await;
    match tx.after_commit().send(Charge::call(order.clone())).await {
        Ok(held) => read((held.run, held.call.to_string())),
        Err(reason) => {
            reasons!(reason, OutboxCallReason::{CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    match tx
        .after_commit()
        .send_batch(vec![Charge::call(order.clone())])
        .await
    {
        Ok(held) => read((held.runs, held.call.to_string())),
        Err(reason) => {
            reasons!(reason, OutboxBatchReason::{BatchItemRefused, CallerTransactionFailed, InvalidCall, DeployError})
        }
    }
    let call = || Charge::call(order.clone());
    let start = || Fulfill::call(order.clone());
    let nudge = || {
        NUDGE.with(Nudge {
            text: "x".to_owned(),
        })
    };
    let _send_keyed = tx.after_commit().send_keyed(call(), once("1")).await;
    let _batch_keyed = tx
        .after_commit()
        .send_batch_keyed(vec![(call(), once("2"))])
        .await;
    if let Ok(held) = tx.after_commit().start(start()).await {
        held_start(app, &held.call).await;
    }
    let _start_keyed = tx.after_commit().start_keyed(start(), once("3")).await;
    let _start_batch = tx.after_commit().start_batch(vec![start()]).await;
    let _starts_keyed = tx
        .after_commit()
        .start_batch_keyed(vec![(start(), once("4"))])
        .await;
    let _signal = tx.after_commit().signal(&run, nudge()).await;
    let _signal_or_start = tx
        .after_commit()
        .signal_or_start(start(), once("5"), nudge())
        .await;
    let _rerun = tx.after_commit().rerun(&run, "outbox").await;
    let _rerun_keyed = tx
        .after_commit()
        .rerun_keyed(&run, once("6"), "outbox")
        .await;
}

/// The waits for the end of a run, by its kind.
pub async fn waits(
    app: &Client,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    durable_run: DurableRunRef<Order, Receipt, OrderError>,
    graph_run: GraphRunRef<Vec<Order>, Receipt>,
) {
    let bound = Duration::from_secs(5);
    match app.wait(&task_run, bound).await {
        Ok(WaitAnswer::Completed(receipt)) => read(receipt.id),
        Ok(WaitAnswer::StillOpen(open)) => {
            let _state: TaskRunStateCode = open.state;
        }
        Err(WaitError::Failed(ChargeError::CardDeclined { code })) => read(code),
        Err(WaitError::Failed(ChargeError::GatewayTimeout)) => {}
        Err(WaitError::NotCompleted(end)) => {
            reasons!(end.reason, TaskRunEndReason::{BuiltInFailure, FailedOutcomeReturned, Cancelled, DeadlinePassed})
        }
        Err(WaitError::NotRead(reason)) => {
            reasons!(reason, WaitReadReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError})
        }
    }
    match app.wait(&durable_run, bound).await {
        Ok(WaitAnswer::Completed(receipt)) => read(receipt.id),
        Ok(WaitAnswer::StillOpen(open)) => {
            let _state: WorkflowRunStateCode = open.state;
        }
        Err(WaitError::Failed(OrderError::Rejected(why))) => read(why),
        Err(WaitError::NotCompleted(end)) => {
            reasons!(end.reason, DurableRunEndReason::{BuiltInFailure, FailedOutcomeReturned, Cancelled, DeadlinePassed})
        }
        Err(WaitError::NotRead(reason)) => read(reason.to_string()),
    }
    match app.wait(&graph_run, bound).await {
        Ok(WaitAnswer::Completed(receipt)) => read(receipt.id),
        Ok(WaitAnswer::StillOpen(open)) => read(open.state),
        Err(WaitError::Failed(never)) => match never {},
        Err(WaitError::NotCompleted(end)) => {
            reasons!(end.reason, GraphRunEndReason::{BuiltInFailure, FailedOutcomeReturned, Cancelled, DeadlinePassed, EndJoinNotMet})
        }
        Err(WaitError::NotRead(reason)) => read(reason.to_string()),
    }
}

/// The waits for a change of an open run.
pub async fn change_waits(
    app: &Client,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
    token: ChangeToken,
) {
    let bound = Duration::from_secs(5);
    match app.wait_change(&run, bound).await {
        Ok(ChangeWaitAnswer::Seen(seen)) => read((seen.value.state, seen.token, seen.skipped)),
        Ok(ChangeWaitAnswer::NoChangeYet { state }) => read(format!("{state:?}")),
        Err(reason) => {
            reasons!(reason, ChangeWaitReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
    }
    match app.wait_change_after(&run, &token, bound).await {
        Ok(_answer) => {}
        Err(reason) => {
            reasons!(reason, TokenChangeWaitReason::{TokenOfAnotherRun, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
    }
    match app.wait_published(&task_run, PROGRESS, bound).await {
        Ok(PublishedWaitAnswer::Seen(seen)) => {
            let _percent: u8 = seen.value;
        }
        Ok(PublishedWaitAnswer::NoMoreValues { end }) => read(format!("{end:?}")),
        Ok(PublishedWaitAnswer::NoNewValueYet { state }) => read(format!("{state:?}")),
        Err(reason) => {
            reasons!(reason, PublishedWaitReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError})
        }
    }
    match app.wait_published_after(&run, STAGE, &token, bound).await {
        Ok(_answer) => {}
        Err(reason) => {
            reasons!(reason, TokenPublishedWaitReason::{TokenOfAnotherRun, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError})
        }
    }
    let after = OutputPosition {
        attempt: 1,
        number: 0,
    };
    match app.wait_output(&task_run, Some(after), bound).await {
        Ok(OutputWaitAnswer::OutputRead { attempt, chunks }) => {
            let sizes: Vec<(u32, usize)> = chunks
                .iter()
                .map(|chunk| (chunk.number, chunk.data.len()))
                .collect();
            read((attempt, sizes));
        }
        Ok(OutputWaitAnswer::OutputCut { position }) => read((position.attempt, position.number)),
        Ok(OutputWaitAnswer::OutputDone { end }) => read(format!("{end:?}")),
        Ok(OutputWaitAnswer::NoOutputYet { state }) => read(format!("{state:?}")),
        Err(reason) => {
            reasons!(reason, OutputWaitReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError})
        }
    }
}

/// The reads of one run.
pub async fn run_reads(
    app: &Client,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
) {
    match app.state(&task_run).await {
        Ok(facts) => read(task_facts(&facts)),
        Err(reason) => {
            reasons!(reason, ReadReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
    }
    match app.state(&run).await {
        Ok(facts) => read(workflow_facts(&facts)),
        Err(reason) => read(reason.to_string()),
    }
    match app.input(&run).await {
        Ok(order) => read(order.account),
        Err(reason) => {
            reasons!(reason, InputReadReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError})
        }
    }
    match app.published(&task_run, PROGRESS).await {
        Ok(PublishedReadAnswer::Published(percent)) => read(percent),
        Ok(PublishedReadAnswer::NotPublishedYet) => {}
        Err(reason) => {
            reasons!(reason, PublishedReadReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError})
        }
    }
    if let Ok(attempts) = app.attempts(&task_run).await {
        read(attempts.iter().map(attempt_text).collect::<Vec<_>>());
    }
    match app.workflow_run(run.id()).await {
        Ok(EncodedWorkflowRunRef::DurableFunction(found)) => read(found.id().to_string()),
        Ok(EncodedWorkflowRunRef::Graph(found)) => read(found.id().to_string()),
        Err(reason) => {
            reasons!(reason, WorkflowRunReadReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, DeployError, TransientError})
        }
    }
    match app.run_for_key(Charge::definition(), "c").await {
        Ok(RunForKeyAnswer::Found(KeyedRun::Open(open))) => read(open.run),
        Ok(RunForKeyAnswer::Found(KeyedRun::Ended(ended))) => {
            let _end: RunEndKind = ended.end;
        }
        Ok(RunForKeyAnswer::NoRunForKey) => {}
        Err(reason) => {
            reasons!(reason, RunForKeyReason::{InvalidCall, DeployError, TransientError})
        }
    }
}

fn task_facts(facts: &TaskRunFacts) -> String {
    let state = match &facts.state {
        TaskRunState::Open(open) => format!("{:?}", open.code),
        TaskRunState::Ended(ended) => format!("{:?}", ended.end),
    };
    let queue = match &facts.queue {
        TaskRunQueue::OnQueue(on) => on.name.as_str(),
        TaskRunQueue::InlineStepRun => "inline",
        TaskRunQueue::DatabaseStepRun => "database step",
    };
    let key = match &facts.idempotency_key {
        RunKey::NotKeyed => "no key",
        RunKey::Value(key) => key.as_str(),
        RunKey::Erased => "erased",
    };
    let times = (facts.sent_at, facts.due_at, facts.start_by);
    let rest = (&facts.operation_key, facts.priority, &facts.trace_id);
    let place = limit_place(&facts.limit_place);
    let origin = origin_text(&facts.origin);
    format!(
        "{} {state} {queue} {key} {place} {origin} {times:?} {rest:?}",
        facts.task_name
    )
}

fn limit_place(place: &LimitPlace) -> &'static str {
    match place {
        LimitPlace::NoRunLimit => "no limit",
        LimitPlace::HoldsPlace => "holds a place",
        LimitPlace::WaitsForPlace => "waits for a place",
        LimitPlace::ArrivesWhenDue => "arrives when due",
        LimitPlace::PlaceReleased => "released",
    }
}

pub fn origin_text(origin: &Origin) -> String {
    match origin {
        Origin::SentByCaller => "caller".to_owned(),
        Origin::ScheduledFire {
            schedule,
            fire_time,
        } => format!("{schedule} {fire_time}"),
        Origin::SentByRun { run_id: run, step } => format!("{run:?} {step:?}"),
        Origin::RerunOf { source } => format!("{source:?}"),
        Origin::EndHookOf { run_id: run, step } => format!("{run} {step:?}"),
    }
}

fn workflow_facts(facts: &WorkflowRunFacts) -> String {
    let state = match &facts.state {
        WorkflowRunState::Open(open) => format!("{:?}", open.code),
        WorkflowRunState::Paused(paused) => format!("{:?}", paused.pause_reason),
        WorkflowRunState::Quarantined(held) => {
            format!("{:?} {}", held.code, quarantine_text(&held.quarantine))
        }
        WorkflowRunState::QuarantinedWhilePaused(held) => {
            format!(
                "{:?} {}",
                held.pause_reason,
                quarantine_text(&held.quarantine)
            )
        }
        WorkflowRunState::Ended(ended) => format!("{:?}", ended.end),
    };
    let named = (&facts.workflow_name, facts.workflow_version, facts.form);
    let times = (facts.started_at, facts.due_at, facts.deadline);
    let end_request = (facts.end_requested_at, facts.end_window_ends_at);
    let rest = (
        &facts.allowed_commands,
        facts.pending_version_move,
        &facts.trace_id,
    );
    let place = limit_place(&facts.limit_place);
    let origin = origin_text(&facts.origin);
    let key = &facts.idempotency_key;
    format!("{named:?} {state} {place} {origin} {key:?} {times:?} {end_request:?} {rest:?}")
}

fn quarantine_text(held: &Quarantine) -> String {
    format!(
        "{} {} {} {}",
        held.id,
        held.reason.text(),
        held.detail,
        held.since
    )
}

fn attempt_text(attempt: &AttemptFacts) -> String {
    let known = (
        attempt.number(),
        attempt.claims(),
        attempt.claimed_at(),
        attempt.began_at(),
    );
    let end = match attempt {
        AttemptFacts::Open(_) => "open".to_owned(),
        AttemptFacts::ReleasedAtDrain(released) => released.released_at.to_string(),
        AttemptFacts::Ended(ended) => {
            let exit = (ended.ended_how, ended.exit_kind, ended.exit_value);
            let end = match &ended.end {
                AttemptEnd::Completed { ended_at } => ended_at.to_string(),
                AttemptEnd::Failed { error, ended_at } => format!("{} {ended_at}", error.code),
                AttemptEnd::EndedByEngine {
                    code,
                    ended_by,
                    ended_at,
                } => format!("{} {ended_by:?} {ended_at}", code.text()),
                AttemptEnd::Cancelled { cause, ended_at } => format!("{cause:?} {ended_at}"),
            };
            format!("{exit:?} {end}")
        }
    };
    format!("{} {known:?} {end}", attempt.worker())
}

/// The step reads of a durable function and of a graph.
pub async fn step_reads(
    app: &Client,
    durable: DurableRunRef<Order, Receipt, OrderError>,
    graph: GraphRunRef<Vec<Order>, Receipt>,
) {
    let page = || PageRequest::first(100);
    match app.steps(&durable, page()).await {
        Ok(page) => read((
            page.items.iter().map(step_text).collect::<Vec<_>>(),
            page.next_page,
        )),
        Err(reason) => {
            reasons!(reason, PageReadReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
    }
    match app.steps(&graph, page()).await {
        Ok(page) => read(page.items),
        Err(reason) => {
            reasons!(reason, GraphStepsReadReason::{GraphNotBuiltYet, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
    }
    match app.step(&durable, 1_u32, Ledger::definition()).await {
        Ok(step) => {
            let _outcome: Option<Result<u64, StepError<NoError, NodeEndReason>>> = step.outcome;
        }
        Err(reason) => {
            reasons!(reason, DurableStepReadReason::{StepNotRecordedYet, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError})
        }
    }
    match app.step(&graph, "charge_0", Charge::definition()).await {
        Ok(step) => read((step.facts, step.outcome)),
        Err(reason) => {
            reasons!(reason, GraphStepReadReason::{StepNotInGraph, GraphNotBuiltYet, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ValueErased, InvalidCall, DeployError, TransientError})
        }
    }
    if let Ok(step) = app.step(&graph, "nudge", NUDGE).await
        && let Some(Err(StepError::NotCompleted(end))) = step.outcome
    {
        reasons!(end.reason, SignalWaitEndReason::{BuiltInFailure, Cancelled, NodeSkipped});
    }
    if let Ok(step) = app.step(&durable, 2_u32, Fulfill::definition()).await
        && let Some(Err(StepError::NotCompleted(end))) = step.outcome
    {
        reasons!(end.reason, ChildStepEndReason::{BuiltInFailure, FailedOutcomeReturned, Cancelled, DeadlinePassed, NodeSkipped, ChildStepKeptRunning});
    }
    if let Ok(step) = app.step(&durable, 3_u32, Batch::definition()).await
        && let Some(Err(StepError::NotCompleted(end))) = step.outcome
    {
        reasons!(end.reason, GraphChildStepEndReason::{BuiltInFailure, FailedOutcomeReturned, Cancelled, DeadlinePassed, EndJoinNotMet, NodeSkipped, ChildStepKeptRunning});
    }
    match app.end_hooks(&durable).await {
        Ok(EndHooksReadAnswer::Found(runs)) => read(runs),
        Ok(EndHooksReadAnswer::SubjectNotEnded) => {}
        Err(reason) => read(reason.to_string()),
    }
    match app.step_end_hooks(&durable, 3_u32).await {
        Ok(_answer) => {}
        Err(reason) => {
            reasons!(reason, DurableStepEndHooksReadReason::{StepNotRecordedYet, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
    }
    match app.step_end_hooks(&graph, "charge_0").await {
        Ok(_answer) => {}
        Err(reason) => {
            reasons!(reason, GraphStepEndHooksReadReason::{StepNotInGraph, GraphNotBuiltYet, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
    }
}

fn step_text(step: &StepFacts) -> String {
    let known = (step.number(), step.node(), step.kind(), step.state());
    let times = (step.recorded_at(), step.ended_at());
    let run = match step {
        StepFacts::Open(open) => match &open.run {
            OpenStepRun::StepHasRun(made) => format!("{:?}", made.run_id),
            OpenStepRun::StepHasNoRun => "no run".to_owned(),
            OpenStepRun::StepRunNotMadeYet => "not made yet".to_owned(),
        },
        StepFacts::Ended(ended) => match &ended.run {
            StepRun::StepHasRun(made) => format!("{:?} {:?}", made.run_id, ended.end),
            StepRun::StepHasNoRun => "no run".to_owned(),
        },
        StepFacts::Skipped(_) => "skipped".to_owned(),
        StepFacts::KeptRunning(kept) => format!("{} {}", kept.child, kept.parent_ended_at),
    };
    format!("{known:?} {times:?} {run}")
}

/// The history of a workflow run: every event with its facts.
pub async fn history(app: &Client, run: DurableRunRef<Order, Receipt, OrderError>) -> Vec<String> {
    match app.history(&run, PageRequest::first(50)).await {
        Ok(page) => page
            .items
            .iter()
            .map(|row| format!("{} {}", row.at, workflow_event(&row.event)))
            .collect(),
        Err(reason) => {
            reasons!(reason, PageReadReason::{RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError});
            Vec::new()
        }
    }
}

fn workflow_event(event: &WorkflowRunEvent) -> String {
    use WorkflowRunEvent as E;
    match event {
        E::Started {
            run_id: run,
            workflow_name,
            workflow_version,
            origin,
        } => format!(
            "{run} {workflow_name} {workflow_version} {}",
            origin_text(origin)
        ),
        E::Ended {
            run_id: run,
            end,
            cause,
        } => format!("{run} {end:?} {}", workflow_end_cause(cause)),
        E::SignalAccepted {
            run_id: run,
            signal,
            delivery,
        } => format!("{run} {signal} {delivery:?}"),
        E::SignalConsumed {
            run_id: run,
            signal,
            step,
        } => format!("{run} {signal} {step}"),
        E::SignalNotConsumedAtEnd {
            run_id: run,
            signal,
        } => format!("{run} {signal}"),
        E::WakeUpEnded {
            run_id: run,
            began_at,
            ended_at,
            steps_recorded,
            ended_how,
            exit_kind,
            exit_value,
            generation,
            worker,
        } => {
            let exit = (ended_how, exit_kind, exit_value);
            format!("{run} {began_at} {ended_at} {steps_recorded} {exit:?} {generation} {worker}")
        }
        E::StateChanged {
            run_id: run,
            state,
            cause,
        } => format!("{run} {state:?} {cause:?}"),
        E::Quarantined {
            run_id: run,
            quarantine_id,
            reason,
            since,
        } => format!("{run} {quarantine_id} {} {since}", reason.text()),
        E::CommandApplied {
            run_id: run,
            command,
            reason,
            issued_by,
        } => format!("{run} {command:?} {reason:?} {issued_by:?}"),
        E::EndRequested {
            run_id: run,
            window_ends_at,
            reason,
        } => match reason {
            EndRequestReason::Given(reason) => format!("{run} {window_ends_at} {reason}"),
            EndRequestReason::Erased(_) => format!("{run} {window_ends_at}"),
        },
        E::EndHookNotStarted {
            run_id: run,
            step,
            hook,
            code,
        } => format!("{run} {step:?} {hook} {code:?}"),
        E::ChildStepKeptRunning {
            run_id: run,
            step,
            child,
        } => format!("{run} {step} {child}"),
        E::StepRecorded {
            run_id: run,
            step,
            kind,
            state,
        } => format!("{run} {step} {kind:?} {state:?}"),
        E::DuplicateInboxItemDropped {
            run_id: run,
            item_kind,
        } => format!("{run} {item_kind:?}"),
        E::VersionMoved {
            run_id: run,
            version,
        } => format!("{run} {version}"),
        E::VersionMoveRefused {
            run_id: run,
            version,
            detail,
        } => format!("{run} {version} {detail}"),
    }
}

fn workflow_end_cause(cause: &Option<WorkflowRunEndCause>) -> String {
    match cause {
        None => String::new(),
        Some(WorkflowRunEndCause::BuiltIn(code)) => code.text().to_owned(),
        Some(WorkflowRunEndCause::Failure(cause)) => cause.text().to_owned(),
        Some(WorkflowRunEndCause::Cancel(cause)) => cause.text().to_owned(),
        Some(WorkflowRunEndCause::Deadline(cause)) => cause.text().to_owned(),
        Some(WorkflowRunEndCause::DeclaredError(declared)) => declared.code.clone(),
    }
}

/// The commands of a client.
pub async fn commands(
    app: &Client,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
    graph: GraphRunRef<Vec<Order>, Receipt>,
    quarantine: QuarantineId,
) {
    match app
        .cancel(&task_run, CancelScope::OnlyIfNotRunning, "not needed")
        .await
    {
        CommandOutcome::Applied { applied_at } => read(applied_at.to_string()),
        CommandOutcome::AlreadyInTargetState => {}
        CommandOutcome::NotApplied(reason) => {
            reasons!(reason, TaskCancelReason::{CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
        CommandOutcome::MaybeApplied(maybe) => read(maybe.reason.retry()),
    }
    match app
        .cancel(&graph, RunningSteps::LetRunningStepsFinish, "stop")
        .await
    {
        CommandOutcome::Applied { .. } | CommandOutcome::AlreadyInTargetState => {}
        CommandOutcome::NotApplied(reason) => {
            reasons!(reason, WorkflowCommandReason::{CommandNotAllowedInState, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
        CommandOutcome::MaybeApplied(maybe) => read(maybe.reason.detail),
    }
    let _paused = app.pause(&run, "pause").await;
    let _resumed = app.resume(&run, "resume").await;
    let _failed = app
        .fail(&run, RunningSteps::StopRunningSteps, "give up")
        .await;
    if let CommandOutcome::NotApplied(reason) = app.unblock(&run, &quarantine, "fixed").await {
        reasons!(reason, UnblockReason::{CommandNotAllowedInState, NotQuarantined, QuarantineNotCurrent, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError});
    }
    match app
        .request_end(&run, Duration::from_secs(600), "shutdown")
        .await
    {
        RequestEndOutcome::EndRequestRecorded { window_ends_at }
        | RequestEndOutcome::EarlierEndRequestKept { window_ends_at } => {
            read(window_ends_at.to_string());
        }
        RequestEndOutcome::NotApplied(reason) => {
            reasons!(reason, RequestEndReason::{CommandNotAllowedInState, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
        RequestEndOutcome::MaybeApplied(maybe) => read(maybe.reason.detail),
    }
    match app.move_to_version(&run, 2, "migrate").await {
        VersionMoveOutcome::VersionMoveRecorded(moved) => read(moved.version),
        VersionMoveOutcome::NotApplied(reason) => {
            reasons!(reason, VersionMoveReason::{CommandNotAllowedInState, VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal, RunAlreadyEnded, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError})
        }
        VersionMoveOutcome::MaybeApplied(maybe) => read(maybe.reason.detail),
    }
}

/// The schedule calls of a client.
pub async fn schedules(app: &Client, order: Order, at: DateTime<Utc>) {
    let schedules = app.schedules();
    let tenant = || {
        let every_day = SchedulePattern::daily(3, 30);
        Schedule::new(
            "tenant",
            Fulfill::call(order.clone()),
            every_day,
            Tz::UTC,
            1,
        )
        .retention(Retention::days(30))
    };
    match schedules.create(tenant(), "enabled").await {
        ScheduleCreateOutcome::ScheduleCreated {
            name,
            first_fire_at,
        } => read((name, first_fire_at.to_string())),
        ScheduleCreateOutcome::ScheduleAlreadyCreated { name, next_fire_at } => {
            read((name, next_fire_at.map(|at| at.to_string())))
        }
        ScheduleCreateOutcome::ScheduleNameTaken => {}
        ScheduleCreateOutcome::ScheduleNotCreated(reason) => {
            reasons!(reason, ScheduleCreateReason::{InvalidCall, DeployError, TransientError})
        }
        ScheduleCreateOutcome::MaybeScheduleCreated(maybe) => read(maybe.reason.detail),
    }
    if let ScheduleChangeOutcome::NotApplied(reason) = schedules.change(tenant(), "changed").await {
        reasons!(reason, ScheduleChangeReason::{ScheduleOwnedByCode, ScheduleWasRemoved, InvalidCall, DeployError, TransientError});
    }
    if let CommandOutcome::NotApplied(reason) = schedules.pause("tenant", "maintenance").await {
        reasons!(reason, SchedulePauseReason::{ScheduleWasRemoved, InvalidCall, DeployError, TransientError});
    }
    let _resumed = schedules.resume("tenant", "back").await;
    match schedules.fire("tenant", at, "by hand").await {
        ScheduleFireOutcome::Fired {
            fire_time,
            run,
            skipped_before,
        } => read((fire_time.to_string(), any_run_id(&run), skipped_before)),
        ScheduleFireOutcome::AlreadyFired { fire_time, run } => {
            read((fire_time.to_string(), any_run_id(&run)));
        }
        ScheduleFireOutcome::NotFired(reason) => {
            reasons!(reason, ScheduleFireReason::{FireTimeTakenByAnotherRun, RunLimitFull, IdRangeClosed, ScheduleWasRemoved, InvalidCall, DeployError, TransientError})
        }
        ScheduleFireOutcome::MaybeFired(maybe) => read(maybe.reason.detail),
    }
    match schedules.state("tenant").await {
        Ok(state) => {
            let known = (state.state, state.owner, state.next_fire_at);
            read(format!("{} {known:?}", state.target));
        }
        Err(reason) => {
            reasons!(reason, ScheduleReadReason::{ScheduleWasRemoved, InvalidCall, DeployError, TransientError})
        }
    }
    match schedules
        .fires("tenant", Some(at), None, PageRequest::first(10))
        .await
    {
        Ok(page) => read(page.items.iter().map(fire_text).collect::<Vec<_>>()),
        Err(reason) => {
            reasons!(reason, ScheduleFiresReadReason::{ScheduleWasRemoved, InvalidCall, DeployError, TransientError})
        }
    }
    if let ScheduleChangeOutcome::NotApplied(reason) = schedules.remove("tenant", "removed").await {
        reasons!(reason, ScheduleRemoveReason::{ScheduleOwnedByCode, ScheduleWasRemoved, InvalidCall, DeployError, TransientError});
    }
}

fn any_run_id(run: &AnyRunRef) -> String {
    match run {
        AnyRunRef::Task(run) => run.id().to_string(),
        AnyRunRef::DurableFunction(run) => run.id().to_string(),
        AnyRunRef::Graph(run) => run.id().to_string(),
    }
}

fn fire_text(fire: &Fire) -> String {
    match fire {
        Fire::Fired {
            fire_time,
            run_id: run,
            skipped_before,
        } => format!("{fire_time} {run:?} {skipped_before}"),
        Fire::Refused(refused) => refused_fire_text(refused),
    }
}

fn refused_fire_text(refused: &FireRefused) -> String {
    let cause = match refused.code {
        FireRefusalCode::IdRangeClosed => "id range closed",
        FireRefusalCode::RunLimitFull => "run limit full",
        FireRefusalCode::QueueNotServedForTaskMode => "queue not served",
        FireRefusalCode::ValueOverRegisteredLimit => "value too large",
        FireRefusalCode::FireTimeTakenByAnotherRun => "fire time taken",
        FireRefusalCode::LimitKeyInvalid => "limit key",
        FireRefusalCode::StoredInputUnreadable => "stored input",
        FireRefusalCode::TargetIsNotAQueuedTask => "target",
    };
    format!("{} {cause} {}", refused.fire_time, refused.skipped_before)
}

/// The calls on the place where the attempts of a task run.
pub async fn task_placement(app: &Client) {
    match app.tasks().state("payments.charge").await {
        Ok(TaskState::SharesProcess) => {}
        Ok(TaskState::OnTest { runs_left, since }) => read((runs_left, since)),
        Ok(TaskState::RunsAlone {
            cause,
            since,
            runs_without_crash,
        }) => {
            match cause {
                RunsAloneCause::CrashedAlone { run_id }
                | RunsAloneCause::PassedMemoryLimitAlone { run_id }
                | RunsAloneCause::BlockedEventLoop { run_id }
                | RunsAloneCause::Stuck { run_id } => read(run_id),
                RunsAloneCause::SetByOperator { reason } => read(reason),
            }
            read((since, runs_without_crash));
        }
        Err(reason) => {
            reasons!(reason, TaskStateReadReason::{InvalidCall, DeployError, TransientError})
        }
    }
    let alone = app.tasks().run_alone("payments.charge", "incident").await;
    if let CommandOutcome::NotApplied(reason) = alone {
        reasons!(reason, TaskCommandReason::{InvalidCall, DeployError, TransientError});
    }
    let _shared = app.tasks().share_again("payments.charge", "over").await;
}

/// The queue calls and the run limit calls of a client.
pub async fn queues_and_limits(app: &Client, cursor: PageCursor) {
    match app.queues().state("payments").await {
        Ok(state) => read(format!(
            "{:?} {} {}",
            state.state, state.waiting, state.claimed
        )),
        Err(reason) => {
            reasons!(reason, QueueReadReason::{InvalidCall, DeployError, TransientError})
        }
    }
    if let CommandOutcome::NotApplied(reason) = app.queues().pause("payments", "incident").await {
        reasons!(reason, QueueCommandReason::{InvalidCall, DeployError, TransientError});
    }
    let _resumed = app.queues().resume("payments", "over").await;
    match app.limits().set_max_open("per_account", 10, "peak").await {
        LimitSetMaxOpenOutcome::MaxOpenChanged(changed) => {
            read((changed.max_open, changed.holders_above));
        }
        LimitSetMaxOpenOutcome::NotApplied(reason) => {
            reasons!(reason, LimitSetMaxOpenReason::{InvalidCall, DeployError, TransientError})
        }
        LimitSetMaxOpenOutcome::MaybeApplied(maybe) => read(maybe.reason.detail),
    }
    match app.limits().state("per_account").await {
        Ok(state) => read((state.max_open, state.initial_max_open, state.when_full)),
        Err(reason) => {
            reasons!(reason, LimitReadReason::{InvalidCall, DeployError, TransientError})
        }
    }
    let keys = [
        (LimitKey::All, None),
        (LimitKey::Text("acme"), Some(LimitRole::HoldsPlace)),
        (LimitKey::Int(42), Some(LimitRole::WaitsForPlace)),
        (LimitKey::CreatedByNoRun, None),
    ];
    for (key, role) in keys {
        let page = PageRequest::after(cursor.clone(), 10);
        match app.limits().list_runs("per_account", key, role, page).await {
            Ok(page) => {
                let _position: FeedPosition = page.position;
            }
            Err(reason) => {
                reasons!(reason, LimitRunsReadReason::{InvalidCall, DeployError, TransientError})
            }
        }
    }
}

/// The event feed of a client.
pub async fn feed(app: &Client, position: FeedPosition) {
    let day = Duration::from_secs(86_400);
    let feed = app.feed();
    match feed
        .register("audit", FeedStart::After(position.clone()), day)
        .await
    {
        FeedRegisterOutcome::ReaderRegistered { position }
        | FeedRegisterOutcome::ReaderAlreadyRegistered { position } => read(position),
        FeedRegisterOutcome::ReaderNotRegistered(reason) => {
            reasons!(reason, FeedRegisterReason::{InvalidCall, DeployError, TransientError})
        }
        FeedRegisterOutcome::MaybeReaderRegistered(maybe) => read(maybe.reason.detail),
    }
    let _from_now = feed.register("other", FeedStart::Now, day).await;
    let _from_oldest = feed.register("old", FeedStart::Oldest, day).await;
    match feed
        .acknowledge_and_read("audit", &position, Duration::from_secs(20))
        .await
    {
        FeedReadOutcome::FeedWindow {
            events,
            last_position,
        } => {
            let texts: Vec<String> = events
                .iter()
                .map(|row| format!("{} {} {}", row.position, row.at, feed_event(&row.event)))
                .collect();
            read((texts, last_position));
        }
        FeedReadOutcome::FeedEmpty { position } => read(position),
        FeedReadOutcome::NotRead(reason) => {
            reasons!(reason, FeedReadReason::{FeedGap, FeedReaderNotRegistered, FeedPositionAheadOfReader, InvalidCall, DeployError, TransientError})
        }
        FeedReadOutcome::MaybeAcknowledged(maybe) => read(maybe.reason.detail),
    }
    match feed.unregister("audit").await {
        FeedUnregisterOutcome::ReaderRemoved | FeedUnregisterOutcome::ReaderAlreadyAbsent => {}
        FeedUnregisterOutcome::ReaderNotRemoved(reason) => {
            reasons!(reason, FeedUnregisterReason::{InvalidCall, DeployError, TransientError})
        }
        FeedUnregisterOutcome::MaybeReaderRemoved(maybe) => read(maybe.reason.detail),
    }
    match feed.current_position().await {
        Ok(position) => read(position),
        Err(reason) => reasons!(reason, OpsReadReason::{DeployError, TransientError}),
    }
}

fn feed_event(event: &FeedEvent) -> String {
    match event {
        FeedEvent::TaskRun(event) => task_event(event),
        FeedEvent::WorkflowRun(event) => workflow_event(event),
        FeedEvent::ChildProcessIncident {
            incident_id,
            worker,
            execution,
            exit_kind,
            exit_value,
            suspect_count,
            suspects,
        } => {
            let groups = match suspects {
                IncidentSuspects::Groups(groups) => groups.len(),
                IncidentSuspects::DroppedByRetention => 0,
            };
            let exit = (execution, exit_kind, exit_value);
            format!("{incident_id} {worker} {exit:?} {suspect_count} {groups}")
        }
        FeedEvent::ScheduleFireRefused { schedule, fire } => {
            format!("{schedule} {}", refused_fire_text(fire))
        }
        FeedEvent::HeldCallRefused {
            call_id,
            verb,
            run,
            definition,
            item,
            code,
            refused_at,
        } => {
            let code = match code {
                HeldCallRefusalCode::Reason(reason) => format!("{reason:?}"),
                HeldCallRefusalCode::Deploy(code) => code.text().to_owned(),
                HeldCallRefusalCode::InvalidCall(code) => code.text().to_owned(),
            };
            format!("{call_id} {verb:?} {run:?} {definition:?} {item:?} {code} {refused_at}")
        }
        FeedEvent::TaskPlacementChanged {
            task,
            placement,
            cause,
        } => format!("{task} {placement:?} {cause:?}"),
    }
}

fn task_event(event: &TaskRunEvent) -> String {
    match event {
        TaskRunEvent::Sent {
            run_id: run,
            task_name,
            origin,
        } => format!("{run} {task_name} {}", origin_text(origin)),
        TaskRunEvent::Ended {
            run_id: run,
            end,
            cause,
        } => {
            let cause = match cause {
                None => "completed",
                Some(TaskRunEndCause::BuiltIn(code)) => code.text(),
                Some(TaskRunEndCause::Cancel(cause)) => cause.text(),
                Some(TaskRunEndCause::Deadline(cause)) => cause.text(),
                Some(TaskRunEndCause::DeclaredError(declared)) => declared.code.as_str(),
                Some(TaskRunEndCause::StoppedAtStopRequest) => "stopped",
            };
            format!("{run} {end:?} {cause}")
        }
        TaskRunEvent::AttemptSuperseded {
            run_id: run,
            attempt,
            code,
        } => {
            let code = match code {
                AttemptFailureCode::BuiltIn(code) => code.text(),
                AttemptFailureCode::DeclaredError(declared) => declared.code.as_str(),
            };
            format!("{run} {attempt} {code}")
        }
    }
}

/// The run lists of a client.
pub async fn run_lists(
    app: &Client,
    task_run: TaskRunRef<Order, Receipt, ChargeError>,
    run: DurableRunRef<Order, Receipt, OrderError>,
    at: DateTime<Utc>,
) {
    let filters: Vec<RunFilter> = vec![
        RunFilter::open_task_runs()
            .definition(Charge::definition())
            .states(&[TaskRunOpenCode::Running])
            .before(at)
            .into(),
        RunFilter::ended_task_runs()
            .name("charge")
            .ends(NOT_COMPLETED_ENDS)
            .into(),
        RunFilter::open_workflow_runs()
            .definition(Fulfill::definition())
            .states(&[OpenWorkflowRunState::Paused])
            .into(),
        RunFilter::ended_workflow_runs(ChildRuns::LeftOut)
            .definition(Batch::definition())
            .ends(&[RunEndKind::Failed])
            .into(),
        RunFilter::quarantined_workflow_runs()
            .name("fulfill")
            .reasons(&[QuarantineReason::WorkflowCodeRaised])
            .before(at)
            .into(),
        RunFilter::children_of(&run),
        RunFilter::steps_of(&run),
        RunFilter::reruns_of(&task_run),
        RunFilter::reruns_of(&run),
    ];
    for filter in filters {
        match app.ops().list_runs(filter, PageRequest::first(100)).await {
            Ok(page) => read(page.items.iter().map(summary_text).collect::<Vec<_>>()),
            Err(reason) => {
                reasons!(reason, ListRunsReason::{InvalidCall, DeployError, TransientError})
            }
        }
    }
}

fn summary_text(row: &RunSummary) -> String {
    let state = match row {
        RunSummary::Task(row) => format!("{:?}", row.state),
        RunSummary::Workflow(row) => {
            format!("{:?} {:?} {}", row.state, row.form, row.workflow_version)
        }
    };
    format!(
        "{:?} {} {} {state}",
        row.run_id(),
        row.name(),
        row.sent_at()
    )
}

/// The operations of a client: health, workers, registered workflows, the live check, the outbox and the replay test.
pub async fn ops(app: &Client, worker: WorkerId) {
    let ops = app.ops();
    if let Ok(report) = ops.health().await {
        read(report.workers.iter().map(worker_text).collect::<Vec<_>>());
        for check in &report.checks {
            read(format!(
                "{:?} {:?} {}",
                check.name, check.status, check.detail
            ));
        }
    }
    if let CommandOutcome::NotApplied(reason) = ops.drain_worker(&worker, "deploy").await {
        reasons!(reason, WorkerDrainReason::{WorkerNotFound, WorkerAlreadyDeclaredDead, InvalidCall, DeployError, TransientError});
    }
    match ops.registered_workflow("fulfill", Some(1)).await {
        Ok(registered) => {
            for version in &registered.versions {
                let known = (version.version, version.execution, version.registered_at);
                read(format!("{} {} {known:?}", registered.name, version.queue));
            }
        }
        Err(reason) => {
            reasons!(reason, RegisteredWorkflowReason::{InvalidCall, DeployError, TransientError})
        }
    }
    let _now = ops.database_time().await;
    match ops.check_live().await {
        Ok(LiveCheckAnswer::LiveCheckPassed {
            installation,
            short_samples,
        }) => read((installation, short_samples)),
        Ok(LiveCheckAnswer::LiveCheckReport {
            problems,
            findings,
            installation,
            short_samples,
        }) => read((problems, findings, installation, short_samples)),
        Err(reason) => read(reason.to_string()),
    }
    match ops.install_outbox("orders").await {
        OutboxInstallOutcome::OutboxInstalled | OutboxInstallOutcome::OutboxAlreadyCurrent => {}
        OutboxInstallOutcome::OutboxNotInstalled(reason) => {
            reasons!(reason, OutboxInstallReason::{InvalidCall, DeployError, TransientError})
        }
    }
    match ops.replay_test(1_000).await {
        Ok(ReplayAnswer::ReplayClean { report } | ReplayAnswer::ReplayIncomplete { report }) => {
            read(replay_text(&report));
        }
        Ok(ReplayAnswer::ReplayFoundProblems { groups, report }) => {
            for group in &groups {
                let named = (&group.workflow_name, group.workflow_version, group.total);
                read(format!(
                    "{named:?} {} {}",
                    group.first_difference,
                    group.runs.len()
                ));
            }
            read(replay_text(&report));
        }
        Err(reason) => {
            reasons!(reason, ReplayTestReason::{InvalidCall, DeployError, TransientError})
        }
    }
}

fn replay_text(report: &ReplayReport) -> Vec<String> {
    let mut texts = vec![format!("{} {}", report.tested, report.not_tested)];
    for group in &report.could_not_test {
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
        let named = (&group.workflow_name, group.workflow_version, group.total);
        texts.push(format!("{named:?} {step:?} {reason} {}", group.runs.len()));
    }
    texts
}

fn worker_text(entry: &WorkerEntry) -> String {
    match entry {
        WorkerEntry::Reported(worker) => {
            let drains: Vec<Option<DateTime<Utc>>> = worker
                .child_processes
                .iter()
                .map(|child| match &child.drain {
                    DrainClock::NoDrainClock => None,
                    DrainClock::DrainClockRunning(clock) => Some(clock.deadline),
                })
                .collect();
            format!(
                "{} {:?} {:?} {drains:?}",
                worker.id, worker.state, worker.telemetry_state
            )
        }
        WorkerEntry::WithoutSnapshot {
            id,
            state,
            started_at,
            last_beat_at,
        } => format!("{id} {state:?} {started_at} {last_beat_at}"),
    }
}

/// The web UI, the notice handler, and the end of a client.
pub async fn serve_and_close(app: Client, link: &TraceLink) -> u16 {
    app.ops().on_notice(|event| read(feed_event(event)));
    let ui = app
        .ops()
        .web_ui(
            perennial::WebAccess::checked_by(|_| async {
                Ok(perennial::WebAccessLevel::ViewAndCommand)
            }),
            false,
        )
        .trace_link(link)
        .style_sheet_url("/brand.css");
    let request = WebUiRequest {
        method: "POST".to_owned(),
        headers: vec![("x-perennial-intent".to_owned(), "command".to_owned())],
        body: b"{}".to_vec(),
        base_path: "/ops".to_owned(),
        ..WebUiRequest::get("/ops/api/meta")
    };
    let answer = ui.handle(request).await;
    let _content: (Vec<(String, String)>, Vec<u8>) = (answer.headers, answer.body);
    match app.serve().await {
        Ok(stopped) => match stopped.cause {
            WorkerStopCause::StopSignal | WorkerStopCause::DrainRequest => {
                read(stopped.stopped_at.to_string());
            }
        },
        Err(reason) => reasons!(reason, ServeReason::{InvalidCall, DeployError, TransientError}),
    }
    app.close().await;
    answer.status
}
