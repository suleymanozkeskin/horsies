//! `CoreAttempt`: N-API wrapper around `perennial_core::client::AttemptHandle`
//! plus attempt facts and live stop-request state.

use std::sync::Arc;

use napi::bindgen_prelude::{BigInt, Object};
use napi::Env;
use napi_derive::napi;
use perennial_core::client::{AttemptHandle, ClientFamily, HeldFence};
use perennial_core::host::{
    run_cancel_signal, run_stop_request, AttemptOrigin, AttemptPlace, CancelCause, EndPathEntry,
    EndPathLatch, FencingToken, RunCancelSignal, RunStopRequest, TaskAttempt, TestRunPlace,
};
use perennial_core::operations::wire::families::attempts::refuse_attempt_call;
use perennial_core::operations::wire::run::OnFullQueue;
use perennial_core::operations::CallOrigin;
use perennial_core::refusal::RunId;
use perennial_core::testing::AttemptView;
use serde_json::json;
use tokio::sync::Notify;

use crate::call::guard::{sync_call, CallKind};
use crate::call::operation::{spawn_operation, spawn_operation_unless_full};
use crate::call::thrown::Envelope;
use crate::child::loop_watch::LoopOccupant;
use crate::values::boundary::bigint_of_i64;
use crate::values::js_bytes::JsBytes;
use crate::wire::{wire_call_of, NativeWireReply};

#[napi(object)]
pub struct NativeStopRequested {
    pub cause: Option<String>,
    pub requested_at_us: Option<BigInt>,
}

#[napi(object)]
pub struct NativeAttemptMeta {
    pub task_run_id: String,
    pub task_name: String,
    pub attempt: i32,
    pub max_attempts: Option<i32>,
    pub operation_key: String,
    pub workflow_run_id: Option<String>,
    pub worker_id: Option<i32>,
    pub retention_class_id: Option<i32>,
    pub fencing_token: Option<BigInt>,
    pub origin_json: Option<String>,
    pub root_origin_json: Option<String>,
}

#[derive(Clone)]
struct AttemptMeta {
    task_run_id: String,
    task_name: String,
    attempt: i32,
    max_attempts: Option<i32>,
    operation_key: String,
    workflow_run_id: Option<String>,
    worker_id: Option<i32>,
    retention_class_id: Option<i16>,
    fencing_token: Option<i64>,
    origin_json: Option<String>,
    root_origin_json: Option<String>,
}

/// The number of the fencing token `token`. A token that does not fit is a defect: it is never cut or replaced.
fn fencing_token_number(token: FencingToken) -> i64 {
    match i64::try_from(token.value()) {
        Ok(number) => number,
        Err(err) => panic!(
            "client defect: the attempt meta fencing token {} does not fit i64: {err}",
            token.value()
        ),
    }
}

/// What came first for an attempt whose body returned.
#[napi(string_enum = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndPathAnswer {
    /// The return. The timeout of the attempt no longer applies.
    Entered,
    /// A stop of the attempt: its timeout, a cancel, or a lost claim. The
    /// core drops what the body returned.
    AlreadyStopped,
}

/// What ended the wait for a stop request of an attempt.
#[napi(string_enum = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopWaitEnd {
    /// A stop request reached the attempt.
    StopRequested,
    /// The body ended, and no stop request had reached it.
    BodyEnded,
}

/// Attempt handle passed to a TypeScript task body or TestRuntime stand-in.
#[napi]
pub struct CoreAttempt {
    handle: AttemptHandle,
    meta: AttemptMeta,
    /// The cancel signal of the run. None for the stand-in of a queued task:
    /// a test runtime stops no queued attempt.
    cancel_signal: Option<RunCancelSignal>,
    /// The latch of the end path of the run; none for a stand-in of the test
    /// runtime.
    end_path: Option<EndPathLatch>,
    /// Told once when the body ended: it ends the wait for a stop request,
    /// which JavaScript cannot cancel.
    body_ended: Arc<Notify>,
}

impl CoreAttempt {
    /// Build from live child host scope (`run_task_attempt`,
    /// `run_cancel_signal` and `end_path_latch`).
    pub fn from_scope(
        handle: AttemptHandle,
        task_name: String,
        scope: Option<TaskAttempt>,
        cancel_signal: Option<RunCancelSignal>,
        end_path: Option<EndPathLatch>,
    ) -> Self {
        let meta = match scope {
            Some(facts) => {
                let (worker_id, retention_class_id) = match facts.place() {
                    AttemptPlace::Claimed(p) => (Some(p.worker_id), p.retention_class_id),
                    AttemptPlace::TestRun(TestRunPlace::OfRuntimeRun { retention_class_id }) => {
                        (None, retention_class_id)
                    }
                    AttemptPlace::TestRun(TestRunPlace::NoDatabase) => (None, 0),
                };
                let workflow_run_id = match facts.origin() {
                    AttemptOrigin::SentByRun { run, .. } | AttemptOrigin::EndHookOf { run, .. } => {
                        Some(run.uuid().to_string())
                    }
                    AttemptOrigin::SentByCaller
                    | AttemptOrigin::ScheduledFire { .. }
                    | AttemptOrigin::RerunOf { .. } => None,
                };
                AttemptMeta {
                    task_run_id: facts.task_id().to_string(),
                    task_name,
                    attempt: i32::try_from(facts.attempt().get()).unwrap_or(1),
                    max_attempts: i32::try_from(facts.max_retries().get().saturating_add(1)).ok(),
                    operation_key: facts.operation_key(),
                    workflow_run_id,
                    worker_id,
                    retention_class_id: match retention_class_id {
                        0 => None,
                        class => Some(class),
                    },
                    fencing_token: Some(fencing_token_number(facts.fencing_token())),
                    origin_json: Some(attempt_origin_json(facts.origin())),
                    root_origin_json: Some(attempt_origin_json(facts.root_origin())),
                }
            }
            None => meta_from_fence(&handle, task_name),
        };
        Self {
            handle,
            meta,
            cancel_signal,
            end_path,
            body_ended: Arc::default(),
        }
    }

    /// Build from a `TestRuntime` stand-in's `AttemptView`. Call it where the
    /// core calls the stand-in: a stand-in that runs as an inline step is there
    /// in the run of its step, and the attempt takes the cancel signal of that
    /// run.
    pub fn from_test_view(view: &AttemptView, handle: AttemptHandle) -> Self {
        let meta = AttemptMeta {
            task_run_id: view.task_run_id.to_string(),
            task_name: view.task_name.clone(),
            attempt: i32::from(view.attempt),
            max_attempts: Some(i32::from(view.max_attempts)),
            operation_key: view.operation_key.to_string(),
            workflow_run_id: view.workflow_run_id.map(|id| id.to_string()),
            worker_id: None,
            retention_class_id: Some(view.retention_class_id),
            fencing_token: Some(fencing_token_number(view.fencing_token())),
            origin_json: Some(attempt_origin_json(&view.origin)),
            root_origin_json: Some(attempt_origin_json(&view.root_origin)),
        };
        Self {
            handle,
            meta,
            cancel_signal: run_cancel_signal().ok(),
            end_path: None,
            body_ended: Arc::default(),
        }
    }

    /// Whose code the body of this attempt is on the event loop: its task run,
    /// or, for an inline step, the wake-up that runs it. Pure.
    pub(crate) fn occupant(&self) -> LoopOccupant {
        match self.handle.fence() {
            HeldFence::Here(CallOrigin::InlineStep(step)) => LoopOccupant::WakeUp {
                workflow_run_id: step.workflow_run.uuid().to_string(),
            },
            HeldFence::Here(CallOrigin::Attempt(_) | CallOrigin::App)
            | HeldFence::InWorkerParent => LoopOccupant::TaskRun {
                task_run_id: self.meta.task_run_id.clone(),
            },
        }
    }
}

fn meta_from_fence(handle: &AttemptHandle, task_name: String) -> AttemptMeta {
    match handle.fence() {
        HeldFence::Here(CallOrigin::Attempt(queued)) => AttemptMeta {
            task_run_id: queued.fence.task_run_id.to_string(),
            task_name,
            attempt: i32::from(queued.fence.attempt),
            max_attempts: None,
            operation_key: queued.tree_root.to_string(),
            workflow_run_id: None,
            worker_id: Some(queued.fence.worker_id),
            retention_class_id: None,
            fencing_token: Some(queued.fence.claim_generation),
            origin_json: None,
            root_origin_json: None,
        },
        HeldFence::Here(CallOrigin::InlineStep(inline)) => AttemptMeta {
            task_run_id: inline.step_task_run.uuid().to_string(),
            task_name,
            attempt: 1,
            max_attempts: None,
            operation_key: inline.step_task_run.uuid().to_string(),
            workflow_run_id: Some(inline.workflow_run.uuid().to_string()),
            worker_id: None,
            retention_class_id: None,
            fencing_token: Some(1),
            origin_json: None,
            root_origin_json: None,
        },
        HeldFence::Here(CallOrigin::App) | HeldFence::InWorkerParent => AttemptMeta {
            task_run_id: String::new(),
            task_name,
            attempt: 1,
            max_attempts: None,
            operation_key: String::new(),
            workflow_run_id: None,
            worker_id: None,
            retention_class_id: None,
            fencing_token: None,
            origin_json: None,
            root_origin_json: None,
        },
    }
}

#[napi]
impl CoreAttempt {
    #[napi(ts_return_type = "NativeEnvelope<NativeAttemptMeta>")]
    pub fn metadata(&self) -> Envelope<NativeAttemptMeta> {
        sync_call("CoreAttempt.metadata", || {
            Envelope::Value(NativeAttemptMeta {
                task_run_id: self.meta.task_run_id.clone(),
                task_name: self.meta.task_name.clone(),
                attempt: self.meta.attempt,
                max_attempts: self.meta.max_attempts,
                operation_key: self.meta.operation_key.clone(),
                workflow_run_id: self.meta.workflow_run_id.clone(),
                worker_id: self.meta.worker_id,
                retention_class_id: self.meta.retention_class_id.map(i32::from),
                fencing_token: self.meta.fencing_token.map(bigint_of_i64),
                origin_json: self.meta.origin_json.clone(),
                root_origin_json: self.meta.root_origin_json.clone(),
            })
        })
    }

    #[napi(ts_return_type = "NativeEnvelope<NativeStopRequested | null>")]
    pub fn stop_request(&self) -> Envelope<Option<NativeStopRequested>> {
        sync_call("CoreAttempt.stop_request", || {
            let request = match &self.cancel_signal {
                Some(signal) => signal.stop_request(),
                None => run_stop_request(),
            };
            match stop_request_of(&request) {
                Some((cause, requested_at_us)) => Envelope::Value(Some(NativeStopRequested {
                    cause: Some(cause.to_owned()),
                    requested_at_us: Some(bigint_of_i64(requested_at_us)),
                })),
                None => Envelope::Value(None),
            }
        })
    }

    /// Wait until a stop request reaches the attempt, or until
    /// [`Self::end_stop_wait`] says that the body ended. The attempt of a
    /// stand-in that no stop reaches waits for the second only. The package
    /// calls it at most once for an attempt.
    #[napi(ts_return_type = "Promise<NativeEnvelope<StopWaitEnd>>")]
    pub fn wait_stop_request<'env>(&self, env: &'env Env) -> napi::Result<Object<'env>> {
        let signal = self.cancel_signal.clone();
        let body_ended = Arc::clone(&self.body_ended);
        spawn_operation(
            env,
            "CoreAttempt.wait_stop_request",
            CallKind::Read,
            move |_core| async move { stop_wait_end(signal, &body_ended).await },
        )
    }

    /// The body ended: a wait for a stop request ends with `BODY_ENDED`.
    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn end_stop_wait(&self) -> Envelope<()> {
        sync_call("CoreAttempt.end_stop_wait", || {
            // The permit stays when the wait has not begun on its thread yet.
            self.body_ended.notify_one();
            Envelope::Value(())
        })
    }

    /// The body returned a value or an error: ask the core what came first,
    /// the return or a stop of the attempt. The return fixes the end of the
    /// attempt, so call this before the encode of the result: the timeout
    /// does not count the encode, and nothing is encoded after a stop.
    ///
    /// The stand-in of a queued task has no run: nothing stops it before its
    /// return. A stand-in that runs as an inline step gets `ENTERED` after a
    /// stop too, and the core drops what it returned.
    #[napi(ts_return_type = "NativeEnvelope<EndPathAnswer>")]
    pub fn enter_end_path(&self) -> Envelope<EndPathAnswer> {
        sync_call("CoreAttempt.enter_end_path", || {
            Envelope::Value(match self.end_path.as_ref().map(EndPathLatch::enter) {
                Some(EndPathEntry::Latched) | None => EndPathAnswer::Entered,
                Some(EndPathEntry::AlreadyStopped { cause: _ }) => EndPathAnswer::AlreadyStopped,
            })
        })
    }

    /// Count one piece of the end path, the encode of the result, which
    /// `enter_end_path` let run. The parent sees the count grow, so a run
    /// whose encode takes long keeps its seat. A stop of the run changes
    /// nothing here: the core drops what the encode gives. A stand-in of a
    /// queued task has no run, and nothing is counted.
    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn end_path_step(&self) -> Envelope<()> {
        const ONE_PIECE: u64 = 1;
        sync_call("CoreAttempt.end_path_step", || {
            let _stop_or_no_run = self.end_path.as_ref().map(|latch| latch.step(ONE_PIECE));
            Envelope::Value(())
        })
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeWireReply>>")]
    pub fn run_wire<'env>(
        &self,
        env: &'env Env,
        #[napi(ts_arg_type = "Uint8Array")] meta: JsBytes,
        #[napi(ts_arg_type = "Uint8Array")] values: JsBytes,
    ) -> napi::Result<Object<'env>> {
        let handle = self.handle.clone();
        let call = wire_call_of(meta, values);
        spawn_operation_unless_full(
            env,
            "CoreAttempt.run_wire",
            move || (CallKind::Write, call),
            |call, full| match refuse_attempt_call(call, ClientFamily::TypeScript, full) {
                OnFullQueue::Refused(reply) => Some(NativeWireReply::from(reply)),
                OnFullQueue::Starts => None,
            },
            move |call| async move {
                let reply = handle.run_wire(call, ClientFamily::TypeScript).await;
                NativeWireReply::from(reply)
            },
        )
    }
}

/// The end of the wait for a stop of `signal`: the stop, or the end of the
/// body that `body_ended` tells. A stop that came before wins.
async fn stop_wait_end(signal: Option<RunCancelSignal>, body_ended: &Notify) -> StopWaitEnd {
    let stopped = async {
        match signal {
            Some(signal) => signal.cancelled().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        () = stopped => StopWaitEnd::StopRequested,
        () = body_ended.notified() => StopWaitEnd::BodyEnded,
    }
}

/// The stop request of an attempt as its parts: its cause name and time, when a stop was requested. The core decides
/// which stop holds: a cancel or a deadline that comes after a worker drain replaces the drain, so the bridge reads
/// the request at each call and keeps none of its own. Pure.
fn stop_request_of(request: &RunStopRequest) -> Option<(&'static str, i64)> {
    match request {
        RunStopRequest::Requested {
            cause,
            requested_at,
        } => Some((cancel_cause_name(*cause), requested_at.timestamp_micros())),
        RunStopRequest::NotRequested | RunStopRequest::NotInARun => None,
    }
}

/// The name of a stop cause, one per cause (the names of the Python bridge): the package maps
/// each to its `StopCause`.
fn cancel_cause_name(cause: CancelCause) -> &'static str {
    match cause {
        CancelCause::Deadline => "DEADLINE",
        CancelCause::Operator => "OPERATOR",
        CancelCause::WorkflowEnding => "WORKFLOW_RUN_ENDING",
        CancelCause::WorkflowStopSteps => "STOPPED_BY_WORKFLOW_CODE",
        CancelCause::RunCancel => "TASK_RUN_CANCEL_BY_RUN",
        CancelCause::ClaimLost => "CLAIM_LOST",
        CancelCause::WakeUpTimeLimit => "WAKE_UP_TIME_LIMIT",
        CancelCause::WorkerDraining => "WORKER_DRAINING",
    }
}

fn run_id_kind(run: &RunId) -> &'static str {
    match run {
        RunId::Task(_) => "TASK",
        RunId::Workflow(_) => "WORKFLOW",
    }
}

fn attempt_origin_json(origin: &AttemptOrigin) -> String {
    let val = match origin {
        AttemptOrigin::SentByCaller => json!({ "kind": "SENT_BY_CALLER" }),
        AttemptOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => json!({
            "kind": "SCHEDULED_FIRE",
            "schedule": schedule,
            "fire_time_us": fire_time.timestamp_micros(),
        }),
        AttemptOrigin::SentByRun { run, step } => json!({
            "kind": "SENT_BY_RUN",
            "run_id": run.uuid().to_string(),
            "run_kind": run_id_kind(run),
            "step": step,
        }),
        AttemptOrigin::RerunOf { source } => json!({
            "kind": "RERUN_OF",
            "source_id": source.uuid().to_string(),
            "source_kind": run_id_kind(source),
        }),
        AttemptOrigin::EndHookOf { run, step } => json!({
            "kind": "END_HOOK_OF",
            "run_id": run.uuid().to_string(),
            "step": step,
        }),
    };
    val.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn a_stop_cause_name_is_one_per_core_cause() {
        for cause in [
            CancelCause::Deadline,
            CancelCause::Operator,
            CancelCause::WorkflowEnding,
            CancelCause::WorkflowStopSteps,
            CancelCause::RunCancel,
            CancelCause::ClaimLost,
            CancelCause::WakeUpTimeLimit,
            CancelCause::WorkerDraining,
        ] {
            assert!(!cancel_cause_name(cause).is_empty());
        }
    }

    #[test]
    fn a_run_stop_request_gives_its_cause_and_time() {
        let request = RunStopRequest::Requested {
            cause: CancelCause::Operator,
            requested_at: chrono::Utc.timestamp_micros(456).single().expect("a time"),
        };
        assert_eq!(stop_request_of(&request), Some(("OPERATOR", 456)));
    }

    /// The wait of an attempt that no stop reaches ends with its body, also
    /// when the body ended before the wait began.
    #[tokio::test]
    async fn the_wait_for_a_stop_request_ends_with_the_body() {
        let body_ended = Notify::new();
        body_ended.notify_one();
        assert_eq!(
            stop_wait_end(None, &body_ended).await,
            StopWaitEnd::BodyEnded
        );
    }

    #[test]
    fn an_attempt_with_no_stop_has_no_stop_request() {
        assert_eq!(stop_request_of(&RunStopRequest::NotRequested), None);
        assert_eq!(stop_request_of(&RunStopRequest::NotInARun), None);
    }
}
