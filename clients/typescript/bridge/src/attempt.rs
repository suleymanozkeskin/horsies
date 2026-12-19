//! `CoreAttempt`: N-API wrapper around `horsies_core::client::AttemptHandle`
//! plus attempt facts and live stop-request state.

use std::sync::{Arc, Mutex, PoisonError};

use horsies_core::client::{AttemptHandle, ClientFamily, HeldFence};
use horsies_core::host::{
    run_stop_request, AttemptOrigin, AttemptPlace, CancelCause, RootOrigin, RunCancelSignal,
    RunStopRequest, TaskAttempt, TestRunPlace,
};
use horsies_core::operations::CallOrigin;
use horsies_core::refusal::RunId;
use horsies_core::testing::AttemptView;
use napi::bindgen_prelude::{BigInt, Object, Uint8Array};
use napi::Env;
use napi_derive::napi;
use serde_json::json;

use crate::call::guard::{sync_call, CallKind};
use crate::call::operation::spawn_operation;
use crate::call::thrown::Envelope;
use crate::values::boundary::bigint_of_i64;
use crate::wire::{wire_call_of, NativeWireReply};

/// Shared stop-request observation captured from `run_stop_request()` when a
/// task's `RunCancelSignal` fires.
#[derive(Clone, Default)]
pub struct StopSlot {
    observed: Arc<Mutex<Option<(CancelCause, i64)>>>,
}

impl StopSlot {
    pub fn record(&self, cause: CancelCause, requested_at_us: i64) {
        let mut guard = self.observed.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            *guard = Some((cause, requested_at_us));
        }
    }

    pub fn get(&self) -> Option<(CancelCause, i64)> {
        *self.observed.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[napi(object)]
pub struct NativeStopRequested {
    pub cause: String,
    pub requested_at_us: BigInt,
}

#[napi(object)]
pub struct NativeAttemptMeta {
    pub task_run_id: String,
    pub task_name: String,
    pub attempt: i32,
    pub max_attempts: i32,
    pub operation_key: String,
    pub workflow_run_id: Option<String>,
    pub worker_id: Option<i32>,
    pub retention_class_id: i32,
    pub fencing_token: Option<BigInt>,
    pub origin_json: String,
    pub root_origin_json: String,
}

#[derive(Clone)]
struct AttemptMeta {
    task_run_id: String,
    task_name: String,
    attempt: i32,
    max_attempts: i32,
    operation_key: String,
    workflow_run_id: Option<String>,
    worker_id: Option<i32>,
    retention_class_id: i16,
    fencing_token: Option<i64>,
    origin_json: String,
    root_origin_json: String,
}

/// Attempt handle passed to a TypeScript task body or TestRuntime stand-in.
#[napi]
pub struct CoreAttempt {
    handle: AttemptHandle,
    meta: AttemptMeta,
    cancel_signal: Option<RunCancelSignal>,
    stop_slot: StopSlot,
}

impl CoreAttempt {
    /// Build from live child host scope (`run_task_attempt` + `run_cancel_signal`).
    pub fn from_scope(
        handle: AttemptHandle,
        task_name: String,
        scope: Option<TaskAttempt>,
        cancel_signal: Option<RunCancelSignal>,
        stop_slot: StopSlot,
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
                    max_attempts: i32::try_from(facts.max_retries().get().saturating_add(1))
                        .unwrap_or(1),
                    operation_key: facts.operation_key(),
                    workflow_run_id,
                    worker_id,
                    retention_class_id,
                    fencing_token: Some(i64::try_from(facts.fencing_token().value()).unwrap_or(0)),
                    origin_json: attempt_origin_json(facts.origin()),
                    root_origin_json: root_origin_json(facts.root_origin()),
                }
            }
            None => meta_from_fence(&handle, task_name),
        };
        Self {
            handle,
            meta,
            cancel_signal,
            stop_slot,
        }
    }

    /// Build from a `TestRuntime` stand-in's `AttemptView`.
    pub fn from_test_view(view: &AttemptView, handle: AttemptHandle) -> Self {
        let meta = AttemptMeta {
            task_run_id: view.task_run_id.to_string(),
            task_name: view.task_name.clone(),
            attempt: i32::from(view.attempt),
            max_attempts: i32::from(view.max_attempts),
            operation_key: view.operation_key.to_string(),
            workflow_run_id: view.workflow_run_id.map(|id| id.to_string()),
            worker_id: None,
            retention_class_id: 0,
            fencing_token: Some(i64::from(view.attempt)),
            origin_json: attempt_origin_json(&view.origin),
            root_origin_json: root_origin_json(&view.root_origin),
        };
        Self {
            handle,
            meta,
            cancel_signal: None,
            stop_slot: StopSlot::default(),
        }
    }
}

fn meta_from_fence(handle: &AttemptHandle, task_name: String) -> AttemptMeta {
    match handle.fence() {
        HeldFence::Here(CallOrigin::Attempt(queued)) => AttemptMeta {
            task_run_id: queued.fence.task_run_id.to_string(),
            task_name,
            attempt: i32::from(queued.fence.attempt),
            max_attempts: i32::from(queued.fence.attempt),
            operation_key: queued.tree_root.to_string(),
            workflow_run_id: None,
            worker_id: Some(queued.fence.worker_id),
            retention_class_id: 0,
            fencing_token: Some(queued.fence.claim_generation),
            origin_json: json!({ "kind": "SENT_BY_CALLER" }).to_string(),
            root_origin_json: json!({ "kind": "SENT_BY_CALLER" }).to_string(),
        },
        HeldFence::Here(CallOrigin::InlineStep(inline)) => AttemptMeta {
            task_run_id: inline.step_task_run.uuid().to_string(),
            task_name,
            attempt: 1,
            max_attempts: 1,
            operation_key: inline.step_task_run.uuid().to_string(),
            workflow_run_id: Some(inline.workflow_run.uuid().to_string()),
            worker_id: None,
            retention_class_id: 0,
            fencing_token: Some(1),
            origin_json: json!({ "kind": "SENT_BY_CALLER" }).to_string(),
            root_origin_json: json!({ "kind": "SENT_BY_CALLER" }).to_string(),
        },
        HeldFence::Here(CallOrigin::App) | HeldFence::InWorkerParent => AttemptMeta {
            task_run_id: String::new(),
            task_name,
            attempt: 1,
            max_attempts: 1,
            operation_key: String::new(),
            workflow_run_id: None,
            worker_id: None,
            retention_class_id: 0,
            fencing_token: None,
            origin_json: json!({ "kind": "SENT_BY_CALLER" }).to_string(),
            root_origin_json: json!({ "kind": "SENT_BY_CALLER" }).to_string(),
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
                retention_class_id: i32::from(self.meta.retention_class_id),
                fencing_token: self.meta.fencing_token.map(bigint_of_i64),
                origin_json: self.meta.origin_json.clone(),
                root_origin_json: self.meta.root_origin_json.clone(),
            })
        })
    }

    #[napi(ts_return_type = "NativeEnvelope<NativeStopRequested | null>")]
    pub fn stop_request(&self) -> Envelope<Option<NativeStopRequested>> {
        sync_call("CoreAttempt.stop_request", || {
            if let Some((cause, ts)) = self.stop_slot.get() {
                return Envelope::Value(Some(NativeStopRequested {
                    cause: cancel_cause_name(cause).to_owned(),
                    requested_at_us: bigint_of_i64(ts),
                }));
            }
            if let RunStopRequest::Requested {
                cause,
                requested_at,
            } = run_stop_request()
            {
                let ts = requested_at.timestamp_micros();
                self.stop_slot.record(cause, ts);
                return Envelope::Value(Some(NativeStopRequested {
                    cause: cancel_cause_name(cause).to_owned(),
                    requested_at_us: bigint_of_i64(ts),
                }));
            }
            if self
                .cancel_signal
                .as_ref()
                .is_some_and(|s| s.is_cancelled())
            {
                return Envelope::Value(Some(NativeStopRequested {
                    cause: "CANCELLED".to_owned(),
                    requested_at_us: bigint_of_i64(chrono::Utc::now().timestamp_micros()),
                }));
            }
            Envelope::Value(None)
        })
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeWireReply>>")]
    pub fn run_wire<'env>(
        &self,
        env: &'env Env,
        meta: Uint8Array,
        values: Uint8Array,
    ) -> napi::Result<Object<'env>> {
        let handle = self.handle.clone();
        let call = wire_call_of(&meta, &values);
        spawn_operation(
            env,
            "CoreAttempt.run_wire",
            CallKind::Write,
            move |_core| async move {
                let reply = Box::pin(handle.run_wire(call, ClientFamily::TypeScript)).await;
                NativeWireReply::from(reply)
            },
        )
    }
}

/// The name of a stop cause, one per cause (the names of the Python bridge): the package maps
/// each to its `StopCause`.
fn cancel_cause_name(cause: CancelCause) -> &'static str {
    match cause {
        CancelCause::Deadline => "DEADLINE",
        CancelCause::Operator => "OPERATOR",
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

fn root_origin_json(origin: &RootOrigin) -> String {
    match origin {
        RootOrigin::Known(inner) => attempt_origin_json(inner),
        RootOrigin::NoLongerStored => json!({ "kind": "SENT_BY_CALLER" }).to_string(),
    }
}
