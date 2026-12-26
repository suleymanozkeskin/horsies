//! `CoreTestRuntime`: N-API wrapper around `horsies_core::testing::TestRuntime`.

use std::sync::Arc;

use horsies_core::catalog::CodeEnum;
use horsies_core::client::ClientCore;
use horsies_core::client::ClientFamily;
use horsies_core::host::WorkflowVersionNumber;
use horsies_core::operations::ops::replay_test::{
    ReplayCouldNotTestGroup, ReplayCouldNotTestReason, ReplayQuarantineGroup, ReplayReachedStep,
    ReplayReport,
};
use horsies_core::operations::CallName;
use horsies_core::refusal::{CoreComponent, DefectCause, DefectSubject, HorsiesDefect, Refusal};
use horsies_core::testing::refusal::CreateRefusal;
use horsies_core::testing::{CrashPoint, TestRuntime, TestRuntimeError, TestRuntimeInputs};
use horsies_core::text_forms::WorkflowRunIdText;
use napi::bindgen_prelude::{
    check_status, sys, BigInt, FnArgs, Function, Object, ToNapiValue, Uint8Array,
};
use napi::Env;
use napi_derive::napi;
use serde::Deserialize;
use tokio::sync::RwLock;

use crate::app_code::{
    borrowed_workflow_code_key, build_app_code_parts, build_workflow_code, make_async_stand_in,
    make_db_step_stand_in, DurableWorkflowEntryDto, GraphWorkflowEntryDto, NativeDbStepInvocation,
    NativeDurableAnswer, NativeDurableInvocation, NativeGraphAnswer, NativeGraphInvocation,
    NativeHostCallbacks, NativeTaskAnswer, NativeTaskInvocation, RegisteredHostCallbacks,
};
use crate::call::callback::JsCallback;
use crate::call::guard::{sync_call, CallKind};
use crate::call::operation::{resolve, spawn_operation};
use crate::call::thrown::{Envelope, NativeThrown};
use crate::client::CoreClient;
use crate::parse_definitions::parse_definitions_bundle_json;
use crate::wire::{
    native_check_problems, refusal_meta_bytes, wire_call_of, NativeCheckProblem, NativeWireReply,
};

/// Outcome of `createTestRuntime` (Rust -> JS only).
pub struct NativeTestRuntimeCreateOutcome {
    pub ok: bool,
    pub runtime: Option<CoreTestRuntime>,
    pub kind: Option<String>,
    pub problems: Option<Vec<NativeCheckProblem>>,
    pub refusal_meta: Option<Uint8Array>,
}

impl ToNapiValue for NativeTestRuntimeCreateOutcome {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> napi::Result<sys::napi_value> {
        let mut raw = std::ptr::null_mut();
        // SAFETY: `env` is the live JS thread environment from napi-rs.
        check_status!(unsafe { sys::napi_create_object(env, &mut raw) })?;
        let mut obj = Object::from_raw(env, raw);
        obj.set("ok", val.ok)?;
        obj.set("runtime", val.runtime)?;
        obj.set("kind", val.kind)?;
        obj.set("problems", val.problems)?;
        obj.set("refusalMeta", val.refusal_meta)?;
        Ok(raw)
    }
}

#[napi(object)]
pub struct NativeReplayQuarantineGroup {
    pub workflow_name: String,
    pub workflow_version: i32,
    pub first_difference: String,
    pub runs: Vec<String>,
    pub total: u32,
}

#[napi(object)]
pub struct NativeReplayCouldNotTestGroup {
    pub workflow_name: String,
    pub workflow_version: i32,
    pub step: Option<u32>,
    pub reason: String,
    pub runs: Vec<String>,
    pub total: u32,
}

#[napi(object)]
pub struct NativeReplayOutcome {
    pub ok: bool,
    pub tested: Option<u32>,
    pub not_tested: Option<u32>,
    pub groups: Option<Vec<NativeReplayQuarantineGroup>>,
    pub could_not_test: Option<Vec<NativeReplayCouldNotTestGroup>>,
    pub refusal_meta: Option<Uint8Array>,
}

#[derive(Debug, Deserialize)]
struct DeployManifestDto {
    #[serde(default)]
    durable_workflows: Vec<DurableWorkflowEntryDto>,
    #[serde(default)]
    graph_workflows: Vec<GraphWorkflowEntryDto>,
}

/// The refusal of the first deploy entry that the code registry cannot hold:
/// a name or a version outside the code key ([`workflow_code_key`]), or a
/// version that an earlier entry of the deploy names; none when the registry
/// holds every entry. A deploy registers
/// code with no check after it, so such an entry is a defect of the caller,
/// not a declaration for the check (as it is for the registration of
/// `create`, `build_workflow_code`). Pure.
fn deploy_entry_refused(dto: &DeployManifestDto) -> Option<String> {
    let mut keys: std::collections::HashSet<(&str, WorkflowVersionNumber)> =
        std::collections::HashSet::with_capacity(
            dto.durable_workflows.len() + dto.graph_workflows.len(),
        );
    let durable = dto
        .durable_workflows
        .iter()
        .map(|entry| ("durable workflow", &entry.name, &entry.version));
    let graphs = dto
        .graph_workflows
        .iter()
        .map(|entry| ("graph workflow", &entry.name, &entry.version));
    for (form, name, version) in durable.chain(graphs) {
        let Some(key) = borrowed_workflow_code_key(name, version) else {
            return Some(format!(
                "{form} {name:?} version {}: the name or the version is outside the code key",
                version.0
            ));
        };
        if !keys.insert(key) {
            return Some(format!(
                "{form} {name:?} version {}: an earlier entry of the deploy names it",
                version.0
            ));
        }
    }
    None
}

fn runtime_closed_defect() -> ! {
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::TestRuntime),
        cause: DefectCause::ClientUsedAfterClose,
    }
    .raise()
}

/// Deterministic in-process test runtime backed by a real PostgreSQL test database.
#[napi]
pub struct CoreTestRuntime {
    /// The runtime, until `close` takes it out. Only `close` writes the lock,
    /// so each call takes it with `try_read`: a lock that cannot be read at
    /// once means that the close began, and the call is a call on a closed
    /// runtime. A call that waited would wait behind the close, and the close
    /// waits for the step whose body makes the call.
    slot: Arc<RwLock<Option<TestRuntime>>>,
    web_client: Arc<ClientCore>,
}

#[napi]
impl CoreTestRuntime {
    #[napi(ts_return_type = "NativeEnvelope<CoreClient>")]
    pub fn app(&self) -> Envelope<CoreClient> {
        sync_call("CoreTestRuntime.app", || {
            Envelope::Value(CoreClient::from_test_runtime(
                Arc::clone(&self.slot),
                Arc::clone(&self.web_client),
            ))
        })
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeWireReply>>")]
    pub fn run_wire<'env>(
        &self,
        env: &'env Env,
        meta: Uint8Array,
        values: Uint8Array,
    ) -> napi::Result<Object<'env>> {
        let slot = Arc::clone(&self.slot);
        let call = wire_call_of(&meta, &values);
        // The calls of the test runtime (a step, a clock move, a fault) are no
        // operations of the client list, so their kind is not read from it:
        // each changes the state of the test database.
        spawn_operation(
            env,
            "CoreTestRuntime.run_wire",
            CallKind::Write,
            move |_core| async move {
                let guard = slot.try_read().unwrap_or_else(|_| runtime_closed_defect());
                let Some(rt) = guard.as_ref() else {
                    runtime_closed_defect()
                };
                NativeWireReply::from(Box::pin(rt.run_wire(call)).await)
            },
        )
    }

    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn crash_at(&self, point: String) -> Envelope<()> {
        sync_call("CoreTestRuntime.crash_at", || {
            let Some(parsed) = CrashPoint::of_wire_text(&point) else {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "CoreTestRuntime.crash_at".to_owned(),
                    rule: format!("unknown CrashPoint {point:?}"),
                });
            };
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            rt.crash_at(parsed);
            Envelope::Value(())
        })
    }

    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn lose_next_reply(&self, call: String) -> Envelope<()> {
        sync_call("CoreTestRuntime.lose_next_reply", || {
            let Some(parsed) = CallName::ALL
                .iter()
                .copied()
                .find(|c| c.wire_value() == call)
            else {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "CoreTestRuntime.lose_next_reply".to_owned(),
                    rule: format!("unknown CallName {call:?}"),
                });
            };
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            rt.lose_next_reply(parsed);
            Envelope::Value(())
        })
    }

    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn lose_reply_until_give_up(&self, call: String) -> Envelope<()> {
        sync_call("CoreTestRuntime.lose_reply_until_give_up", || {
            let Some(parsed) = CallName::ALL
                .iter()
                .copied()
                .find(|c| c.wire_value() == call)
            else {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "CoreTestRuntime.lose_reply_until_give_up".to_owned(),
                    rule: format!("unknown CallName {call:?}"),
                });
            };
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            rt.lose_reply_until_give_up(parsed);
            Envelope::Value(())
        })
    }

    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn with_body(
        &self,
        task_name: String,
        #[napi(ts_arg_type = "(callId: bigint, arg: NativeTaskInvocation) => void")] body: Function<
            '_,
            FnArgs<(BigInt, NativeTaskInvocation)>,
            (),
        >,
    ) -> Envelope<()> {
        sync_call("CoreTestRuntime.with_body", || {
            let cb = match JsCallback::<NativeTaskInvocation, NativeTaskAnswer>::register(&body) {
                Ok(cb) => Arc::new(cb),
                Err(err) => {
                    return Envelope::Thrown(NativeThrown::ClientDefect {
                        subject: "CoreTestRuntime.with_body".to_owned(),
                        rule: format!("failed to register stand-in callback: {err}"),
                    });
                }
            };
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            let stand_in = make_async_stand_in(task_name.clone(), cb);
            match rt.with_body(&task_name, stand_in) {
                Ok(()) => Envelope::Value(()),
                Err(err) => Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "CoreTestRuntime.with_body".to_owned(),
                    rule: err.to_string(),
                }),
            }
        })
    }

    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn with_database_step_body(
        &self,
        task_name: String,
        #[napi(ts_arg_type = "(callId: bigint, arg: NativeDbStepInvocation) => void")]
        body: Function<'_, FnArgs<(BigInt, NativeDbStepInvocation)>, ()>,
    ) -> Envelope<()> {
        sync_call("CoreTestRuntime.with_database_step_body", || {
            let cb = match JsCallback::<NativeDbStepInvocation, NativeTaskAnswer>::register(&body) {
                Ok(cb) => Arc::new(cb),
                Err(err) => {
                    return Envelope::Thrown(NativeThrown::ClientDefect {
                        subject: "CoreTestRuntime.with_database_step_body".to_owned(),
                        rule: format!("failed to register database-step stand-in: {err}"),
                    });
                }
            };
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            let stand_in = make_db_step_stand_in(task_name.clone(), cb);
            match rt.with_database_step_body(&task_name, stand_in) {
                Ok(()) => Envelope::Value(()),
                Err(err) => Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "CoreTestRuntime.with_database_step_body".to_owned(),
                    rule: err.to_string(),
                }),
            }
        })
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeReplayOutcome>>")]
    pub fn replay_test<'env>(&self, env: &'env Env, max_runs: u32) -> napi::Result<Object<'env>> {
        let slot = Arc::clone(&self.slot);
        spawn_operation(
            env,
            "CoreTestRuntime.replay_test",
            CallKind::Read,
            move |_core| async move {
                let guard = slot.try_read().unwrap_or_else(|_| runtime_closed_defect());
                let Some(rt) = guard.as_ref() else {
                    runtime_closed_defect()
                };
                convert_replay_outcome(Box::pin(rt.replay_test(max_runs)).await)
            },
        )
    }

    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn deploy(
        &self,
        deploy_manifest_json: String,
        #[napi(
            ts_arg_type = "((callId: bigint, arg: NativeDurableInvocation) => void) | null | undefined"
        )]
        durable_body: Option<Function<'_, FnArgs<(BigInt, NativeDurableInvocation)>, ()>>,
        graph_builder: Option<Function<'_, FnArgs<(BigInt, NativeGraphInvocation)>, ()>>,
    ) -> Envelope<()> {
        sync_call("CoreTestRuntime.deploy", || {
            let dto: DeployManifestDto = match serde_json::from_str(&deploy_manifest_json) {
                Ok(d) => d,
                Err(err) => {
                    return Envelope::Thrown(NativeThrown::ClientDefect {
                        subject: "CoreTestRuntime.deploy".to_owned(),
                        rule: format!("invalid deploy manifest JSON: {err}"),
                    });
                }
            };
            if let Some(rule) = deploy_entry_refused(&dto) {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "CoreTestRuntime.deploy".to_owned(),
                    rule,
                });
            }
            let durable_cb = match durable_body
                .as_ref()
                .map(JsCallback::<NativeDurableInvocation, NativeDurableAnswer>::register)
                .transpose()
            {
                Ok(v) => v.map(Arc::new),
                Err(err) => {
                    return Envelope::Thrown(NativeThrown::ClientDefect {
                        subject: "CoreTestRuntime.deploy".to_owned(),
                        rule: format!("failed to register durable callback: {err}"),
                    });
                }
            };
            let graph_cb = match graph_builder
                .as_ref()
                .map(JsCallback::<NativeGraphInvocation, NativeGraphAnswer>::register)
                .transpose()
            {
                Ok(v) => v.map(Arc::new),
                Err(err) => {
                    return Envelope::Thrown(NativeThrown::ClientDefect {
                        subject: "CoreTestRuntime.deploy".to_owned(),
                        rule: format!("failed to register graph callback: {err}"),
                    });
                }
            };
            let wf_code = match build_workflow_code(
                &dto.durable_workflows,
                &dto.graph_workflows,
                durable_cb.as_ref(),
                graph_cb.as_ref(),
            ) {
                Ok(code) => code,
                Err(rule) => {
                    return Envelope::Thrown(NativeThrown::ClientDefect {
                        subject: "CoreTestRuntime.deploy".to_owned(),
                        rule,
                    });
                }
            };
            let guard = self
                .slot
                .try_read()
                .unwrap_or_else(|_| runtime_closed_defect());
            let Some(rt) = guard.as_ref() else {
                runtime_closed_defect()
            };
            rt.deploy(wf_code);
            Envelope::Value(())
        })
    }

    /// The text of the faults that the test armed and that did not happen;
    /// none when each one happened, and for a runtime that is closed.
    #[napi(ts_return_type = "NativeEnvelope<string | null>")]
    pub fn faults_not_met(&self) -> Envelope<Option<String>> {
        sync_call("CoreTestRuntime.faults_not_met", || {
            let Ok(guard) = self.slot.try_read() else {
                return Envelope::Value(None);
            };
            let faults = guard.as_ref().and_then(TestRuntime::faults_not_met);
            Envelope::Value(faults.map(|faults| faults.to_string()))
        })
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<undefined>>")]
    pub fn close<'env>(&self, env: &'env Env) -> napi::Result<Object<'env>> {
        let slot = Arc::clone(&self.slot);
        spawn_operation(
            env,
            "CoreTestRuntime.close",
            CallKind::Write,
            move |_core| async move {
                let taken = slot.write().await.take();
                if let Some(rt) = taken {
                    if let Err(err) = rt.close().await {
                        tracing::warn!("test runtime close failed: {err}");
                    }
                }
            },
        )
    }
}

/// Create a deterministic in-process `CoreTestRuntime` backed by `url`.
#[napi(ts_return_type = "Promise<NativeEnvelope<NativeTestRuntimeCreateOutcome>>")]
pub fn create_test_runtime<'env>(
    env: &'env Env,
    definitions_bundle_json: String,
    code_manifest_json: String,
    callbacks: Option<NativeHostCallbacks<'env>>,
    url: String,
    wake_up_crash_limit: Option<u32>,
    give_up_after_micros: Option<f64>,
) -> napi::Result<Object<'env>> {
    let parsed = (|| -> Result<TestRuntimeInputs, NativeThrown> {
        let defect = |rule: String| NativeThrown::ClientDefect {
            subject: "create_test_runtime".to_owned(),
            rule,
        };
        let bundle = parse_definitions_bundle_json(&definitions_bundle_json)
            .map_err(|refused| refused.defect_of("create_test_runtime"))?;
        let registered = RegisteredHostCallbacks::from_napi(callbacks)
            .map_err(|e| defect(format!("failed to register host callbacks: {e}")))?;
        let code_parts = build_app_code_parts(&code_manifest_json, &registered).map_err(defect)?;
        Ok(TestRuntimeInputs {
            family: ClientFamily::TypeScript,
            definitions: bundle.definitions,
            code: code_parts,
            host_problems: bundle.host_problems,
            blueprints: bundle.blueprints,
            body_scans: bundle.body_scans,
            record_unions: bundle.record_unions,
        })
    })();
    match parsed {
        Ok(inputs) => spawn_operation(
            env,
            "create_test_runtime",
            CallKind::Write,
            move |_core| async move {
                let mut builder = TestRuntime::create(inputs, &url);
                if let Some(limit) = wake_up_crash_limit {
                    builder = builder.wake_up_crash_limit(limit);
                }
                if let Some(micros) = give_up_after_micros {
                    builder = builder.give_up_after(
                        horsies_core::client::GiveUpAfter::from_micros(micros as u64),
                    );
                }
                let result = Box::pin(std::future::IntoFuture::into_future(builder)).await;
                convert_create_outcome(result)
            },
        ),
        Err(thrown) => {
            let (deferred, promise) = env.create_deferred()?;
            resolve(
                deferred,
                Envelope::<NativeTestRuntimeCreateOutcome>::Thrown(thrown),
            );
            Ok(promise)
        }
    }
}

fn convert_create_outcome(
    result: Result<TestRuntime, TestRuntimeError>,
) -> NativeTestRuntimeCreateOutcome {
    match result {
        Ok(rt) => {
            let web_client = rt.app_arc();
            NativeTestRuntimeCreateOutcome {
                ok: true,
                runtime: Some(CoreTestRuntime {
                    slot: Arc::new(RwLock::new(Some(rt))),
                    web_client,
                }),
                kind: None,
                problems: None,
                refusal_meta: None,
            }
        }
        Err(err) => match err.into_refusal() {
            CreateRefusal::InvalidConfig(invalid) => NativeTestRuntimeCreateOutcome {
                ok: false,
                runtime: None,
                kind: Some("invalid_config".to_owned()),
                problems: Some(native_check_problems(invalid.problems.problems())),
                refusal_meta: None,
            },
            CreateRefusal::Refused(refusal) => NativeTestRuntimeCreateOutcome {
                ok: false,
                runtime: None,
                kind: Some("refused".to_owned()),
                problems: None,
                refusal_meta: Some(Uint8Array::new(refusal_meta_bytes(&refusal))),
            },
        },
    }
}

fn convert_replay_outcome(result: Result<ReplayReport, Refusal>) -> NativeReplayOutcome {
    match result {
        Ok(report) => NativeReplayOutcome {
            ok: true,
            tested: Some(report.tested),
            not_tested: Some(report.not_tested),
            groups: Some(report.groups.iter().map(convert_quarantine_group).collect()),
            could_not_test: Some(
                report
                    .could_not_test
                    .iter()
                    .map(convert_could_not_test_group)
                    .collect(),
            ),
            refusal_meta: None,
        },
        Err(refusal) => NativeReplayOutcome {
            ok: false,
            tested: None,
            not_tested: None,
            groups: None,
            could_not_test: None,
            refusal_meta: Some(Uint8Array::new(refusal_meta_bytes(&refusal))),
        },
    }
}

fn convert_quarantine_group(g: &ReplayQuarantineGroup) -> NativeReplayQuarantineGroup {
    NativeReplayQuarantineGroup {
        workflow_name: g.workflow_name.clone(),
        workflow_version: i32::from(g.workflow_version),
        first_difference: g.first_difference.clone(),
        runs: g
            .runs
            .iter()
            .filter_map(|id| WorkflowRunIdText(*id).to_text().ok())
            .collect(),
        total: g.total,
    }
}

fn convert_could_not_test_group(g: &ReplayCouldNotTestGroup) -> NativeReplayCouldNotTestGroup {
    let step = match g.step {
        ReplayReachedStep::NoStepReached => None,
        ReplayReachedStep::Step(s) => Some(s),
    };
    let reason = match g.reason {
        ReplayCouldNotTestReason::NoBodyInThisBuild => "NO_BODY_IN_THIS_BUILD",
        ReplayCouldNotTestReason::ReadFailed => "READ_FAILED",
        ReplayCouldNotTestReason::RunEndedDuringTest => "RUN_ENDED_DURING_TEST",
        ReplayCouldNotTestReason::BodyNewSegmentRefused => "BODY_NEW_SEGMENT_REFUSED",
        ReplayCouldNotTestReason::BodyWorkflowFailed => "BODY_WORKFLOW_FAILED",
        ReplayCouldNotTestReason::BodyCallInvalid => "BODY_CALL_INVALID",
        ReplayCouldNotTestReason::BodyCallDeferred => "BODY_CALL_DEFERRED",
        ReplayCouldNotTestReason::RecordUnreadable => "RECORD_UNREADABLE",
    };
    NativeReplayCouldNotTestGroup {
        workflow_name: g.workflow_name.clone(),
        workflow_version: i32::from(g.workflow_version),
        step,
        reason: reason.to_owned(),
        runs: g
            .runs
            .iter()
            .filter_map(|id| WorkflowRunIdText(*id).to_text().ok())
            .collect(),
        total: g.total,
    }
}

#[cfg(all(test, not(target_env = "musl")))]
mod efficiency_tests {
    use crate::app_code::DurableWorkflowEntryDto;
    use crate::declared_number::WideNumber;

    use super::{deploy_entry_refused, DeployManifestDto};

    #[test]
    fn efficiency_ts_s4_deploy_entry_refused_builds_no_error_text_on_valid_manifest() {
        let dto = DeployManifestDto {
            durable_workflows: (1..=50)
                .map(|i| DurableWorkflowEntryDto {
                    name: format!("wf_{i}"),
                    version: WideNumber(horsies_core::check::DeclaredNumber::Whole(i)),
                })
                .collect(),
            graph_workflows: Vec::new(),
        };
        let (refused, counts) =
            crate::efficiency_alloc::measure_allocs(|| deploy_entry_refused(&dto));
        assert!(refused.is_none());
        assert!(
            counts.allocs <= 10,
            "TS-S4 (Rust deploy_entry_refused): expected <= 10 allocations (lookup structure only, 0 error strings) for 50 valid entries, observed {} allocs ({} bytes)",
            counts.allocs, counts.bytes
        );
    }
}
