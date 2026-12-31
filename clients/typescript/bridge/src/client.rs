//! `CoreClient` and `CoreStopSignal`: N-API wrappers around
//! `perennial_core::client::ClientCore` (or `TestRuntime.app()`).

use std::sync::Arc;

use napi::bindgen_prelude::{
    check_status, sys, BigInt, FnArgs, Function, Object, ToNapiValue, Uint8Array,
};
use napi::Env;
use napi_derive::napi;
use perennial_core::check::{check_client, ClientInputs, LostWorkerLine};
use perennial_core::client::refuse_app_call;
use perennial_core::client::{
    CallForm, CallGiveUp, CancellationToken, ClientCore, ClientFamily, CloseOutcome, GiveUpAfter,
    ServeStopped, WorkerStopCause,
};
use perennial_core::host::{AppCode, ServedApp};
use perennial_core::operations::wire::run::AppCall;
use perennial_core::operations::wire::WireReply;
use perennial_core::refusal::{
    CoreComponent, DefectCause, DefectSubject, PerennialDefect, Refusal,
};
use perennial_core::testing::TestRuntime;
use tokio::sync::RwLock;

use crate::app_code::{
    add_js_notice_handler, build_app_code_parts, NativeHostCallbacks, NativeNoticeAnswer,
    NativeNoticeInvocation, RegisteredHostCallbacks,
};
use crate::call::callback::JsCallback;
use crate::call::guard::{sync_call, CallKind};
use crate::call::operation::{resolve, spawn_operation, spawn_operation_unless_full};
use crate::call::service_run::spawn_service_run;
use crate::call::thrown::{Envelope, NativeThrown};
use crate::caller_tx::{JsCallerTransaction, NativeCallerStatement};
use crate::parse_config::parse_client_config_json;
use crate::parse_definitions::parse_definitions_bundle_json;
use crate::wire::{
    native_check_problems, refusal_meta_bytes, wire_call_of, NativeCheckProblem, NativeWireReply,
};

#[derive(Clone)]
enum ClientTarget {
    Standalone(Arc<ClientCore>),
    TestRuntime(Arc<RwLock<Option<TestRuntime>>>),
}

fn test_runtime_closed_defect() -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::TestRuntime),
        cause: DefectCause::ClientUsedAfterClose,
    }
    .raise()
}

/// Outcome of `createCoreClient` (Rust -> JS only).
pub struct NativeClientCreateOutcome {
    pub ok: bool,
    pub client: Option<CoreClient>,
    pub problems: Option<Vec<NativeCheckProblem>>,
}

impl ToNapiValue for NativeClientCreateOutcome {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> napi::Result<sys::napi_value> {
        let mut raw = std::ptr::null_mut();
        // SAFETY: `env` is the live JS thread environment from napi-rs.
        check_status!(unsafe { sys::napi_create_object(env, &mut raw) })?;
        let mut obj = Object::from_raw(env, raw);
        obj.set("ok", val.ok)?;
        obj.set("client", val.client)?;
        obj.set("problems", val.problems)?;
        Ok(raw)
    }
}

/// Outcome of `CoreClient.serve`.
#[napi(object)]
pub struct NativeServeOutcome {
    pub ok: bool,
    pub cause: Option<String>,
    pub stopped_at_us: Option<BigInt>,
    pub refusal_meta: Option<Uint8Array>,
}

/// Cancellation handle for `CoreClient.serve`.
#[napi]
pub struct CoreStopSignal {
    token: CancellationToken,
}

#[napi]
impl CoreStopSignal {
    #[napi(constructor)]
    pub fn new() -> Self {
        Self {
            token: CancellationToken::new(),
        }
    }

    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn cancel(&self) -> Envelope<()> {
        sync_call("CoreStopSignal.cancel", || {
            self.token.cancel();
            Envelope::Value(())
        })
    }

    #[napi(ts_return_type = "NativeEnvelope<boolean>")]
    pub fn is_cancelled(&self) -> Envelope<bool> {
        sync_call("CoreStopSignal.is_cancelled", || {
            Envelope::Value(self.token.is_cancelled())
        })
    }
}

/// Main v9 client handle backed by `ClientCore` or `TestRuntime`.
#[napi]
pub struct CoreClient {
    target: ClientTarget,
    /// The client of the app for operations that need the client itself (the
    /// web UI handler): the standalone client, or the app client of the test
    /// runtime.
    web_client: Option<Arc<ClientCore>>,
    /// The bound of the calls of this handle (`withGiveUpAfter`).
    give_up: CallGiveUp,
}

impl CoreClient {
    pub fn from_test_runtime(
        slot: Arc<RwLock<Option<TestRuntime>>>,
        web_client: Arc<ClientCore>,
    ) -> Self {
        Self {
            target: ClientTarget::TestRuntime(slot),
            web_client: Some(web_client),
            give_up: CallGiveUp::AppDefault,
        }
    }

    pub fn standalone_arc(&self) -> Option<Arc<ClientCore>> {
        self.web_client.clone()
    }

    /// The app that this client serves. The client of a test runtime serves no
    /// worker.
    pub fn served_app(&self) -> ServedApp {
        match &self.target {
            ClientTarget::Standalone(client) => client.served_app(),
            ClientTarget::TestRuntime(_) => ServedApp::NoClient,
        }
    }
}

/// Pure synchronous client creation (`Perennial.create`): validates config and
/// definitions via `check_client`, then constructs `ClientCore` with no I/O.
#[napi(ts_return_type = "NativeEnvelope<NativeClientCreateOutcome>")]
pub fn create_core_client(
    config_json: String,
    definitions_bundle_json: String,
    code_manifest_json: String,
    callbacks: Option<NativeHostCallbacks<'_>>,
) -> Envelope<NativeClientCreateOutcome> {
    sync_call("create_core_client", || {
        let registered = match RegisteredHostCallbacks::from_napi(callbacks) {
            Ok(r) => r,
            Err(err) => {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "create_core_client".to_owned(),
                    rule: format!("failed to register host callbacks: {err}"),
                });
            }
        };
        let code_parts = match build_app_code_parts(&code_manifest_json, &registered) {
            Ok(p) => p,
            Err(rule) => {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "create_core_client".to_owned(),
                    rule,
                });
            }
        };
        let config = match parse_client_config_json(&config_json, code_parts.codec.clone()) {
            Ok(c) => c,
            Err(rule) => {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "create_core_client".to_owned(),
                    rule,
                });
            }
        };
        let bundle = match parse_definitions_bundle_json(&definitions_bundle_json) {
            Ok(b) => b,
            Err(refused) => {
                return Envelope::Thrown(refused.defect_of("create_core_client"));
            }
        };
        let inputs = ClientInputs {
            family: ClientFamily::TypeScript,
            config,
            definitions: bundle.definitions,
            code: AppCode::new(code_parts),
            host_problems: bundle.host_problems,
            blueprints: bundle.blueprints,
            body_scans: bundle.body_scans,
            record_unions: bundle.record_unions,
        };
        match check_client(inputs) {
            Ok(checked) => {
                let core_client = Arc::new(ClientCore::create(checked));
                Envelope::Value(NativeClientCreateOutcome {
                    ok: true,
                    client: Some(CoreClient {
                        target: ClientTarget::Standalone(Arc::clone(&core_client)),
                        web_client: Some(core_client),
                        give_up: CallGiveUp::AppDefault,
                    }),
                    problems: None,
                })
            }
            Err(invalid) => Envelope::Value(NativeClientCreateOutcome {
                ok: false,
                client: None,
                problems: Some(native_check_problems(invalid.problems.problems())),
            }),
        }
    })
}

#[napi]
impl CoreClient {
    /// The same client with `micros` as the `give_up_after` of its app calls.
    /// It shares the connections and the close.
    #[napi(ts_return_type = "NativeEnvelope<CoreClient>")]
    pub fn with_give_up_after(&self, micros: BigInt) -> Envelope<CoreClient> {
        sync_call("CoreClient.with_give_up_after", || {
            let (_negative, micros, _lossless) = micros.get_u64();
            Envelope::Value(CoreClient {
                target: self.target.clone(),
                web_client: self.web_client.clone(),
                give_up: CallGiveUp::Own(GiveUpAfter::from_micros(micros)),
            })
        })
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeWireReply>>")]
    pub fn run_wire<'env>(
        &self,
        env: &'env Env,
        meta: Uint8Array,
        values: Uint8Array,
    ) -> napi::Result<Object<'env>> {
        let target = self.target.clone();
        let give_up = self.give_up;
        let call = wire_call_of(&meta, &values);
        spawn_operation_unless_full(
            env,
            "CoreClient.run_wire",
            move || {
                let call = AppCall::read(call);
                (CallKind::from(call.kind()), call)
            },
            |call, full| {
                NativeWireReply::from(refuse_app_call(call, ClientFamily::TypeScript, full))
            },
            move |call| async move {
                let reply = dispatch_wire_on_target(target, call, CallForm::Async, give_up).await;
                NativeWireReply::from(reply)
            },
        )
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeWireReply>>")]
    pub fn run_caller_wire<'env>(
        &self,
        env: &'env Env,
        meta: Uint8Array,
        values: Uint8Array,
        execute_statement: Function<'env, FnArgs<(BigInt, NativeCallerStatement)>, ()>,
    ) -> napi::Result<Object<'env>> {
        let mut tx = match JsCallerTransaction::register(&execute_statement) {
            Ok(tx) => tx,
            Err(err) => {
                let (deferred, promise) = env.create_deferred()?;
                resolve(
                    deferred,
                    Envelope::<NativeWireReply>::Thrown(NativeThrown::ClientDefect {
                        subject: "CoreClient.run_caller_wire".to_owned(),
                        rule: format!("failed to register caller statement callback: {err}"),
                    }),
                );
                return Ok(promise);
            }
        };
        let target = self.target.clone();
        let call = wire_call_of(&meta, &values);
        spawn_operation(
            env,
            "CoreClient.run_caller_wire",
            CallKind::Write,
            move |_core| async move {
                let reply = match target {
                    ClientTarget::Standalone(client) => {
                        Box::pin(client.run_caller_wire(call, &mut tx, CallForm::Async)).await
                    }
                    ClientTarget::TestRuntime(slot) => {
                        let guard_rt = slot
                            .try_read()
                            .unwrap_or_else(|_| test_runtime_closed_defect());
                        let Some(rt) = guard_rt.as_ref() else {
                            test_runtime_closed_defect()
                        };
                        Box::pin(rt.app().run_caller_wire(call, &mut tx, CallForm::Async)).await
                    }
                };
                NativeWireReply::from(reply)
            },
        )
    }

    /// What `check` prints about a lost worker of the app; `null` for an app with no worker.
    #[napi(ts_return_type = "NativeEnvelope<string | null>")]
    pub fn lost_worker_line(&self) -> Envelope<Option<String>> {
        sync_call("CoreClient.lost_worker_line", || {
            let line = match &self.target {
                ClientTarget::Standalone(client) => client.lost_worker_line(),
                ClientTarget::TestRuntime(slot) => {
                    let guard_rt = slot
                        .try_read()
                        .unwrap_or_else(|_| test_runtime_closed_defect());
                    let Some(rt) = guard_rt.as_ref() else {
                        test_runtime_closed_defect()
                    };
                    rt.app().lost_worker_line()
                }
            };
            Envelope::Value(match line {
                LostWorkerLine::NoWorker => None,
                LostWorkerLine::Line(text) => Some(text),
            })
        })
    }

    /// The line that `check --live` prints about the oldest open transaction of the server.
    #[napi(ts_return_type = "Promise<NativeEnvelope<string>>")]
    pub fn oldest_transaction_line<'env>(&self, env: &'env Env) -> napi::Result<Object<'env>> {
        let target = self.target.clone();
        spawn_operation(
            env,
            "CoreClient.oldest_transaction_line",
            CallKind::Read,
            move |_core| async move { oldest_transaction_line_on_target(target).await },
        )
    }

    /// The findings of the check of the config of the app: `perennial check` lists them.
    #[napi(ts_return_type = "NativeEnvelope<ReadonlyArray<NativeCheckProblem>>")]
    pub fn config_findings(&self) -> Envelope<Vec<NativeCheckProblem>> {
        sync_call("CoreClient.config_findings", || {
            Envelope::Value(match &self.target {
                ClientTarget::Standalone(client) => native_check_problems(client.config_findings()),
                ClientTarget::TestRuntime(slot) => {
                    let guard_rt = slot
                        .try_read()
                        .unwrap_or_else(|_| test_runtime_closed_defect());
                    let Some(rt) = guard_rt.as_ref() else {
                        test_runtime_closed_defect()
                    };
                    native_check_problems(rt.app().config_findings())
                }
            })
        })
    }

    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn register_notice_handler(
        &self,
        name: String,
        handler: Function<'_, FnArgs<(BigInt, NativeNoticeInvocation)>, ()>,
    ) -> Envelope<()> {
        sync_call("CoreClient.register_notice_handler", || {
            let ClientTarget::Standalone(client) = &self.target else {
                PerennialDefect {
                    subject: DefectSubject::Component(CoreComponent::ClientHandle),
                    cause: DefectCause::NoticeHandlerWithoutWorker,
                }
                .raise()
            };
            let cb = match JsCallback::<NativeNoticeInvocation, NativeNoticeAnswer>::register(
                &handler,
            ) {
                Ok(cb) => Arc::new(cb),
                Err(err) => {
                    return Envelope::Thrown(NativeThrown::ClientDefect {
                        subject: "CoreClient.register_notice_handler".to_owned(),
                        rule: format!("failed to register notice handler callback: {err}"),
                    });
                }
            };
            match client.register_notice_handler(|set| add_js_notice_handler(set, name, cb)) {
                Ok(()) => Envelope::Value(()),
                Err(err) => Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "CoreClient.register_notice_handler".to_owned(),
                    rule: err.to_string(),
                }),
            }
        })
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeServeOutcome>>")]
    pub fn serve<'env>(
        &self,
        env: &'env Env,
        stop_signal: &CoreStopSignal,
    ) -> napi::Result<Object<'env>> {
        let token = stop_signal.token.clone();
        let target = self.target.clone();
        spawn_service_run(env, "CoreClient.serve", move |_core| async move {
            convert_serve_outcome(serve_on_target(target, token).await)
        })
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeCloseOutcome>>")]
    pub fn close<'env>(&self, env: &'env Env) -> napi::Result<Object<'env>> {
        let target = self.target.clone();
        spawn_operation(
            env,
            "CoreClient.close",
            CallKind::Write,
            move |_core| async move { close_on_target(target).await },
        )
    }
}

async fn dispatch_wire_on_target(
    target: ClientTarget,
    call: AppCall,
    form: CallForm,
    give_up: CallGiveUp,
) -> WireReply {
    match target {
        ClientTarget::Standalone(client) => client.run_app_call_of(call, form, give_up).await,
        ClientTarget::TestRuntime(slot) => {
            let guard_rt = slot
                .try_read()
                .unwrap_or_else(|_| test_runtime_closed_defect());
            let Some(rt) = guard_rt.as_ref() else {
                test_runtime_closed_defect()
            };
            rt.app().run_app_call_of(call, form, give_up).await
        }
    }
}

async fn serve_on_target(
    target: ClientTarget,
    token: CancellationToken,
) -> Result<ServeStopped, Refusal> {
    match target {
        ClientTarget::Standalone(client) => client.serve(token).await,
        ClientTarget::TestRuntime(slot) => {
            let guard_rt = slot
                .try_read()
                .unwrap_or_else(|_| test_runtime_closed_defect());
            let Some(rt) = guard_rt.as_ref() else {
                test_runtime_closed_defect()
            };
            rt.app().serve(token).await
        }
    }
}

async fn oldest_transaction_line_on_target(target: ClientTarget) -> String {
    match target {
        ClientTarget::Standalone(client) => client.oldest_transaction_line(CallForm::Async).await,
        ClientTarget::TestRuntime(slot) => {
            let guard_rt = slot
                .try_read()
                .unwrap_or_else(|_| test_runtime_closed_defect());
            let Some(rt) = guard_rt.as_ref() else {
                test_runtime_closed_defect()
            };
            rt.app().oldest_transaction_line(CallForm::Async).await
        }
    }
}

/// What a close of the app found.
#[napi(discriminant = "kind", discriminant_case = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeCloseOutcome {
    NeverConnected,
    AlreadyClosed,
    Closed,
    /// `unfinished` calls that write did not end within the bound of the close;
    /// their outcome is unknown.
    ClosedWithWritesUnfinished {
        unfinished: u32,
    },
}

impl From<CloseOutcome> for NativeCloseOutcome {
    fn from(outcome: CloseOutcome) -> Self {
        match outcome {
            CloseOutcome::NeverConnected => Self::NeverConnected,
            CloseOutcome::AlreadyClosed => Self::AlreadyClosed,
            CloseOutcome::Closed => Self::Closed,
            CloseOutcome::ClosedWithWritesUnfinished { unfinished } => {
                Self::ClosedWithWritesUnfinished {
                    unfinished: u32::try_from(unfinished)
                        .expect("a process has fewer calls in flight than a u32 counts"),
                }
            }
        }
    }
}

async fn close_on_target(target: ClientTarget) -> NativeCloseOutcome {
    match target {
        ClientTarget::Standalone(client) => client.close().await.into(),
        ClientTarget::TestRuntime(slot) => {
            let Ok(guard_rt) = slot.try_read() else {
                return NativeCloseOutcome::AlreadyClosed;
            };
            match guard_rt.as_ref() {
                Some(rt) => rt.app().close().await.into(),
                None => NativeCloseOutcome::AlreadyClosed,
            }
        }
    }
}

fn convert_serve_outcome(result: Result<ServeStopped, Refusal>) -> NativeServeOutcome {
    match result {
        Ok(stopped) => {
            let cause = match stopped.cause {
                WorkerStopCause::StopSignal => "STOP_SIGNAL",
                WorkerStopCause::DrainRequest => "DRAIN_REQUEST",
            };
            NativeServeOutcome {
                ok: true,
                cause: Some(cause.to_owned()),
                stopped_at_us: Some(crate::values::boundary::bigint_of_i64(
                    stopped.stopped_at.timestamp_micros(),
                )),
                refusal_meta: None,
            }
        }
        Err(refusal) => NativeServeOutcome {
            ok: false,
            cause: None,
            stopped_at_us: None,
            refusal_meta: Some(Uint8Array::new(refusal_meta_bytes(&refusal))),
        },
    }
}
