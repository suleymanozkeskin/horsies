//! Child process host entry (`childMode`, `serveChild`), the report of a boot
//! that failed before the host, exit backstop, event-loop watchdog marks, and
//! memory-limit exit.

pub mod boot_failure;
pub mod exit;
pub mod host_seats;
pub mod loop_watch;
pub mod memory_limit;
pub mod seat_end;

use std::ffi::OsString;
use std::sync::Arc;

use napi::bindgen_prelude::{BigInt, FnArgs, Function, Object};
use napi::Env;
use napi_derive::napi;
use perennial_core::host::{
    child_mode as core_child_mode, run_child_host, AppCode, BodyScopeSource, ChildApp, ChildArgs,
    ChildHostExit, ChildHostFacts, ChildMode, EventHandlerSet, EventLoopWatch, HandlerChildApp,
    HandlerSpanSource, HostCoreState, HostCoreWatch, LeaseEndLog, CHILD_MODE_ARGUMENT,
};

use crate::app_code::{
    add_js_notice_handler, build_app_code_parts_from_dto, build_child_start_hooks, CodeManifestDto,
    NativeHostCallbacks, NativeNoticeAnswer, NativeNoticeInvocation, RegisteredHostCallbacks,
};
use crate::call::callback::JsCallback;
use crate::call::guard::sync_call;
use crate::call::operation::resolve;
use crate::call::thrown::{Envelope, NativeThrown};
use crate::child::boot_failure::note_host_started;
use crate::child::exit::{child_process_exit, hold_socket, spawn_host_thread, FlushBound};
use crate::child::loop_watch::make_host_loop;
use crate::client::CoreClient;
use crate::logging::bridge::{child_log_setup, started_log};
use crate::logging::format::current_format;
use crate::process_core::panic_rule::{fix_panic_rule, install_panic_hook};
use crate::process_core::runtime::task_child_core_state;

#[napi(object)]
pub struct NativeChildMode {
    pub mode: String,
    pub socket_fd: Option<i32>,
    pub worker_pid: Option<u32>,
    pub error: Option<String>,
    /// The exit code of a child that cannot use its arguments (`BAD_ARGUMENTS` of the child protocol).
    pub bad_arguments_exit_code: i32,
}

/// Inspect process argv to determine whether this process was launched by a
/// perennial worker parent as a child host. Pure; starts nothing.
#[napi(ts_return_type = "NativeEnvelope<NativeChildMode>")]
pub fn child_mode(argv: Vec<String>) -> Envelope<NativeChildMode> {
    sync_call("child_mode", || {
        let bad_arguments_exit_code = ChildHostExit::BadArguments.exit_code();
        match core_child_mode(argv.into_iter().map(OsString::from)) {
            ChildMode::Worker => Envelope::Value(NativeChildMode {
                mode: "WORKER".to_owned(),
                socket_fd: None,
                worker_pid: None,
                error: None,
                bad_arguments_exit_code,
            }),
            ChildMode::Child(args) => Envelope::Value(NativeChildMode {
                mode: "CHILD".to_owned(),
                socket_fd: Some(args.socket_fd()),
                worker_pid: None,
                error: None,
                bad_arguments_exit_code,
            }),
            ChildMode::BadArguments(err) => Envelope::Value(NativeChildMode {
                mode: "BAD_ARGUMENTS".to_owned(),
                socket_fd: None,
                worker_pid: None,
                error: Some(err.to_string()),
                bad_arguments_exit_code,
            }),
        }
    })
}

fn build_child_args(socket_fd: i32, worker_pid: u32) -> Result<ChildArgs, String> {
    let args = [
        OsString::from("perennial-child"),
        OsString::from(CHILD_MODE_ARGUMENT),
        OsString::from(socket_fd.to_string()),
        OsString::from(worker_pid.to_string()),
    ];
    match core_child_mode(args) {
        ChildMode::Child(parsed) => Ok(parsed),
        ChildMode::BadArguments(err) => Err(err.to_string()),
        ChildMode::Worker => Err("child_mode returned Worker".to_owned()),
    }
}

/// Serve as a worker child host on its dedicated thread (`perennial-child-host`),
/// resolving the returned Promise with the child exit code once the host ends.
/// `client` is the client of the app: a child whose app is not the app of its
/// worker takes no work.
#[napi(ts_return_type = "Promise<NativeEnvelope<number>>")]
#[allow(
    clippy::too_many_arguments,
    reason = "N-API child host entry takes child args, client, manifest, callbacks, notice handlers, and flush bound"
)]
pub fn serve_child<'env>(
    env: &'env Env,
    socket_fd: i32,
    worker_pid: u32,
    client: &CoreClient,
    code_manifest_json: String,
    callbacks: Option<NativeHostCallbacks<'env>>,
    notice_handler_names: Vec<String>,
    notice_handler_callback: Option<Function<'env, FnArgs<(BigInt, NativeNoticeInvocation)>, ()>>,
    flush_bound_ms: u32,
    hostname: Option<String>,
) -> napi::Result<Object<'env>> {
    let (deferred, promise) = env.create_deferred()?;
    let served_app = client.served_app();
    let setup = (|| -> Result<_, String> {
        let child_args = build_child_args(socket_fd, worker_pid)?;
        let flush_bound = FlushBound::of_millis(flush_bound_ms)
            .map_err(|_| format!("flush_bound_ms {flush_bound_ms} exceeds maximum"))?;
        let registered = RegisteredHostCallbacks::from_napi(callbacks)
            .map_err(|e| format!("failed to register host callbacks: {e}"))?;
        let manifest_dto: CodeManifestDto = serde_json::from_str(&code_manifest_json)
            .map_err(|e| format!("invalid code manifest JSON: {e}"))?;
        let handler_start_hook = build_child_start_hooks(
            &manifest_dto.child_start_hooks,
            registered.child_start_hook.as_ref(),
        )?;
        let code_parts = build_app_code_parts_from_dto(manifest_dto, &registered)?;
        let app_code = AppCode::new(code_parts);

        let mut notice_set = EventHandlerSet::new();
        if !notice_handler_names.is_empty() {
            let cb_fn = notice_handler_callback.as_ref().ok_or_else(|| {
                "notice_handler_names provided without noticeHandlerCallback".to_owned()
            })?;
            let cb = Arc::new(
                JsCallback::<NativeNoticeInvocation, NativeNoticeAnswer>::register(cb_fn)
                    .map_err(|e| format!("failed to register notice callback: {e}"))?,
            );
            for name in notice_handler_names {
                add_js_notice_handler(&mut notice_set, name, Arc::clone(&cb))
                    .map_err(|e| e.to_string())?;
            }
        }

        let host_loop = make_host_loop()
            .map_err(|_| "serveChild called more than once in the same process".to_owned())?;
        let socket_hold = hold_socket(socket_fd)
            .map_err(|err| format!("failed to hold child socket fd {socket_fd}: {err}"))?;
        Ok((
            child_args,
            flush_bound,
            app_code,
            handler_start_hook,
            notice_set,
            host_loop,
            socket_hold,
        ))
    })();

    let (child_args, flush_bound, app_code, handler_start_hook, notice_set, host_loop, socket_hold) =
        match setup {
            Ok(v) => v,
            Err(rule) => {
                resolve(
                    deferred,
                    Envelope::<i32>::Thrown(NativeThrown::ClientDefect {
                        subject: "serve_child".to_owned(),
                        rule,
                    }),
                );
                return Ok(promise);
            }
        };

    // The child host shapes the process runtime with the shape of its kind when it reads the init frame; a core call
    // before that (if module-level code made one) starts the child shape marked by the preloaded launcher. Only the
    // log bridge, the panic rule and the panic hook are fixed here, on the JavaScript thread.
    let _log = started_log();
    install_panic_hook();
    let _rule_in_force = fix_panic_rule();

    let host_fn = move || {
        let facts = ChildHostFacts {
            hostname: hostname.unwrap_or_else(default_hostname),
            log_setup: child_log_setup(),
            lease_end_log: LeaseEndLog::StandardError(current_format().log_format()),
            body_scope: BodyScopeSource::WorkerSetting,
            handler_child: HandlerChildApp {
                handlers: notice_set,
                start_hook: handler_start_hook,
                ended_spans: HandlerSpanSource::WorkerSetting,
            },
            event_loop: EventLoopWatch::Host(Arc::clone(&host_loop)),
            exit: child_process_exit(),
            host_core: HostCoreWatch::Host(Arc::new(read_host_core_state)),
            served_app,
        };
        let app = ChildApp {
            code: app_code,
            host: facts,
        };
        // SAFETY: the child entry of the TypeScript package calls `serveChild`
        // once (`make_host_loop` refuses a second call), with the socket number
        // and the worker pid of its own arguments, which the supervisor wrote.
        // The package makes no JavaScript handle of that number; `socket_hold`
        // is a duplicate with a number of its own.
        unsafe { run_child_host(app, child_args) }
    };

    match spawn_host_thread(
        host_fn,
        move |exit| {
            resolve(deferred, Envelope::Value(exit.exit_code()));
        },
        flush_bound,
        socket_hold,
    ) {
        Ok(_handle) => {
            note_host_started();
            Ok(promise)
        }
        Err(err) => Err(napi::Error::new(
            napi::Status::GenericFailure,
            format!("failed to spawn perennial-child-host thread: {err}"),
        )),
    }
}

fn read_host_core_state() -> HostCoreState {
    task_child_core_state()
}

fn default_hostname() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".to_owned())
}
