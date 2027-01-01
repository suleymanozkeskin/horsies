//! A process that a worker started as its child program.
//!
//! The v9 Rust API has no entry point for a child process: a worker starts this same binary with child arguments, the
//! binary runs its `main`, creates a [`Client`](crate::Client), optionally registers notice handlers via
//! `client.ops().on_notice(...)`, and calls `client.serve()` or `perennial::cli::run(client)`. `detect_child_mode` runs in
//! `Client::create` so bad child arguments fail immediately while valid child processes retain their [`PendingChild`]
//! until `serve()` or `cli::run` starts the child host with any registered notice handlers. A program that ends before
//! that reports its failed boot ([`child_boot`](crate::child_boot)).

use perennial_core::frame_protocol::{BodyInProcess, body_in_process};
use perennial_core::host::{
    AppCode, AppCodeParts, BodyScopeSource, ChildApp, ChildArgs, ChildArgsError, ChildHostExit,
    ChildHostFacts, ChildLogSetup, ChildMode, ChildStartHook, EventHandlerSet, EventLoopWatch,
    HandlerChildApp, HandlerSpanSource, HostCoreWatch, LeaseEndLog, ServedApp, child_mode,
    run_child_host,
};
use perennial_core::process_exit::ProcessExit;
use perennial_core::telemetry::logs::write_line;

use crate::child_boot::HostStart;
use crate::client::Config;
use crate::compile::{PanicStrategy, compile};
use crate::registry::Registry;

/// Why the child host of this process gave no exit of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HostLoss {
    /// The system refused the thread of the host. The exit handler sends the worker the cause.
    ThreadRefused,
    /// The end of the process began before the host started, and the exit handler has the socket.
    ProcessEnds,
    /// The host panicked, with or without a body of a run before it.
    Panicked(BodyInProcess),
}

impl HostLoss {
    /// The exit status of the child: a boot that failed, or the stop of the core at its panic. Pure.
    fn exit_code(self) -> i32 {
        match self {
            Self::ThreadRefused | Self::ProcessEnds => ChildHostExit::BootFailed.exit_code(),
            Self::Panicked(body) => ChildHostExit::CoreStopped(body).exit_code(),
        }
    }
}

/// Child host state captured during `Client::create` when the process was started in child mode,
/// ready to run when `Client::serve()` or `cli::run` is called (after any `ops().on_notice(...)` registrations).
pub(crate) struct PendingChild {
    args: ChildArgs,
    parts: AppCodeParts,
    start_hook: ChildStartHook,
}

/// Checks whether this process was spawned in child mode. Bad child arguments exit immediately;
/// a valid child process returns `Some(PendingChild)` to be served in `Client::serve()` or `cli::run`.
pub(crate) fn detect_child_mode(registry: &Registry, config: &Config) -> Option<PendingChild> {
    match child_mode(std::env::args_os()) {
        ChildMode::Worker => None,
        ChildMode::Child(args) => {
            crate::child_boot::watch(args);
            let child_start = config
                .worker
                .as_ref()
                .and_then(|worker| worker.child_process_start.as_ref());
            let compiled = compile(
                registry,
                config.value_codec.as_ref(),
                child_start,
                PanicStrategy::of_this_build(),
            );
            let start_hook = crate::bodies::child_start_hook_of(child_start);
            Some(PendingChild {
                args,
                parts: compiled.parts,
                start_hook,
            })
        }
        ChildMode::BadArguments(refused) => end_with_refused_arguments(&refused),
    }
}

/// Writes why the child arguments of this process are refused, and ends the process with the code that the core has for
/// them, so that the worker can name the cause.
pub(crate) fn end_with_refused_arguments(refused: &ChildArgsError) -> ! {
    let _write_refused = write_line(
        &mut std::io::stderr(),
        format!("the child arguments are refused: {refused}"),
    );
    std::process::exit(ChildHostExit::BadArguments.exit_code())
}

/// Runs the child host on a thread of its own (outside any runtime of the caller) with the
/// registered notice handlers and ends the process with its exit status. `served_app` is the app that
/// the client of this program serves: a child of another app takes no work.
pub(crate) fn serve_child(
    pending: PendingChild,
    handlers: EventHandlerSet,
    served_app: ServedApp,
) -> ! {
    let app = ChildApp {
        code: AppCode::new(pending.parts),
        host: ChildHostFacts {
            hostname: std::env::var("HOSTNAME").unwrap_or_else(|_| "perennial-child".to_owned()),
            log_setup: ChildLogSetup::NoSetup,
            lease_end_log: LeaseEndLog::TracingEvent,
            body_scope: BodyScopeSource::WorkerSetting,
            handler_child: HandlerChildApp {
                handlers,
                start_hook: pending.start_hook,
                ended_spans: HandlerSpanSource::WorkerSetting,
            },
            event_loop: EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Standard,
            host_core: HostCoreWatch::NoHostCore,
            served_app,
        },
    };
    let args = pending.args;
    let served = std::thread::Builder::new()
        .name("perennial-child-host".to_owned())
        .spawn(move || match crate::child_boot::start_host() {
            // SAFETY: `args` comes from `child_mode(std::env::args_os())` in
            // `detect_child_mode`: the arguments that the supervisor gave this
            // process, which name the socket that it passed. The client takes no
            // descriptor of a number, and `start_host` let only this host take
            // the socket: the exit handler of `child_boot` no longer writes to it.
            HostStart::MayStart => unsafe { run_child_host(app, args) }.exit_code(),
            HostStart::ProcessEnds => HostLoss::ProcessEnds.exit_code(),
        });
    let code = match served.map(std::thread::JoinHandle::join) {
        Ok(Ok(code)) => code,
        Ok(Err(_panicked)) => HostLoss::Panicked(body_in_process()).exit_code(),
        Err(spawn_failed) => {
            let _write_refused = write_line(
                &mut std::io::stderr(),
                format!("the child host does not start: {spawn_failed}"),
            );
            crate::child_boot::note_host_thread_refused(&spawn_failed);
            HostLoss::ThreadRefused.exit_code()
        }
    };
    std::process::exit(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_host_that_gave_no_exit_ends_the_child_with_a_code_of_the_child_protocol() {
        let codes = [
            (HostLoss::ThreadRefused, 75),
            (HostLoss::ProcessEnds, 75),
            (HostLoss::Panicked(BodyInProcess::NoneBegan), 86),
            (HostLoss::Panicked(BodyInProcess::OneBegan), 80),
        ];
        for (loss, code) in codes {
            assert_eq!(loss.exit_code(), code, "{loss:?}");
        }
    }
}
