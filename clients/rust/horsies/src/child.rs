//! A process that a worker started as its child program.
//!
//! The v9 Rust API has no entry point for a child process: a worker starts this same binary with child arguments, the
//! binary runs its `main`, and `Client::create` is the first horsies call of that `main`. `enter_child_mode` runs there:
//! in a child process it serves the child host and ends the process; in any other process it returns.

use horsies_core::host::{
    child_mode, run_child_host, AppCode, BodyScope, ChildApp, ChildArgs, ChildHostFacts,
    ChildLogSetup, ChildMode, ChildStartHook, EndedSpanScope, EventHandlerSet, EventLoopWatch,
    HandlerChildApp, HostCoreWatch,
};
use horsies_core::process_exit::ProcessExit;

use crate::app::Cluster;
use crate::compile::compile;
use crate::registry::Registry;

/// The exit status of a child process that its arguments or its definitions refuse.
const CHILD_REFUSED_EXIT_CODE: i32 = 2;

fn child_app(registry: &Registry, cluster: &Cluster) -> ChildApp {
    let compiled = compile(registry, cluster);
    ChildApp {
        code: AppCode::new(compiled.parts),
        host: ChildHostFacts {
            hostname: std::env::var("HOSTNAME").unwrap_or_else(|_| "horsies-child".to_owned()),
            log_setup: ChildLogSetup::NoSetup,
            body_scope: BodyScope::NoScope,
            handler_child: HandlerChildApp {
                handlers: EventHandlerSet::new(),
                start_hook: ChildStartHook::NoHook,
                ended_spans: EndedSpanScope::NoSpans,
            },
            event_loop: EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Standard,
            host_core: HostCoreWatch::NoHostCore,
        },
    }
}

/// Runs the child host on a thread of its own (outside any runtime of the caller) and ends the process with its exit
/// status.
fn serve_child(registry: &Registry, cluster: &Cluster, args: ChildArgs) -> ! {
    let app = child_app(registry, cluster);
    let served = std::thread::Builder::new()
        .name("horsies-child-host".to_owned())
        .spawn(move || run_child_host(app, args).exit_code());
    let code = match served.map(std::thread::JoinHandle::join) {
        Ok(Ok(code)) => code,
        Ok(Err(_panicked)) => CHILD_REFUSED_EXIT_CODE,
        Err(spawn_failed) => {
            eprintln!("the child host does not start: {spawn_failed}");
            CHILD_REFUSED_EXIT_CODE
        }
    };
    std::process::exit(code)
}

/// In a child process: serves it and ends the process. In any other process: returns.
pub(crate) fn enter_child_mode(registry: &Registry, cluster: &Cluster) {
    match child_mode(std::env::args_os()) {
        ChildMode::Worker => {}
        ChildMode::Child(args) => serve_child(registry, cluster, args),
        ChildMode::BadArguments(refused) => {
            eprintln!("the child arguments are refused: {refused}");
            std::process::exit(CHILD_REFUSED_EXIT_CODE)
        }
    }
}
