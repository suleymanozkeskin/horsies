//! One complete life of a client built from outside `perennial-core`, through
//! its public paths only.
//!
//! The program is a worker binary: it checks child mode first, so the
//! worker that it serves starts this binary again as its child program
//! (`host::child_command`). In worker mode it runs the life, in order:
//!
//! 1. the code of the app (`perennial_outside_client`): a task body, a durable
//!    body and a graph builder in the host code registry;
//! 2. the definitions, the codec and the config; `check_client` gives the
//!    `CheckedClient`; `ClientCore::create`;
//! 3. `ClientCore::serve` on its own database, with one isolated child of
//!    this program;
//! 4. typed operations, each run from its request (`ClientCore::run_request`):
//!    a send, a start of the durable function and of the graph, a state read,
//!    the waits for the three ends, and the queue commands (pause, the queue
//!    state, resume);
//! 5. the web handler of the client (`WebHandler::from_client`) answers one
//!    request (feature `web`);
//! 6. the graceful stop of the worker and the close of the client;
//! 7. the same app on the `TestRuntime` of a second database.
//!
//! The databases are created on `PERENNIAL_TEST_DATABASE_URL` with the name
//! prefix `PERENNIAL_TEST_DATABASE_PREFIX` (default `perennial_outside_`), and
//! dropped at the end. The program fails closed without the URL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod life_steps;
mod test_server;

use std::process::ExitCode;

use perennial_core::host::{child_mode, run_child_host, ChildHostExit, ChildMode};

/// The exit code of a child program whose app is refused.
const APP_REFUSED_EXIT_CODE: u8 = 2;

fn main() -> ExitCode {
    match child_mode(std::env::args_os()) {
        ChildMode::Child(args) => match life_steps::app_of_child() {
            // SAFETY: `args` comes from the arguments of this process, which the
            // supervisor wrote; nothing else in this program takes a descriptor.
            Ok(app) => std::process::exit(unsafe { run_child_host(app, args) }.exit_code()),
            Err(refused) => {
                eprintln!("the app of the child program is refused: {refused}");
                return ExitCode::from(APP_REFUSED_EXIT_CODE);
            }
        },
        ChildMode::BadArguments(refused) => {
            eprintln!("the child arguments are refused: {refused}");
            std::process::exit(ChildHostExit::BadArguments.exit_code());
        }
        ChildMode::Worker => {}
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("the runtime of the life does not start: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(life_steps::run_life()) {
        Ok(()) => {
            println!("the life of the outside client ran to its end");
            ExitCode::SUCCESS
        }
        Err(failure) => {
            eprintln!("the life of the outside client failed: {failure}");
            ExitCode::FAILURE
        }
    }
}
