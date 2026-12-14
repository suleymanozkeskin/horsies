//! One complete life of a client built from outside `horsies-core`, through
//! its public paths only.
//!
//! The program is a worker binary: it checks child mode first, so the
//! worker that it serves starts this binary again as its child program
//! (`host::child_command`). In worker mode it runs the life, in order:
//!
//! 1. the code of the app (`horsies_outside_client`): a task body, a durable
//!    body and a graph builder in the host code registry;
//! 2. the definitions, the codec and the config; `check_client` gives the
//!    `CheckedClient`; `ClientCore::create`;
//! 3. `ClientCore::serve` on its own database, with one isolated child of
//!    this program;
//! 4. typed operations, each built from its request (`ClientCore::build`)
//!    and run by `ClientCore::run`: a send, a start of the durable function
//!    and of the graph, a state read, the waits for the three ends, and the
//!    queue commands (pause, the queue state, resume);
//! 5. the web handler of the client (`WebHandler::from_client`) answers one
//!    request (feature `web`);
//! 6. the graceful stop of the worker and the close of the client;
//! 7. the same app on the `TestRuntime` of a second database.
//!
//! The databases are created on `HORSIES_TEST_DATABASE_URL` with the name
//! prefix `HORSIES_TEST_DATABASE_PREFIX` (default `horsies_outside_`), and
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

use horsies_core::host::{child_mode, run_child_host, ChildMode};
use horsies_outside_client::child_app;

/// The exit code of a child program whose app or arguments are refused.
const CHILD_REFUSED_EXIT_CODE: u8 = 2;

fn main() -> ExitCode {
    match child_mode(std::env::args_os()) {
        ChildMode::Child(args) => match child_app() {
            Ok(app) => std::process::exit(run_child_host(app, args).exit_code()),
            Err(refused) => {
                eprintln!("the app of the child program is refused: {refused}");
                return ExitCode::from(CHILD_REFUSED_EXIT_CODE);
            }
        },
        ChildMode::BadArguments(refused) => {
            eprintln!("the child arguments are refused: {refused}");
            return ExitCode::from(CHILD_REFUSED_EXIT_CODE);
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
