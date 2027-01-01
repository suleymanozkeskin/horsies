//! `perennial._core`: the PyO3 extension module bridging Python to `perennial-core`.
//!
//! Rules of the module:
//! - Importing it starts nothing: no runtime, no thread, no connection.
//! - The first core operation of a process starts one tokio runtime and one
//!   log forwarder thread (`process_core`).
//! - Blocking calls run on the calling thread with the GIL released and check
//!   Python signals every 100 ms; async calls return an `asyncio.Future`
//!   resolved through the loop's completion queue (`bridge`).
//! - A core defect (`PerennialDefect`) crosses the PyO3 boundary as Python
//!   `PerennialDefect` (registered via `set_defect_class`), falling back to
//!   `CoreDefect`.
//! - A process forked without `exec` after the core started refuses every
//!   core call with `ForkedAfterCoreStart`.
//! - Core log events reach Python `logging` through a bounded channel and one
//!   forwarder thread (`logging`).
//! - Every client operation crosses the boundary via wire calls (`client`,
//!   `attempt`, `durable_context`, `test_runtime`).
//! - Child processes serve through `serve_child_blocking` (`child`) and Linux
//!   preload parents speak the preload frame protocol (`frames`).
//! - Every `unsafe` block states why it is sound in a `// SAFETY:` note; the
//!   lint `clippy::undocumented_unsafe_blocks` of the workspace (`Cargo.toml`
//!   at the root) refuses one without it.

#![cfg_attr(not(test), deny(clippy::large_futures))]
// The futures of `serve` nest deeply: the trait solver needs the same limit as the core to prove `Send` for them.
#![recursion_limit = "256"]

mod app_code;
mod attempt;
mod bridge;
mod build_text;
mod caller_tx;
mod child;
mod client;
mod defect;
mod durable_context;
#[cfg(test)]
mod efficiency_counts;
mod encode;
mod errors;
mod frames;
mod known_tasks;
mod logging;
mod loop_occupant;
mod loop_turns;
mod parse_config;
mod parse_definitions;
mod process_core;
mod pure;
mod run_tasks;
mod shared_object;
mod stop_waits;
mod test_runtime;
mod thread_state;
mod value_codec;
mod web_handler;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::process_core::{CoreStatus, PanicRule};

/// The allocator of musl targets (see `Cargo.toml`).
#[cfg(target_env = "musl")]
#[global_allocator]
static GLOBAL_ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Thread-local counting allocator for the exact count tests.
#[cfg(all(test, not(target_env = "musl")))]
#[global_allocator]
static TEST_ALLOCATOR: efficiency_counts::CountingAllocator = efficiency_counts::CountingAllocator;

/// Current state of the core in this process (`not_started`, `running`,
/// `stopped`, or `inherited`). Starts nothing.
#[pyfunction]
fn core_state() -> &'static str {
    match process_core::core_status() {
        CoreStatus::NotStarted => "not_started",
        CoreStatus::Running => "running",
        CoreStatus::Stopped => "stopped",
        CoreStatus::Inherited => "inherited",
    }
}

/// Set the process panic rule (`STOP_CORE` or `ABORT_PROCESS`) before the core
/// starts.
#[pyfunction]
fn set_panic_rule(rule: &str) -> PyResult<()> {
    let parsed = match rule {
        "STOP_CORE" => PanicRule::StopCore,
        "ABORT_PROCESS" => PanicRule::AbortProcess,
        other => {
            return Err(PyValueError::new_err(format!(
                "rule must be 'STOP_CORE' or 'ABORT_PROCESS', not {other:?}"
            )))
        }
    };
    process_core::set_panic_rule(parsed).map_err(errors::panic_rule_error)
}

/// Return the process panic rule in force (`STOP_CORE` or `ABORT_PROCESS`).
#[pyfunction]
fn panic_rule() -> &'static str {
    process_core::panic_rule().as_str()
}

/// Refresh cached Python `logging` logger levels in the core log bridge.
#[pyfunction]
fn refresh_log_levels(py: Python<'_>) -> PyResult<()> {
    match logging::running_log() {
        Some(log) => log.refresh_levels(py),
        None => Ok(()),
    }
}

/// Compiled-in baseline SQL files as `(file_name, sql_text)` pairs. Pure.
#[pyfunction]
fn baseline_sql_files() -> Vec<(&'static str, &'static str)> {
    perennial_core::BASELINE_SQL_FILE_TEXTS.to_vec()
}

/// The module relies on the GIL: it reads the fields of a Python object in several steps, and it
/// takes that no fork comes in the middle of a call. With no `gil_used` PyO3 tells a free-threaded
/// interpreter that the module needs no GIL. With it, such an interpreter turns the GIL on at the
/// import and gives a `RuntimeWarning`.
#[pymodule(gil_used = true)]
fn _core(module: &Bound<'_, PyModule>) -> PyResult<()> {
    defect::add_defect(module)?;
    errors::add_errors(module)?;
    encode::add_encode(module)?;
    frames::add_frames(module)?;
    pure::add_pure(module)?;

    module.add_class::<client::CoreStopSignal>()?;
    module.add_class::<client::CoreClient>()?;
    module.add_class::<attempt::CoreAttempt>()?;
    module.add_class::<durable_context::CoreDurableContext>()?;
    module.add_class::<durable_context::CoreStepTx>()?;
    module.add_class::<child::CoreHostLoop>()?;
    module.add_class::<loop_occupant::LoopOccupant>()?;
    module.add_class::<test_runtime::CoreTestRuntime>()?;
    module.add_class::<web_handler::RouteAccess>()?;
    module.add_class::<web_handler::AccessGrant>()?;
    module.add_class::<web_handler::WebRequest>()?;
    module.add_class::<web_handler::WebResponse>()?;
    module.add_class::<web_handler::WebHandler>()?;
    module.add_function(wrap_pyfunction!(web_handler::parse_trace_link, module)?)?;

    module.add_function(wrap_pyfunction!(core_state, module)?)?;
    module.add_function(wrap_pyfunction!(set_panic_rule, module)?)?;
    module.add_function(wrap_pyfunction!(panic_rule, module)?)?;
    module.add_function(wrap_pyfunction!(refresh_log_levels, module)?)?;
    module.add_function(wrap_pyfunction!(baseline_sql_files, module)?)?;
    module.add_function(wrap_pyfunction!(client::check_definitions, module)?)?;
    module.add_function(wrap_pyfunction!(client::check_exit_code_of_listed, module)?)?;
    module.add_function(wrap_pyfunction!(client::check_exit_code_named, module)?)?;
    module.add_function(wrap_pyfunction!(client::worker_exit_code_named, module)?)?;
    module.add_function(wrap_pyfunction!(
        client::render_static_check_report,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(client::render_live_check_report, module)?)?;
    module.add_function(wrap_pyfunction!(client::schedule_pattern_problems, module)?)?;
    module.add_function(wrap_pyfunction!(client::stored_step_options, module)?)?;
    module.add_function(wrap_pyfunction!(known_tasks::know_asyncio_task, module)?)?;
    module.add_function(wrap_pyfunction!(loop_occupant::loop_occupant, module)?)?;
    module.add_function(wrap_pyfunction!(loop_turns::later_loop_turn, module)?)?;
    module.add_function(wrap_pyfunction!(child::serve_child_blocking, module)?)?;

    Ok(())
}
