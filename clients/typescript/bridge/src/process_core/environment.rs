//! The Node-API environments of the process.
//!
//! - The addon is context-aware: the main thread and each `worker_threads`
//!   isolate load the file once in their own environment and each gets its
//!   own export object. A second load on the same thread (a direct
//!   `process.dlopen` of the file that bypasses the package loader) throws at
//!   once, and its load gets no export object; the refusal names its cause.
//! - Each environment has a cleanup hook. When an environment ends, the hook
//!   marks its JavaScript thread as ended (a later core call into it is not
//!   run) and ends the pending calls that wait for that thread with
//!   `NotRun { envClosing }`. The calls of the other threads go on: a program
//!   may load the addon in a worker thread first (a test runner with a pool
//!   of threads), end that thread, and use the core from another one.
//! - The hook of the first environment, which is the main thread's in a
//!   worker and in its children, also switches the log forwarder to stderr
//!   and waits for the forwarder to write the records in the channel, up to
//!   [`ENVIRONMENT_LOG_DRAIN_BOUND`]. At the bound it writes one stderr line
//!   with the count of records left. No hook stops the core runtime: the
//!   runtime lives in a static, and a drop would wait for its threads.
//! - This is the one `#[napi(module_exports)]` function of the addon: napi-rs
//!   keeps one such hook, the last one registered.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{LazyLock, Mutex, OnceLock, PoisonError};
use std::thread::ThreadId;
use std::time::Duration;

use napi::bindgen_prelude::Object;
use napi::{Env, Status};
use napi_derive::napi;

use crate::call::guard::sync_call;
use crate::call::thrown::Envelope;
use crate::logging::bridge::{running_log, DrainOutcome};
use perennial_core::telemetry::logs::write_line;

/// The Node-API environments that registered this addon in the process.
static ENVIRONMENTS: AtomicU32 = AtomicU32::new(0);

/// The thread of the first registration: the main thread of a worker and of
/// each of its children.
static FIRST_THREAD: OnceLock<ThreadId> = OnceLock::new();

/// The JavaScript threads whose environment ended: no call into JavaScript
/// runs on them any more. A process never gives a thread id twice, so an
/// entry stays true; the set grows by one entry for each thread that loaded
/// the addon.
static ENDED_THREADS: LazyLock<Mutex<HashSet<ThreadId>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// How long the cleanup hook of the first environment waits for the log
/// forwarder to write the records in the channel. A full channel is 8,192
/// records in batches of 256; at tens of microseconds per record, the
/// forwarder empties it well inside this bound.
pub const ENVIRONMENT_LOG_DRAIN_BOUND: Duration = Duration::from_secs(2);

/// Count the environment and register its cleanup hook ([`environment_closed`]). A worker-thread environment is allowed
/// once per thread, and a second load of the file on the thread of the first registration throws with its cause.
#[napi(module_exports)]
pub fn register_environment(_exports: Object, env: Env) -> napi::Result<()> {
    let count = ENVIRONMENTS.fetch_add(1, Ordering::AcqRel) + 1;
    let this_thread = std::thread::current().id();
    if count == 1 {
        let _first = FIRST_THREAD.set(this_thread);
    } else if is_first_thread(this_thread) {
        return Err(napi::Error::new(
            Status::GenericFailure,
            twice_loaded_text(count),
        ));
    }
    let _hook = env.add_env_cleanup_hook(this_thread, environment_closed)?;
    Ok(())
}

/// Whether `thread` loaded the addon first in this process.
fn is_first_thread(thread: ThreadId) -> bool {
    FIRST_THREAD.get() == Some(&thread)
}

/// The text of the refusal of a second load of the file on the main thread, registration number `count`. Pure.
fn twice_loaded_text(count: u32) -> String {
    let pid = std::process::id();
    format!(
        "the native addon of Perennial was loaded twice in process {pid} (Node-API \
         environment {count}); load it once, through the package loader"
    )
}

/// The cleanup hook of the environment of `thread`: no later call into
/// JavaScript runs on that thread, and every pending call that waits for it
/// ends with `NotRun { envClosing }`. For the first environment the log
/// forwarder then writes to stderr, and the hook waits for it within
/// [`ENVIRONMENT_LOG_DRAIN_BOUND`]. A drain that does not end writes one
/// stderr line with the count of records left. It returns in every case.
pub fn environment_closed(thread: ThreadId) {
    let _new_entry = ENDED_THREADS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(thread);
    crate::call::callback::end_pending_calls(thread);
    if !is_first_thread(thread) {
        return;
    }
    let Some(log) = running_log() else {
        return;
    };
    log.sink().switch_to_stderr();
    let outcome = log.wait_for_drain(ENVIRONMENT_LOG_DRAIN_BOUND);
    if let Some(line) = undrained_line(outcome) {
        let _write_failure_ignored = write_line(&mut std::io::stderr(), line);
    }
}

/// The stderr line for a drain that did not end with every record written,
/// or `None` for a drain that did. Pure.
fn undrained_line(outcome: DrainOutcome) -> Option<String> {
    match outcome {
        DrainOutcome::Drained => None,
        DrainOutcome::ForwarderStopped { left } => Some(format!(
            "perennial: the log forwarder is not running; {left} log records did not reach the \
             log sink before the end of the environment"
        )),
        DrainOutcome::BoundReached { left } => Some(format!(
            "perennial: {left} log records were still in the channel after {} ms and did not \
             reach the log sink before the end of the environment",
            ENVIRONMENT_LOG_DRAIN_BOUND.as_millis()
        )),
    }
}

/// Whether the environment of `thread` ended. A core call into JavaScript on
/// that thread is not run after it.
pub fn environment_ended(thread: ThreadId) -> bool {
    ENDED_THREADS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&thread)
}

/// The count of Node-API environments that registered this addon in the
/// process: 1 in a process whose main thread alone loads it. A test reads it.
/// Starts nothing.
#[napi(ts_return_type = "NativeEnvelope<number>")]
pub fn environment_count() -> Envelope<u32> {
    sync_call("environment_count", || {
        Envelope::Value(ENVIRONMENTS.load(Ordering::Acquire))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logging::bridge::started_log;
    use crate::logging::levels::RecordLevel;

    /// The child test to run, set in the environment of a child process. The
    /// closing flag and the log bridge are per process, so the test that ends
    /// the environment runs in a child process.
    const CHILD_TEST_ENV: &str = "PERENNIAL_TYPESCRIPT_ENVIRONMENT_CHILD_TEST";

    /// Records that the child test writes before the environment ends.
    const CHILD_RECORD_COUNT: usize = 50;

    const CHILD_TEST_NAME: &str = "process_core::environment::tests::drained_environment_child";

    #[test]
    fn drained_environment_child() {
        if !std::env::var(CHILD_TEST_ENV).is_ok_and(|name| name == CHILD_TEST_NAME) {
            return;
        }
        let log = started_log().expect("the log bridge starts");
        for number in 0..CHILD_RECORD_COUNT {
            log.push_bridge_record(RecordLevel::Warning, format!("record-{number:03}"));
        }
        let first = std::thread::current().id();
        let _first = FIRST_THREAD.set(first);
        environment_closed(first);
        assert!(environment_ended(first));
        assert_eq!(log.sink().drain_state(), DrainOutcome::Drained);
    }

    #[test]
    fn the_end_of_the_environment_waits_for_every_log_record() {
        let binary = std::env::current_exe().expect("the test binary has a path");
        let output = std::process::Command::new(binary)
            .args([
                CHILD_TEST_NAME,
                "--exact",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_TEST_ENV, CHILD_TEST_NAME)
            .output()
            .expect("the child test process runs");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stdout}\n{stderr}");
        assert!(
            stdout.contains(&format!("test {CHILD_TEST_NAME} ... ok")),
            "{stdout}"
        );
        for number in 0..CHILD_RECORD_COUNT {
            assert!(
                stderr.contains(&format!("record-{number:03}")),
                "record {number} is not on stderr: {stderr}"
            );
        }
    }

    #[test]
    fn a_drained_channel_writes_no_line() {
        assert_eq!(undrained_line(DrainOutcome::Drained), None);
    }

    #[test]
    fn a_stopped_forwarder_writes_a_line_with_the_count_left() {
        let line =
            undrained_line(DrainOutcome::ForwarderStopped { left: 7 }).expect("a line is written");
        assert!(line.contains("not running; 7 log records"), "{line}");
    }

    #[test]
    fn a_drain_that_reached_its_bound_writes_a_line_with_the_count_left_and_the_bound() {
        let line =
            undrained_line(DrainOutcome::BoundReached { left: 9 }).expect("a line is written");
        assert!(line.contains("9 log records"), "{line}");
        assert!(line.contains("after 2000 ms"), "{line}");
    }

    #[test]
    fn a_second_load_on_the_first_thread_names_the_double_load() {
        assert!(twice_loaded_text(2).contains("loaded twice"));
    }
}
