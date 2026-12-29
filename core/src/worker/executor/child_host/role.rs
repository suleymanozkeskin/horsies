//! Whether this process runs task bodies (Python `core/process_role.py`).
//!
//! A task child runs task bodies only. The role belongs to the process, so
//! it holds for every thread and every runtime in the child, also for the
//! threads and tasks that a body starts, and for the start hook. A handler
//! child runs no task body: a handler holds no task capacity, so a result
//! wait in a handler is not refused.
//!
//! A result wait fails closed in a process that runs task bodies
//! (`WAIT_INSIDE_TASK`). A task that waits for another task keeps its own
//! capacity while it waits; when enough tasks wait, no capacity is left for
//! the tasks that they wait for, and nothing moves until timeouts end the
//! waits. Workflows compose tasks without a wait. The client reads
//! [`process_role`] before it sends any statement of a wait.

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};

/// Whether this process runs task bodies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessRole {
    /// A task child: the Rust child host booted a task kind in this
    /// process.
    RunsTaskBodies,
    /// Any other process: a producer, a worker parent, a scheduler, a
    /// handler child.
    RunsNoTaskBodies,
}

/// Set once, by the child host of a task child, before the start hook and
/// the first run.
static RUNS_TASK_BODIES: AtomicBool = AtomicBool::new(false);

/// The role of this process. Pure read; starts nothing.
pub fn process_role() -> ProcessRole {
    match RUNS_TASK_BODIES.load(Ordering::Acquire) {
        true => ProcessRole::RunsTaskBodies,
        false => ProcessRole::RunsNoTaskBodies,
    }
}

/// Record that this process runs task bodies. The child host calls it when
/// it boots a task child; the role never goes back.
pub(super) fn mark_process_runs_task_bodies() {
    RUNS_TASK_BODIES.store(true, Ordering::Release);
}

/// What the calling thread runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadRole {
    /// The body of a blocking task: an isolated `fn` task on a thread of
    /// the child runtime's blocking pool, or a `SHARED_THREAD` task on a seat
    /// thread. The thread drives no async task, so a blocking call of a
    /// client may wait on it, also where the runtime's handle is set.
    BlockingTaskBody,
    /// Any other thread.
    Other,
}

thread_local! {
    /// Set while this thread runs the body of a blocking task.
    static RUNS_BLOCKING_BODY: Cell<bool> = const { Cell::new(false) };
}

/// The role of the calling thread. Pure read.
pub fn thread_role() -> ThreadRole {
    match RUNS_BLOCKING_BODY.with(Cell::get) {
        true => ThreadRole::BlockingTaskBody,
        false => ThreadRole::Other,
    }
}

/// Run `body` with the calling thread marked as a blocking task body. The
/// mark is removed when `body` ends, also when it panics.
pub(super) fn as_blocking_body<R>(body: impl FnOnce() -> R) -> R {
    struct Unmark;
    impl Drop for Unmark {
        fn drop(&mut self) {
            RUNS_BLOCKING_BODY.with(|mark| mark.set(false));
        }
    }
    RUNS_BLOCKING_BODY.with(|mark| mark.set(true));
    let _unmark = Unmark;
    body()
}

/// The message of a result wait that a process running task bodies refuses
/// `operation` names the call.
pub fn wait_inside_task_message(operation: &str) -> String {
    format!(
        "{operation} was called where task bodies run. A task does not wait for the result of \
         another task: the wait keeps this task's capacity, and when enough tasks wait, nothing \
         is left for the tasks that they wait for. Compose the steps as a workflow: a \
         workflow node that waits for another node and takes its result."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Set only in the process that
    /// [`a_process_that_no_child_host_marked_runs_no_task_bodies`] starts.
    const UNMARKED_PROBE_ENV: &str = "PERENNIAL_TEST_ROLE_UNMARKED_PROBE";
    const UNMARKED_PROBE_TEST: &str =
        "worker::executor::child_host::role::tests::unmarked_process_probe";
    /// Set only in the process that
    /// [`the_child_host_mark_sets_the_role_of_the_process`] starts.
    const MARKED_PROBE_ENV: &str = "PERENNIAL_TEST_ROLE_MARKED_PROBE";
    const MARKED_PROBE_TEST: &str =
        "worker::executor::child_host::role::tests::marked_process_probe";

    /// The body of the probe: a process of its own, where no test marked the role.
    /// Without the variable it returns at once.
    #[test]
    fn unmarked_process_probe() {
        if std::env::var_os(UNMARKED_PROBE_ENV).is_none() {
            return;
        }
        assert_eq!(process_role(), ProcessRole::RunsNoTaskBodies);
    }

    /// The role starts as `RunsNoTaskBodies`: the probe reads it in a process
    /// of its own, where no child host marked the role.
    #[test]
    fn a_process_that_no_child_host_marked_runs_no_task_bodies() {
        let probe = unmarked_probe_output();
        assert!(
            probe_output_is_one_passed(&probe),
            "the probe did not run: {:?}: {}{}",
            probe.status,
            String::from_utf8_lossy(&probe.stdout),
            String::from_utf8_lossy(&probe.stderr)
        );
    }

    fn unmarked_probe_output() -> std::process::Output {
        std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args(["--exact", UNMARKED_PROBE_TEST, "--test-threads=1"])
            .env(UNMARKED_PROBE_ENV, "1")
            .output()
            .expect("the probe process runs")
    }

    /// The body of the probe: the role starts as `RunsNoTaskBodies` and the
    /// child host mark sets it for the whole process; a second mark keeps it.
    #[test]
    fn marked_process_probe() {
        if std::env::var_os(MARKED_PROBE_ENV).is_none() {
            return;
        }
        assert_eq!(process_role(), ProcessRole::RunsNoTaskBodies);
        mark_process_runs_task_bodies();
        assert_eq!(process_role(), ProcessRole::RunsTaskBodies);
        mark_process_runs_task_bodies();
        assert_eq!(process_role(), ProcessRole::RunsTaskBodies);
    }

    fn marked_probe_output() -> std::process::Output {
        std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args(["--exact", MARKED_PROBE_TEST, "--test-threads=1"])
            .env(MARKED_PROBE_ENV, "1")
            .output()
            .expect("the probe process runs")
    }

    fn probe_output_is_one_passed(probe: &std::process::Output) -> bool {
        probe.status.success()
            && String::from_utf8_lossy(&probe.stdout).contains("1 passed; 0 failed")
    }

    /// The role is the process's: once the child host marks it, every read
    /// gives `RunsTaskBodies`. The mark never goes back, so the probe runs in
    /// a process of its own: a mark in this process would turn every client
    /// call of the library's other tests into the
    /// `AppCallInsideWorkerChildProcess` defect.
    #[test]
    fn the_child_host_mark_sets_the_role_of_the_process() {
        let probe = marked_probe_output();
        assert!(
            probe_output_is_one_passed(&probe),
            "the probe did not run: {:?}: {}{}",
            probe.status,
            String::from_utf8_lossy(&probe.stdout),
            String::from_utf8_lossy(&probe.stderr)
        );
    }

    /// The mark probe leaves the test process of the library unmarked, so a
    /// client call of another test in that process passes its guard.
    #[test]
    fn a_marked_process_probe_leaves_the_test_process_unmarked() {
        the_child_host_mark_sets_the_role_of_the_process();
        assert_eq!(process_role(), ProcessRole::RunsNoTaskBodies);
    }

    /// A blocking body marks its thread while it runs; the mark goes with
    /// its end, also with a panic, and never reaches another thread.
    #[test]
    fn a_blocking_body_marks_its_thread_while_it_runs() {
        assert_eq!(thread_role(), ThreadRole::Other);
        let inside = as_blocking_body(thread_role);
        assert_eq!(inside, ThreadRole::BlockingTaskBody);
        assert_eq!(thread_role(), ThreadRole::Other);
        let other_thread = as_blocking_body(|| {
            std::thread::spawn(thread_role)
                .join()
                .expect("the thread ends")
        });
        assert_eq!(other_thread, ThreadRole::Other);
        let panicked = std::panic::catch_unwind(|| as_blocking_body(|| panic!("body panic")));
        assert!(panicked.is_err());
        assert_eq!(thread_role(), ThreadRole::Other);
    }

    /// The message names the call and the workflow alternative, word for
    /// word, and no client API.
    #[test]
    fn the_wait_message_names_the_idea_of_the_workflow_alternative() {
        assert_eq!(
            wait_inside_task_message("TaskHandle.get"),
            "TaskHandle.get was called where task bodies run. A task does not wait for the result \
             of another task: the wait keeps this task's capacity, and when enough tasks wait, \
             nothing is left for the tasks that they wait for. Compose the steps as a workflow: a \
             workflow node that waits for another node and takes its result."
        );
    }
}
