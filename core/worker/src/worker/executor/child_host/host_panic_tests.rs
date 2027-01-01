//! A panic of the child host is an exit of the child, and no panic of its client.
//!
//! The module runs in a process of its own: a body that began is noted for the
//! whole process.

use std::sync::atomic::{AtomicBool, Ordering};

use super::args::ChildArgs;
use super::boot_without_spans_tests::app;
use super::host::{run_child_host, ChildHostExit};
use crate::worker::executor::protocol::{note_a_body_began, BodyInProcess, ProcessId};
use perennial_core_db::db_test_support::own_process::OwnProcess;

const OWN_PROCESS: OwnProcess =
    OwnProcess::of_module("worker::executor::child_host::host_panic_tests", "hp_");

/// A descriptor number that no process of the tests has open: the host writes one error then.
const SOCKET_THAT_IS_NOT_OPEN: i32 = 987;

/// The log of an app that panics at its first event.
struct PanicsOnce(AtomicBool);

impl tracing::Subscriber for PanicsOnce {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    fn event(&self, _event: &tracing::Event<'_>) {
        assert!(self.0.swap(true, Ordering::SeqCst), "planned in the host");
    }
    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

/// The exit of a child host that panics at its first log event.
fn exit_of_a_host_that_panics() -> ChildHostExit {
    let parent = std::os::unix::process::parent_id();
    let args = ChildArgs {
        socket_fd: SOCKET_THAT_IS_NOT_OPEN,
        worker_pid: ProcessId::new(parent).expect("a parent pid in bounds"),
    };
    tracing::subscriber::with_default(PanicsOnce(AtomicBool::new(false)), || {
        // SAFETY: the descriptor is not open, so no code of this process owns it.
        unsafe { run_child_host(app(), args) }
    })
}

#[test]
fn the_panics_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

#[test]
fn a_host_that_panics_gives_86_before_any_body_and_80_after_one() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let before = exit_of_a_host_that_panics();
    assert_eq!(before, ChildHostExit::CoreStopped(BodyInProcess::NoneBegan));
    note_a_body_began();
    let after = exit_of_a_host_that_panics();
    assert_eq!(after, ChildHostExit::CoreStopped(BodyInProcess::OneBegan));
    assert_eq!((before.exit_code(), after.exit_code()), (86, 80));
}
