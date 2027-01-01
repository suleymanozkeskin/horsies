//! A kernel or a sandbox that refuses the parent-death signal (Linux): the
//! spawn of a child goes on, and the child host of the child writes one WARN
//! line and goes on with its watch of the parent. A probe process refuses the
//! signal to itself and to its children with a seccomp filter, so the test
//! process keeps its own rights.

use std::time::Duration;

use super::*;
use crate::worker::executor::process_control::{die_with_parent, set_process_attribute};
use crate::worker::executor::supervisor::{wait_for_exit, ChildExit, ReapedExit, Spawner};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_store::test_support::LogCapture;

/// The variable that makes [`refused_death_signal_worker_probe`] run its body.
const WORKER_PROBE_ENV: &str = "PERENNIAL_TEST_REFUSED_DEATH_SIGNAL_WORKER_PROBE";
/// The full name of the probe of the worker, for `--exact`.
const WORKER_PROBE_TEST: &str =
    "worker::executor::child_host::host::death_signal_tests::refused_death_signal_worker_probe";
/// The variable that makes [`refused_death_signal_child_probe`] run its body.
/// The child of the probe gets it from the environment of the probe.
const CHILD_PROBE_ENV: &str = "PERENNIAL_TEST_REFUSED_DEATH_SIGNAL_CHILD_PROBE";
/// The full name of the probe of the child, for `--exact`.
const CHILD_PROBE_TEST: &str =
    "worker::executor::child_host::host::death_signal_tests::refused_death_signal_child_probe";
/// The longest wait of the probe of the worker for its child.
const CHILD_WAIT: Duration = Duration::from_secs(30);

/// The exit codes of the probe of the child. Not 0: a probe that does not run
/// its body ends with 0.
const CHILD_WARNED_AND_WENT_ON: i32 = 40;
const CHILD_WROTE_NO_LINE: i32 = 41;
const CHILD_ENDED: i32 = 42;

/// The exit codes of the probe of the worker.
const WORKER_SAW_THE_CHILD_WARN: i32 = 50;
const WORKER_SPAWN_FAILED: i32 = 51;
const WORKER_FILTER_NOT_IN_FORCE: i32 = 52;
const WORKER_CHILD_EXIT_NOT_KNOWN: i32 = 53;
/// Added to the exit code of a child that ended in another way.
const WORKER_CHILD_ENDED_WITH: i32 = 100;

/// A BPF code of the bits `bits`, which fit 16 bits.
fn bpf_code(bits: u32) -> u16 {
    u16::try_from(bits).expect("a BPF code fits 16 bits")
}

/// A seccomp filter on this thread, the threads that it starts later and their
/// children: `prctl(PR_SET_PDEATHSIG, ..)` fails with `EPERM`, and every other
/// call runs. It needs no privilege after `PR_SET_NO_NEW_PRIVS`, which stays
/// with the process. Panics when the kernel refuses the filter.
fn refuse_the_death_signal() {
    set_process_attribute(libc::PR_SET_NO_NEW_PRIVS, 1).expect("no new privileges");
    let prctl = u32::try_from(libc::SYS_prctl).expect("the number of prctl fits 32 bits");
    let option = u32::try_from(libc::PR_SET_PDEATHSIG).expect("the option fits 32 bits");
    let refusal = libc::SECCOMP_RET_ERRNO | u32::try_from(libc::EPERM).expect("an errno");
    let load = bpf_code(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS);
    let equal = bpf_code(libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K);
    let answer = bpf_code(libc::BPF_RET | libc::BPF_K);
    let step = |code: u16, jt: u8, jf: u8, k: u32| libc::sock_filter { code, jt, jf, k };
    let mut filter = [
        // The number of the call: `seccomp_data.nr` at offset 0.
        step(load, 0, 0, 0),
        step(equal, 0, 3, prctl),
        // The low half of its first argument: `seccomp_data.args[0]` at 16.
        step(load, 0, 0, 16),
        step(equal, 0, 1, option),
        step(answer, 0, 0, refusal),
        step(answer, 0, 0, libc::SECCOMP_RET_ALLOW),
    ];
    let program = libc::sock_fprog {
        len: u16::try_from(filter.len()).expect("six steps"),
        filter: filter.as_mut_ptr(),
    };
    let unused: libc::c_ulong = 0;
    // SAFETY: PR_SET_SECCOMP reads the live local `program` and its six steps
    // during the call; the other values are integers.
    let result = unsafe {
        libc::prctl(
            libc::PR_SET_SECCOMP,
            libc::c_ulong::from(libc::SECCOMP_MODE_FILTER),
            std::ptr::from_ref(&program),
            unused,
            unused,
        )
    };
    assert_eq!(result, 0, "{}", io::Error::last_os_error());
}

/// The body of the probe of the child: the watch of the parent of a child
/// host, in a child that the refusing worker started. It ends with
/// [`CHILD_WARNED_AND_WENT_ON`] when the watch went on and wrote one WARN line.
/// Without [`CHILD_PROBE_ENV`] it returns at once.
#[test]
fn refused_death_signal_child_probe() {
    if std::env::var_os(CHILD_PROBE_ENV).is_none() {
        return;
    }
    let capture = LogCapture::new();
    let _default = capture.set_default();
    let worker = ProcessId::new(std::os::unix::process::parent_id()).expect("a parent pid");
    let code = match watch_parent(worker) {
        Ok(()) => match capture
            .lines_starting(tracing::Level::WARN, "Child pid=")
            .len()
        {
            1 => CHILD_WARNED_AND_WENT_ON,
            _ => CHILD_WROTE_NO_LINE,
        },
        Err(_) => CHILD_ENDED,
    };
    std::process::exit(code);
}

/// The body of the probe of the worker: it refuses the signal to itself, starts
/// the spawner, and spawns the probe of the child, which inherits the filter.
/// Without [`WORKER_PROBE_ENV`] it returns at once.
#[tokio::test]
async fn refused_death_signal_worker_probe() {
    if std::env::var_os(WORKER_PROBE_ENV).is_none() {
        return;
    }
    refuse_the_death_signal();
    if die_with_parent().map_err(|error| error.raw_os_error()) != Err(Some(libc::EPERM)) {
        std::process::exit(WORKER_FILTER_NOT_IN_FORCE);
    }
    let spawner = Spawner::start().expect("the spawner starts");
    let child = ChildCommand {
        program: std::env::current_exe().expect("the test binary"),
        args: vec![
            "--exact".into(),
            CHILD_PROBE_TEST.into(),
            "--nocapture".into(),
            "--test-threads=1".into(),
        ],
    };
    let code = match spawner.handle().spawn(child).await {
        Err(_) => WORKER_SPAWN_FAILED,
        Ok(mut started) => match wait_for_exit(&mut started.exit, CHILD_WAIT).await {
            ChildExit::Reaped(ReapedExit::ExitedWith(CHILD_WARNED_AND_WENT_ON)) => {
                WORKER_SAW_THE_CHILD_WARN
            }
            ChildExit::Reaped(ReapedExit::ExitedWith(other)) => WORKER_CHILD_ENDED_WITH + other,
            _ => WORKER_CHILD_EXIT_NOT_KNOWN,
        },
    };
    std::process::exit(code);
}

/// On a kernel or in a sandbox that refuses the parent-death signal, the spawn
/// of a child goes on, and its child host writes one WARN line and goes on.
#[test]
fn a_refused_death_signal_fails_no_spawn_and_the_child_host_writes_one_warn_line() {
    let status = std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .args([
            "--exact",
            WORKER_PROBE_TEST,
            "--nocapture",
            "--test-threads=1",
        ])
        .env(WORKER_PROBE_ENV, "1")
        .env(CHILD_PROBE_ENV, "1")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("the probe process runs");
    assert_eq!(
        status.code(),
        Some(WORKER_SAW_THE_CHILD_WARN),
        "the probe ended with {status}: {WORKER_SPAWN_FAILED} = the spawn failed, \
         {WORKER_FILTER_NOT_IN_FORCE} = the filter refused nothing, {WORKER_CHILD_EXIT_NOT_KNOWN} \
         = no exit of the child, {WORKER_CHILD_ENDED_WITH} + the code of the child: \
         {CHILD_WROTE_NO_LINE} = no WARN line, {CHILD_ENDED} = the watch ended the child",
    );
}
