//! How the core ends the process from one of its own threads: the control
//! and the writer thread of a child (the end of the parent, a bad parent
//! frame), and the liveness and runner heartbeat watches of a worker (its
//! fail-closed exits).
//!
//! - [`ProcessExit::Standard`]: `std::process::exit`. The exit handlers of
//!   the process run: the C `atexit` handlers and the flush of Rust's
//!   standard output. A Rust binary.
//! - [`ProcessExit::Immediate`]: the drain of [`ExitDrain`], bounded by
//!   [`EXIT_DRAIN_BOUND`], then `libc::_exit`. No exit handler runs. A host
//!   whose runtime runs code on its main thread while a core thread ends the
//!   process: the exit handlers of such a runtime can crash while that code
//!   runs, and the process then ends by a signal in place of its code
//!   (Python's child ends with `os._exit` after a flush of its output for
//!   the same reason). The Python and the TypeScript worker use it with a
//!   host drain: the record that names the cause of the exit reaches the log
//!   first.
//! - [`exit_after_within`]: an exit that must come within a short time
//!   whatever the host's streams do (the run lease of a child): the last
//!   words of the process, bounded, then `libc::_exit`, with no drain and no
//!   flush.
//!
//! One exit per process: the first call of [`ProcessExit::end`] or of
//! [`exit_after_within`] ends the process. A later call, on another thread
//! (the liveness watch and the runner heartbeat watch of a worker can fail
//! closed at once), runs no drain and no exit handler: the host's drain runs
//! at most once, and no two threads run the exit handlers. It waits
//! [`LATER_EXIT_WAIT`] for the first exit, then ends the process at once
//! ([`exit_at_once`]) with the code of the first exit, so the exit code is
//! the first one whichever thread ends the process. A later
//! [`exit_after_within`] (the run lease of a child) does not wait: it ends
//! the process at once, with the code of the first exit too.

use std::fmt;
use std::io::Write;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::Duration;

/// The longest wait for the drain before an immediate exit: the bound of
/// the log drain of a worker process of the Python bridge before an abort
/// (`ABORT_LOG_DRAIN_BOUND`). A drain past it is left; the process ends.
pub const EXIT_DRAIN_BOUND: Duration = Duration::from_secs(2);

/// What a later exit adds to [`EXIT_DRAIN_BOUND`] for the end of the first
/// exit: the exit handlers of a standard exit and the `_exit` call.
const LATER_EXIT_MARGIN: Duration = Duration::from_secs(1);

/// The longest wait of a later exit for the first exit to end the process:
/// the drain of the first exit, at most [`EXIT_DRAIN_BOUND`], and
/// [`LATER_EXIT_MARGIN`]. Past it the later exit ends the process itself.
pub(crate) const LATER_EXIT_WAIT: Duration = EXIT_DRAIN_BOUND.saturating_add(LATER_EXIT_MARGIN);

/// The code of the first exit of the process, set by it. Process-wide: a
/// process exits once, whatever value of [`ProcessExit`] the exit comes
/// from.
static FIRST_EXIT_CODE: OnceLock<i32> = OnceLock::new();

/// Which exit of the process a call is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExitTurn {
    /// No exit started before: this call ends the process.
    First,
    /// Another call started the exit of the process with `first_code`.
    AlreadyEnding { first_code: i32 },
}

/// Claim the exit of the process with `code` on `first`: the first call
/// stores its code and is [`ExitTurn::First`]; every later one is
/// [`ExitTurn::AlreadyEnding`] with the stored code.
fn claim_exit(first: &OnceLock<i32>, code: i32) -> ExitTurn {
    match first.set(code) {
        Ok(()) => ExitTurn::First,
        // The set failed, so the cell holds the first code: the closure
        // never runs.
        Err(_later) => ExitTurn::AlreadyEnding {
            first_code: *first.get_or_init(|| code),
        },
    }
}

/// A later exit: wait [`LATER_EXIT_WAIT`] for the first exit to end the
/// process, then end it at once with `first_code`, the code of the first
/// exit. Runs no drain and no exit handler. Does not return.
fn wait_for_first_exit(first_code: i32) -> ! {
    thread::sleep(LATER_EXIT_WAIT);
    exit_at_once(first_code)
}

const EXIT_DRAIN_THREAD_NAME: &str = "perennial-exit-drain";

/// How the core ends the process from one of its own threads.
#[derive(Clone, Default)]
pub enum ProcessExit {
    /// `std::process::exit`: the exit handlers of the process run.
    #[default]
    Standard,
    /// The drain, at most [`EXIT_DRAIN_BOUND`], then `libc::_exit`: no exit
    /// handler runs.
    Immediate(ExitDrain),
}

/// What runs before an immediate exit, on a thread of its own.
///
/// [`EXIT_DRAIN_BOUND`] is one bound for every exit place. A child at the
/// end of its parent should end at once: with `WithHost`, a host drain that
/// waits on a busy runtime delays that exit up to the bound. A host whose
/// child must exit within a shorter time gives its child `OutputOnly`, or a
/// host drain that does not wait on its runtime.
#[derive(Clone)]
pub enum ExitDrain {
    /// The flush of Rust's standard output and standard error.
    OutputOnly,
    /// The host's own drain, then the flush: for example the hand-over of
    /// the log records in its channel to the host's runtime. The host's
    /// drain returns when it is done; the exit does not wait for it past
    /// the bound.
    WithHost(Arc<dyn Fn() + Send + Sync>),
}

impl fmt::Debug for ProcessExit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Standard => f.write_str("Standard"),
            Self::Immediate(drain) => f.debug_tuple("Immediate").field(drain).finish(),
        }
    }
}

impl fmt::Debug for ExitDrain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutputOnly => f.write_str("OutputOnly"),
            Self::WithHost(_) => f.write_str("WithHost"),
        }
    }
}

impl ProcessExit {
    /// End the process with `code`. With [`Self::Immediate`] the drain runs
    /// first, at most [`EXIT_DRAIN_BOUND`]. Only the first exit of the
    /// process drains and ends it; a later call waits for it (see the module
    /// documentation). Does not return.
    pub fn end(&self, code: i32) -> ! {
        match claim_exit(&FIRST_EXIT_CODE, code) {
            ExitTurn::First => {}
            ExitTurn::AlreadyEnding { first_code } => wait_for_first_exit(first_code),
        }
        match self {
            Self::Standard => std::process::exit(code),
            Self::Immediate(drain) => {
                let _drained = drain_within(drain.clone(), EXIT_DRAIN_BOUND);
                exit_at_once(code)
            }
        }
    }
}

/// End the process with `code` at once, after `last_words` ran on a thread
/// of its own or after `bound`, whichever comes first. No exit handler runs
/// and no output buffer is flushed: `last_words` writes all that must reach
/// a stream. `last_words` that block (a write to a full pipe that nobody
/// reads) are left at the bound, so the exit comes at most `bound` after
/// the call. After another exit of the process started, `last_words` do not
/// run and the process ends at once with the code of that exit.
pub fn exit_after_within(
    last_words: impl FnOnce() + Send + 'static,
    bound: Duration,
    code: i32,
) -> ! {
    match claim_exit(&FIRST_EXIT_CODE, code) {
        ExitTurn::First => {
            let _spoken = run_within(last_words, bound);
            exit_at_once(code)
        }
        ExitTurn::AlreadyEnding { first_code } => exit_at_once(first_code),
    }
}

/// `libc::_exit(code)`. Does not return.
fn exit_at_once(code: i32) -> ! {
    // SAFETY: `_exit` takes an int and ends the process at once; it runs no
    // exit handler and touches no Rust state. What it does not do: it
    // flushes no C `stdio` buffer of the host and no buffer of Rust's
    // standard output, and every other thread stops where it is, as with
    // `std::process::exit`.
    unsafe { libc::_exit(code) }
}

/// The C library has no memory for one more exit handler. Nothing is
/// registered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the C library has no memory for one more exit handler")]
pub struct ExitHandlerRefused;

/// Run `handler` when the process ends through its exit handlers: `main`
/// returned or panicked, or a thread called `std::process::exit`
/// ([`ProcessExit::Standard`] does). It does not run at an end by a signal,
/// by `abort` or by `libc::_exit` ([`ProcessExit::Immediate`] uses it).
///
/// The handler runs on the thread that ends the process while the other
/// threads still run, so it must wait for no lock that one of them can hold.
/// A panic in it aborts the process.
///
/// Errors: [`ExitHandlerRefused`].
///
/// # Safety
///
/// - `handler` stays in memory until the process ends: it is not code of a
///   library that the process unloads before (`dlclose`). The C library then
///   calls an address with no code.
/// - `handler` does not end the process: it calls no `exit` and no
///   `std::process::exit`. A call of `exit` in an exit handler is undefined
///   behaviour in C.
pub unsafe fn run_at_exit(handler: extern "C" fn()) -> Result<(), ExitHandlerRefused> {
    // SAFETY: `atexit` takes a plain function with no argument. The contract
    // of this function keeps it in memory until the end of the process, and
    // keeps it from a second exit.
    match unsafe { libc::atexit(handler) } {
        0 => Ok(()),
        _no_memory => Err(ExitHandlerRefused),
    }
}

impl ExitDrain {
    /// Run the host's drain, then flush Rust's standard output and standard
    /// error, so text that the host drain wrote through them with no final
    /// new line is written too. A flush that fails (a closed stream) is no
    /// failure: the process ends either way.
    fn run(&self) {
        match self {
            Self::OutputOnly => {}
            Self::WithHost(drain) => drain(),
        }
        let _stdout_flushed = std::io::stdout().flush();
        let _stderr_flushed = std::io::stderr().flush();
    }
}

/// How the work before an exit (a drain, or the last words) ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainEnd {
    Drained,
    /// The work was still running at the bound; it is left.
    BoundReached,
    /// The work panicked.
    DrainPanicked,
    /// The OS refused the thread; the work did not run.
    NoThread,
}

/// Run `drain` on a thread of its own and wait for it at most `bound`.
fn drain_within(drain: ExitDrain, bound: Duration) -> DrainEnd {
    run_within(move || drain.run(), bound)
}

/// Run `work` on a thread of its own and wait for it at most `bound`. The
/// thread keeps running past the bound; the caller ends the process.
fn run_within(work: impl FnOnce() + Send + 'static, bound: Duration) -> DrainEnd {
    let (done, finished) = std::sync::mpsc::sync_channel::<()>(1);
    let started = thread::Builder::new()
        .name(EXIT_DRAIN_THREAD_NAME.to_owned())
        .spawn(move || {
            work();
            // The receiver is gone only after the bound passed.
            let _sent = done.send(());
        });
    match started {
        Err(_refused) => DrainEnd::NoThread,
        Ok(_thread) => match finished.recv_timeout(bound) {
            Ok(()) => DrainEnd::Drained,
            Err(RecvTimeoutError::Timeout) => DrainEnd::BoundReached,
            Err(RecvTimeoutError::Disconnected) => DrainEnd::DrainPanicked,
        },
    }
}

#[cfg(test)]
mod tests {
    use std::process::{Command, Stdio};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    use super::*;

    /// A bound for the drain tests that pass it.
    const SHORT_BOUND: Duration = Duration::from_millis(200);
    /// The longest wait for a probe process.
    const PROBE_WAIT: Duration = Duration::from_secs(20);
    /// The run of a host drain that does not return within any test.
    const HUNG_DRAIN: Duration = Duration::from_secs(600);

    #[test]
    fn a_drain_that_returns_ends_before_the_bound_and_runs_the_host_drain() {
        let ran = Arc::new(AtomicBool::new(false));
        let host_ran = Arc::clone(&ran);
        let drain = ExitDrain::WithHost(Arc::new(move || host_ran.store(true, Ordering::Release)));
        assert_eq!(drain_within(drain, PROBE_WAIT), DrainEnd::Drained);
        assert!(ran.load(Ordering::Acquire));
        assert_eq!(
            drain_within(ExitDrain::OutputOnly, PROBE_WAIT),
            DrainEnd::Drained
        );
    }

    #[test]
    fn a_drain_that_does_not_return_is_left_at_the_bound() {
        let drain = ExitDrain::WithHost(Arc::new(|| thread::sleep(HUNG_DRAIN)));
        let started = Instant::now();
        assert_eq!(drain_within(drain, SHORT_BOUND), DrainEnd::BoundReached);
        let waited = started.elapsed();
        assert!(waited >= SHORT_BOUND, "{waited:?}");
        assert!(waited < SHORT_BOUND + Duration::from_secs(5), "{waited:?}");
    }

    #[test]
    fn a_drain_that_panics_ends_the_wait_at_once() {
        let drain = ExitDrain::WithHost(Arc::new(|| {
            if std::hint::black_box(true) {
                panic!("the host drain panicked");
            }
        }));
        assert_eq!(drain_within(drain, PROBE_WAIT), DrainEnd::DrainPanicked);
    }

    /// Set only in the process that the exit tests start; names the exit of
    /// the probe.
    const EXIT_PROBE_ENV: &str = "PERENNIAL_TEST_PROCESS_EXIT_PROBE";
    const EXIT_PROBE_TEST: &str = "process_exit::tests::exit_probe";
    /// The code that the probe exits with.
    const PROBE_CODE: i32 = 71;
    /// The line that the host drain of the probe writes.
    const DRAIN_LINE: &str = "the host drain ran";
    /// The line that the exit handler of the probe writes.
    const HANDLER_LINE: &str = "the exit handler ran";

    extern "C" fn writing_exit_handler() {
        let _written = writeln!(std::io::stdout(), "{HANDLER_LINE}");
    }

    /// `exit`, in a process that registered [`writing_exit_handler`].
    fn with_exit_handler(exit: ProcessExit) -> ProcessExit {
        // SAFETY: the handler is code of this test binary, and it only writes
        // one line.
        unsafe { run_at_exit(writing_exit_handler) }
            .expect("the C library has memory for a handler");
        exit
    }

    /// The body of the probe process: the main thread spins, and a second
    /// thread ends the process with the exit of the probe variable.
    /// Without the variable this test returns at once.
    #[test]
    fn exit_probe() {
        let Some(form) = std::env::var_os(EXIT_PROBE_ENV) else {
            return;
        };
        let exit = match form.to_str() {
            Some("standard") => ProcessExit::Standard,
            Some("immediate") => ProcessExit::Immediate(ExitDrain::WithHost(Arc::new(|| {
                // No final new line: only the flush after the host drain
                // writes this text.
                let _written = write!(std::io::stdout(), "{DRAIN_LINE}");
            }))),
            Some("immediate-hung-drain") => {
                ProcessExit::Immediate(ExitDrain::WithHost(Arc::new(|| thread::sleep(HUNG_DRAIN))))
            }
            Some("standard-with-handler") => with_exit_handler(ProcessExit::Standard),
            Some("immediate-with-handler") => {
                with_exit_handler(ProcessExit::Immediate(ExitDrain::OutputOnly))
            }
            other => panic!("unknown probe form {other:?}"),
        };
        let _ender = thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            exit.end(PROBE_CODE);
        });
        let until = Instant::now() + PROBE_WAIT;
        while Instant::now() < until {
            std::hint::spin_loop();
        }
        panic!("the exit thread did not end the process");
    }

    /// The exit status and the standard output of a probe of `form`, and
    /// the time it ran.
    fn run_probe(form: &str) -> (Option<i32>, String, Duration) {
        let started = Instant::now();
        let output = Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                EXIT_PROBE_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(EXIT_PROBE_ENV, form)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .expect("the probe process runs");
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            started.elapsed(),
        )
    }

    /// An immediate exit from a thread that is not the main thread, while
    /// the main thread is busy: the process ends with the code, after the
    /// host drain ran and the flush after it wrote the drain's text.
    #[test]
    fn an_immediate_exit_ends_the_process_with_its_code_after_the_drain() {
        let (code, stdout, _ran) = run_probe("immediate");
        assert_eq!(code, Some(PROBE_CODE));
        assert!(stdout.contains(DRAIN_LINE), "{stdout}");
    }

    /// A host drain that does not return does not hold the exit past the
    /// bound.
    #[test]
    fn an_immediate_exit_does_not_wait_past_the_drain_bound() {
        let (code, _stdout, ran) = run_probe("immediate-hung-drain");
        assert_eq!(code, Some(PROBE_CODE));
        assert!(ran >= EXIT_DRAIN_BOUND, "{ran:?}");
        assert!(ran < EXIT_DRAIN_BOUND + PROBE_WAIT, "{ran:?}");
    }

    /// A standard exit from the same thread gives the code as before.
    #[test]
    fn a_standard_exit_ends_the_process_with_its_code() {
        let (code, _stdout, _ran) = run_probe("standard");
        assert_eq!(code, Some(PROBE_CODE));
    }

    /// A registered handler runs one time at a standard exit, and not at an
    /// immediate one.
    #[test]
    fn an_exit_handler_runs_at_a_standard_exit_only() {
        for (form, runs) in [("standard-with-handler", 1), ("immediate-with-handler", 0)] {
            let (code, stdout, _ran) = run_probe(form);
            assert_eq!(code, Some(PROBE_CODE), "{form}");
            assert_eq!(
                stdout.matches(HANDLER_LINE).count(),
                runs,
                "{form}: {stdout}"
            );
        }
    }

    /// The first claim of the exit is the first exit; every later claim
    /// finds the exit started, with the code of the first claim.
    #[test]
    fn only_the_first_claim_of_the_exit_is_the_first_exit_and_keeps_its_code() {
        let first = OnceLock::new();
        assert_eq!(claim_exit(&first, 79), ExitTurn::First);
        assert_eq!(
            claim_exit(&first, 77),
            ExitTurn::AlreadyEnding { first_code: 79 }
        );
        assert_eq!(
            claim_exit(&first, 82),
            ExitTurn::AlreadyEnding { first_code: 79 }
        );
    }

    /// Set only in the process that the blocked first exit test starts.
    const BLOCKED_PROBE_ENV: &str = "PERENNIAL_TEST_PROCESS_EXIT_BLOCKED_PROBE";
    const BLOCKED_PROBE_TEST: &str = "process_exit::tests::blocked_first_exit_probe";
    /// The code of the first exit and of the later one in the blocked
    /// probe.
    const BLOCKED_FIRST_CODE: i32 = 74;
    const BLOCKED_LATER_CODE: i32 = 75;
    /// How long the exit handler of the blocked probe holds the first
    /// standard exit: past the wait of the later exit.
    const BLOCKED_HANDLER_RUN: Duration = Duration::from_secs(10);

    /// An exit handler that blocks the standard exit past the wait of a
    /// later exit.
    extern "C" fn blocking_exit_handler() {
        thread::sleep(BLOCKED_HANDLER_RUN);
    }

    /// The body of the blocked probe: a standard exit whose exit handler
    /// blocks, then a later exit with another code on another thread.
    /// Without the probe variable this test returns at once.
    #[test]
    fn blocked_first_exit_probe() {
        if std::env::var_os(BLOCKED_PROBE_ENV).is_none() {
            return;
        }
        // SAFETY: atexit takes a plain function with no argument; the
        // handler only sleeps.
        let registered = unsafe { libc::atexit(blocking_exit_handler) };
        assert_eq!(registered, 0, "atexit refused the handler");
        let first = thread::spawn(|| ProcessExit::Standard.end(BLOCKED_FIRST_CODE));
        // The first exit claims the code before the later one starts.
        thread::sleep(Duration::from_millis(500));
        let _later = thread::spawn(|| ProcessExit::Standard.end(BLOCKED_LATER_CODE));
        let _first = first.join();
        panic!("no exit ended the process");
    }

    /// A first exit that its exit handlers hold past the wait of a later
    /// exit: the later exit ends the process with the code of the first
    /// exit, not its own, before the handler ends.
    #[test]
    fn a_later_exit_ends_the_process_with_the_code_of_the_first_exit() {
        let started = Instant::now();
        let status = Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                BLOCKED_PROBE_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(BLOCKED_PROBE_ENV, "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("the probe process runs");
        let ran = started.elapsed();
        assert_eq!(status.code(), Some(BLOCKED_FIRST_CODE));
        assert!(ran < BLOCKED_HANDLER_RUN, "{ran:?}");
    }

    /// Set only in the process that the racing exit test starts.
    const RACE_PROBE_ENV: &str = "PERENNIAL_TEST_PROCESS_EXIT_RACE_PROBE";
    const RACE_PROBE_TEST: &str = "process_exit::tests::racing_exit_probe";
    /// The codes of the two racing exits.
    const RACE_CODES: [i32; 2] = [72, 73];
    /// The line that each run of the host drain writes.
    const RACE_DRAIN_LINE: &str = "the racing host drain ran";
    /// How long the host drain runs after its line: both exits reach their
    /// drain within it when nothing guards the drain.
    const RACE_DRAIN_RUN: Duration = Duration::from_millis(300);

    /// The body of the racing probe: two threads end the process at the same
    /// moment, each with its own code, through one immediate exit whose host
    /// drain writes a line. Without the probe variable this test returns at
    /// once.
    #[test]
    fn racing_exit_probe() {
        if std::env::var_os(RACE_PROBE_ENV).is_none() {
            return;
        }
        let exit = ProcessExit::Immediate(ExitDrain::WithHost(Arc::new(|| {
            let _written = writeln!(std::io::stdout(), "{RACE_DRAIN_LINE}");
            let _flushed = std::io::stdout().flush();
            thread::sleep(RACE_DRAIN_RUN);
        })));
        let start = Arc::new(std::sync::Barrier::new(RACE_CODES.len()));
        for code in RACE_CODES {
            let exit = exit.clone();
            let start = Arc::clone(&start);
            let _ender = thread::spawn(move || {
                let _released = start.wait();
                exit.end(code);
            });
        }
        let until = Instant::now() + PROBE_WAIT;
        while Instant::now() < until {
            std::hint::spin_loop();
        }
        panic!("no exit thread ended the process");
    }

    /// Two threads that end the process at once: the host drain runs once,
    /// and the process ends with the code of one of them.
    #[test]
    fn two_racing_exits_run_the_host_drain_once() {
        let started = Instant::now();
        let output = Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                RACE_PROBE_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(RACE_PROBE_ENV, "1")
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .expect("the probe process runs");
        let ran = started.elapsed();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(stdout.matches(RACE_DRAIN_LINE).count(), 1, "{stdout}");
        let code = output.status.code();
        assert!(
            RACE_CODES.iter().any(|race| Some(*race) == code),
            "{code:?}"
        );
        assert!(ran < LATER_EXIT_WAIT + PROBE_WAIT, "{ran:?}");
    }
}
