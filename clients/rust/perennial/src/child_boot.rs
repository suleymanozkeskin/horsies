//! What a child tells its worker when its program ends before it serves.
//!
//! A worker starts its own program again for each child process. The program runs up to
//! [`Client::serve`](crate::Client::serve) or [`cli::run`](crate::cli::run), and only there the child host takes the
//! socket to the worker and reports its own failures. An end of the program before that is a failed boot. The exit
//! handler of this module tells the worker its cause, in the place of the ready frame: the problems of a refused
//! `Client::create`, the last panic, or an end with neither.
//!
//! The moment is the end of the process, not the drop of a client and not the refused `create`: a program can create
//! more than one client, drop one and serve another one.
//!
//! The worker gets no cause, and names the exit status, for an end by a signal, by `abort` or by `_exit`, and for an
//! end before the first `Client::create`: only there this client reads that the process is a child.

use std::panic::PanicHookInfo;
use std::sync::{Mutex, MutexGuard, Once, PoisonError, TryLockError};

use perennial_core::frame_protocol::ReportedBootCause;
use perennial_core::host::ChildArgs;
use perennial_core::process_exit::run_at_exit;
use perennial_core::telemetry::logs::write_line;

use crate::client::CheckSeverity;
use crate::reasons::InvalidConfig;

/// The boot of this process. An exit handler and a panic hook take no state of their own, so they read it here.
static BOOT: Mutex<ChildBoot> = Mutex::new(ChildBoot::NoChild);
/// The first `Client::create` of a child.
static FIRST_CREATE: Once = Once::new();

/// How far this process is on the way to its child host.
#[derive(Debug)]
enum ChildBoot {
    /// No `Client::create` ran in child mode: the process is a worker, or it only calls Perennial.
    NoChild,
    /// A child whose child host does not run: an end of the process is a failed boot, and `trouble` explains it.
    BeforeHost {
        child: ChildArgs,
        trouble: BootTrouble,
    },
    /// The child host took the socket, or the exit handler took the failed boot. Nothing more is reported from here.
    Settled,
}

/// What went wrong in a child since its last `Client::create` that passed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum BootTrouble {
    NoneSeen,
    /// The last `Client::create` was refused.
    CreateRefused {
        problems: String,
    },
    /// The last panic of the process. The program can have caught it.
    Panicked {
        text: String,
    },
    /// The system refused the thread of the child host.
    HostThreadRefused {
        cause: String,
    },
}

/// A boot that failed before the child host ran.
#[derive(Debug)]
struct FailedBoot {
    child: ChildArgs,
    trouble: BootTrouble,
}

/// What the worker gets of a failed boot. Its log names `error_name` before `detail`.
#[derive(Debug, PartialEq, Eq)]
struct BootReport {
    cause: ReportedBootCause,
    error_name: &'static str,
    detail: String,
}

/// Whether the child host may take the socket to the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HostStart {
    /// The child host is the one writer on the socket from now on.
    MayStart,
    /// The process ends and its exit handler has the socket. The child host must not start.
    ProcessEnds,
}

const PROGRAM_ENDED: &str = "the program ended before it served";

impl BootTrouble {
    /// What the worker gets when the program ends after this trouble. The same program ends the same way at its next
    /// boot, so the cause repeats; only a refused thread can clear.
    fn into_report(self) -> BootReport {
        let (cause, error_name, detail) = match self {
            BootTrouble::NoneSeen => (
                ReportedBootCause::AppLoadFailed,
                "ProgramEnded",
                format!(
                    "{PROGRAM_ENDED}: each child process of a worker must reach Client::serve or perennial::cli::run"
                ),
            ),
            BootTrouble::Panicked { text } => (
                ReportedBootCause::AppLoadFailed,
                "ProgramEnded",
                format!("{PROGRAM_ENDED}; its last panic: {text}"),
            ),
            BootTrouble::CreateRefused { problems } => {
                (ReportedBootCause::AppLoadFailed, "InvalidConfig", problems)
            }
            BootTrouble::HostThreadRefused { cause } => (
                ReportedBootCause::ThreadStartRefused,
                "HostThreadRefused",
                format!("the thread of the child host did not start: {cause}"),
            ),
        };
        BootReport {
            cause,
            error_name,
            detail,
        }
    }
}

impl ChildBoot {
    /// The trouble of a boot that can still fail here.
    fn open_trouble(&mut self) -> Option<&mut BootTrouble> {
        match self {
            ChildBoot::BeforeHost { trouble, .. } => Some(trouble),
            ChildBoot::NoChild | ChildBoot::Settled => None,
        }
    }

    /// A refused `create` explains a later end, until a `create` passes.
    fn create_refused(&mut self, refused: &InvalidConfig) {
        if let Some(trouble) = self.open_trouble() {
            *trouble = BootTrouble::CreateRefused {
                problems: problems_text(refused),
            };
        }
    }

    /// The program has a client: what went wrong before did not stop it.
    fn create_passed(&mut self) {
        if let Some(trouble) = self.open_trouble() {
            *trouble = BootTrouble::NoneSeen;
        }
    }

    /// A panic explains a later end, but not in the place of a refused `create`: `create(..).expect(..)` panics with
    /// that refusal, and the problems say it in better words.
    fn panicked(&mut self, text: impl FnOnce() -> String) {
        if let Some(trouble) = self.open_trouble() {
            match trouble {
                BootTrouble::NoneSeen | BootTrouble::Panicked { .. } => {
                    *trouble = BootTrouble::Panicked { text: text() };
                }
                BootTrouble::CreateRefused { .. } | BootTrouble::HostThreadRefused { .. } => {}
            }
        }
    }

    fn host_thread_refused(&mut self, cause: &std::io::Error) {
        if let Some(trouble) = self.open_trouble() {
            *trouble = BootTrouble::HostThreadRefused {
                cause: cause.to_string(),
            };
        }
    }

    /// Gives the socket to the child host, unless the exit handler has it.
    fn start_host(&mut self) -> HostStart {
        match std::mem::replace(self, ChildBoot::Settled) {
            ChildBoot::NoChild | ChildBoot::BeforeHost { .. } => HostStart::MayStart,
            ChildBoot::Settled => HostStart::ProcessEnds,
        }
    }

    /// The failed boot of a child that ends now; `None` when there is nothing to report. A second call gives `None`.
    fn take_failed(&mut self) -> Option<FailedBoot> {
        match std::mem::replace(self, ChildBoot::Settled) {
            ChildBoot::BeforeHost { child, trouble } => Some(FailedBoot { child, trouble }),
            ChildBoot::NoChild | ChildBoot::Settled => None,
        }
    }
}

/// The problems of a refused `create`, in the order of the check. Its findings are left out: they refuse nothing. A
/// problem names a setting and a cause, never a secret: of a refused database URL it names the scheme or the part.
fn problems_text(refused: &InvalidConfig) -> String {
    let problems: Vec<String> = refused
        .problems
        .iter()
        .filter(|problem| match problem.severity {
            CheckSeverity::Problem => true,
            CheckSeverity::Finding => false,
        })
        .map(crate::checks::item_text)
        .collect();
    format!(
        "Client::create was refused ({} problem(s)): {}",
        problems.len(),
        problems.join("; ")
    )
}

/// The text of a panic, with its place in the code.
fn panic_text(info: &PanicHookInfo<'_>) -> String {
    let text = crate::panics::payload_text(info.payload());
    match info.location() {
        Some(location) => format!("{text} (at {location})"),
        None => text,
    }
}

fn boot() -> MutexGuard<'static, ChildBoot> {
    BOOT.lock().unwrap_or_else(PoisonError::into_inner)
}

/// This process is `child`: from now on its end is a failed boot until [`start_host`]. The first `create` of the program
/// registers the exit handler; a later one changes nothing.
pub(crate) fn watch(child: ChildArgs) {
    FIRST_CREATE.call_once(|| {
        crate::panics::install_defect_panic_hook();
        *boot() = ChildBoot::BeforeHost {
            child,
            trouble: BootTrouble::NoneSeen,
        };
        // SAFETY: `watch` runs only in child mode, in the program that the worker started
        // again as its child (`child_command` starts `current_exe`), so `report_failed_boot`
        // is code of that program, which unloads nothing of it. The handler writes at most one
        // frame and calls no exit.
        if let Err(refused) = unsafe { run_at_exit(report_failed_boot) } {
            let _write_refused = write_line(
                &mut std::io::stderr(),
                format!("the worker gets no cause when this child does not serve: {refused}"),
            );
        }
    });
}

pub(crate) fn note_create_refused(refused: &InvalidConfig) {
    boot().create_refused(refused);
}

pub(crate) fn note_create_passed() {
    boot().create_passed();
}

/// Called by the panic hook of this client for each panic of the process. It waits for no lock: the thread that panics can
/// hold it.
pub(crate) fn note_panic(info: &PanicHookInfo<'_>) {
    match BOOT.try_lock() {
        Ok(mut boot) => boot.panicked(|| panic_text(info)),
        Err(TryLockError::Poisoned(poisoned)) => {
            poisoned.into_inner().panicked(|| panic_text(info));
        }
        // The child host starts at this moment, or this thread panicked with the lock: the panic is no cause of a boot.
        Err(TryLockError::WouldBlock) => {}
    }
}

pub(crate) fn note_host_thread_refused(cause: &std::io::Error) {
    boot().host_thread_refused(cause);
}

/// Call it before the child host takes the socket: two writers on one socket break its frames.
pub(crate) fn start_host() -> HostStart {
    boot().start_host()
}

/// The exit handler of a child. The other threads still run, so it waits for no lock, and it writes at most one frame
/// with a bounded wait.
extern "C" fn report_failed_boot() {
    let failed = match BOOT.try_lock() {
        Ok(mut boot) => boot.take_failed(),
        Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner().take_failed(),
        // Another thread panics or starts the child host at this moment: the worker gets the exit status only.
        Err(TryLockError::WouldBlock) => None,
    };
    if let Some(FailedBoot { child, trouble }) = failed {
        let BootReport {
            cause,
            error_name,
            detail,
        } = trouble.into_report();
        // A worker that is gone or that reads nothing cannot be told, and the process ends in each case.
        let _not_sent = child.report_boot_failure(cause, error_name, &detail);
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;

    use perennial_core::host::{CHILD_MODE_ARGUMENT, ChildMode, child_mode};

    use super::*;
    use crate::{Client, Config, Database, Definitions};

    const PASSWORD: &str = "planned_secret";

    /// The boot of a child after the first `create` read its arguments.
    fn begun() -> ChildBoot {
        let arguments = ["app", CHILD_MODE_ARGUMENT, "3", "4242"].map(OsString::from);
        let ChildMode::Child(child) = child_mode(arguments) else {
            panic!("the arguments start a child");
        };
        ChildBoot::BeforeHost {
            child,
            trouble: BootTrouble::NoneSeen,
        }
    }

    /// The refusal of a `create` whose database URL has a scheme that Perennial does not read, and a password.
    fn refusal() -> InvalidConfig {
        let url = format!("mysql://user:{PASSWORD}@db.example/app");
        Client::create(Definitions::new(), Config::new(Database::new(url)))
            .expect_err("the scheme is refused")
    }

    /// What the worker gets when the process ends now.
    fn report_of(mut boot: ChildBoot) -> Option<BootReport> {
        boot.take_failed()
            .map(|failed| failed.trouble.into_report())
    }

    fn ended(detail: &str) -> Option<BootReport> {
        Some(BootReport {
            cause: ReportedBootCause::AppLoadFailed,
            error_name: "ProgramEnded",
            detail: detail.to_owned(),
        })
    }

    #[test]
    fn an_end_with_no_trouble_says_what_a_child_must_reach() {
        assert_eq!(
            report_of(begun()),
            ended(
                "the program ended before it served: each child process of a worker must reach Client::serve or \
                 perennial::cli::run"
            )
        );
    }

    #[test]
    fn an_end_after_panics_names_the_last_one() {
        let mut boot = begun();
        boot.panicked(|| "the first".to_owned());
        boot.panicked(|| "the second".to_owned());
        assert_eq!(
            report_of(boot),
            ended("the program ended before it served; its last panic: the second")
        );
    }

    #[test]
    fn an_end_after_a_refused_create_names_the_refusal_also_when_the_program_panics_with_it() {
        let mut boot = begun();
        boot.create_refused(&refusal());
        boot.panicked(|| "the panic of an expect".to_owned());
        assert_eq!(
            report_of(boot),
            Some(BootReport {
                cause: ReportedBootCause::AppLoadFailed,
                error_name: "InvalidConfig",
                detail: problems_text(&refusal()),
            })
        );
    }

    #[test]
    fn the_problems_of_a_refused_create_name_the_setting_and_hold_no_password() {
        let text = problems_text(&refusal());
        assert!(
            text.starts_with("Client::create was refused (1 problem(s)): DATABASE_URL_MALFORMED ["),
            "{text}"
        );
        assert!(text.contains("mysql"), "{text}");
        assert!(!text.contains(PASSWORD), "{text}");
    }

    #[test]
    fn a_create_that_passes_clears_the_trouble_before_it() {
        let mut boot = begun();
        boot.create_refused(&refusal());
        boot.create_passed();
        assert_eq!(report_of(boot), report_of(begun()));
    }

    #[test]
    fn an_end_after_a_refused_host_thread_can_clear() {
        let mut boot = begun();
        boot.host_thread_refused(&std::io::Error::other("no thread is free"));
        assert_eq!(
            report_of(boot),
            Some(BootReport {
                cause: ReportedBootCause::ThreadStartRefused,
                error_name: "HostThreadRefused",
                detail: "the thread of the child host did not start: no thread is free".to_owned(),
            })
        );
    }

    #[test]
    fn a_process_that_is_no_child_reports_nothing() {
        let mut boot = ChildBoot::NoChild;
        boot.create_refused(&refusal());
        boot.panicked(|| "a panic of a worker".to_owned());
        assert_eq!(report_of(boot), None);
    }

    #[test]
    fn a_child_whose_host_started_reports_nothing_at_its_end() {
        let mut boot = begun();
        assert_eq!(boot.start_host(), HostStart::MayStart);
        boot.panicked(|| "a panic of a task body".to_owned());
        assert_eq!(report_of(boot), None);
    }

    #[test]
    fn a_failed_boot_is_reported_one_time_and_no_host_starts_after_it() {
        let mut boot = begun();
        assert!(boot.take_failed().is_some());
        assert!(boot.take_failed().is_none());
        assert_eq!(boot.start_host(), HostStart::ProcessEnds);
    }
}
