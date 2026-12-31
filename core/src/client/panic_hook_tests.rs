//! The panic hook of a process that has a client.

use crate::client::client_core::tests::{checked_on, small_config};
use crate::client::client_core::ClientCore;
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::call_name::CallName;
use perennial_core_model::refusal::defect::{DefectCause, DefectSubject, PerennialDefect};
use perennial_core_operations::client_calls::config::CheckedWorker;
use std::io::Write;
use std::panic::PanicHookInfo;

/// Set only in the process that
/// [`a_defect_panic_in_a_process_with_a_client_prints_its_subject_and_cause`]
/// starts.
const DEFECT_PROBE_ENV: &str = "PERENNIAL_TEST_DEFECT_PANIC_PROBE";

const DEFECT_PROBE_TEST: &str = "client::panic_hook_tests::defect_panic_probe";

/// Set only in the process that
/// [`a_user_hook_set_before_the_client_still_runs_for_a_plain_panic`]
/// starts.
const USER_HOOK_PROBE_ENV: &str = "PERENNIAL_TEST_USER_HOOK_PROBE";

const USER_HOOK_PROBE_TEST: &str = "client::panic_hook_tests::user_hook_probe";

/// A client on a database that no call connects to; creating it does no
/// I/O. The client installs the defect panic hook.
fn client_for_probe() -> ClientCore {
    ClientCore::create(checked_on(
        small_config("postgresql://postgres@127.0.0.1:1/unused"),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    ))
}

/// The body of the probe: create a client, then raise an uncaught defect.
/// Without the variable it returns at once.
#[test]
fn defect_panic_probe() {
    if std::env::var_os(DEFECT_PROBE_ENV).is_none() {
        return;
    }
    let _client = client_for_probe();
    PerennialDefect {
        subject: DefectSubject::Call(CallName::Wait),
        cause: DefectCause::BlockingClientOnEventLoop,
    }
    .raise();
}

/// A child process that creates a client and raises a defect prints the
/// subject and the cause on stderr, not `Box<dyn Any>`.
#[test]
fn a_defect_panic_in_a_process_with_a_client_prints_its_subject_and_cause() {
    let probe = std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .args([
            "--exact",
            DEFECT_PROBE_TEST,
            "--nocapture",
            "--test-threads=1",
        ])
        .env(DEFECT_PROBE_ENV, "1")
        .output()
        .expect("the probe process runs");
    let stderr = String::from_utf8_lossy(&probe.stderr);
    assert!(!probe.status.success(), "the probe did not fail: {stderr}");
    assert!(stderr.contains("perennial defect at WAIT"), "{stderr}");
    assert!(
        stderr.contains("a blocking client call was made on a thread that runs an event loop"),
        "{stderr}"
    );
    assert!(!stderr.contains("Box<dyn Any>"), "{stderr}");
}

/// The body of the probe: set a user hook, create a client, then panic
/// with a plain text payload. Without the variable it returns at once.
#[test]
fn user_hook_probe() {
    if std::env::var_os(USER_HOOK_PROBE_ENV).is_none() {
        return;
    }
    std::panic::set_hook(Box::new(|info: &PanicHookInfo<'_>| {
        let text = info
            .payload()
            .downcast_ref::<&str>()
            .copied()
            .unwrap_or("not text");
        let _write_refused = writeln!(std::io::stderr(), "USER_HOOK {text}");
    }));
    let _client = client_for_probe();
    panic!("plain user panic");
}

/// A hook the user set before the client is created still runs for a
/// plain panic after the defect hook chains on top of it.
#[test]
fn a_user_hook_set_before_the_client_still_runs_for_a_plain_panic() {
    let probe = std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .args([
            "--exact",
            USER_HOOK_PROBE_TEST,
            "--nocapture",
            "--test-threads=1",
        ])
        .env(USER_HOOK_PROBE_ENV, "1")
        .output()
        .expect("the probe process runs");
    let stderr = String::from_utf8_lossy(&probe.stderr);
    assert!(!probe.status.success(), "the probe did not fail: {stderr}");
    assert!(stderr.contains("USER_HOOK plain user panic"), "{stderr}");
}
