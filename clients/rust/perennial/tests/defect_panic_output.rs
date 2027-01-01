//! A Rust client process prints a defect's subject and cause from its panic hook, and a user hook
//! set before the client still runs for a plain panic.

use std::io::Write;
use std::panic::PanicHookInfo;
use std::process::Command;
use std::time::Duration;

use perennial::{Client, Config, Database, Definitions, TestSettings};

const UNUSED_DB: &str = "postgresql://postgres@127.0.0.1:1/unused";
const DEFECT_PROBE_ENV: &str = "PERENNIAL_RUST_CLIENT_DEFECT_PROBE";
const NO_CLIENT_PROBE_ENV: &str = "PERENNIAL_RUST_CLIENT_DEFECT_WITHOUT_CLIENT_PROBE";
const USER_HOOK_PROBE_ENV: &str = "PERENNIAL_RUST_CLIENT_USER_HOOK_PROBE";

fn client() -> Client {
    Client::create(Definitions::new(), Config::new(Database::new(UNUSED_DB)))
        .expect("a client with no definition and an unused database url is a valid config")
}

/// Creates a client, then raises a client defect: a test runtime takes no bound below one microsecond.
#[test]
fn defect_panic_probe() {
    if std::env::var_os(DEFECT_PROBE_ENV).is_none() {
        return;
    }
    let _client = client();
    let _ = TestSettings::new(UNUSED_DB).give_up_after(Duration::from_nanos(1));
}

/// Raises a client defect in a process that has created no client.
#[test]
fn defect_without_a_client_probe() {
    if std::env::var_os(NO_CLIENT_PROBE_ENV).is_none() {
        return;
    }
    let _ = TestSettings::new(UNUSED_DB).give_up_after(Duration::from_nanos(1));
}

/// Sets a user hook, creates a client, then panics with a plain text payload.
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
    let _client = client();
    panic!("plain user panic");
}

fn run_probe(test: &str, env: &str) -> std::process::Output {
    Command::new(std::env::current_exe().expect("the test binary"))
        .args(["--exact", test, "--nocapture", "--test-threads=1"])
        .env(env, "1")
        .output()
        .expect("the probe process runs")
}

/// The defect the client raises names its call and cause in the panic output on stderr.
#[test]
fn a_defect_panic_in_a_process_with_a_client_prints_its_subject_and_cause() {
    let probe = run_probe("defect_panic_probe", DEFECT_PROBE_ENV);
    let stderr = String::from_utf8_lossy(&probe.stderr);
    assert!(!probe.status.success(), "the probe did not fail: {stderr}");
    assert!(
        stderr.contains("perennial defect at TestSettings::give_up_after"),
        "{stderr}"
    );
    assert!(stderr.contains("is no give_up_after"), "{stderr}");
    assert!(!stderr.contains("Box<dyn Any>"), "{stderr}");
}

/// A defect that comes before any client exists names its call and cause too.
#[test]
fn a_defect_panic_in_a_process_with_no_client_prints_its_subject_and_cause() {
    let probe = run_probe("defect_without_a_client_probe", NO_CLIENT_PROBE_ENV);
    let stderr = String::from_utf8_lossy(&probe.stderr);
    assert!(!probe.status.success(), "the probe did not fail: {stderr}");
    assert!(stderr.contains("perennial defect at "), "{stderr}");
    assert!(stderr.contains("is no give_up_after"), "{stderr}");
    assert!(!stderr.contains("Box<dyn Any>"), "{stderr}");
}

/// A hook the user set before the client is created still runs for a plain panic.
#[test]
fn a_user_hook_set_before_the_client_still_runs_for_a_plain_panic() {
    let probe = run_probe("user_hook_probe", USER_HOOK_PROBE_ENV);
    let stderr = String::from_utf8_lossy(&probe.stderr);
    assert!(!probe.status.success(), "the probe did not fail: {stderr}");
    assert!(stderr.contains("USER_HOOK plain user panic"), "{stderr}");
}
