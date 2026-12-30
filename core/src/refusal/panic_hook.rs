//! The panic hook of a process that creates a Perennial client or worker.
//!
//! A defect panics with a typed [`PerennialDefect`] payload
//! ([`PerennialDefect::raise`]). The standard panic hook prints any payload
//! that is not a string as `Box<dyn Any>`, so an uncaught defect would show
//! no subject and no cause. This hook prints the defect with its subject and
//! cause, and chains the hook that was there before for every other panic.

use std::io::Write;
use std::panic::PanicHookInfo;
use std::sync::Once;

use crate::refusal::PerennialDefect;

static HOOK: Once = Once::new();

/// Install the hook once per process. A panic that is not a Perennial defect
/// goes on to the hook that was there before.
pub(crate) fn install_defect_panic_hook() {
    HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info: &PanicHookInfo<'_>| {
            match info.payload().downcast_ref::<PerennialDefect>() {
                Some(defect) => print_defect_of(info, defect),
                None => previous(info),
            }
        }));
    });
}

/// The text that the hook writes for the panic of `info` with `defect`: the
/// location, subject and cause of the defect. Pure.
pub(crate) fn defect_panic_text(
    defect: &PerennialDefect,
    location: Option<&std::panic::Location<'_>>,
) -> String {
    let location_text = match location {
        Some(location) => {
            format!(
                "{}:{}:{}",
                location.file(),
                location.line(),
                location.column()
            )
        }
        None => "an unknown location".to_owned(),
    };
    format!("panicked at {location_text}:\n{defect}")
}

fn print_defect_of(info: &PanicHookInfo<'_>, defect: &PerennialDefect) {
    let text = defect_panic_text(defect, info.location());
    let _write_refused = writeln!(std::io::stderr(), "{text}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::client_core::tests::{checked_on, small_config};
    use crate::client::ClientCore;
    use crate::client_calls::config::CheckedWorker;
    use crate::client_settings::app_settings::SendsAndStarts;
    use crate::core::call_name::CallName;
    use crate::refusal::{DefectCause, DefectSubject};

    /// Set only in the process that
    /// [`a_defect_panic_in_a_process_with_a_client_prints_its_subject_and_cause`]
    /// starts.
    const DEFECT_PROBE_ENV: &str = "PERENNIAL_TEST_DEFECT_PANIC_PROBE";
    const DEFECT_PROBE_TEST: &str = "refusal::panic_hook::tests::defect_panic_probe";
    /// Set only in the process that
    /// [`a_user_hook_set_before_the_client_still_runs_for_a_plain_panic`]
    /// starts.
    const USER_HOOK_PROBE_ENV: &str = "PERENNIAL_TEST_USER_HOOK_PROBE";
    const USER_HOOK_PROBE_TEST: &str = "refusal::panic_hook::tests::user_hook_probe";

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

    /// A defect panic prints the subject, the cause and where it was raised.
    #[test]
    fn a_defect_panic_text_names_the_subject_the_cause_and_the_place() {
        let defect = PerennialDefect {
            subject: DefectSubject::Call(CallName::Wait),
            cause: DefectCause::BlockingClientOnEventLoop,
        };
        let location = std::panic::Location::caller();
        let text = defect_panic_text(&defect, Some(location));
        assert!(text.contains(location.file()), "{text}");
        assert!(text.contains(&location.line().to_string()), "{text}");
        assert!(text.contains("WAIT"), "{text}");
        assert!(
            text.contains("a blocking client call was made on a thread that runs an event loop"),
            "{text}"
        );
    }

    /// Without a location the text still names the subject and the cause.
    #[test]
    fn a_defect_panic_text_without_a_location_still_names_the_defect() {
        let defect = PerennialDefect {
            subject: DefectSubject::Call(CallName::Wait),
            cause: DefectCause::BlockingClientOnEventLoop,
        };
        let text = defect_panic_text(&defect, None);
        assert!(text.contains("an unknown location"), "{text}");
        assert!(text.contains("perennial defect at"), "{text}");
    }
}
