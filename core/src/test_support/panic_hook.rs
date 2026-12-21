//! The panic hook of the library's test binary for horsies defects.
//!
//! A defect panics with a typed [`HorsiesDefect`] payload
//! ([`HorsiesDefect::raise`]). The standard panic hook prints any payload
//! that is not a string as `Box<dyn Any>`, so a failing test would show no
//! subject and no cause. This hook prints the defect with its subject and
//! cause, and chains the hook that was there before for every other panic.

use std::io::Write;
use std::panic::PanicHookInfo;
use std::sync::Once;

use crate::refusal::HorsiesDefect;

static HOOK: Once = Once::new();

/// Install the hook once per process. A panic that is not a horsies defect
/// goes on to the hook that was there before.
pub(crate) fn install_defect_panic_hook() {
    HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info: &PanicHookInfo<'_>| {
            match info.payload().downcast_ref::<HorsiesDefect>() {
                Some(defect) => print_defect_of(info, defect),
                None => previous(info),
            }
        }));
    });
}

/// The text that the hook writes for the panic of `info` with `defect`: the
/// location, subject and cause of the defect. Pure.
pub(crate) fn defect_panic_text(
    defect: &HorsiesDefect,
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

fn print_defect_of(info: &PanicHookInfo<'_>, defect: &HorsiesDefect) {
    let text = defect_panic_text(defect, info.location());
    let _write_refused = writeln!(std::io::stderr(), "{text}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::CallName;
    use crate::refusal::{DefectCause, DefectSubject};

    /// Set only in the process that
    /// [`a_failing_defect_panic_prints_its_subject_and_cause`] starts.
    const PROBE_ENV: &str = "HORSIES_TEST_DEFECT_PANIC_PROBE";
    const PROBE_TEST: &str = "test_support::panic_hook::tests::defect_panic_probe";

    /// The body of the probe: an uncaught defect panic. Without the
    /// variable it returns at once.
    #[test]
    fn defect_panic_probe() {
        if std::env::var_os(PROBE_ENV).is_none() {
            return;
        }
        HorsiesDefect {
            subject: DefectSubject::Call(CallName::Wait),
            cause: DefectCause::BlockingClientOnEventLoop,
        }
        .raise();
    }

    /// A failing test that panics with a defect prints the subject and the
    /// cause, not `Box<dyn Any>`, to the output of the test process.
    #[test]
    fn a_failing_defect_panic_prints_its_subject_and_cause() {
        let probe = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args(["--exact", PROBE_TEST, "--nocapture", "--test-threads=1"])
            .env(PROBE_ENV, "1")
            .output()
            .expect("the probe process runs");
        let report = format!(
            "{}{}",
            String::from_utf8_lossy(&probe.stdout),
            String::from_utf8_lossy(&probe.stderr)
        );
        assert!(!probe.status.success(), "the probe did not fail: {report}");
        assert!(report.contains("horsies defect at WAIT"), "{report}");
        assert!(
            report.contains("a blocking client call was made on a thread that runs an event loop"),
            "{report}"
        );
        assert!(!report.contains("Box<dyn Any>"), "{report}");
    }

    /// A defect panic prints the subject, the cause and where it was raised.
    #[test]
    fn a_defect_panic_text_names_the_subject_the_cause_and_the_place() {
        let defect = HorsiesDefect {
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
        let defect = HorsiesDefect {
            subject: DefectSubject::Call(CallName::Wait),
            cause: DefectCause::BlockingClientOnEventLoop,
        };
        let text = defect_panic_text(&defect, None);
        assert!(text.contains("an unknown location"), "{text}");
        assert!(text.contains("horsies defect at"), "{text}");
    }
}
