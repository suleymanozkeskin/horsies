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

    use crate::core::call_name::CallName;
    use crate::refusal::{DefectCause, DefectSubject};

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
