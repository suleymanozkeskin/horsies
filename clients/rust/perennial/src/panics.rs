//! Reading the text of a panic payload and catching the panic of a body future.
//!
//! A client or core defect is a [`PerennialDefect`](crate::PerennialDefect) or a
//! core `PerennialDefect` payload. Its text is its type name and its message, as
//! Python's `exception_end_text` writes them (`PerennialDefect: subject: cause`).
//! A body future is polled inside [`CaughtPanic`], so its panic becomes a value
//! that the caller turns into the end of the body.

use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, PanicHookInfo, catch_unwind};
use std::pin::Pin;
use std::sync::Once;
use std::task::{Context, Poll};

use perennial_core::host::UnreadableRecord;
use perennial_core::telemetry::logs::write_line;

static HOOK: Once = Once::new();

/// Install the hook once per process. A panic with a [`PerennialDefect`](crate::PerennialDefect)
/// payload prints its subject and cause; any other panic goes to the hook that was there before.
/// In a child that does not serve yet, the last panic explains its failed boot.
pub(crate) fn install_defect_panic_hook() {
    HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info: &PanicHookInfo<'_>| {
            crate::child_boot::note_panic(info);
            if let Some(defect) = info.payload().downcast_ref::<crate::PerennialDefect>() {
                print_defect_text(&defect_panic_text(defect, info.location()));
                return;
            }
            if let Some(defect) = info.payload().downcast_ref::<UnreadableRecordDefect>() {
                let _write_refused = write_line(
                    &mut std::io::stderr(),
                    format!("perennial defect at {}", defect.text()),
                );
                return;
            }
            previous(info);
        }));
    });
}

/// The text that the hook writes for the panic of `info` with `defect`: the location, subject and
/// cause of the defect. Pure.
pub(crate) fn defect_panic_text(
    defect: &crate::PerennialDefect,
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
    format!("panicked at {location_text}:\nperennial defect at {defect}")
}

/// Prints a defect that cannot panic: a destructor met it while its thread unwinds.
pub(crate) fn print_defect(defect: &crate::PerennialDefect) {
    print_defect_text(&format!("perennial defect at {defect}"));
}

fn print_defect_text(text: &str) {
    let _write_refused = write_line(&mut std::io::stderr(), text.to_owned());
}

/// The type name and message of a defect payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RaisedDefect {
    pub(crate) error_type: String,
    pub(crate) message: String,
}

/// A recorded value that did not decode into its declared type: the wake-up ends as `RECORD_UNREADABLE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnreadableRecordDefect {
    pub(crate) record: UnreadableRecord,
    pub(crate) declared_type: String,
    pub(crate) cause: String,
}

impl UnreadableRecordDefect {
    pub(crate) fn text(&self) -> String {
        format!(
            "PerennialDefect: record unreadable ({}): {}",
            self.declared_type, self.cause
        )
    }
}

/// How a body ended by a defect: an error that the body raised, or an unreadable record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DefectPayload {
    Raised(RaisedDefect),
    RecordUnreadable(UnreadableRecordDefect),
}

impl DefectPayload {
    /// The raised-error form of a defect, for a host that has no unreadable-record end.
    pub(crate) fn into_raised(self) -> RaisedDefect {
        match self {
            Self::Raised(defect) => defect,
            Self::RecordUnreadable(unreadable) => RaisedDefect {
                error_type: "PerennialDefect".to_owned(),
                message: unreadable.text(),
            },
        }
    }
}

impl RaisedDefect {
    /// The Python form of the stored end text: `PerennialDefect: subject: cause`.
    pub(crate) fn text(&self) -> String {
        format!("{}: {}", self.error_type, self.message)
    }
}

/// The text of a panic in the encode of a value that a body returned, in the form of the Python and TypeScript
/// clients: `the encode of the returned value raised <text>`, where the text of a defect is its type name and its
/// message. Pure.
pub(crate) fn encode_raised_text(payload: &(dyn Any + Send)) -> String {
    let text = match defect_of_payload(payload) {
        Some(defect) => defect.text(),
        None => payload_text(payload),
    };
    format!("the encode of the returned value raised {text}")
}

/// Runs `encode`, the encode of what a body returned, which runs the `Serialize` of the types of the app. A panic of
/// the encode is not a panic of the body: the caller ends the attempt `RESULT_ENCODE_RAISED` with it.
///
/// Errors: the text of the panic ([`encode_raised_text`]).
pub(crate) fn caught_encode<R>(encode: impl FnOnce() -> R) -> Result<R, String> {
    catch_unwind(AssertUnwindSafe(encode)).map_err(|payload| encode_raised_text(payload.as_ref()))
}

/// The defect payload of `payload`, or `None` when the payload is no raised defect.
pub(crate) fn defect_of_payload(payload: &(dyn Any + Send)) -> Option<RaisedDefect> {
    if let Some(defect) = payload.downcast_ref::<crate::PerennialDefect>() {
        return Some(RaisedDefect {
            error_type: "PerennialDefect".to_owned(),
            message: format!("{}: {}", defect.subject, defect.cause),
        });
    }
    payload
        .downcast_ref::<perennial_core::refusal::PerennialDefect>()
        .map(|defect| RaisedDefect {
            error_type: "PerennialDefect".to_owned(),
            message: format!("{}: {}", defect.subject.text(), defect.cause.text()),
        })
}

/// The defect payload of `payload`: a raised defect or an unreadable record. Pure.
pub(crate) fn failure_of_payload(payload: &(dyn Any + Send)) -> Option<DefectPayload> {
    if let Some(unreadable) = payload.downcast_ref::<UnreadableRecordDefect>() {
        return Some(DefectPayload::RecordUnreadable(unreadable.clone()));
    }
    defect_of_payload(payload).map(DefectPayload::Raised)
}

/// The text of a panic payload: its text when it is text, the text of its
/// defect when it is a defect, else a fixed text that says it is not.
pub(crate) fn payload_text(payload: &(dyn Any + Send)) -> String {
    match (
        payload.downcast_ref::<&str>(),
        payload.downcast_ref::<String>(),
    ) {
        (Some(text), _) => (*text).to_owned(),
        (None, Some(text)) => text.clone(),
        (None, None) => match failure_of_payload(payload) {
            Some(DefectPayload::Raised(defect)) => defect.text(),
            Some(DefectPayload::RecordUnreadable(defect)) => defect.text(),
            None => "the panic payload is not text".to_owned(),
        },
    }
}

/// Runs `body` and catches its panic; a defect payload becomes its
/// [`DefectPayload`], any other panic is resumed.
pub(crate) fn catch_defect<R>(body: impl FnOnce() -> R) -> Result<R, DefectPayload> {
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(value) => Ok(value),
        Err(payload) => match failure_of_payload(payload.as_ref()) {
            Some(defect) => Err(defect),
            None => std::panic::resume_unwind(payload),
        },
    }
}

/// A future whose panic is caught in the poll that panicked.
pub(crate) struct CaughtPanic<F> {
    future: Pin<Box<F>>,
}

/// `future`, with its panic caught in the poll that panicked.
pub(crate) fn caught_panic<F: Future>(future: F) -> CaughtPanic<F> {
    CaughtPanic {
        future: Box::pin(future),
    }
}

impl<F: Future> Future for CaughtPanic<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let future = self.future.as_mut();
        match catch_unwind(AssertUnwindSafe(|| future.poll(cx))) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

/// A future whose defect panic becomes a [`RaisedDefect`]; any other panic is
/// resumed as it is.
pub(crate) struct CaughtDefect<F> {
    future: Pin<Box<F>>,
    defect: Option<DefectPayload>,
}

/// `future`, with a defect payload caught in the poll that panicked. A future
/// that is polled after its defect panic answers the defect again.
pub(crate) fn caught_defect<F: Future>(future: F) -> CaughtDefect<F> {
    CaughtDefect {
        future: Box::pin(future),
        defect: None,
    }
}

impl<F: Future> Future for CaughtDefect<F> {
    type Output = Result<F::Output, DefectPayload>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(defect) = &self.defect {
            return Poll::Ready(Err(defect.clone()));
        }
        let future = self.future.as_mut();
        match catch_unwind(AssertUnwindSafe(|| future.poll(cx))) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => match failure_of_payload(payload.as_ref()) {
                Some(defect) => {
                    self.defect = Some(defect.clone());
                    Poll::Ready(Err(defect))
                }
                None => std::panic::resume_unwind(payload),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_defect_payload_gives_its_defect_text_and_a_text_payload_its_text() {
        let plain: Box<dyn Any + Send> = Box::new("bad_entry raises on purpose".to_owned());
        assert_eq!(payload_text(plain.as_ref()), "bad_entry raises on purpose");
        let defect = crate::PerennialDefect {
            subject: "ctx.PUBLISH".to_owned(),
            cause: "VALUE_TOO_LARGE (value): too large".to_owned(),
        };
        let payload: Box<dyn Any + Send> = Box::new(defect);
        let found = defect_of_payload(payload.as_ref()).expect("a defect");
        assert_eq!(found.error_type, "PerennialDefect");
        assert_eq!(
            found.message,
            "ctx.PUBLISH: VALUE_TOO_LARGE (value): too large"
        );
        assert_eq!(
            found.text(),
            "PerennialDefect: ctx.PUBLISH: VALUE_TOO_LARGE (value): too large"
        );
        assert_eq!(
            payload_text(payload.as_ref()),
            "PerennialDefect: ctx.PUBLISH: VALUE_TOO_LARGE (value): too large"
        );
    }

    #[test]
    fn a_non_defect_payload_has_no_defect() {
        assert!(defect_of_payload(&7_u32).is_none());
        assert_eq!(payload_text(&7_u32), "the panic payload is not text");
    }

    #[test]
    fn a_defect_panic_text_names_the_subject_and_the_cause() {
        let defect = crate::PerennialDefect {
            subject: "ctx.PUBLISH".to_owned(),
            cause: "VALUE_TOO_LARGE (value): too large".to_owned(),
        };
        let text = defect_panic_text(&defect, None);
        assert_eq!(
            text,
            "panicked at an unknown location:\nperennial defect at ctx.PUBLISH: VALUE_TOO_LARGE (value): too large"
        );
    }
}
