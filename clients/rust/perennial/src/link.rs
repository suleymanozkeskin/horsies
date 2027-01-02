//! The link of the client to the core: the one place where a call becomes a core operation and runs.
//!
//! A call builds its request type (`requests` modules), calls [`Link::run`], and maps the answer and the refusal to
//! its v10 types. A defect of the core is a panic whose payload is the core defect; [`Link`] turns it into the
//! [`PerennialDefect`] at the edge of each call.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use perennial_core::client::{CallForm, CallGiveUp, ClientCore, GiveUpAfter};
use perennial_core::operations::wire::operation::WireOperation;
use perennial_core::refusal::{DefectSubject, Refusal as CoreRefusal};
use perennial_core::text_forms::TextFormError;

use crate::PerennialDefect;
use crate::reasons::{CallName, CodeSet, InvalidCall, InvalidCallCode, ReasonSubject};

/// Panics with the defect payload. A defect is a programmer defect or a failure that no catalog names; it is never
/// returned. The panic prints its subject and cause, also in a process that has created no client yet (a defect in a
/// definition or in the settings of a test runtime).
pub(crate) fn defect(subject: String, cause: String) -> ! {
    crate::panics::install_defect_panic_hook();
    std::panic::panic_any(PerennialDefect { subject, cause })
}

/// Panics with the unreadable-record payload. The wake-up ends as `RECORD_UNREADABLE` with `record`, the declared
/// type and the decode cause; it is never a code raise of the body.
pub(crate) fn unreadable_record(
    record: perennial_core::host::UnreadableRecord,
    declared_type: &str,
    cause: String,
) -> ! {
    std::panic::panic_any(crate::panics::UnreadableRecordDefect {
        record,
        declared_type: declared_type.to_owned(),
        cause,
    })
}

/// `value` as the narrower type `B`. A value that does not fit is a defect: it is never cut or replaced.
pub(crate) fn narrowed<A, B>(subject: &str, value: A) -> B
where
    A: Copy + std::fmt::Display,
    B: TryFrom<A>,
{
    match B::try_from(value) {
        Ok(narrow) => narrow,
        Err(_) => defect(
            subject.to_owned(),
            format!(
                "the value {value} does not fit in {}",
                std::any::type_name::<B>()
            ),
        ),
    }
}

/// The text of a fixed-size text form. A fixed-size form is never too large, so the error arm is a defect of this
/// client.
pub(crate) fn text_of(text: Result<String, TextFormError>) -> String {
    match text {
        Ok(text) => text,
        Err(error) => defect("text form".to_owned(), error.to_string()),
    }
}

/// The code of the client for a core `InvalidCallCode`: the client lists the same codes as the core.
pub(crate) fn invalid_call_code_of_core(
    code: perennial_core::catalog::InvalidCallCode,
) -> crate::reasons::InvalidCallCode {
    crate::mirror::invalid_call_code_of_core(code)
}

/// The code of the client for a core `TransientCode`. The one code that the client does not list, of a full queue of
/// calls, has no producer here: no queue of the client holds a call. So the core that answers with it is a defect.
pub(crate) fn transient_code_of_core(
    code: perennial_core::catalog::TransientCode,
) -> crate::reasons::TransientCode {
    match crate::mirror::transient_code_of_core(code) {
        Some(listed) => listed,
        None => defect(
            "refusal of the core".to_owned(),
            format!("the core gave the code {code:?}, which no call of the Rust client can give"),
        ),
    }
}

/// The call name of the client for a core call name.
pub(crate) fn call_name_of_core(call: perennial_core::operations::CallName) -> CallName {
    crate::mirror::call_name_of_core(call)
}

/// The built-in code of the client for a core code.
pub(crate) fn built_in_code_of_core(
    code: perennial_core::catalog::BuiltInCode,
) -> crate::definitions::BuiltInCode {
    crate::mirror::built_in_code_of_core(code)
}

/// `refused`, the refusal of a text that the user gave, in the code set `C` of the call that reads the text: a parse call
/// or `SchedulePattern::fire_times`.
///
/// These sets list no code for the size of a text. A text outside the bound of its kind is no text that Perennial wrote and
/// no pattern, so it is malformed. The detail of `refused` gives its size and the bound. Every other code that `C` does not
/// list is a defect.
pub(crate) fn refused_text<C>(refused: InvalidCall) -> InvalidCall<C>
where
    C: CodeSet + TryFrom<InvalidCallCode>,
{
    // One code is replaced; every other one, also a new one, stays.
    let code = match refused.code == InvalidCallCode::TextSizeOutOfRange {
        true => InvalidCallCode::TextFormMalformed,
        false => refused.code,
    };
    crate::refusal_map::narrowed_or_defect(InvalidCall { code, ..refused }.narrow::<C>())
}

/// The `InvalidCall` of a text that a parse call does not read, in the code set `C` of that call. `code` is the code of the
/// core for the text ([`refused_text`]).
pub(crate) fn refused_parse<C>(
    code: perennial_core::catalog::InvalidCallCode,
    detail: String,
) -> InvalidCall<C>
where
    C: CodeSet + TryFrom<InvalidCallCode>,
{
    refused_text(InvalidCall {
        code: invalid_call_code_of_core(code),
        field: "text".to_owned(),
        subject: ReasonSubject {
            call: CallName::Parse,
            target: None,
        },
        detail,
    })
}

/// The `InvalidCall` of a text form that a parse call does not read, in the code set `C` of that call.
pub(crate) fn invalid_parse_text<C>(error: &TextFormError) -> InvalidCall<C>
where
    C: CodeSet + TryFrom<InvalidCallCode>,
{
    refused_parse(error.invalid_call_code(), error.to_string())
}

/// The defect of a core defect payload. A payload of another kind goes on as it is.
fn defect_of(payload: Box<dyn std::any::Any + Send>) -> Box<dyn std::any::Any + Send> {
    match payload.downcast::<perennial_core::refusal::PerennialDefect>() {
        Ok(core) => Box::new(PerennialDefect {
            subject: core.subject.text(),
            cause: core.cause.text(),
        }),
        Err(other) => other,
    }
}

/// A future whose type is erased: a boxed `Send` future. Its own type names no inner type, so the compiler proves
/// `Send` for a task body that awaits it in one step, however deep the calls of the body are.
pub(crate) type ErasedFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A future that turns the core defect panic of its inner future into the defect panic.
pub(crate) struct CoreDefectsAsDefects<'a, T> {
    inner: ErasedFuture<'a, T>,
}

impl<T> Future for CoreDefectsAsDefects<'_, T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        match catch_unwind(AssertUnwindSafe(|| self.inner.as_mut().poll(cx))) {
            Ok(poll) => poll,
            Err(payload) => std::panic::resume_unwind(defect_of(payload)),
        }
    }
}

/// Runs `future` so that a core defect panic leaves it as a defect panic. The type of `future` is erased here: this
/// is the one place where the call future of the crate becomes a boxed `Send` future.
pub(crate) fn with_defects<'a, F>(future: F) -> CoreDefectsAsDefects<'a, F::Output>
where
    F: Future + Send + 'a,
{
    CoreDefectsAsDefects {
        inner: Box::pin(future),
    }
}

/// Runs `body` so that a core defect panic leaves it as a defect panic.
pub(crate) fn with_defects_sync<R>(body: impl FnOnce() -> R) -> R {
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(value) => value,
        Err(payload) => std::panic::resume_unwind(defect_of(payload)),
    }
}

/// The text of a defect subject, for a message.
pub(crate) fn subject_text(subject: &DefectSubject) -> String {
    subject.text()
}

/// The client core, with the form of the calls that go through it.
#[derive(Clone)]
pub(crate) struct Link {
    core: CoreOwner,
    form: CallForm,
    /// The bound of the calls of this link: the `give_up_after` of the app, or the bound of its own.
    give_up: CallGiveUp,
}

/// What owns the client core of a link: the client itself, or the test runtime that made it.
#[derive(Clone)]
pub(crate) enum CoreOwner {
    Own(Arc<ClientCore>),
    Runtime(Arc<perennial_core::testing::TestRuntime>),
    /// One recorded reply of the core, which every call of the link reads. There is no core.
    #[cfg(test)]
    Recorded(Arc<perennial_core::operations::wire::WireReply>),
}

impl CoreOwner {
    fn core(&self) -> &ClientCore {
        match self {
            CoreOwner::Own(core) => core,
            CoreOwner::Runtime(runtime) => runtime.app(),
            #[cfg(test)]
            CoreOwner::Recorded(_) => panic!("a recorded reply has no core"),
        }
    }

    fn core_arc(&self) -> Arc<ClientCore> {
        match self {
            CoreOwner::Own(core) => Arc::clone(core),
            CoreOwner::Runtime(runtime) => runtime.app_arc(),
            #[cfg(test)]
            CoreOwner::Recorded(_) => panic!("a recorded reply has no core"),
        }
    }
}

impl std::fmt::Debug for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Link")
    }
}

impl Link {
    pub(crate) fn new(core: Arc<ClientCore>, form: CallForm) -> Link {
        Link {
            core: CoreOwner::Own(core),
            form,
            give_up: CallGiveUp::AppDefault,
        }
    }

    pub(crate) fn of_runtime(
        runtime: Arc<perennial_core::testing::TestRuntime>,
        form: CallForm,
    ) -> Link {
        Link {
            core: CoreOwner::Runtime(runtime),
            form,
            give_up: CallGiveUp::AppDefault,
        }
    }

    /// The link whose calls all read `reply`.
    #[cfg(test)]
    pub(crate) fn recorded(reply: perennial_core::operations::wire::WireReply) -> Link {
        Link {
            core: CoreOwner::Recorded(Arc::new(reply)),
            form: CallForm::Async,
            give_up: CallGiveUp::AppDefault,
        }
    }

    /// What a call reads from the recorded reply of this link; `None` for a link with a core.
    #[cfg(test)]
    fn recorded_answer<A: perennial_core::operations::wire::ReadWire>(
        &self,
    ) -> Option<Result<A, CoreRefusal>> {
        match &self.core {
            CoreOwner::Recorded(reply) => Some(with_defects_sync(|| {
                perennial_core::operations::wire::read_reply(reply.as_ref().clone())
            })),
            CoreOwner::Own(_) | CoreOwner::Runtime(_) => None,
        }
    }

    /// The same link with `bound` as the `give_up_after` of every call. It shares the core.
    pub(crate) fn with_give_up_after(&self, bound: GiveUpAfter) -> Link {
        Link {
            give_up: CallGiveUp::Own(bound),
            ..self.clone()
        }
    }

    pub(crate) fn core(&self) -> &ClientCore {
        self.core.core()
    }

    pub(crate) fn core_arc(&self) -> Arc<ClientCore> {
        self.core.core_arc()
    }

    pub(crate) fn form(&self) -> CallForm {
        self.form
    }

    /// Runs the operation `O` of `request`. The refusal is the core refusal of the call.
    pub(crate) async fn run<O: WireOperation>(
        &self,
        request: O::Request,
    ) -> Result<O::Answer, CoreRefusal> {
        #[cfg(test)]
        if let Some(recorded) = self.recorded_answer::<O::Answer>() {
            return recorded;
        }
        with_defects(
            self.core()
                .run_request::<O>(request, self.form, self.give_up),
        )
        .await
    }

    /// Runs the operation `O` of `request`, which reads or runs the code of the app. The refusal is the core refusal of
    /// the call.
    pub(crate) async fn run_app_code<O: perennial_core::client::AppCodeOperation>(
        &self,
        request: O::Request,
    ) -> Result<O::Answer, CoreRefusal> {
        #[cfg(test)]
        if let Some(recorded) = self.recorded_answer::<O::Answer>() {
            return recorded;
        }
        with_defects(
            self.core()
                .run_app_code_request::<O>(request, self.form, self.give_up),
        )
        .await
    }

    /// Makes the transaction `caller` able only to roll back, because the client refused `call` itself: the core never
    /// saw the call. A refusal of the core does the same.
    pub(crate) async fn end_call_refused_by_client<
        T: perennial_core::operations::caller::CallerTransaction,
    >(
        &self,
        call: CallName,
        caller: &mut T,
    ) {
        let Some(core_call) = crate::mirror::call_name_to_core(call) else {
            defect(
                format!("{call:?}"),
                "the core has no name for this call of a caller transaction".to_owned(),
            )
        };
        with_defects(self.core().end_call_refused_by_client(core_call, caller)).await;
    }

    /// Builds the caller-transaction operation `O` from its request and runs it on `caller`.
    pub(crate) async fn run_caller<
        O: perennial_core::operations::wire::operation::WireCallerOperation,
        T: perennial_core::operations::caller::CallerTransaction,
    >(
        &self,
        request: O::Request,
        caller: &mut T,
    ) -> Result<O::Answer, CoreRefusal>
    where
        O::Answer: Sync,
    {
        #[cfg(test)]
        if let Some(recorded) = self.recorded_answer::<O::Answer>() {
            return recorded;
        }
        with_defects(async {
            self.core()
                .run_caller_request::<O, T>(request, caller, self.form)
                .await
        })
        .await
    }
}

/// The attempt handle of a body, held by its `Attempt`.
#[derive(Clone)]
pub(crate) struct HeldAttempt(pub(crate) perennial_core::client::AttemptHandle);

impl std::fmt::Debug for HeldAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeldAttempt")
    }
}

impl HeldAttempt {
    pub(crate) async fn run_own<O: perennial_core::operations::AttemptOwnOperation>(
        &self,
        op: O,
    ) -> Result<O::Answer, CoreRefusal> {
        with_defects(self.0.run(op)).await
    }

    pub(crate) async fn run_app<
        O: perennial_core::operations::wire::operation::AttemptAppOperation,
    >(
        &self,
        request: O::Request,
    ) -> Result<O::Answer, CoreRefusal> {
        with_defects(self.0.run_app::<O>(request)).await
    }
}

/// Runs an operation reachable from both `Client` and `NoWaitApp`.
#[derive(Clone)]
pub struct CallRunner(CallRunnerInner);

impl std::fmt::Debug for CallRunner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CallRunner")
    }
}

#[derive(Clone)]
enum CallRunnerInner {
    Client(Link),
    Attempt(HeldAttempt),
}

impl CallRunner {
    pub(crate) fn client(link: Link) -> Self {
        Self(CallRunnerInner::Client(link))
    }

    pub(crate) fn attempt(attempt: HeldAttempt) -> Self {
        Self(CallRunnerInner::Attempt(attempt))
    }

    pub(crate) async fn run<O: perennial_core::operations::wire::operation::AttemptAppOperation>(
        &self,
        request: O::Request,
    ) -> Result<O::Answer, CoreRefusal> {
        match &self.0 {
            CallRunnerInner::Client(link) => link.run::<O>(request).await,
            CallRunnerInner::Attempt(attempt) => attempt.run_app::<O>(request).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn narrowed_keeps_a_value_that_fits() {
        let narrow: u8 = narrowed("count", 200_u32);
        assert_eq!(narrow, 200);
    }

    #[test]
    fn narrowed_is_a_defect_for_a_value_that_does_not_fit() {
        let caught = catch_unwind(|| narrowed::<u32, u8>("count", 300));
        let payload = caught.expect_err("a defect");
        let defect = payload
            .downcast::<PerennialDefect>()
            .expect("the payload is a PerennialDefect");
        assert_eq!(defect.subject, "count");
        assert!(defect.cause.contains("300"));
    }

    #[test]
    fn a_defect_has_the_subject_and_the_cause_it_was_given() {
        let caught = catch_unwind(|| defect("link".to_owned(), "cause".to_owned()));
        let defect = caught
            .expect_err("a panic")
            .downcast::<PerennialDefect>()
            .expect("a PerennialDefect");
        assert_eq!(
            (defect.subject.as_str(), defect.cause.as_str()),
            ("link", "cause")
        );
    }

    #[test]
    fn a_text_that_does_not_parse_is_an_invalid_call_of_the_parse_call() {
        let refused = "not an id"
            .parse::<crate::TaskRunId>()
            .expect_err("refused");
        assert_eq!(refused.subject.call, CallName::Parse);
        assert_eq!(refused.field, "text");
    }
}
