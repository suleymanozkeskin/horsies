//! The link of the client to the core: the one place where a v9 call becomes a core operation and runs.
//!
//! A call builds its request type (`requests` modules), calls [`Link::run`], and maps the answer and the refusal to
//! its v9 types. A defect of the core is a panic whose payload is the core defect; [`Link`] turns it into the v9
//! [`HorsiesDefect`] at the edge of each call.

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use horsies_core::client::{CallForm, ClientCore};
use horsies_core::operations::wire::operation::WireOperation;
use horsies_core::refusal::{DefectSubject, Refusal as CoreRefusal};
use horsies_core::text_forms::TextFormError;

use crate::results::{CallName, HorsiesDefect, InvalidCall, RefusalSubject};

/// Panics with the v9 defect payload. A defect is a programmer defect or a failure that no catalog names; it is never
/// returned.
pub(crate) fn defect(subject: String, cause: String) -> ! {
    std::panic::panic_any(HorsiesDefect { subject, cause })
}

/// A fact that the core does not give yet: a defect that names the fact and the core package that adds it.
pub(crate) fn missing_core_fact<T>(subject: &str, fact: &str) -> T {
    defect(
        subject.to_owned(),
        format!("the core gives no {fact}; it comes with core follow-ups part 2"),
    )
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

/// The `InvalidCall` that a text that does not parse is refused with (the call `parse`).
pub(crate) fn invalid_text(error: &TextFormError) -> InvalidCall {
    InvalidCall {
        code: crate::mirror::invalid_call_code_of_core(error.invalid_call_code()),
        field: "text".to_owned(),
        subject: RefusalSubject {
            call: CallName::Parse,
            target: None,
        },
        detail: error.to_string(),
    }
}

/// The v9 defect of a core defect payload. A payload of another kind goes on as it is.
fn v9_defect_of(payload: Box<dyn std::any::Any + Send>) -> Box<dyn std::any::Any + Send> {
    match payload.downcast::<horsies_core::refusal::HorsiesDefect>() {
        Ok(core) => Box::new(HorsiesDefect {
            subject: core.subject.text(),
            cause: core.cause.text(),
        }),
        Err(other) => other,
    }
}

/// A future that turns the core defect panic of its inner future into the v9 defect panic.
struct DefectsAsV9<F> {
    inner: Pin<Box<F>>,
}

impl<F: Future> Future for DefectsAsV9<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        match catch_unwind(AssertUnwindSafe(|| self.inner.as_mut().poll(cx))) {
            Ok(poll) => poll,
            Err(payload) => std::panic::resume_unwind(v9_defect_of(payload)),
        }
    }
}

/// Runs `future` so that a core defect panic leaves it as a v9 defect panic.
pub(crate) fn with_v9_defects<F: Future>(future: F) -> impl Future<Output = F::Output> {
    DefectsAsV9 {
        inner: Box::pin(future),
    }
}

/// Runs `body` so that a core defect panic leaves it as a v9 defect panic.
pub(crate) fn with_v9_defects_sync<R>(body: impl FnOnce() -> R) -> R {
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(value) => value,
        Err(payload) => std::panic::resume_unwind(v9_defect_of(payload)),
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
}

/// What owns the client core of a link: the client itself, or the test runtime that made it.
#[derive(Clone)]
pub(crate) enum CoreOwner {
    Own(Arc<ClientCore>),
    Runtime(Arc<horsies_core::testing::TestRuntime>),
}

impl CoreOwner {
    fn core(&self) -> &ClientCore {
        match self {
            CoreOwner::Own(core) => core,
            CoreOwner::Runtime(runtime) => runtime.app(),
        }
    }

    fn core_arc(&self) -> Arc<ClientCore> {
        match self {
            CoreOwner::Own(core) => Arc::clone(core),
            CoreOwner::Runtime(runtime) => runtime.app_arc(),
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
        }
    }

    pub(crate) fn of_runtime(
        runtime: Arc<horsies_core::testing::TestRuntime>,
        form: CallForm,
    ) -> Link {
        Link {
            core: CoreOwner::Runtime(runtime),
            form,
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

    /// Builds the operation `O` from its request and runs it. The refusal is the core refusal of the call.
    pub(crate) async fn run<O: WireOperation>(
        &self,
        request: O::Request,
    ) -> Result<O::Answer, CoreRefusal> {
        with_v9_defects(async {
            let operation = self.core().build::<O>(request, self.form).await?;
            self.core().run(operation, self.form).await
        })
        .await
    }

    /// Builds the caller-transaction operation `O` from its request and runs it on `caller`.
    pub(crate) async fn run_caller<
        O: horsies_core::operations::wire::operation::WireCallerOperation,
        T: horsies_core::operations::caller::CallerTransaction,
    >(
        &self,
        request: O::Request,
        caller: &mut T,
    ) -> Result<O::Answer, CoreRefusal> {
        with_v9_defects(async {
            let operation = self.core().build_caller::<O>(request, self.form).await?;
            self.core().run_caller(operation, caller, self.form).await
        })
        .await
    }
}

/// The attempt handle of a body, held by its `Attempt`.
#[derive(Clone)]
pub(crate) struct HeldAttempt(pub(crate) horsies_core::client::AttemptHandle);

impl std::fmt::Debug for HeldAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeldAttempt")
    }
}

impl HeldAttempt {
    pub(crate) async fn run_own<O: horsies_core::operations::AttemptOwnOperation>(
        &self,
        op: O,
    ) -> Result<O::Answer, CoreRefusal> {
        with_v9_defects(self.0.run(op)).await
    }

    pub(crate) async fn run_app<
        O: horsies_core::operations::wire::operation::AttemptAppOperation,
    >(
        &self,
        request: O::Request,
    ) -> Result<O::Answer, CoreRefusal> {
        with_v9_defects(self.0.run_app::<O>(request)).await
    }
}

/// Runs an operation reachable from both `Client` and `NoWaitApp`.
#[derive(Clone)]
pub struct CallRunner(CallRunnerInner);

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

    pub(crate) async fn run<O: horsies_core::operations::wire::operation::AttemptAppOperation>(
        &self,
        request: O::Request,
    ) -> Result<O::Answer, CoreRefusal> {
        match &self.0 {
            CallRunnerInner::Client(link) => link.run::<O>(request).await,
            CallRunnerInner::Attempt(attempt) => attempt.run_app::<O>(request).await,
        }
    }
}
