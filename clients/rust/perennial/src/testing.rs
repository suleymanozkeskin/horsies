//! The test runtime: the real engine on a real PostgreSQL test database, in this process. It fakes only the clock
//! (every statement reads time through the database's `perennial_now()`, which the test moves) and the faults that a
//! test injects (a crash point, a lost reply).

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use perennial_core::testing::{AttemptView, StandInFailure, StandInResult};

use crate::blocking_forms;
use crate::client::{CallerTransaction, Client, SecretUrl};
use crate::code_sets::*;
use crate::context::{Attempt, AttemptStop, DatabaseStepStop};
use crate::definitions::{
    BlockingDatabaseStepTask, BlockingTask, BuiltInCode, DatabaseStepTask, Definitions,
    PerennialError, Task,
};
use crate::json_values::{json_bytes_of, value_of_json};
use crate::reasons::*;
use crate::refusal_map::refusal_of;
use crate::runs::Timestamp;

/// The `give_up_after` of a test runtime that does not set one.
const DEFAULT_GIVE_UP_AFTER: Duration = Duration::from_secs(5);

/// The bound of `length`. A length with a part below a microsecond, or above `u64::MAX` microseconds, is a defect.
fn give_up_after_of(length: Duration, subject: &str) -> perennial_core::client::GiveUpAfter {
    match perennial_core::client::GiveUpAfter::new(length) {
        Ok(bound) => bound,
        Err(refused) => crate::link::defect(
            subject.to_owned(),
            format!("the bound {length:?} is no give_up_after: {refused}"),
        ),
    }
}

/// Where the next pass of the engine dies, as a process crash would.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CrashPoint {
    /// Right after a call that makes a run commits (`send`, `send_batch`, `start`, `start_batch`, `signal_or_start`,
    /// `rerun`).
    AfterSendCommit,
    AfterClaimCommit,
    AfterBeginCommit,
    /// The body of an attempt runs to its end, then its child process dies: the attempt is lost, and its effects stay.
    ChildProcessDiesInBody,
    BeforeEndCommit,
    AfterEndCommit,
    AfterWakeUpClaimCommit,
    AfterWakeUpBeginCommit,
    /// The child process of a wake-up dies before the wake-up commits its end: it counts as a crash of the run, up to the
    /// crash limit, and the worker lives on.
    ChildProcessDiesInWakeUp,
    BeforeWakeUpSliceCommit,
    AfterWakeUpSliceCommit,
    /// After the step frontier of a workflow run commits.
    AfterFrontierCommit,
    /// After a call of a durable body on another run (a send, a start, a signal, a command, a read) commits with its
    /// record.
    AfterRecordedCallCommit,
    BeforeDatabaseStepCommit,
    /// After a durable run moved to its next segment (`ctx.new_segment`).
    AfterSegmentCommit,
    AfterQuarantineCommit,
    /// After a run's end commits and before the local notice.
    AfterRunEndBeforeNotice,
}

/// The settings of a test runtime: the test database, and the values that a test may change. Defaults: a wake-up
/// crash limit of 3 (a test value, not a production default); `give_up_after` 5 s.
#[derive(Debug, Clone)]
pub struct TestSettings {
    database_url: SecretUrl,
    wake_up_crash_limit: u32,
    give_up_after: perennial_core::client::GiveUpAfter,
}

impl TestSettings {
    /// `database_url`: a test database. A database that holds a production schema is refused
    /// (`TestDatabaseIsProduction`), and so is a test database that another live runtime holds (`TestDatabaseInUse`):
    /// run parallel tests on separate test databases.
    pub fn new(database_url: impl Into<String>) -> TestSettings {
        TestSettings {
            database_url: SecretUrl::new(database_url),
            wake_up_crash_limit: perennial_core::testing::DEFAULT_WAKE_UP_CRASH_LIMIT,
            give_up_after: give_up_after_of(DEFAULT_GIVE_UP_AFTER, "TestSettings::new"),
        }
    }
    /// 1 to 1,000. A value outside the range is refused by `TestRuntime::run` (`CountOutOfRange`).
    pub fn wake_up_crash_limit(mut self, limit: u32) -> TestSettings {
        self.wake_up_crash_limit = limit;
        self
    }
    /// The bound that a call of the test runtime's client repairs a lost reply within. A bound of 0 is one try, as
    /// in every client. A bound with a part below a microsecond, or above `u64::MAX` microseconds, is a defect (a
    /// panic with `PerennialDefect`).
    pub fn give_up_after(mut self, bound: Duration) -> TestSettings {
        self.give_up_after = give_up_after_of(bound, "TestSettings::give_up_after");
        self
    }
}

/// The database clock of a test runtime.
pub struct TestClock {
    runtime: Arc<perennial_core::testing::TestRuntime>,
}

impl std::fmt::Debug for TestClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TestClock")
    }
}

impl TestClock {
    /// Moves the clock forward by `by` (above 0); answers the new time. Timers that are due now fire at the next `run_next`.
    pub async fn advance(&self, by: Duration) -> Result<Timestamp, ClockAdvanceReason> {
        let answer = crate::link::with_defects(self.runtime.clock().advance(by)).await;
        answer.map_err(|error| {
            crate::link::with_defects_sync(|| {
                refusal_of(perennial_core::testing::refusal::clock_refusal(error))
            })
        })
    }
    pub async fn now(&self) -> Result<Timestamp, ClockNowReason> {
        let answer = crate::link::with_defects(self.runtime.clock().now()).await;
        answer.map_err(|error| {
            crate::link::with_defects_sync(|| {
                refusal_of(perennial_core::testing::refusal::clock_refusal(error))
            })
        })
    }
}

/// The answer of `run_next`: one due item ran, or nothing was due.
// V9 answered a `bool`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[must_use = "a call of run_next answers ItemRan or NothingDue"]
pub enum NextItem {
    ItemRan,
    NothingDue,
}

/// A test runtime. It exists only inside [`TestRuntime::run`], which makes a fresh Perennial schema, registers the
/// definitions, runs the test body, and drops the schema after the body ends (also after an early `?`).
///
/// It starts no child process: a real crash, a kill at a timeout and a thread seat need a running worker.
// The scope form; there is no close on drop (a drop cannot wait for I/O).
pub struct TestRuntime {
    app: Client,
    clock: TestClock,
    runtime: Arc<perennial_core::testing::TestRuntime>,
    specs: Arc<crate::registry::CallSpecs>,
}

impl std::fmt::Debug for TestRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TestRuntime")
    }
}

impl TestRuntime {
    /// Runs `body` with a fresh test runtime and closes it after the body ends. The answer is the body's answer. A
    /// runtime that cannot be made gives `Err(TestRuntimeReason.into())`, and the body does not run. A close that
    /// fails after a body that worked gives `Err(TestRuntimeReason.into())`; after a body that failed, the body's
    /// failure is the answer and the close failure is written to the test's standard error with its subject and
    /// cause (the test database is disposable).
    ///
    /// A fault that the body armed (`crash_at`, `lose_next_reply`, `lose_reply_until_give_up`) and that never happened
    /// is a defect after a body that worked: the panic names each fault. An armed crash point that another armed crash
    /// point replaced did not happen. After a body that failed, the faults are one line on standard error.
    ///
    /// A body that panics does not close the runtime: its schema stays in the test database. A client that the body
    /// keeps (a clone of `app()`) past the end of the body is a defect at the close.
    pub async fn run<T, E, F>(
        definitions: Definitions,
        settings: TestSettings,
        body: F,
    ) -> Result<T, E>
    where
        F: AsyncFnOnce(&TestRuntime) -> Result<T, E>,
        E: From<TestRuntimeReason>,
    {
        let runtime = TestRuntime::open(definitions, settings)
            .await
            .map_err(E::from)?;
        let answer = body(&runtime).await;
        let faults_not_met = runtime.runtime.faults_not_met();
        let closed = runtime.close().await;
        match (&answer, faults_not_met) {
            (_, None) => {}
            (Ok(_), Some(faults)) => {
                crate::link::defect("TestRuntime::run".to_owned(), faults.to_string())
            }
            (Err(_), Some(faults)) => eprintln!("Perennial test runtime: {faults}"),
        }
        match (answer, closed) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(_), Err(reason)) => Err(E::from(reason)),
            (Err(failure), Ok(())) => Err(failure),
            (Err(failure), Err(reason)) => {
                eprintln!(
                    "Perennial test runtime: the close failed after the body failed: {reason:?}"
                );
                Err(failure)
            }
        }
    }

    /// Makes the schema, registers the definitions and starts the in-process worker.
    async fn open(
        definitions: Definitions,
        settings: TestSettings,
    ) -> Result<TestRuntime, TestRuntimeReason> {
        let compiled = crate::compile::compile(
            definitions.registry(),
            None,
            None,
            crate::compile::PanicStrategy::of_this_build(),
        );
        if !compiled.refusals.is_empty() {
            return Err(TestRuntimeReason::InvalidConfig(
                crate::checks::invalid_config_of(
                    CallName::TestRuntime,
                    compiled
                        .refusals
                        .iter()
                        .map(crate::checks::config_problem_of)
                        .collect(),
                ),
            ));
        }
        let mut inputs = perennial_core::testing::TestRuntimeInputs::new(
            perennial_core::client::ClientFamily::Rust,
            compiled.definitions,
            compiled.parts,
        );
        inputs.host_problems = compiled.client_problems;
        inputs.blueprints = compiled.blueprints;
        inputs.body_scans = compiled.body_scans;
        inputs.record_unions = compiled.record_unions;
        let created = crate::link::with_defects(
            perennial_core::testing::TestRuntime::create(inputs, settings.database_url.expose())
                .wake_up_crash_limit(settings.wake_up_crash_limit)
                .into_future(),
        )
        .await;
        let runtime = match created {
            Ok(runtime) => Arc::new(runtime),
            Err(error) => return Err(creation_reason(error)),
        };
        let link = crate::link::Link::of_runtime(
            Arc::clone(&runtime),
            perennial_core::client::CallForm::Async,
        )
        .with_give_up_after(settings.give_up_after);
        let registry = Arc::new(definitions.into_registry());
        let specs = registry.call_specs(crate::compile::stored_value_limit_of(&registry.cluster));
        let app = Client::over_test_runtime(link, registry, Arc::clone(&specs));
        Ok(TestRuntime {
            app,
            clock: TestClock {
                runtime: Arc::clone(&runtime),
            },
            runtime,
            specs,
        })
    }

    /// Closes the runtime and drops its schema.
    async fn close(self) -> Result<(), TestRuntimeReason> {
        let TestRuntime {
            app,
            clock,
            runtime,
            specs: _,
        } = self;
        drop(app);
        drop(clock);
        let Ok(runtime) = Arc::try_unwrap(runtime) else {
            crate::link::defect(
                "TestRuntime::run".to_owned(),
                "the body kept a client of the runtime (a clone of `app()`) past its end; the runtime cannot close"
                    .to_owned(),
            )
        };
        crate::link::with_defects(runtime.close())
            .await
            .map_err(creation_reason)
    }

    pub fn app(&self) -> &Client {
        &self.app
    }
    pub fn clock(&self) -> &TestClock {
        &self.clock
    }
    /// The next engine pass that reaches `point` dies there; the runtime then recovers as a new worker would.
    pub fn crash_at(&self, point: CrashPoint) {
        self.runtime.crash_at(crash_point_to_core(point));
    }
    /// The next call of this name commits and then loses its reply; the call repeats it inside `give_up_after`. Each
    /// arm stands for one call: armed twice, the next two calls of this name lose a reply.
    /// `CallName::Serve`, `CallName::Parse` and `CallName::TestRuntime` have no reply to lose: naming one is a defect
    /// (a panic with `PerennialDefect`).
    pub fn lose_next_reply(&self, call: CallName) {
        let core_call = lost_reply_call_of(call);
        crate::link::with_defects_sync(|| self.runtime.lose_next_reply(core_call));
    }
    /// The next call of this name commits, and the reply of every try is lost until the bound of `give_up_after`
    /// passes: the app sees the `Maybe` answer (`LostReply`). `lose_next_reply` loses one reply, which the in-call
    /// repair repairs, so the app sees the success. The same `CallName` values are a defect as for `lose_next_reply`.
    pub fn lose_reply_until_give_up(&self, call: CallName) {
        let core_call = lost_reply_call_of(call);
        crate::link::with_defects_sync(|| self.runtime.lose_reply_until_give_up(core_call));
    }
    /// Runs due work until none is due; answers the number of items that ran. `max_items`: 1 to 1,000,000.
    pub async fn run_until_idle(&self, max_items: u32) -> Result<u32, RunUntilIdleReason> {
        use perennial_core::testing::{RUN_UNTIL_IDLE_ITEMS_MAXIMUM, RUN_UNTIL_IDLE_ITEMS_MINIMUM};
        if !(RUN_UNTIL_IDLE_ITEMS_MINIMUM..=RUN_UNTIL_IDLE_ITEMS_MAXIMUM).contains(&max_items) {
            return Err(RunUntilIdleReason::InvalidCall(InvalidCall {
                code: TestRunUntilIdleInvalid::CountOutOfRange,
                field: "max_items".to_owned(),
                subject: ReasonSubject {
                    call: CallName::TestRuntime,
                    target: None,
                },
                detail: format!(
                    "max_items {max_items} is outside {RUN_UNTIL_IDLE_ITEMS_MINIMUM} to {RUN_UNTIL_IDLE_ITEMS_MAXIMUM}"
                ),
            }));
        }
        let answer = crate::link::with_defects(self.runtime.run_until_idle(max_items)).await;
        answer.map_err(|error| {
            crate::link::with_defects_sync(|| {
                refusal_of(perennial_core::testing::refusal::run_until_idle_refusal(
                    error,
                ))
            })
        })
    }
    /// Runs one due item: an attempt, a wake-up, a timer or a schedule fire.
    pub async fn run_next(&self) -> Result<NextItem, TestServiceReason> {
        match crate::link::with_defects(self.runtime.step()).await {
            Ok(true) => Ok(NextItem::ItemRan),
            Ok(false) => Ok(NextItem::NothingDue),
            Err(failure) => Err(crate::link::with_defects_sync(|| {
                refusal_of(perennial_core::testing::refusal::step_refusal(failure))
            })),
        }
    }
    /// The runtime's worker dies, as a lost host would; recovery runs as it would for a dead worker.
    pub async fn lose_worker(&self) -> Result<(), TestServiceReason> {
        let answer = crate::link::with_defects(self.runtime.lose_worker()).await;
        answer.map_err(|error| {
            crate::link::with_defects_sync(|| {
                refusal_of(perennial_core::testing::refusal::lose_worker_refusal(error))
            })
        })
    }
    /// Runs `stand_in` in place of the body of async task `D` (a fake of an outside call, never of Perennial). A
    /// `stand_in` that panics ends its attempt with `UNHANDLED_EXCEPTION`, as a body that panics.
    pub fn with_body<D: Task, F, Fut>(&self, stand_in: F)
    where
        F: Fn(Attempt, D::Input) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<D::Output, AttemptStop<D::Error>>> + Send + 'static,
    {
        let stand_in = Arc::new(stand_in);
        let specs = Arc::clone(&self.specs);
        let body: perennial_core::testing::AsyncStandIn =
            Arc::new(move |handle, view: AttemptView| {
                let stand_in = Arc::clone(&stand_in);
                let specs = Arc::clone(&specs);
                Box::pin(async move {
                    let attempt = Attempt::of_stand_in(handle, &view, specs);
                    // As in a registered body, the caught part holds the read of the input and the encode of the output.
                    let body = async move {
                        match value_of_json::<D::Input>(&view.input) {
                            Ok(input) => stand_in_result_of(stand_in(attempt, input).await),
                            Err(cause) => unreadable_stand_in_input(&cause),
                        }
                    };
                    stand_in_end_of(crate::panics::caught_panic(body).await)
                })
            });
        self.register(self.runtime.with_body(D::NAME, body));
    }
    /// Runs `stand_in` in place of the body of blocking task `D`. A `stand_in` that panics ends its attempt with
    /// `UNHANDLED_EXCEPTION`, as a body that panics.
    pub fn with_blocking_body<D: BlockingTask, F>(&self, stand_in: F)
    where
        F: Fn(blocking_forms::Attempt, D::Input) -> Result<D::Output, AttemptStop<D::Error>>
            + Send
            + Sync
            + 'static,
    {
        let stand_in = Arc::new(stand_in);
        let specs = Arc::clone(&self.specs);
        let body: perennial_core::testing::BlockingStandIn =
            Arc::new(move |handle, view: AttemptView| {
                let attempt = blocking_forms::Attempt::of_current_scope(Attempt::of_stand_in(
                    handle,
                    &view,
                    Arc::clone(&specs),
                ));
                stand_in_end_of(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    || match value_of_json::<D::Input>(&view.input) {
                        Ok(input) => stand_in_result_of(stand_in(attempt, input)),
                        Err(cause) => unreadable_stand_in_input(&cause),
                    },
                )))
            });
        self.register(self.runtime.with_blocking_body(D::NAME, body));
    }
    /// Runs `stand_in` in place of the body of database step task `D`.
    pub fn with_database_step_body<D: DatabaseStepTask, F>(&self, stand_in: F)
    where
        F: for<'c> Fn(
                &'c mut CallerTransaction<'c>,
                D::Input,
            ) -> Pin<
                Box<dyn Future<Output = Result<D::Output, DatabaseStepStop<D::Error>>> + Send + 'c>,
            > + Send
            + Sync
            + 'static,
    {
        let body = Arc::new(crate::bodies::DatabaseStepStandInOf::<D, F>::new(
            Arc::clone(&self.specs),
            stand_in,
        ));
        self.register(self.runtime.with_database_step_body(D::NAME, body));
    }
    /// Runs `stand_in` in place of the body of blocking database step task `D`.
    pub fn with_blocking_database_step_body<D: BlockingDatabaseStepTask, F>(&self, stand_in: F)
    where
        F: Fn(
                &mut blocking_forms::CallerTransaction<'_>,
                D::Input,
            ) -> Result<D::Output, DatabaseStepStop<D::Error>>
            + Send
            + Sync
            + 'static,
    {
        let body = Arc::new(crate::bodies::BlockingDatabaseStepStandInOf::<D, F>::new(
            Arc::clone(&self.specs),
            stand_in,
        ));
        self.register(self.runtime.with_database_step_body(D::NAME, body));
    }

    /// A stand-in that the core refuses (the task is not queued here) is a defect of the test.
    fn register(&self, registered: Result<(), perennial_core::testing::StandInRefused>) {
        if let Err(refused) = registered {
            crate::link::defect("TestRuntime::with_body".to_owned(), refused.to_string());
        }
    }
}

/// The core call that a lost reply names. A name with no core member, or a name that has no reply to lose, is a defect.
fn lost_reply_call_of(call: CallName) -> perennial_core::operations::CallName {
    match crate::mirror::call_name_to_core(call) {
        Some(core_call) => core_call,
        None => crate::link::defect(
            "TestRuntime::lose_next_reply".to_owned(),
            format!("the call name {call:?} has no reply to lose"),
        ),
    }
}

/// The reasons of a failed `create` or `close` of the core's test runtime.
fn creation_reason(error: perennial_core::testing::TestRuntimeError) -> TestRuntimeReason {
    use perennial_core::testing::refusal::CreateRefusal;
    match crate::link::with_defects_sync(|| error.into_refusal()) {
        CreateRefusal::InvalidConfig(core) => {
            TestRuntimeReason::InvalidConfig(crate::checks::invalid_config_of(
                CallName::TestRuntime,
                core.problems
                    .problems()
                    .iter()
                    .map(crate::checks::config_problem_of)
                    .collect(),
            ))
        }
        CreateRefusal::Refused(refusal) => crate::link::with_defects_sync(|| refusal_of(refusal)),
    }
}

fn stand_in_failure(code: &str, message: String, data: Option<Vec<u8>>) -> StandInResult {
    StandInResult::Failed(StandInFailure {
        error_code: code.to_owned(),
        error_message: Some(message),
        error_data: data,
    })
}

fn unreadable_stand_in_input(cause: &str) -> StandInResult {
    stand_in_failure(
        "STORED_INPUT_UNREADABLE",
        format!("the stored input does not read as the input type: {cause}"),
        None,
    )
}

/// How a stand-in body ended, as the core's result form: its result, or the unhandled exception of its panic.
fn stand_in_end_of(ended: Result<StandInResult, Box<dyn std::any::Any + Send>>) -> StandInResult {
    match ended {
        Ok(result) => result,
        Err(payload) => stand_in_failure(
            BuiltInCode::UnhandledException.text(),
            crate::panics::payload_text(payload.as_ref()),
            None,
        ),
    }
}

/// The result of a stand-in body, as the core's result form. The mapping is the one of the registered bodies: a
/// declared error keeps its code and its data, a returned failed outcome ends with `FAILED_OUTCOME_RETURNED`.
fn stand_in_result_of<T: serde::Serialize, E: PerennialError>(
    result: Result<T, AttemptStop<E>>,
) -> StandInResult {
    // A panic of the encode, which runs the `Serialize` of the types of the app, is not a panic of the stand-in.
    match crate::panics::caught_encode(|| stand_in_encoded(result)) {
        Ok(ended) => ended,
        Err(text) => stand_in_failure(BuiltInCode::ResultEncodeRaised.text(), text, None),
    }
}

/// The encode of what a stand-in body returned, as the core's result form.
fn stand_in_encoded<T: serde::Serialize, E: PerennialError>(
    result: Result<T, AttemptStop<E>>,
) -> StandInResult {
    match result {
        Ok(output) => match json_bytes_of(&output) {
            Ok(bytes) => StandInResult::Completed(bytes),
            Err(cause) => stand_in_failure(
                "RETURN_VALUE_NOT_STORABLE",
                format!("the output does not encode as JSON: {cause}"),
                None,
            ),
        },
        Err(AttemptStop::Failed(error)) => match json_bytes_of(&error) {
            Ok(data) => stand_in_failure(
                error.code(),
                format!(
                    "the stand-in failed with the declared error {}",
                    error.code()
                ),
                Some(data),
            ),
            Err(cause) => stand_in_failure(
                "RETURN_VALUE_NOT_STORABLE",
                format!(
                    "the declared error {} does not encode: {cause}",
                    error.code()
                ),
                None,
            ),
        },
        Err(AttemptStop::CallFailed(failure)) => {
            let reason = match &failure {
                crate::context::AttemptCallFailure::Not { reason, .. }
                | crate::context::AttemptCallFailure::Maybe { reason, .. } => reason,
            };
            let cause = ReturnedOutcome::FailedOutcome(FailedOutcome {
                code: reason.code,
                detail: reason.detail.clone(),
            });
            let data = crate::error_codec::returned_outcome_envelope_bytes(&cause);
            stand_in_failure(
                BuiltInCode::FailedOutcomeReturned.text(),
                format!("the stand-in returned a failed outcome of one of its calls: {failure:?}"),
                Some(data),
            )
        }
        Err(AttemptStop::Stopped(_requested)) => StandInResult::StopRequested,
    }
}

fn crash_point_to_core(point: CrashPoint) -> perennial_core::testing::CrashPoint {
    use perennial_core::testing::CrashPoint as Core;
    match point {
        CrashPoint::AfterSendCommit => Core::AfterSendCommit,
        CrashPoint::AfterClaimCommit => Core::AfterClaimCommit,
        CrashPoint::AfterBeginCommit => Core::AfterBeginCommit,
        CrashPoint::ChildProcessDiesInBody => Core::ChildProcessDiesInBody,
        CrashPoint::BeforeEndCommit => Core::BeforeEndCommit,
        CrashPoint::AfterEndCommit => Core::AfterEndCommit,
        CrashPoint::AfterWakeUpClaimCommit => Core::AfterWakeUpClaimCommit,
        CrashPoint::AfterWakeUpBeginCommit => Core::AfterWakeUpBeginCommit,
        CrashPoint::ChildProcessDiesInWakeUp => Core::ChildProcessDiesInWakeUp,
        CrashPoint::BeforeWakeUpSliceCommit => Core::BeforeWakeUpSliceCommit,
        CrashPoint::AfterWakeUpSliceCommit => Core::AfterWakeUpSliceCommit,
        CrashPoint::AfterFrontierCommit => Core::AfterFrontierCommit,
        CrashPoint::AfterRecordedCallCommit => Core::AfterRecordedCallCommit,
        CrashPoint::BeforeDatabaseStepCommit => Core::BeforeDatabaseStepCommit,
        CrashPoint::AfterSegmentCommit => Core::AfterSegmentCommit,
        CrashPoint::AfterQuarantineCommit => Core::AfterQuarantineCommit,
        CrashPoint::AfterRunEndBeforeNotice => Core::AfterRunEndBeforeNotice,
    }
}

#[cfg(test)]
mod tests {
    //! Tests on a live test database (`PERENNIAL_TEST_DATABASE_URL`, a server of the test PostgreSQL). Each test makes
    //! its own database (`perennial_test_support::database::TestDatabase`) and drops it at the end.

    use std::sync::atomic::{AtomicU32, Ordering};

    use perennial_test_support::database::TestDatabase;

    use super::*;
    use crate::PerennialDefect;
    use crate::definitions::{Execution, NoError, TaskSpec};

    struct Echo;

    #[crate::task]
    impl Task for Echo {
        const NAME: &'static str = "echo";
        type Input = u32;
        type Output = u32;
        type Error = NoError;
        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Shared, Duration::from_secs(30))
        }
        async fn run(_attempt: Attempt, input: u32) -> Result<u32, AttemptStop<NoError>> {
            Ok(input)
        }
    }

    /// The failure type of a test body: its own failure, or the failure of the runtime.
    #[derive(Debug)]
    enum BodyFailure {
        Body(String),
        Runtime,
    }

    impl From<TestRuntimeReason> for BodyFailure {
        fn from(_reason: TestRuntimeReason) -> BodyFailure {
            BodyFailure::Runtime
        }
    }

    fn definitions() -> Definitions {
        Definitions::new().task::<Echo>()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stand_in_body_runs_a_sent_task_inside_the_scope() {
        let database = TestDatabase::create().await;
        let calls = std::sync::Arc::new(AtomicU32::new(0));
        let counted = std::sync::Arc::clone(&calls);
        let answer: Result<u32, TestRuntimeReason> = TestRuntime::run(
            definitions(),
            TestSettings::new(database.url().to_owned()),
            async |rt| {
                let counted = std::sync::Arc::clone(&counted);
                rt.with_body::<Echo, _, _>(move |attempt, input| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    async move {
                        // A progress write answers no outcome (the unit type): the body goes on to its own result.
                        attempt.output().write(b"progress").await;
                        Ok(input + 1)
                    }
                });
                let sent = match rt.app().send(Echo::call(1)).await {
                    crate::SendOutcome::Sent(sent) => sent,
                    other => panic!("the send commits: {other:?}"),
                };
                let items = rt.run_until_idle(100).await.expect("the engine goes idle");
                Ok(items)
            },
        )
        .await;
        assert!(answer.expect("the scope answers the body") >= 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stand_in_body_sees_that_the_test_runtime_ran_its_attempt_and_no_worker_number() {
        let database = TestDatabase::create().await;
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let recorded = std::sync::Arc::clone(&seen);
        let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
            definitions(),
            TestSettings::new(database.url().to_owned()),
            async |rt| {
                let recorded = std::sync::Arc::clone(&recorded);
                rt.with_body::<Echo, _, _>(move |attempt, input| {
                    let worker = format!("{:?}", attempt.worker());
                    if let Ok(mut seen) = recorded.lock() {
                        seen.push(worker);
                    }
                    async move { Ok(input) }
                });
                let _sent = rt.app().send(Echo::call(1)).await;
                rt.run_until_idle(100).await.expect("the engine goes idle");
                Ok(())
            },
        )
        .await;
        answer.expect("the scope answers the body");
        let seen = seen.lock().expect("the lock").clone();
        assert_eq!(seen, vec!["RanOnTestRuntime".to_owned()]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_lost_reply_of_a_send_still_commits_the_run() {
        let database = TestDatabase::create().await;
        let calls = std::sync::Arc::new(AtomicU32::new(0));
        let counted = std::sync::Arc::clone(&calls);
        let answered: Result<(), TestRuntimeReason> = TestRuntime::run(
            definitions(),
            TestSettings::new(database.url().to_owned()),
            async |rt| {
                let counted = std::sync::Arc::clone(&counted);
                rt.with_body::<Echo, _, _>(move |_attempt, input| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    async move { Ok(input) }
                });
                assert_eq!(rt.runtime.lost_reply_armed(), None);
                rt.lose_next_reply(CallName::Send);
                assert_eq!(
                    rt.runtime.lost_reply_armed(),
                    Some(perennial_core::operations::CallName::Send)
                );
                // The reply is lost after the commit: the call repeats the send inside `give_up_after`, so the answer is
                // the sent run.
                let answer = rt.app().send(Echo::call(7)).await;
                assert!(matches!(answer, crate::SendOutcome::Sent(_)), "{answer:?}");
                assert_eq!(
                    rt.runtime.lost_reply_armed(),
                    None,
                    "the next call of the name used the fault"
                );
                rt.run_until_idle(100).await.expect("the engine goes idle");
                Ok(())
            },
        )
        .await;
        answered.expect("the scope answers the body");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the committed run ran once"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_with_no_reply_to_lose_is_a_defect_for_both_forms() {
        let database = TestDatabase::create().await;
        let answered: Result<(), TestRuntimeReason> = TestRuntime::run(
            definitions(),
            TestSettings::new(database.url().to_owned()),
            async |rt| {
                for arm in [
                    TestRuntime::lose_next_reply as fn(&TestRuntime, CallName),
                    TestRuntime::lose_reply_until_give_up,
                ] {
                    let armed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        arm(rt, CallName::Serve);
                    }));
                    let defect = armed
                        .expect_err("a defect")
                        .downcast::<PerennialDefect>()
                        .expect("a PerennialDefect");
                    assert!(!defect.cause.is_empty());
                }
                assert_eq!(rt.runtime.lost_reply_armed(), None);
                Ok(())
            },
        )
        .await;
        answered.expect("the scope answers the body");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reply_lost_until_give_up_answers_maybe_sent_and_the_run_exists_once() {
        let database = TestDatabase::create().await;
        let calls = std::sync::Arc::new(AtomicU32::new(0));
        let counted = std::sync::Arc::clone(&calls);
        let answered: Result<(), TestRuntimeReason> = TestRuntime::run(
            definitions(),
            TestSettings::new(database.url().to_owned()).give_up_after(Duration::from_millis(300)),
            async |rt| {
                let counted = std::sync::Arc::clone(&counted);
                rt.with_body::<Echo, _, _>(move |_attempt, input| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    async move { Ok(input) }
                });
                rt.lose_reply_until_give_up(CallName::Send);
                let answer = rt.app().send(Echo::call(7)).await;
                assert!(
                    matches!(answer, crate::SendOutcome::MaybeSent(_)),
                    "{answer:?}"
                );
                assert_eq!(
                    rt.runtime.lost_reply_armed(),
                    None,
                    "the arm ends with the call"
                );
                rt.run_until_idle(100).await.expect("the engine goes idle");
                Ok(())
            },
        )
        .await;
        answered.expect("the scope answers the body");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the committed run ran once"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_with_a_bound_of_its_own_gives_up_at_that_bound_not_at_the_bound_of_the_runtime()
     {
        let database = TestDatabase::create().await;
        let answered: Result<(), TestRuntimeReason> = TestRuntime::run(
            definitions(),
            TestSettings::new(database.url().to_owned()),
            async |rt| {
                rt.lose_reply_until_give_up(CallName::Send);
                let started = std::time::Instant::now();
                let shorter = rt
                    .app()
                    .with_give_up_after(Duration::from_millis(100))
                    .expect("a whole bound");
                let answer = shorter.send(Echo::call(7)).await;
                drop(shorter);
                assert!(
                    matches!(answer, crate::SendOutcome::MaybeSent(_)),
                    "{answer:?}"
                );
                assert!(
                    started.elapsed() < Duration::from_secs(4),
                    "the call gave up at its own bound of 100 ms, not at the 5 s of the runtime"
                );
                Ok(())
            },
        )
        .await;
        answered.expect("the scope answers the body");
    }

    #[test]
    fn a_give_up_after_with_a_part_below_a_microsecond_is_a_defect() {
        let caught = std::panic::catch_unwind(|| {
            let _ =
                TestSettings::new("postgres://unused").give_up_after(Duration::from_nanos(1_500));
        });
        let defect = caught
            .expect_err("a defect")
            .downcast::<PerennialDefect>()
            .expect("a PerennialDefect");
        assert!(defect.cause.contains("microsecond"), "{}", defect.cause);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_clock_moves_and_run_until_idle_refuses_a_step_count_outside_its_range() {
        let database = TestDatabase::create().await;
        let answered: Result<(), TestRuntimeReason> = TestRuntime::run(
            definitions(),
            TestSettings::new(database.url().to_owned()),
            async |rt| {
                let before = rt.clock().now().await.expect("the clock reads");
                let after = rt
                    .clock()
                    .advance(Duration::from_secs(60))
                    .await
                    .expect("the clock moves");
                assert_eq!((after - before).num_seconds(), 60);
                let refused = rt.run_until_idle(0).await.expect_err("0 items is refused");
                assert!(
                    matches!(refused, RunUntilIdleReason::InvalidCall(_)),
                    "{refused:?}"
                );
                assert_eq!(rt.run_next().await.expect("an item"), NextItem::NothingDue);
                Ok(())
            },
        )
        .await;
        answered.expect("the scope answers the body");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_body_that_fails_gives_its_failure_and_the_scope_still_closes() {
        let database = TestDatabase::create().await;
        let answered: Result<(), BodyFailure> = TestRuntime::run(
            definitions(),
            TestSettings::new(database.url().to_owned()),
            async |_rt| Err(BodyFailure::Body("the body failed".to_owned())),
        )
        .await;
        assert!(matches!(answered, Err(BodyFailure::Body(text)) if text == "the body failed"));
        // The schema is gone: a second scope on the same database starts clean.
        let again: Result<(), TestRuntimeReason> = TestRuntime::run(
            definitions(),
            TestSettings::new(database.url().to_owned()),
            async |_rt| Ok(()),
        )
        .await;
        again.expect("a second scope opens on the same database");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn signal_or_start_takes_receiver_retention_from_core_answer() {
        use crate::context::{RunStop, WorkflowContext};
        use crate::definitions::{DurableFunction, DurableFunctionSpec, Once, Retention, Signal};
        use crate::outcomes::SignaledOrStarted;
        use perennial_core::operations::wire::families::sends::values::LocationRetentionWire;

        const SOS_PING: Signal<String, ()> = Signal::new("sos_ret_ping", 8);

        struct SosReceiver;

        #[crate::workflow]
        impl DurableFunction for SosReceiver {
            const NAME: &'static str = "testing_sos_receiver";
            const VERSION: u16 = 1;
            type Input = u32;
            type Output = u32;
            type Error = NoError;
            fn spec() -> DurableFunctionSpec<Self> {
                DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(120))
                    .signal(SOS_PING)
            }
            async fn run(_ctx: WorkflowContext, input: u32) -> Result<u32, RunStop<NoError>> {
                Ok(input)
            }
        }

        struct SosCaller;

        static SEEN: std::sync::OnceLock<(LocationRetentionWire, LocationRetentionWire)> =
            std::sync::OnceLock::new();

        #[crate::workflow]
        impl DurableFunction for SosCaller {
            const NAME: &'static str = "testing_sos_caller";
            const VERSION: u16 = 1;
            type Input = u32;
            type Output = u32;
            type Error = NoError;
            fn spec() -> DurableFunctionSpec<Self> {
                DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(120))
                    .other_target(SosReceiver::definition())
            }
            async fn run(ctx: WorkflowContext, input: u32) -> Result<u32, RunStop<NoError>> {
                let key = || Once::keep(format!("sos-ret-{input}"), Duration::from_secs(60));
                let first = ctx
                    .signal_or_start(
                        SosReceiver::call(input),
                        key(),
                        SOS_PING.with("a".to_owned()),
                    )
                    .await
                    .expect("first signal_or_start");
                let SignaledOrStarted::StartedWithSignal(started) = first else {
                    panic!("expected StartedWithSignal, got {first:?}");
                };
                let second = ctx
                    .signal_or_start(
                        SosReceiver::call(input).retention(Retention::forever()),
                        key(),
                        SOS_PING.with("b".to_owned()),
                    )
                    .await
                    .expect("second signal_or_start");
                let SignaledOrStarted::SignaledOpenRun(open) = second else {
                    panic!("expected SignaledOpenRun, got {second:?}");
                };
                let _ = SEEN.set((
                    started.sent.receiver_retention,
                    open.sent.receiver_retention,
                ));
                Ok(input)
            }
        }

        // Registers the `Forever` workflow retention class so the second call's explicit
        // `.retention(Retention::forever())` passes class lookup and reaches the open 30d run.
        struct SosForeverHolder;

        #[crate::workflow]
        impl DurableFunction for SosForeverHolder {
            const NAME: &'static str = "testing_sos_forever_holder";
            const VERSION: u16 = 1;
            type Input = u32;
            type Output = u32;
            type Error = NoError;
            fn spec() -> DurableFunctionSpec<Self> {
                DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(120))
                    .retention(Retention::forever())
            }
            async fn run(_ctx: WorkflowContext, input: u32) -> Result<u32, RunStop<NoError>> {
                Ok(input)
            }
        }

        let database = TestDatabase::create().await;
        let defs = Definitions::new()
            .durable_function::<SosReceiver>()
            .durable_function::<SosCaller>()
            .durable_function::<SosForeverHolder>()
            .default_retention(Retention::days(30));
        let answered: Result<(), TestRuntimeReason> = TestRuntime::run(
            defs,
            TestSettings::new(database.url().to_owned()),
            async |rt| {
                let started = match rt.app().start(SosCaller::call(1)).await {
                    crate::StartOutcome::Started(started) => started,
                    other => panic!("SosCaller start failed: {other:?}"),
                };
                rt.run_until_idle(100).await.expect("the engine goes idle");
                let state = rt.app().state(&started.run).await;
                assert!(SEEN.get().is_some(), "SosCaller state: {state:?}");
                Ok(())
            },
        )
        .await;
        answered.expect("the scope answers the body");
        let (started_ret, open_ret) = *SEEN.get().expect("caller recorded receiver retentions");
        let expected: LocationRetentionWire =
            crate::wire::retention_wire(CallName::SignalOrStart, Retention::days(30))
                .expect("30 days retention wire")
                .into();
        assert_eq!(
            started_ret, expected,
            "started receiver retention must come from core (30d)"
        );
        assert_eq!(
            open_ret, expected,
            "open receiver retention must come from core (30d), not call's Forever"
        );
    }
}

#[cfg(test)]
mod stand_in_mapping_tests {
    use super::*;
    use crate::definitions::NoError;
    use crate::outcomes::OutcomeKind;

    fn failure() -> crate::context::AttemptCallFailure {
        crate::context::AttemptCallFailure::Not {
            outcome: OutcomeKind::NotSent,
            reason: crate::context::ReasonFacts {
                code: ReasonCode::from(TransientCode::DatabaseUnreachable),
                retry: RetryCondition::AfterCallerTransactionRestart,
                subject: ReasonSubject {
                    call: CallName::Send,
                    target: None,
                },
                detail: Some("no route".to_owned()),
            },
        }
    }

    #[test]
    fn a_stand_in_that_returns_a_failed_outcome_ends_with_failed_outcome_returned() {
        match stand_in_result_of::<u32, NoError>(Err(AttemptStop::CallFailed(failure()))) {
            StandInResult::Failed(failed) => {
                assert_eq!(failed.error_code, "FAILED_OUTCOME_RETURNED");
            }
            other => panic!("not a failure: {other:?}"),
        }
    }

    #[test]
    fn a_stand_in_that_returns_its_stop_request_ends_as_a_registered_body_with_that_return() {
        let stop = crate::runs::StopRequested {
            cause: crate::runs::StopCause::TimeoutPassed,
            requested_at: "2026-12-17T10:00:00Z".parse().expect("an instant"),
        };
        assert_eq!(
            stand_in_result_of::<u32, NoError>(Err(AttemptStop::Stopped(stop))),
            StandInResult::StopRequested
        );
    }

    #[test]
    fn a_stand_in_output_that_does_not_encode_is_not_storable() {
        struct Unencodable;
        impl serde::Serialize for Unencodable {
            fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("never encodes"))
            }
        }
        match stand_in_result_of::<Unencodable, NoError>(Ok(Unencodable)) {
            StandInResult::Failed(failed) => {
                assert_eq!(failed.error_code, "RETURN_VALUE_NOT_STORABLE");
            }
            other => panic!("not a failure: {other:?}"),
        }
    }

    #[test]
    fn a_stand_in_output_that_encodes_is_its_json() {
        match stand_in_result_of::<u32, NoError>(Ok(5)) {
            StandInResult::Completed(bytes) => assert_eq!(bytes, b"5"),
            other => panic!("not completed: {other:?}"),
        }
    }
}
