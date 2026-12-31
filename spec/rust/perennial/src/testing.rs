//! The test runtime: the real engine on a real PostgreSQL test database, in this process. It fakes only the clock
//! (every statement reads time through the database's `perennial_now()`, which the test moves) and the faults that a
//! test injects (a crash point, a lost reply).

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::blocking_forms;
use crate::client::{CallerTransaction, Client};
use crate::code_sets::*;
use crate::context::{Attempt, AttemptStop, DatabaseStepStop};
use crate::definitions::{
    BlockingDatabaseStepTask, BlockingTask, DatabaseStepTask, Definitions, Task,
};
use crate::reasons::*;
use crate::runs::Timestamp;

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
    database_url: String,
}

impl TestSettings {
    /// `database_url`: a test database. A database that holds a production schema is refused
    /// (`TestDatabaseIsProduction`), and so is a test database that another live runtime holds (`TestDatabaseInUse`):
    /// run parallel tests on separate test databases.
    pub fn new(database_url: impl Into<String>) -> TestSettings {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000. A value outside the range is refused by `TestRuntime::run` (`CountOutOfRange`).
    pub fn wake_up_crash_limit(self, limit: u32) -> TestSettings {
        unimplemented!("API design crate")
    }
    /// The bound that a call of the test runtime's client repairs a lost reply within. A bound of 0 is one try, as in
    /// every client. A bound with a part below a microsecond, or above `u64::MAX` microseconds, is a defect (a panic
    /// with `PerennialDefect`).
    pub fn give_up_after(self, bound: Duration) -> TestSettings {
        unimplemented!("API design crate")
    }
}

/// The database clock of a test runtime.
#[derive(Debug)]
pub struct TestClock {
    runtime: (),
}

impl TestClock {
    /// Moves the clock forward by `by` (above 0); answers the new time. Timers that are due now fire at the next `run_next`.
    pub async fn advance(&self, by: Duration) -> Result<Timestamp, ClockAdvanceReason> {
        unimplemented!("API design crate")
    }
    pub async fn now(&self) -> Result<Timestamp, ClockNowReason> {
        unimplemented!("API design crate")
    }
}

/// The answer of `run_next`: one due item ran, or nothing was due.
// The answer is `ItemRan` or `NothingDue`, a named fact.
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
#[derive(Debug)]
pub struct TestRuntime {
    app: Client,
    clock: TestClock,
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
        unimplemented!("API design crate")
    }
    pub fn app(&self) -> &Client {
        &self.app
    }
    pub fn clock(&self) -> &TestClock {
        &self.clock
    }
    /// The next engine pass that reaches `point` dies there; the runtime then recovers as a new worker would.
    pub fn crash_at(&self, point: CrashPoint) {
        unimplemented!("API design crate")
    }
    /// The next call of this name commits and then loses its reply; the call repeats it inside `give_up_after`. Each
    /// arm stands for one call: armed twice, the next two calls of this name lose a reply.
    /// `CallName::Serve`, `CallName::Parse` and `CallName::TestRuntime` have no reply to lose: naming one is a defect
    /// (a panic with `PerennialDefect`).
    pub fn lose_next_reply(&self, call: CallName) {
        unimplemented!("API design crate")
    }
    /// The next call of this name commits, and the reply of every try is lost until the bound of `give_up_after`
    /// passes: the app sees the `Maybe` answer (`LostReply`). `lose_next_reply` loses one reply, which the in-call
    /// repair repairs, so the app sees the success. The same `CallName` values are a defect as for `lose_next_reply`.
    pub fn lose_reply_until_give_up(&self, call: CallName) {
        unimplemented!("API design crate")
    }
    /// Runs due work until none is due; answers the number of items that ran. `max_items`: 1 to 1,000,000.
    pub async fn run_until_idle(&self, max_items: u32) -> Result<u32, RunUntilIdleReason> {
        unimplemented!("API design crate")
    }
    /// Runs one due item: an attempt, a wake-up, a timer or a schedule fire.
    pub async fn run_next(&self) -> Result<NextItem, TestServiceReason> {
        unimplemented!("API design crate")
    }
    /// The runtime's worker dies, as a lost host would; recovery runs as it would for a dead worker.
    pub async fn lose_worker(&self) -> Result<(), TestServiceReason> {
        unimplemented!("API design crate")
    }
    /// Runs `stand_in` in place of the body of async task `D` (a fake of an outside call, never of Perennial). A
    /// `stand_in` that panics ends its attempt with `UNHANDLED_EXCEPTION`, as a body that panics.
    pub fn with_body<D: Task, F, Fut>(&self, stand_in: F)
    where
        F: Fn(Attempt, D::Input) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<D::Output, AttemptStop<D::Error>>> + Send + 'static,
    {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
    }
}
