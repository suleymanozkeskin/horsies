//! What code sees inside a worker: a task attempt and its no-wait app, the durable context, the stop of a durable
//! body, wait members and the answers of the waits, and end hook inputs. The blocking forms are in
//! [`crate::blocking`].

use std::fmt;

use horsies_core::host::{
    DurableHandle, DurableStepOutcome, OtherMembers, ReceivedSignal, WaitAllAnswer,
    WaitAllMemberAnswer, WaitFirstAnswer,
};
use horsies_core::operations::wire::context::request_members::{SignalArrivalWire, WaitMemberWire};
use horsies_core::values::ValueCodec as CoreValueCodec;
use std::marker::PhantomData;
use std::time::Duration;

use crate::code_sets::*;
use crate::definitions::{
    ChildCall, DatabaseStepCall, DurableFunction, EndHook, ErrorOfRun, HorsiesError,
    InlineStepCall, NoError, Once, Patch, PublishedValue, SignalCall, StartCall, StepCall,
    TaskCall, TimeBound, Value,
};
use crate::durable_calls::{self, DurableInner, StartCallRunTypes, SuspendMode};
use crate::outcomes::{
    BatchSendOutcome, BatchStartOutcome, CommandApplied, CommandOutcome, EndRequestAnswer,
    KeyedSendOutcome, KeyedSent, KeyedStartOutcome, KeyedStarted, MaybeBatchSent,
    MaybeBatchStarted, MaybeSent, MaybeSignaled, MaybeSignaledOrStarted, MaybeStarted,
    NoWaitRepeatable, NotCompleted, OutcomeKind, PublishedReadAnswer, ReplyNotComing,
    RequestEndOutcome, SendOutcome, Sent, SignalOrStartOutcome, SignalOutcome, Signaled,
    SignaledOrStarted, StartOutcome, Started, StepError, StepOutcome, VersionMoveOutcome,
    VersionMoveRecorded,
};
use crate::reasons::*;
use crate::registry::Bound;
use crate::run_ops::WorkflowOps as _;
use crate::runs::{
    AttemptWorker, ChangeToken, ChildOutcome, DurableRunRef, GraphRunRef, Origin, QuarantineId,
    RunEndKind, RunOutcome, RunRef, RunningSteps, Seen, StepEndKind, StopCause, StopRequested,
    TaskRunId, TaskRunRef, Timestamp, WorkerId, WorkflowRef, WorkflowRunFacts, WorkflowRunId,
};
use crate::sealed::Sealed;

// ---------------------------------------------------------------------------------------------------------------------
// Task attempts
// ---------------------------------------------------------------------------------------------------------------------

/// The task run that the progress writes of an attempt (`output.write`, `publish`, `read_published`) name.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ProgressRun {
    /// A task run, with the retention class of its claim.
    Claimed(horsies_core::operations::attempts::AttemptRun),
    /// An inline step: it has no live output and no published values, so a write is a recorded refusal.
    InlineStep,
    /// An attempt that no retention class belongs to: the attempt of a unit test of a body with no database
    /// (`TestRunPlace::NoDatabase`), or an attempt that has only its fence (`QueuedAttempt`: the run, the attempt number
    /// and the worker, and no class). A progress write of this attempt is a defect that names the missing fact. A body
    /// that the test runtime runs holds the class of its run (`TestRunPlace::OfRuntimeRun`).
    ClassNotGiven,
}

/// A progress write of an attempt that has no retention class (see `ProgressRun::ClassNotGiven`).
fn retention_class_not_given(call: &str) -> ! {
    crate::link::defect(
        call.to_owned(),
        "the body runs with no database, so its attempt has no task run that a progress write can name; run a body that \
         writes progress on a `TestRuntime`"
            .to_owned(),
    )
}

/// The live output of one attempt: an ordered history of byte chunks (at most 65,536 bytes per chunk). Chunk
/// numbers start again at 1 in every attempt. A write gives no outcome: horsies records a failed write (a lost claim,
/// the output bound, an inline step), and the attempt goes on.
///
/// Writes that run at once are stored one after the other, in the order in which they started. A write that the body
/// drops before it ends may be stored or not.
#[derive(Debug, Clone)]
pub struct OutputWriter {
    handle: crate::link::HeldAttempt,
    progress_run: ProgressRun,
    /// Held by the write that runs: the database numbers the chunks in the order in which it stores them.
    turn: std::sync::Arc<tokio::sync::Mutex<()>>,
}

impl OutputWriter {
    /// Writes one chunk (1 to 65,536 bytes; a chunk of another size is a defect of the body). A write that fails for
    /// another cause gives no outcome and the attempt goes on: horsies records the failure and answers success.
    pub async fn write(&self, chunk: &[u8]) {
        use horsies_core::operations::attempts::{OutputChunk, WriteOutput};

        let run = match self.progress_run {
            ProgressRun::Claimed(run) => run,
            // An inline step has no live output stream: the write is a recorded refusal (`InlineStepHasNoOutput`).
            ProgressRun::InlineStep => return,
            ProgressRun::ClassNotGiven => retention_class_not_given("OutputWriter::write"),
        };
        let chunk = match OutputChunk::new(chunk.to_vec()) {
            Ok(chunk) => chunk,
            Err(refused) => crate::link::defect(
                "OutputWriter::write".to_owned(),
                format!("the chunk is refused: {refused}"),
            ),
        };
        let _turn = self.turn.lock().await;
        match self.handle.run_own(WriteOutput { run, chunk }).await {
            Ok(()) => {}
            Err(refused) => crate::link::defect(
                "OutputWriter::write".to_owned(),
                format!("the core refused the write as an invalid call: {refused:?}"),
            ),
        }
    }
}

/// The calls of a task body that send, start, read or command other work. It has no wait: a body must not hold its
/// seat while another run needs one. `state` and `published` are one-shot reads. The outcomes are the ones of the
/// client with one more reason in each write: a call commits only while the attempt holds its claim, and after that it
/// gives `AttemptLostClaim`, and nothing was written. A command adds `CommandOnOwnRun` too.
#[derive(Debug, Clone)]
pub struct NoWaitApp {
    runner: crate::link::CallRunner,
    specs: std::sync::Arc<crate::registry::CallSpecs>,
}

impl NoWaitApp {
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> SendOutcome<TaskRunRef<In, T, E>, NoWaitSendReason> {
        crate::calls::send(&self.runner, &self.specs, call).await
    }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> KeyedSendOutcome<TaskRunRef<In, T, E>, NoWaitKeyedSendReason> {
        crate::calls::send_keyed(&self.runner, &self.specs, call, key).await
    }
    /// 1 to 1,000 unkeyed sends in one transaction.
    pub async fn send_batch<In: Value, T: Value, E: HorsiesError>(
        &self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> BatchSendOutcome<TaskRunRef<In, T, E>, NoWaitBatchSendReason> {
        crate::calls::send_batch(&self.runner, &self.specs, calls).await
    }
    /// 1 to 1,000 keyed sends in one transaction.
    pub async fn send_batch_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> BatchSendOutcome<
        TaskRunRef<In, T, E>,
        NoWaitKeyedBatchSendReason,
        LostReply<RepairBySameCall>,
    > {
        crate::calls::send_batch_keyed(&self.runner, &self.specs, items).await
    }
    pub async fn start<S: StartCall>(&self, call: S) -> StartOutcome<S::Run, NoWaitStartReason> {
        crate::calls::start(&self.runner, &self.specs, call).await
    }
    pub async fn start_keyed<S: StartCall>(
        &self,
        call: S,
        key: Once,
    ) -> KeyedStartOutcome<S::Run, NoWaitKeyedStartReason> {
        crate::calls::start_keyed(&self.runner, &self.specs, call, key).await
    }
    /// 1 to 1,000 unkeyed starts of one workflow in one transaction.
    pub async fn start_batch<S: StartCall>(
        &self,
        calls: Vec<S>,
    ) -> BatchStartOutcome<S::Run, NoWaitBatchStartReason> {
        crate::calls::start_batch(&self.runner, &self.specs, calls).await
    }
    /// 1 to 1,000 keyed starts of one workflow in one transaction.
    pub async fn start_batch_keyed<S: StartCall>(
        &self,
        items: Vec<(S, Once)>,
    ) -> BatchStartOutcome<S::Run, NoWaitKeyedBatchStartReason, LostReply<RepairBySameCall>> {
        crate::calls::start_batch_keyed(&self.runner, &self.specs, items).await
    }
    /// Sends a signal to an open workflow run. A signal with a reply type goes to a durable-function run only.
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> SignalOutcome<R, NoWaitSignalReason, LostReply<K>> {
        crate::calls::signal(&self.runner, run, signal).await
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction. The signal has a dedup
    /// key (`SIGNAL.with(payload).dedup_key(text)`), so the same call again is safe after a lost reply. A signal with no
    /// dedup key does not compile here.
    pub async fn signal_or_start<S: StartCall, P: Value, R: Send + 'static>(
        &self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, RepairBySameCall>,
    ) -> SignalOrStartOutcome<S::Run, R, NoWaitSignalOrStartReason> {
        crate::calls::signal_or_start(&self.runner, &self.specs, call, key, signal).await
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, ReadReason> {
        R::state(&self.runner, run).await
    }
    /// The ref of the form that a workflow run has, from its id alone (values left encoded).
    pub async fn workflow_run(
        &self,
        id: &WorkflowRunId,
    ) -> Result<crate::outcomes::EncodedWorkflowRunRef, WorkflowRunReadReason> {
        crate::reads::workflow_run(&self.runner, id).await
    }
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
        R::published(&self.runner, run, value).await
    }
    /// Repairs a lost reply: finds the first call, or makes the same request now with the same run id.
    pub async fn repeat<M: NoWaitRepeatable>(&self, maybe: M) -> M::NoWaitOutcome {
        crate::run_ops::RepeatOps::<M::NoWaitOutcome>::repeat_with(maybe, &self.runner).await
    }
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> CommandOutcome<R::NoWaitCancelReason> {
        R::cancel::<R::NoWaitCancelReason>(&self.runner, run, how, reason).await
    }
    pub async fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        crate::commands::pause_workflow(&self.runner, run.id(), run.named_workflow(), reason).await
    }
    pub async fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        crate::commands::resume_workflow(&self.runner, run.id(), run.named_workflow(), reason).await
    }
    pub async fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> CommandOutcome<NoWaitUnblockReason> {
        crate::commands::unblock_workflow(
            &self.runner,
            run.id(),
            run.named_workflow(),
            quarantine,
            reason,
        )
        .await
    }
    /// Ends the workflow run as failed (`FailedByRun`) and cancels its open steps.
    pub async fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        crate::commands::fail_workflow(
            &self.runner,
            run.id(),
            run.named_workflow(),
            running_steps,
            reason,
        )
        .await
    }
    /// Asks a durable-function run to end (`window` above 0).
    pub async fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> RequestEndOutcome<NoWaitRequestEndReason> {
        crate::commands::request_end(&self.runner, run.id(), run.named_workflow(), window, reason)
            .await
    }
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> VersionMoveOutcome<NoWaitVersionMoveReason> {
        crate::commands::move_to_version(
            &self.runner,
            run.id(),
            run.named_workflow(),
            version,
            reason,
        )
        .await
    }
}

/// The facts of an attempt that do not change.
#[derive(Debug)]
struct AttemptFacts {
    run: TaskRunId,
    number: u32,
    fencing_token: u64,
    operation_key: String,
    worker: AttemptWorker,
    origin: Origin,
    root_origin: Origin,
    progress_run: ProgressRun,
}

/// Where an attempt reads its stop request.
#[derive(Debug)]
enum StopSource {
    /// The stop signal of the run of the attempt. The attempt holds it, so the work that the body starts (a spawned
    /// task, a thread) reads the same stop request as the body.
    OfRun(horsies_core::host::RunCancelSignal),
    /// The attempt is of no run that a stop reaches: the stand-in of a queued task in the test runtime.
    NoStop,
}

impl StopSource {
    /// The stop signal of the run whose body runs on this task or thread. The stand-in of a task in an inline step runs
    /// in the scope of its step, so it sees the stop of the step.
    fn of_current_scope() -> StopSource {
        match horsies_core::host::run_cancel_signal() {
            Ok(signal) => StopSource::OfRun(signal),
            Err(horsies_core::host::RunSignalRefused::NotInARun) => StopSource::NoStop,
        }
    }
}

/// The run that the work of a body belongs to.
#[derive(Debug)]
enum WorkOwner {
    /// The run of the attempt. The attempt holds it, so a task that the body started can start work of the run too.
    OfRun(horsies_core::host::RunHandle),
    /// The body of a thread: its attempt has no `spawn`.
    NoRun,
}

impl WorkOwner {
    fn of_current_scope() -> WorkOwner {
        match horsies_core::host::current_run() {
            Ok(run) => WorkOwner::OfRun(run),
            Err(horsies_core::host::RunHandleRefused::NotInAnAsyncRun) => WorkOwner::NoRun,
        }
    }
}

/// Why [`Attempt::spawn`] started no work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SpawnRefused {
    /// The attempt has ended, and the work that its body left is being stopped.
    #[error("the attempt has ended; it takes no new work")]
    AttemptEnded,
    /// The attempt has `bound` pieces of work alive already. Wait for one of them.
    #[error("the attempt has {bound} pieces of work alive already")]
    TooMuchWork { bound: usize },
}

/// One attempt of a task run, as its `async fn` body sees it.
#[derive(Debug)]
pub struct Attempt {
    handle: crate::link::HeldAttempt,
    output: OutputWriter,
    app: NoWaitApp,
    facts: AttemptFacts,
    stop: StopSource,
    work: WorkOwner,
}

/// The origin of a task attempt, as the client names it.
fn attempt_origin_of(origin: &horsies_core::host::AttemptOrigin) -> Origin {
    use horsies_core::host::AttemptOrigin as Core;
    match origin {
        Core::SentByCaller => Origin::SentByCaller,
        Core::ScheduledFire {
            schedule,
            fire_time,
        } => Origin::ScheduledFire {
            schedule: schedule.clone(),
            fire_time: *fire_time,
        },
        Core::SentByRun { run, step } => Origin::SentByRun {
            run_id: crate::refusal_map::run_id_of(*run),
            step: step.and_then(|number| u32::try_from(number).ok()),
        },
        Core::RerunOf { source } => Origin::RerunOf {
            source: crate::refusal_map::run_id_of(*source),
        },
        Core::EndHookOf { run, step } => Origin::EndHookOf {
            run_id: match run {
                horsies_core::refusal::RunId::Workflow(id) => WorkflowRunId::of_core(*id),
                horsies_core::refusal::RunId::Task(id) => crate::link::defect(
                    "attempt origin".to_owned(),
                    format!("an end hook origin carried the task run id {id:?}"),
                ),
            },
            step: step.and_then(|number| u32::try_from(number).ok()),
        },
    }
}

/// The root origin of a task attempt. A root origin that is no longer stored is a defect.
fn root_origin_of(origin: &horsies_core::host::RootOrigin) -> Origin {
    match origin {
        horsies_core::host::RootOrigin::Known(known) => attempt_origin_of(known),
        horsies_core::host::RootOrigin::NoLongerStored => crate::link::defect(
            "attempt.root_origin".to_owned(),
            "core fact missing: this attempt names no root origin".to_owned(),
        ),
    }
}

/// The stop cause that the client names for the cancel cause of the core.
fn stop_cause_of_cancel(cause: horsies_core::host::CancelCause) -> StopCause {
    use horsies_core::host::CancelCause as Core;
    match cause {
        Core::Deadline => StopCause::TimeoutPassed,
        Core::Operator => StopCause::TaskRunCancel,
        Core::WorkflowEnding => StopCause::WorkflowRunEnding,
        Core::WorkflowStopSteps => StopCause::StoppedByWorkflowCode,
        Core::RunCancel => StopCause::TaskRunCancelByRun,
        Core::ClaimLost => StopCause::ClaimLost,
        Core::WakeUpTimeLimit => StopCause::WakeUpTimeLimit,
        Core::WorkerDraining => StopCause::WorkerDraining,
    }
}

impl Attempt {
    pub fn output(&self) -> &OutputWriter {
        &self.output
    }
    /// The same text in every attempt of this task run: the idempotency key of an outside system that compares keys
    /// for equality.
    pub fn operation_key(&self) -> &str {
        &self.facts.operation_key
    }
    /// A number that grows with every attempt. Give it only to a store that compares tokens and refuses an older one.
    pub fn fencing_token(&self) -> u64 {
        self.facts.fencing_token
    }
    pub fn app(&self) -> &NoWaitApp {
        &self.app
    }
    pub fn run_id(&self) -> &TaskRunId {
        &self.facts.run
    }
    /// 1-based attempt number.
    pub fn number(&self) -> u32 {
        self.facts.number
    }
    /// The worker that claimed this attempt, or `AttemptWorker::RanOnTestRuntime` when the test runtime ran it.
    pub fn worker(&self) -> &AttemptWorker {
        &self.facts.worker
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        &self.facts.origin
    }
    /// The origin of the root run of this run's tree (a rerun starts a new tree).
    pub fn root_origin(&self) -> &Origin {
        &self.facts.root_origin
    }
    /// The stop request that reached the attempt, or none. The work that the body starts (a spawned task, a thread)
    /// reads the same answer as the body.
    pub fn stop_request(&self) -> StopRequestAnswer {
        let request = match &self.stop {
            StopSource::OfRun(signal) => signal.stop_request(),
            StopSource::NoStop => horsies_core::host::RunStopRequest::NotInARun,
        };
        match request {
            horsies_core::host::RunStopRequest::Requested {
                cause,
                requested_at,
            } => StopRequestAnswer::StopRequested(StopRequested {
                cause: stop_cause_of_cancel(cause),
                requested_at,
            }),
            horsies_core::host::RunStopRequest::NotRequested
            | horsies_core::host::RunStopRequest::NotInARun => StopRequestAnswer::NoStopRequest,
        }
    }
    /// Publishes the latest value of a declared name. No outcome: horsies records a failed publish, and the attempt
    /// goes on. A value that does not encode, a value over the stored value limit, or a name that horsies refuses is a
    /// defect of the body.
    pub async fn publish<V: Value>(&self, value: PublishedValue<V>, current: V) {
        use horsies_core::operations::attempts::{
            PublishFromAttempt, PublishedBytes, PublishedValueName,
        };
        let run = match self.facts.progress_run {
            ProgressRun::Claimed(run) => run,
            // An inline step has no published values: the publish is a recorded refusal.
            ProgressRun::InlineStep => return,
            ProgressRun::ClassNotGiven => retention_class_not_given("Attempt::publish"),
        };
        let name = match PublishedValueName::new(value.name().to_owned()) {
            Ok(name) => name,
            Err(refused) => crate::link::defect(
                "Attempt::publish".to_owned(),
                format!("the value name is refused: {refused}"),
            ),
        };
        let encoded = match crate::json_values::json_bytes_of(&current) {
            Ok(encoded) => encoded,
            Err(cause) => crate::link::defect(
                "Attempt::publish".to_owned(),
                format!("the value does not encode: {cause}"),
            ),
        };
        let bytes = match PublishedBytes::new(encoded) {
            Ok(bytes) => bytes,
            Err(refused) => crate::link::defect(
                "Attempt::publish".to_owned(),
                format!("the value is over the protocol maximum: {refused}"),
            ),
        };
        match self
            .handle
            .run_own(PublishFromAttempt {
                run,
                name,
                value: bytes,
            })
            .await
        {
            Ok(()) => {}
            Err(refused) => crate::link::defect(
                "Attempt::publish".to_owned(),
                format!("the core refused the publish: {refused:?}"),
            ),
        }
    }
    /// The latest value that this task run published under this name (an earlier attempt, or this one).
    pub async fn read_published<V: Value>(
        &self,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, AttemptReadReason> {
        use horsies_core::operations::attempts::{
            PublishedRead, PublishedValueName, ReadPublishedFromAttempt,
        };
        let run = match self.facts.progress_run {
            ProgressRun::Claimed(run) => run,
            ProgressRun::InlineStep => return Ok(PublishedReadAnswer::NotPublishedYet),
            ProgressRun::ClassNotGiven => retention_class_not_given("Attempt::read_published"),
        };
        let name = match PublishedValueName::new(value.name().to_owned()) {
            Ok(name) => name,
            Err(refused) => crate::link::defect(
                "Attempt::read_published".to_owned(),
                format!("the value name is refused: {refused}"),
            ),
        };
        match self
            .handle
            .run_own(ReadPublishedFromAttempt { run, name })
            .await
        {
            Ok(PublishedRead::NotPublishedYet) => Ok(PublishedReadAnswer::NotPublishedYet),
            Ok(PublishedRead::Value(bytes)) => crate::reads::decoded(
                CallName::ReadPublished,
                RunId::Task(self.facts.run.clone()),
                bytes.as_bytes(),
            )
            .map(PublishedReadAnswer::Published),
            Err(refusal) => Err(crate::refusal_map::refusal_of(refusal)),
        }
    }
}

// The blocking attempt has no `spawn` and no `wait_stop_request`: the generator of the blocking forms copies the first
// block only.
impl Attempt {
    /// Waits until a stop request reaches the attempt, and gives it; at once when one reached it before. An attempt that
    /// no stop request reaches never ends this wait, so wait beside the work with `tokio::select!`. The end of the body
    /// follows [`Attempt::stop_request`]: return the request with `Err(requested.into())`.
    pub async fn wait_stop_request(&self) -> StopRequested {
        match &self.stop {
            StopSource::OfRun(signal) => {
                let requested = signal.wait_stop_request().await;
                StopRequested {
                    cause: stop_cause_of_cancel(requested.cause),
                    requested_at: requested.requested_at,
                }
            }
            StopSource::NoStop => std::future::pending().await,
        }
    }

    /// Starts `future` as work of this attempt, named `name` in the reports of the attempt, and gives its handle.
    ///
    /// The attempt ends only when its body returned and this work ended. After the return of the body the work has the
    /// cancel grace of the task; then it is dropped at its next `await`. A cancel and a timeout stop it with the body.
    /// Work that does not stop is reported by its name, and the child process is replaced. No later attempt, and no
    /// successor of the run, starts beside it.
    ///
    /// Work of plain `tokio::spawn` belongs to no attempt: horsies does not wait for it and does not stop it. The test
    /// runtime drops this work when the body returns.
    ///
    /// Refuses: [`SpawnRefused`]; nothing is started then.
    pub fn spawn<F>(
        &self,
        name: &str,
        future: F,
    ) -> Result<tokio::task::JoinHandle<F::Output>, SpawnRefused>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        use horsies_core::host::RunSpawnRefused;
        let run = match &self.work {
            WorkOwner::OfRun(run) => run,
            WorkOwner::NoRun => Self::spawn_without_run(),
        };
        run.spawn(name, future).map_err(|refused| match refused {
            RunSpawnRefused::NotInARun => Self::spawn_without_run(),
            RunSpawnRefused::RunEnded => SpawnRefused::AttemptEnded,
            RunSpawnRefused::TooMuchWork { bound } => SpawnRefused::TooMuchWork { bound },
        })
    }

    /// The attempt of an `async` body is made in the scope of its run, so a run always holds its work.
    fn spawn_without_run() -> ! {
        crate::link::defect(
            "Attempt::spawn".to_owned(),
            "no run holds the attempt of an async body".to_owned(),
        )
    }

    fn from_parts(
        handle: crate::link::HeldAttempt,
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        facts: AttemptFacts,
        stop: StopSource,
    ) -> Attempt {
        Attempt {
            output: OutputWriter {
                handle: handle.clone(),
                progress_run: facts.progress_run,
                turn: std::sync::Arc::default(),
            },
            app: NoWaitApp {
                runner: crate::link::CallRunner::attempt(handle.clone()),
                specs,
            },
            handle,
            facts,
            stop,
            work: WorkOwner::of_current_scope(),
        }
    }

    /// The facts of a run that the core gave as a task attempt (a claimed attempt, or the attempt of a test run).
    fn facts_of_task_attempt(attempt: &horsies_core::host::TaskAttempt) -> AttemptFacts {
        use horsies_core::host::{AttemptPlace, TestRunPlace};
        use horsies_core::operations::attempts::{AttemptRun, RetentionClassId};

        let core_run = horsies_core::refusal::TaskRunId::new(attempt.task_id());
        let (worker, progress_run) = match attempt.place() {
            AttemptPlace::Claimed(claimed) => {
                match RetentionClassId::new(claimed.retention_class_id) {
                    Ok(retention_class) => (
                        AttemptWorker::Worker(WorkerId::of_core(
                            horsies_core::text_forms::WorkerIdText(claimed.worker_id),
                        )),
                        ProgressRun::Claimed(AttemptRun {
                            run: core_run,
                            retention_class,
                        }),
                    ),
                    Err(refused) => crate::link::defect(
                        "Attempt".to_owned(),
                        format!(
                            "the retention class {} is refused: {refused}",
                            claimed.retention_class_id
                        ),
                    ),
                }
            }
            AttemptPlace::TestRun(TestRunPlace::OfRuntimeRun { retention_class_id }) => {
                match RetentionClassId::new(retention_class_id) {
                    Ok(retention_class) => (
                        AttemptWorker::RanOnTestRuntime,
                        ProgressRun::Claimed(AttemptRun {
                            run: core_run,
                            retention_class,
                        }),
                    ),
                    Err(refused) => crate::link::defect(
                        "Attempt".to_owned(),
                        format!("the retention class {retention_class_id} is refused: {refused}"),
                    ),
                }
            }
            AttemptPlace::TestRun(TestRunPlace::NoDatabase) => {
                (AttemptWorker::RanOnTestRuntime, ProgressRun::ClassNotGiven)
            }
        };
        AttemptFacts {
            run: TaskRunId::of_core(core_run),
            number: attempt.attempt().get(),
            fencing_token: attempt.fencing_token().value(),
            operation_key: attempt.operation_key(),
            worker,
            origin: attempt_origin_of(attempt.origin()),
            root_origin: root_origin_of(attempt.root_origin()),
            progress_run,
        }
    }

    /// The attempt of the body that runs on this task or thread.
    pub(crate) fn of_current_scope(specs: std::sync::Arc<crate::registry::CallSpecs>) -> Attempt {
        let handle = match horsies_core::host::current_attempt() {
            Ok(handle) => handle,
            Err(missing) => crate::link::defect("Attempt".to_owned(), missing.to_string()),
        };
        let facts = match horsies_core::host::run_task_attempt() {
            Ok(attempt) => Attempt::facts_of_task_attempt(&attempt),
            Err(missing) => crate::link::defect(
                "Attempt".to_owned(),
                format!(
                    "the attempt has no core lineage in this scope ({missing}); a body runs inside a worker child, inline step scope, or the test runtime"
                ),
            ),
        };
        Attempt::from_parts(
            crate::link::HeldAttempt(handle),
            specs,
            facts,
            StopSource::of_current_scope(),
        )
    }

    /// The attempt of a stand-in body of the test runtime: the facts are the ones of the run that the test runtime
    /// gave in `view`.
    pub(crate) fn of_stand_in(
        handle: horsies_core::client::AttemptHandle,
        view: &horsies_core::testing::AttemptView,
        specs: std::sync::Arc<crate::registry::CallSpecs>,
    ) -> Attempt {
        use horsies_core::operations::attempts::{AttemptRun, RetentionClassId};
        let Ok(number) = u32::try_from(view.attempt) else {
            crate::link::defect(
                "Attempt".to_owned(),
                format!("the test runtime gave the attempt number {}", view.attempt),
            )
        };
        let core_run = horsies_core::refusal::TaskRunId::new(view.task_run_id);
        let (worker, progress_run) = match handle.fence() {
            horsies_core::client::HeldFence::Here(
                horsies_core::operations::CallOrigin::InlineStep(inline),
            ) => (
                AttemptWorker::Worker(WorkerId::of_core(horsies_core::text_forms::WorkerIdText(
                    inline.wake_up.worker_id,
                ))),
                ProgressRun::InlineStep,
            ),
            horsies_core::client::HeldFence::Here(
                horsies_core::operations::CallOrigin::App
                | horsies_core::operations::CallOrigin::Attempt(_),
            )
            | horsies_core::client::HeldFence::InWorkerParent => {
                let retention_class = match RetentionClassId::new(view.retention_class_id) {
                    Ok(retention_class) => retention_class,
                    Err(refused) => crate::link::defect(
                        "Attempt".to_owned(),
                        format!(
                            "the test runtime gave the retention class {}: {refused}",
                            view.retention_class_id
                        ),
                    ),
                };
                (
                    AttemptWorker::RanOnTestRuntime,
                    ProgressRun::Claimed(AttemptRun {
                        run: core_run,
                        retention_class,
                    }),
                )
            }
        };
        let facts = AttemptFacts {
            run: TaskRunId::of_core(core_run),
            number,
            fencing_token: view.fencing_token().value(),
            operation_key: view.operation_key.to_string(),
            worker,
            root_origin: root_origin_of(&view.root_origin),
            origin: attempt_origin_of(&view.origin),
            progress_run,
        };
        Attempt::from_parts(
            crate::link::HeldAttempt(handle),
            specs,
            facts,
            StopSource::of_current_scope(),
        )
    }
}

/// The answer of `attempt.stop_request()`.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a stop request answer says whether a stop request came"]
pub enum StopRequestAnswer {
    StopRequested(StopRequested),
    NoStopRequest,
}

// ---------------------------------------------------------------------------------------------------------------------
// Wait members and the answers of the waits
// ---------------------------------------------------------------------------------------------------------------------

/// The arrival of a signal or of the end request of the run, as a member of a wait (`Signal::arrival`,
/// `EndRequest::arrival`). `A` is what the wait answers when it comes.
#[derive(Debug)]
pub struct SignalArrival<A> {
    pub(crate) kind: SignalKind,
    decoder: SignalDecoder<A>,
}

/// The change of another run, as a member of a wait ([`ChangeOf`]). `A` is what the wait answers when it comes.
#[derive(Debug)]
pub struct ChangeMember<A> {
    pub(crate) kind: ChangeKind,
    decode: fn(&ChangeKind, horsies_core::host::ChangeAnswer, &dyn CoreValueCodec) -> A,
}

pub(crate) use crate::change_waits::ChangeKind;

/// What a [`SignalArrival`] waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SignalKind {
    /// The signal `name`, with `match_key` or with none.
    Signal {
        name: &'static str,
        match_key: Option<String>,
    },
    EndRequest,
}

/// How a [`SignalArrival`] reads its answer of the core.
#[derive(Debug)]
enum SignalDecoder<A> {
    Signal(fn(ReceivedSignal) -> A),
    EndRequest(fn(horsies_core::host::EndRequested) -> A),
}

/// A signal or an end request that a wait took.
#[derive(Debug)]
enum Arrived {
    Signal(ReceivedSignal),
    EndRequest(horsies_core::host::EndRequested),
}

impl<P: Value, R> SignalArrival<SignalReceived<P, R>> {
    /// The arrival of the signal `name` (with `match_key`, or with none).
    pub(crate) fn of_signal(
        name: &'static str,
        match_key: Option<String>,
    ) -> SignalArrival<SignalReceived<P, R>> {
        SignalArrival {
            kind: SignalKind::Signal { name, match_key },
            decoder: SignalDecoder::Signal(decode_signal::<P, R>),
        }
    }
}

impl SignalArrival<EndRequested> {
    /// The arrival of the end request of the run.
    pub(crate) fn of_end_request() -> SignalArrival<EndRequested> {
        SignalArrival {
            kind: SignalKind::EndRequest,
            decoder: SignalDecoder::EndRequest(EndRequested::of_core),
        }
    }
}

impl<A> SignalArrival<A> {
    /// The answer of this member for what `wait` took.
    fn read(&self, wait: &str, arrived: Arrived) -> A {
        match (&self.decoder, arrived) {
            (SignalDecoder::Signal(decode), Arrived::Signal(signal)) => decode(signal),
            (SignalDecoder::EndRequest(decode), Arrived::EndRequest(requested)) => {
                decode(requested)
            }
            (SignalDecoder::Signal(_), other @ Arrived::EndRequest(_))
            | (SignalDecoder::EndRequest(_), other @ Arrived::Signal(_)) => crate::link::defect(
                wait.to_owned(),
                format!(
                    "the answer {other:?} does not fit the member {:?}",
                    self.kind
                ),
            ),
        }
    }
}

impl<A> ChangeMember<A> {
    /// A member that waits for a change of another run.
    pub(crate) fn of_change(
        kind: ChangeKind,
        decode: fn(&ChangeKind, horsies_core::host::ChangeAnswer, &dyn CoreValueCodec) -> A,
    ) -> ChangeMember<A> {
        ChangeMember { kind, decode }
    }
}

fn decode_signal<P: Value, R>(signal: ReceivedSignal) -> SignalReceived<P, R> {
    match crate::json_values::value_of_json::<P>(&signal.payload) {
        Ok(payload) => SignalReceived::of_core(payload, signal),
        Err(cause) => crate::link::unreadable_record(
            horsies_core::host::UnreadableRecord::WaitAnswer,
            std::any::type_name::<P>(),
            format!("the stored payload of a signal does not decode: {cause}"),
        ),
    }
}

/// The answers of a wait for all members of a list, each read by `read` with its member.
fn answers_of_list<M, A>(
    wait: &str,
    members: &[M],
    answers: Vec<WaitAllMemberAnswer>,
    read: impl Fn(&M, WaitAllMemberAnswer) -> A,
) -> Vec<A> {
    if answers.len() != members.len() {
        crate::link::defect(
            wait.to_owned(),
            format!(
                "the core answered {} members, and the wait has {}",
                answers.len(),
                members.len()
            ),
        );
    }
    members
        .iter()
        .zip(answers)
        .map(|(member, answer)| read(member, answer))
        .collect()
}

/// The wire forms of the members of a list. A member that the core cannot take is a defect.
fn member_wires<M: AnyWaitMember>(members: &[M]) -> Vec<WaitMemberWire> {
    members
        .iter()
        .map(|member| member.to_wait_member_wire(CallName::Wait))
        .collect::<Result<Vec<_>, _>>()
        .unwrap_or_else(|invalid| durable_calls::defect_on_invalid(CallName::Wait, invalid))
}

/// The answer of a bounded wait for all members with no early signal; `all` reads the answers of the members.
fn bounded_answer<A>(
    wait: &str,
    answer: WaitAllAnswer,
    all: impl FnOnce(Vec<WaitAllMemberAnswer>) -> A,
) -> BoundedWaitAnswer<A> {
    match EndOfWaitAll::of(answer) {
        EndOfWaitAll::AllEnded(members) => BoundedWaitAnswer::Member(all(members)),
        EndOfWaitAll::TimeReached(reached) => BoundedWaitAnswer::TimeReached(reached),
        EndOfWaitAll::Early { arrived, .. } => crate::link::defect(
            wait.to_owned(),
            format!("a wait with no early signal got {arrived:?}"),
        ),
    }
}

fn decode_wait_first_list<M: AnyWaitMember>(
    members: &[M],
    answer: WaitFirstAnswer,
    codec: &dyn CoreValueCodec,
) -> FirstOfList<M::Answer> {
    let index = match &answer {
        WaitFirstAnswer::StepEnded { member, .. }
        | WaitFirstAnswer::SignalReceived { member, .. }
        | WaitFirstAnswer::EndRequested { member, .. }
        | WaitFirstAnswer::Changed { member, .. } => *member,
        WaitFirstAnswer::TimeReached { reached_at } => {
            return FirstOfList::TimeReached(TimeReached {
                reached_at: *reached_at,
            });
        }
    };
    let chosen = members.get(index).unwrap_or_else(|| {
        crate::link::defect(
            "wait_first_list".to_owned(),
            format!("the member {index} that came first is outside the members of the wait"),
        )
    });
    FirstOfList::First {
        index,
        answer: chosen.decode_first(answer, codec),
    }
}

/// A step that the code started and has not waited for yet (`wait_all`, `wait_first`, `stop_steps`).
pub struct Pending<A> {
    handle: DurableHandle,
    decode: fn(DurableStepOutcome) -> A,
}

impl<A> fmt::Debug for Pending<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pending")
            .field("handle", &self.handle)
            .finish()
    }
}

impl<A> Pending<A> {
    pub(crate) fn of_core(
        handle: DurableHandle,
        decode: fn(DurableStepOutcome) -> A,
    ) -> Pending<A> {
        Pending { handle, decode }
    }

    pub(crate) fn core_handle(&self) -> DurableHandle {
        self.handle
    }

    fn decode_outcome(&self, outcome: DurableStepOutcome) -> A {
        (self.decode)(outcome)
    }
}

impl<A> Clone for Pending<A> {
    fn clone(&self) -> Self {
        Pending {
            handle: self.handle,
            decode: self.decode,
        }
    }
}

/// A child workflow run that the code started and has not waited for yet (`wait_all`, `wait_first`, `stop_steps`).
/// `R` is the typed run ref of the child (`DurableRunRef` or `GraphRunRef`).
pub struct ChildPending<A, R> {
    pending: Pending<A>,
    /// The typed run ref of the child run.
    pub run: R,
}

impl<A, R> fmt::Debug for ChildPending<A, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChildPending")
            .field("pending", &self.pending)
            .finish()
    }
}

impl<A, R> ChildPending<A, R> {
    pub(crate) fn of_core(pending: Pending<A>, run: R) -> ChildPending<A, R> {
        ChildPending { pending, run }
    }
}

impl<A, R: Clone> Clone for ChildPending<A, R> {
    fn clone(&self) -> Self {
        ChildPending {
            pending: self.pending.clone(),
            run: self.run.clone(),
        }
    }
}

/// How the members of a wait read the answers of the core. Public in a private module: a program names none of these
/// traits and cannot add a member kind.
pub(crate) mod ops {
    use super::*;

    pub trait AnyWaitMemberOps {
        type MemberAnswer;
        fn to_wait_member_wire(&self, call: CallName) -> Result<WaitMemberWire, InvalidCall>;
        fn decode_first(
            &self,
            answer: WaitFirstAnswer,
            codec: &dyn CoreValueCodec,
        ) -> Self::MemberAnswer;
    }

    pub trait BoundedWaitMemberOps {
        type AllAnswer;
        fn decode_all_item(
            &self,
            answer: WaitAllMemberAnswer,
            codec: &dyn CoreValueCodec,
        ) -> Self::AllAnswer;
    }

    pub trait WaitFirstMembersOps {
        type FirstAnswer;
        fn to_wait_wires(&self, call: CallName) -> Result<Vec<WaitMemberWire>, InvalidCall>;
        fn decode_wait_first(
            &self,
            answer: WaitFirstAnswer,
            codec: &dyn CoreValueCodec,
        ) -> Self::FirstAnswer;
    }

    pub trait BoundedWaitMembersOps {
        type AllTupleAnswers;
        fn to_bounded_wires(&self, call: CallName) -> Result<Vec<WaitMemberWire>, InvalidCall>;
        fn decode_wait_all_tuple(
            &self,
            answers: Vec<WaitAllMemberAnswer>,
            codec: &dyn CoreValueCodec,
        ) -> Self::AllTupleAnswers;
    }

    pub trait WaitAllMembersOps {
        type TupleAnswers;
        fn handles(&self) -> Vec<DurableHandle>;
        fn to_pending_wires(&self) -> Vec<WaitMemberWire>;
        fn decode_pending_tuple(&self, answers: Vec<WaitAllMemberAnswer>) -> Self::TupleAnswers;
    }

    pub trait WaitAllPendingOps {
        type PendingAnswer;
        fn core_handle(&self) -> DurableHandle;
        fn pending_wire(&self) -> WaitMemberWire;
        fn decode_pending_item(&self, answer: WaitAllMemberAnswer) -> Self::PendingAnswer;
    }

    pub trait EarlySignalsOps {
        fn early_wires(&self, call: CallName) -> Result<Vec<SignalArrivalWire>, InvalidCall>;
        fn decode_early<M>(
            &self,
            answer: WaitAllAnswer,
            all: impl FnOnce(Vec<WaitAllMemberAnswer>) -> M,
        ) -> <Self as EarlySignals>::Answer<M>
        where
            Self: EarlySignals;
    }
}

/// A member of `wait` and `wait_first`: a [`SignalArrival`], a [`ChangeMember`], a [`Pending`] step or a
/// [`ChildPending`] child. Sealed: a program cannot add a member kind.
pub trait AnyWaitMember: Sealed + ops::AnyWaitMemberOps<MemberAnswer = Self::Answer> {
    type Answer;
}

/// A member of a wait for all members that ends early (`wait_all_until`, `wait_all_or_signal`): a [`Pending`] step, a
/// [`ChildPending`] child or a [`ChangeMember`]. A signal ends such a wait as `early`. Sealed: a program cannot add a
/// member kind.
pub trait BoundedWaitMember:
    AnyWaitMember + ops::BoundedWaitMemberOps<AllAnswer = Self::Answer>
{
}

impl<A> Sealed for SignalArrival<A> {}
impl<A> ops::AnyWaitMemberOps for SignalArrival<A> {
    type MemberAnswer = A;

    fn to_wait_member_wire(&self, call: CallName) -> Result<WaitMemberWire, InvalidCall> {
        Ok(WaitMemberWire::Signal {
            arrival: durable_calls::signal_arrival_wire_of(call, &self.kind)?,
        })
    }

    fn decode_first(&self, answer: WaitFirstAnswer, _codec: &dyn CoreValueCodec) -> A {
        let arrived = match answer {
            WaitFirstAnswer::SignalReceived { signal, .. } => Arrived::Signal(signal),
            WaitFirstAnswer::EndRequested { requested, .. } => Arrived::EndRequest(requested),
            other @ (WaitFirstAnswer::StepEnded { .. }
            | WaitFirstAnswer::Changed { .. }
            | WaitFirstAnswer::TimeReached { .. }) => crate::link::defect(
                "wait_first".to_owned(),
                format!("a signal member got the answer {other:?}, which is no arrival"),
            ),
        };
        self.read("wait_first", arrived)
    }
}
impl<A> AnyWaitMember for SignalArrival<A> {
    type Answer = A;
}

impl<A> Sealed for ChangeMember<A> {}
impl<A> ops::AnyWaitMemberOps for ChangeMember<A> {
    type MemberAnswer = A;

    fn to_wait_member_wire(&self, call: CallName) -> Result<WaitMemberWire, InvalidCall> {
        crate::change_waits::change_member_wire_of(call, &self.kind)
    }

    fn decode_first(&self, answer: WaitFirstAnswer, codec: &dyn CoreValueCodec) -> A {
        match answer {
            WaitFirstAnswer::Changed { answer, .. } => (self.decode)(&self.kind, answer, codec),
            other @ (WaitFirstAnswer::StepEnded { .. }
            | WaitFirstAnswer::SignalReceived { .. }
            | WaitFirstAnswer::EndRequested { .. }
            | WaitFirstAnswer::TimeReached { .. }) => crate::link::defect(
                "wait_first".to_owned(),
                format!("a change member got the answer {other:?}, which is no change"),
            ),
        }
    }
}
impl<A> AnyWaitMember for ChangeMember<A> {
    type Answer = A;
}
impl<A> ops::BoundedWaitMemberOps for ChangeMember<A> {
    type AllAnswer = A;

    fn decode_all_item(&self, answer: WaitAllMemberAnswer, codec: &dyn CoreValueCodec) -> A {
        match answer {
            WaitAllMemberAnswer::Change(answer) => (self.decode)(&self.kind, answer, codec),
            other @ WaitAllMemberAnswer::Step(_) => crate::link::defect(
                "wait_all".to_owned(),
                format!("a change member got the answer {other:?}, which is no change"),
            ),
        }
    }
}
impl<A> BoundedWaitMember for ChangeMember<A> {}

impl<A> Sealed for Pending<A> {}
impl<A> ops::AnyWaitMemberOps for Pending<A> {
    type MemberAnswer = A;

    fn to_wait_member_wire(&self, _call: CallName) -> Result<WaitMemberWire, InvalidCall> {
        Ok(durable_calls::pending_handle_wire(self))
    }

    fn decode_first(&self, answer: WaitFirstAnswer, _codec: &dyn CoreValueCodec) -> A {
        match answer {
            WaitFirstAnswer::StepEnded { outcome, .. } => self.decode_outcome(outcome),
            other @ (WaitFirstAnswer::SignalReceived { .. }
            | WaitFirstAnswer::EndRequested { .. }
            | WaitFirstAnswer::Changed { .. }
            | WaitFirstAnswer::TimeReached { .. }) => crate::link::defect(
                "wait_first".to_owned(),
                format!("a pending member got the answer {other:?}, which is no step end"),
            ),
        }
    }
}
impl<A> AnyWaitMember for Pending<A> {
    type Answer = A;
}
impl<A> ops::BoundedWaitMemberOps for Pending<A> {
    type AllAnswer = A;

    fn decode_all_item(&self, answer: WaitAllMemberAnswer, _codec: &dyn CoreValueCodec) -> A {
        ops::WaitAllPendingOps::decode_pending_item(self, answer)
    }
}
impl<A> BoundedWaitMember for Pending<A> {}

impl<A, R> Sealed for ChildPending<A, R> {}
impl<A, R> ops::AnyWaitMemberOps for ChildPending<A, R> {
    type MemberAnswer = A;

    fn to_wait_member_wire(&self, call: CallName) -> Result<WaitMemberWire, InvalidCall> {
        ops::AnyWaitMemberOps::to_wait_member_wire(&self.pending, call)
    }

    fn decode_first(&self, answer: WaitFirstAnswer, codec: &dyn CoreValueCodec) -> A {
        ops::AnyWaitMemberOps::decode_first(&self.pending, answer, codec)
    }
}
impl<A, R> AnyWaitMember for ChildPending<A, R> {
    type Answer = A;
}
impl<A, R> ops::BoundedWaitMemberOps for ChildPending<A, R> {
    type AllAnswer = A;

    fn decode_all_item(&self, answer: WaitAllMemberAnswer, _codec: &dyn CoreValueCodec) -> A {
        ops::WaitAllPendingOps::decode_pending_item(&self.pending, answer)
    }
}
impl<A, R> BoundedWaitMember for ChildPending<A, R> {}

impl<A> ops::WaitAllPendingOps for Pending<A> {
    type PendingAnswer = A;

    fn core_handle(&self) -> DurableHandle {
        Pending::core_handle(self)
    }

    fn pending_wire(&self) -> WaitMemberWire {
        durable_calls::pending_handle_wire(self)
    }

    fn decode_pending_item(&self, answer: WaitAllMemberAnswer) -> A {
        match answer {
            WaitAllMemberAnswer::Step(outcome) => self.decode_outcome(outcome),
            other @ WaitAllMemberAnswer::Change(_) => crate::link::defect(
                "wait_all".to_owned(),
                format!("a pending member got the answer {other:?}, which is no step end"),
            ),
        }
    }
}
impl<A> WaitAllMember for Pending<A> {}

impl<A, R> ops::WaitAllPendingOps for ChildPending<A, R> {
    type PendingAnswer = A;

    fn core_handle(&self) -> DurableHandle {
        Pending::core_handle(&self.pending)
    }

    fn pending_wire(&self) -> WaitMemberWire {
        durable_calls::pending_handle_wire(&self.pending)
    }

    fn decode_pending_item(&self, answer: WaitAllMemberAnswer) -> A {
        ops::WaitAllPendingOps::decode_pending_item(&self.pending, answer)
    }
}
impl<A, R> WaitAllMember for ChildPending<A, R> {}

/// A signal that a wait took. Reply with `ctx.reply(&received, value)`; a second reply is a defect (a panic).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalReceived<P, R> {
    pub payload: P,
    pub match_key: Option<String>,
    pub sent_at: Timestamp,
    pub(crate) core: ReceivedSignal,
    reply: PhantomData<fn() -> R>,
}

impl<P: PartialEq, R> PartialEq for SignalReceived<P, R> {
    fn eq(&self, other: &Self) -> bool {
        self.payload == other.payload
            && self.match_key == other.match_key
            && self.sent_at == other.sent_at
            && self.core == other.core
    }
}

impl<P, R> SignalReceived<P, R> {
    fn of_core(payload: P, core: ReceivedSignal) -> SignalReceived<P, R> {
        SignalReceived {
            payload,
            match_key: core.match_key.clone(),
            sent_at: core.sent_at,
            core,
            reply: PhantomData,
        }
    }
}

/// A wait took the run's end request. If the run has not ended at `window_ends_at`, it ends cancelled.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct EndRequested {
    pub requested_at: Timestamp,
    pub window_ends_at: Timestamp,
    pub reason: String,
}

impl EndRequested {
    fn of_core(core: horsies_core::host::EndRequested) -> EndRequested {
        EndRequested {
            requested_at: core.requested_at,
            window_ends_at: core.window_ends_at,
            reason: core.reason,
        }
    }

    /// The stop of a body that accepts the end request: the run ends cancelled (`EndRequestAcceptedByCode`).
    pub fn end_run_cancelled<E>(&self) -> RunStop<E> {
        RunStop::CancelledByEndRequest(EndRunCancelled {
            requested_at: self.requested_at,
        })
    }
}

/// The `until` bound of a wait came first.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TimeReached {
    pub reached_at: Timestamp,
}

/// `ChangeOf::end` saw the run end with a value over the recorded value maximum; read its outcome outside the run
/// with `wait`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RunEndedValueTooLarge {
    pub end: RunEndKind,
}

/// The answer of `ChangeOf::end`: how the run ended (`Ok(value)` is completed; `StepError` holds a declared error
/// or `NotCompleted`), or that its value is too large to record.
#[must_use = "a run end answers Ended or RunEndedValueTooLarge"]
pub enum RunEndAnswer<R: RunRef> {
    Ended(RunOutcome<R>),
    RunEndedValueTooLarge(RunEndedValueTooLarge),
}

impl<R: RunRef> fmt::Debug for RunEndAnswer<R>
where
    R::Output: fmt::Debug,
    R::Error: fmt::Debug,
    R::EndReason: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ended(outcome) => f.debug_tuple("Ended").field(outcome).finish(),
            Self::RunEndedValueTooLarge(too_large) => f
                .debug_tuple("RunEndedValueTooLarge")
                .field(too_large)
                .finish(),
        }
    }
}

impl<R: RunRef> PartialEq for RunEndAnswer<R>
where
    R::Output: PartialEq,
    R::Error: PartialEq,
    R::EndReason: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Ended(left), Self::Ended(right)) => left == right,
            (Self::RunEndedValueTooLarge(left), Self::RunEndedValueTooLarge(right)) => {
                left == right
            }
            (Self::Ended(_), Self::RunEndedValueTooLarge(_))
            | (Self::RunEndedValueTooLarge(_), Self::Ended(_)) => false,
        }
    }
}

/// The answer of `ChangeOf::reply`: the reply, or no reply can come.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a reply answers Replied or ReplyNotComing"]
pub enum ReplyAnswer<R> {
    Replied(R),
    ReplyNotComing(ReplyNotComing),
}

/// Waits of a durable function on another run: its end, its state, a published value, a reply.
#[derive(Debug, Clone, Copy)]
pub struct ChangeOf;

impl ChangeOf {
    /// Waits for `run` to end.
    pub fn end<R: RunRef>(run: &R) -> ChangeMember<Result<RunEndAnswer<R>, R::ChangeOfEndReason>> {
        ChangeMember::of_change(
            ChangeKind::End {
                run: crate::recorded_calls::OtherRun::of(run),
            },
            decode_change_end::<R>,
        )
    }
    /// Answers a workflow run's state at once, with its change token. A task run has no state wait: wait for its end
    /// or a published value.
    pub fn state<W: WorkflowRef>(
        run: &W,
    ) -> ChangeMember<Result<Seen<WorkflowRunFacts>, RecordedReadReason>> {
        ChangeMember::of_change(
            ChangeKind::State {
                run: crate::recorded_calls::OtherRun::of(run),
                after: crate::change_waits::ChangeAfter::NotGiven,
            },
            crate::change_waits::decode_state::<RecordedReadReason>,
        )
    }
    /// Waits for a workflow run's next state change after `after`.
    pub fn state_after<W: WorkflowRef>(
        run: &W,
        after: ChangeToken,
    ) -> ChangeMember<Result<Seen<WorkflowRunFacts>, ChangeOfStateAfterReason>> {
        ChangeMember::of_change(
            ChangeKind::State {
                run: crate::recorded_calls::OtherRun::of(run),
                after: crate::change_waits::ChangeAfter::of(&after),
            },
            crate::change_waits::decode_state::<ChangeOfStateAfterReason>,
        )
    }
    /// Answers the latest published value at once if one exists, else waits for the first one.
    pub fn published<R: RunRef, V: Value>(
        run: &R,
        value: PublishedValue<V>,
    ) -> ChangeMember<Result<Seen<V>, ChangeOfPublishedReason>> {
        ChangeMember::of_change(
            ChangeKind::Published {
                run: crate::recorded_calls::OtherRun::of(run),
                value_name: value.name(),
                after: crate::change_waits::ChangeAfter::NotGiven,
            },
            crate::change_waits::decode_published::<V, ChangeOfPublishedReason>,
        )
    }
    /// Waits for the next published value after `after`.
    pub fn published_after<R: RunRef, V: Value>(
        run: &R,
        value: PublishedValue<V>,
        after: ChangeToken,
    ) -> ChangeMember<Result<Seen<V>, ChangeOfPublishedAfterReason>> {
        let target = crate::recorded_calls::OtherRun::of(run);
        let after = crate::change_waits::ChangeAfter::of(&after);
        ChangeMember::of_change(
            ChangeKind::Published {
                run: target,
                value_name: value.name(),
                after,
            },
            crate::change_waits::decode_published::<V, ChangeOfPublishedAfterReason>,
        )
    }
    /// Waits for the reply to a signal whose reply type crosses the wire.
    pub fn reply<R: Value>(
        signaled: &Signaled<R>,
    ) -> ChangeMember<Result<ReplyAnswer<R>, ChangeOfReplyReason>> {
        ChangeMember::of_change(
            ChangeKind::Reply {
                receiver: crate::recorded_calls::OtherRun::workflow_of_id(
                    signaled.sent.receiver.workflow_run_id,
                ),
                receiver_retention: signaled.receiver_retention,
                dedup_digest: signaled.sent.dedup_digest,
            },
            crate::change_waits::decode_reply::<R>,
        )
    }
}

/// The answer of `ChangeOf::end` for a run of kind `R`.
fn decode_change_end<R: RunRef>(
    kind: &ChangeKind,
    answer: horsies_core::host::ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<RunEndAnswer<R>, R::ChangeOfEndReason> {
    if let horsies_core::host::ChangeAnswer::EndedValueTooLarge { end } = answer {
        return Ok(RunEndAnswer::RunEndedValueTooLarge(RunEndedValueTooLarge {
            end: crate::mirror::run_end_kind_of_core(end),
        }));
    }
    R::change_end_decode(kind, answer, codec).map(RunEndAnswer::Ended)
}

/// The members of a `wait_first!`: a tuple of 2 to 8 members of any kind.
pub trait WaitFirstMembers: Sealed + ops::WaitFirstMembersOps<FirstAnswer = Self::Answer> {
    type Answer;
}

/// The members of a `wait_all_until` or `wait_all_or_signal`: a tuple of 1 to 8 [`BoundedWaitMember`]s.
pub trait BoundedWaitMembers:
    Sealed + ops::BoundedWaitMembersOps<AllTupleAnswers = Self::Answers>
{
    type Answers;
}

/// The signals that end a `wait_all_or_signal` or `wait_all_list_or_signal` early: one [`SignalArrival`], or a tuple of
/// 2 to 7. `Answer<M>` is the answer of the wait: `First` holds the answers `M` of all members, then one variant for
/// each signal in order ([`FirstOf2`] to [`FirstOf8`]).
pub trait EarlySignals: Sealed + ops::EarlySignalsOps {
    type Answer<M>;
}

/// One pending member of `wait_all` and `stop_steps`: a [`Pending`] step or a [`ChildPending`] child. Sealed: a
/// program cannot add a pending kind.
pub trait WaitAllMember:
    AnyWaitMember + ops::WaitAllPendingOps<PendingAnswer = Self::Answer>
{
}

/// The members of `wait_all` and `stop_steps`: a tuple of 1 to 8 [`Pending`] steps or [`ChildPending`] children;
/// `wait_all` answers their ends in order.
pub trait WaitAllMembers: Sealed + ops::WaitAllMembersOps<TupleAnswers = Self::Answers> {
    type Answers;
}

/// The answer of a wait for one thing: the answer of the member (`wait`) or of all members (`wait_all_until`,
/// `wait_all_list_until`), or the `until` bound.
#[derive(Debug, PartialEq)]
#[must_use = "a wait answers its member or the time bound"]
pub enum BoundedWaitAnswer<A> {
    Member(A),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first!` of 2 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug, PartialEq)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf2<A, B> {
    First(A),
    Second(B),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first!` of 3 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug, PartialEq)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf3<A, B, C> {
    First(A),
    Second(B),
    Third(C),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first!` of 4 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug, PartialEq)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf4<A, B, C, D> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first!` of 5 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug, PartialEq)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf5<A, B, C, D, E> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    Fifth(E),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first!` of 6 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug, PartialEq)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf6<A, B, C, D, E, F> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    Fifth(E),
    Sixth(F),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first!` of 7 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug, PartialEq)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf7<A, B, C, D, E, F, G> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    Fifth(E),
    Sixth(F),
    Seventh(G),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first!` of 8 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug, PartialEq)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf8<A, B, C, D, E, F, G, H> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    Fifth(E),
    Sixth(F),
    Seventh(G),
    Eighth(H),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first_list` over a runtime-length list: the member at `index` (0-based) of the list came first with its
/// `answer`, or the `until` bound.
#[derive(Debug, PartialEq)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOfList<A> {
    First { index: usize, answer: A },
    TimeReached(TimeReached),
}

// The members of `wait_all`, its bounded forms and `stop_steps`: a tuple of 1 to 8.
macro_rules! wait_members {
    ($($idx:tt => $param:ident),+) => {
        impl<$($param: AnyWaitMember),+> Sealed for ($($param,)+) {}
        impl<$($param: BoundedWaitMember),+> ops::BoundedWaitMembersOps for ($($param,)+) {
            type AllTupleAnswers = ($($param::Answer,)+);

            fn to_bounded_wires(&self, call: CallName) -> Result<Vec<WaitMemberWire>, InvalidCall> {
                Ok(vec![$(self.$idx.to_wait_member_wire(call)?,)+])
            }

            fn decode_wait_all_tuple(&self, answers: Vec<WaitAllMemberAnswer>, codec: &dyn CoreValueCodec) -> Self::AllTupleAnswers {
                let mut answers = answers.into_iter();
                ($(
                    self.$idx.decode_all_item(
                        answers.next().unwrap_or_else(|| crate::link::defect(
                            "wait_all".to_owned(),
                            "the core answered fewer members than the wait has".to_owned(),
                        )),
                        codec,
                    ),
                )+)
            }
        }
        impl<$($param: BoundedWaitMember),+> BoundedWaitMembers for ($($param,)+) {
            type Answers = ($($param::Answer,)+);
        }
        impl<$($param: WaitAllMember),+> ops::WaitAllMembersOps for ($($param,)+) {
            type TupleAnswers = ($($param::Answer,)+);

            fn handles(&self) -> Vec<DurableHandle> {
                vec![$(ops::WaitAllPendingOps::core_handle(&self.$idx),)+]
            }

            fn to_pending_wires(&self) -> Vec<WaitMemberWire> {
                vec![$(ops::WaitAllPendingOps::pending_wire(&self.$idx),)+]
            }

            fn decode_pending_tuple(&self, answers: Vec<WaitAllMemberAnswer>) -> Self::TupleAnswers {
                let mut answers = answers.into_iter();
                ($(
                    match answers.next() {
                        Some(answer) => ops::WaitAllPendingOps::decode_pending_item(&self.$idx, answer),
                        None => crate::link::defect(
                            "wait_all".to_owned(),
                            "the core answered fewer members than the wait has".to_owned(),
                        ),
                    },
                )+)
            }
        }
        impl<$($param: WaitAllMember),+> WaitAllMembers for ($($param,)+) {
            type Answers = ($($param::Answer,)+);
        }
    };
}

wait_members!(0 => A);
wait_members!(0 => A, 1 => B);
wait_members!(0 => A, 1 => B, 2 => C);
wait_members!(0 => A, 1 => B, 2 => C, 3 => D);
wait_members!(0 => A, 1 => B, 2 => C, 3 => D, 4 => E);
wait_members!(0 => A, 1 => B, 2 => C, 3 => D, 4 => E, 5 => F);
wait_members!(0 => A, 1 => B, 2 => C, 3 => D, 4 => E, 5 => F, 6 => G);
wait_members!(0 => A, 1 => B, 2 => C, 3 => D, 4 => E, 5 => F, 6 => G, 7 => H);

// Rust has no anonymous named sums, so the answer of a `wait_first!` is `FirstOfN`
// with one variant per member in order, written out per arity.
macro_rules! first_of {
    ($name:ident { $($idx:tt => $variant:ident: $param:ident),+ }) => {
        impl<$($param: AnyWaitMember),+> ops::WaitFirstMembersOps for ($($param,)+) {
            type FirstAnswer = $name<$($param::Answer),+>;

            fn to_wait_wires(&self, call: CallName) -> Result<Vec<WaitMemberWire>, InvalidCall> {
                Ok(vec![$(self.$idx.to_wait_member_wire(call)?,)+])
            }

            fn decode_wait_first(&self, answer: WaitFirstAnswer, codec: &dyn CoreValueCodec) -> Self::FirstAnswer {
                let member = match &answer {
                    WaitFirstAnswer::StepEnded { member, .. }
                    | WaitFirstAnswer::SignalReceived { member, .. }
                    | WaitFirstAnswer::EndRequested { member, .. }
                    | WaitFirstAnswer::Changed { member, .. } => *member,
                    WaitFirstAnswer::TimeReached { reached_at } => {
                        return $name::TimeReached(TimeReached { reached_at: *reached_at });
                    }
                };
                match member {
                    $($idx => $name::$variant(self.$idx.decode_first(answer, codec)),)+
                    out_of_range => crate::link::defect(
                        "wait_first".to_owned(),
                        format!("the member {out_of_range} that came first is outside the members of the wait"),
                    ),
                }
            }
        }
        impl<$($param: AnyWaitMember),+> WaitFirstMembers for ($($param,)+) {
            type Answer = $name<$($param::Answer),+>;
        }
    };
}

first_of!(FirstOf2 { 0 => First: A, 1 => Second: B });
first_of!(FirstOf3 { 0 => First: A, 1 => Second: B, 2 => Third: C });
first_of!(FirstOf4 { 0 => First: A, 1 => Second: B, 2 => Third: C, 3 => Fourth: D });
first_of!(FirstOf5 { 0 => First: A, 1 => Second: B, 2 => Third: C, 3 => Fourth: D, 4 => Fifth: E });
first_of!(FirstOf6 { 0 => First: A, 1 => Second: B, 2 => Third: C, 3 => Fourth: D, 4 => Fifth: E, 5 => Sixth: F });
first_of!(FirstOf7 { 0 => First: A, 1 => Second: B, 2 => Third: C, 3 => Fourth: D, 4 => Fifth: E, 5 => Sixth: F, 6 => Seventh: G });
first_of!(FirstOf8 {
    0 => First: A, 1 => Second: B, 2 => Third: C, 3 => Fourth: D, 4 => Fifth: E, 5 => Sixth: F, 6 => Seventh: G, 7 => Eighth: H
});

/// What ended a wait for all members with early signals.
enum EndOfWaitAll {
    AllEnded(Vec<WaitAllMemberAnswer>),
    /// The early signal at `member` came first.
    Early {
        member: usize,
        arrived: Arrived,
    },
    TimeReached(TimeReached),
}

impl EndOfWaitAll {
    fn of(answer: WaitAllAnswer) -> EndOfWaitAll {
        match answer {
            WaitAllAnswer::AllEnded { members } => EndOfWaitAll::AllEnded(members),
            WaitAllAnswer::EarlySignal { member, signal } => EndOfWaitAll::Early {
                member,
                arrived: Arrived::Signal(signal),
            },
            WaitAllAnswer::EarlyEndRequest { member, requested } => EndOfWaitAll::Early {
                member,
                arrived: Arrived::EndRequest(requested),
            },
            WaitAllAnswer::TimeReached { reached_at } => {
                EndOfWaitAll::TimeReached(TimeReached { reached_at })
            }
        }
    }
}

const WAIT_WITH_EARLY_SIGNALS: &str = "wait_all_or_signal";

fn early_signal_outside_the_wait(member: usize) -> ! {
    crate::link::defect(
        WAIT_WITH_EARLY_SIGNALS.to_owned(),
        format!("the early signal {member} that came first is outside the signals of the wait"),
    )
}

impl<S> ops::EarlySignalsOps for SignalArrival<S> {
    fn early_wires(&self, call: CallName) -> Result<Vec<SignalArrivalWire>, InvalidCall> {
        Ok(vec![durable_calls::signal_arrival_wire_of(
            call, &self.kind,
        )?])
    }

    fn decode_early<M>(
        &self,
        answer: WaitAllAnswer,
        all: impl FnOnce(Vec<WaitAllMemberAnswer>) -> M,
    ) -> <Self as EarlySignals>::Answer<M> {
        match EndOfWaitAll::of(answer) {
            EndOfWaitAll::AllEnded(members) => FirstOf2::First(all(members)),
            EndOfWaitAll::TimeReached(reached) => FirstOf2::TimeReached(reached),
            EndOfWaitAll::Early { member: 0, arrived } => {
                FirstOf2::Second(self.read(WAIT_WITH_EARLY_SIGNALS, arrived))
            }
            EndOfWaitAll::Early { member, .. } => early_signal_outside_the_wait(member),
        }
    }
}
impl<S> EarlySignals for SignalArrival<S> {
    type Answer<M> = FirstOf2<M, S>;
}

macro_rules! early_signals {
    ($name:ident { $($idx:tt => $variant:ident: $param:ident),+ }) => {
        impl<$($param),+> ops::EarlySignalsOps for ($(SignalArrival<$param>,)+) {
            fn early_wires(&self, call: CallName) -> Result<Vec<SignalArrivalWire>, InvalidCall> {
                Ok(vec![$(durable_calls::signal_arrival_wire_of(call, &self.$idx.kind)?,)+])
            }

            fn decode_early<M>(
                &self,
                answer: WaitAllAnswer,
                all: impl FnOnce(Vec<WaitAllMemberAnswer>) -> M,
            ) -> <Self as EarlySignals>::Answer<M> {
                match EndOfWaitAll::of(answer) {
                    EndOfWaitAll::AllEnded(members) => $name::First(all(members)),
                    EndOfWaitAll::TimeReached(reached) => $name::TimeReached(reached),
                    $(EndOfWaitAll::Early { member: $idx, arrived } => {
                        $name::$variant(self.$idx.read(WAIT_WITH_EARLY_SIGNALS, arrived))
                    })+
                    EndOfWaitAll::Early { member, .. } => early_signal_outside_the_wait(member),
                }
            }
        }
        impl<$($param),+> EarlySignals for ($(SignalArrival<$param>,)+) {
            type Answer<M> = $name<M, $($param),+>;
        }
    };
}

early_signals!(FirstOf3 { 0 => Second: A, 1 => Third: B });
early_signals!(FirstOf4 { 0 => Second: A, 1 => Third: B, 2 => Fourth: C });
early_signals!(FirstOf5 { 0 => Second: A, 1 => Third: B, 2 => Fourth: C, 3 => Fifth: D });
early_signals!(FirstOf6 { 0 => Second: A, 1 => Third: B, 2 => Fourth: C, 3 => Fifth: D, 4 => Sixth: E });
early_signals!(FirstOf7 { 0 => Second: A, 1 => Third: B, 2 => Fourth: C, 3 => Fifth: D, 4 => Sixth: E, 5 => Seventh: F });
early_signals!(FirstOf8 {
    0 => Second: A, 1 => Third: B, 2 => Fourth: C, 3 => Fifth: D, 4 => Sixth: E, 5 => Seventh: F, 6 => Eighth: G
});

// ---------------------------------------------------------------------------------------------------------------------
// The stop of a durable body
// ---------------------------------------------------------------------------------------------------------------------

/// The cancelled end that an end request asked for. Only `EndRequested::end_run_cancelled` makes it.
#[derive(Debug, Clone, PartialEq)]
pub struct EndRunCancelled {
    requested_at: Timestamp,
}

#[cfg(test)]
impl EndRunCancelled {
    pub(crate) fn for_test() -> EndRunCancelled {
        EndRunCancelled {
            requested_at: "2026-12-17T10:00:00Z".parse().expect("an instant"),
        }
    }
}

/// The roll-over of a long-lived run into a fresh record with the same run id. Only `new_segment` makes it.
#[derive(Debug, Clone, PartialEq)]
pub struct NewSegment {
    pub(crate) carry_bytes: Vec<u8>,
    pub(crate) target_version: Option<i16>,
}

impl NewSegment {
    pub(crate) fn of_parts(carry_bytes: Vec<u8>, target_version: Option<i16>) -> NewSegment {
        NewSegment {
            carry_bytes,
            target_version,
        }
    }
}

/// A step or a child run that did not complete, as the stop of a body names it.
#[derive(Debug, Clone, PartialEq)]
pub enum StepNotCompleted {
    /// A task step (queued, inline or database step).
    Step(NotCompleted<StepEndReason>),
    /// A child durable function.
    DurableChild(NotCompleted<DurableChildEndReason>),
    /// A child graph.
    GraphChild(NotCompleted<GraphChildEndReason>),
}

macro_rules! call_failure {
    ($($variant:ident($reason:ty)),* $(,)?) => {
        /// The failed outcome of a `ctx` call that a body returns (`?` on the call). The run ends failed with the
        /// built-in code `FailedOutcomeReturned`, and this reason is its cause.
        #[derive(Debug, Clone, PartialEq)]
        pub enum CallFailure {
            $($variant($reason),)*
        }
        impl Reason for CallFailure {
            fn code(&self) -> ReasonCode { match self { $(Self::$variant(reason) => reason.code(),)* } }
            fn retry(&self) -> RetryCondition { match self { $(Self::$variant(reason) => reason.retry(),)* } }
            fn subject(&self) -> &ReasonSubject { match self { $(Self::$variant(reason) => reason.subject(),)* } }
            fn detail(&self) -> Option<&str> { match self { $(Self::$variant(reason) => reason.detail(),)* } }
            fn returned_outcome(&self) -> Option<ReturnedOutcome> { match self { $(Self::$variant(reason) => reason.returned_outcome(),)* } }
        }
        impl CallFailure {
            /// The name of the call family that gave the failed outcome.
            pub(crate) fn kind_name(&self) -> &'static str {
                match self { $(Self::$variant(_) => stringify!($variant),)* }
            }
        }
        impl fmt::Display for CallFailure {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self.detail() {
                    Some(detail) => write!(f, "{}: {}", self.code(), detail),
                    None => write!(f, "{}", self.code()),
                }
            }
        }
        $(
            impl<E> From<$reason> for RunStop<E> {
                fn from(reason: $reason) -> RunStop<E> {
                    RunStop::CallFailed(CallFailure::$variant(reason))
                }
            }
        )*
    };
}

// A durable body can return the failed outcome of a `ctx` call (`?`), as Python and TypeScript bodies
// can; the run ends failed with `FailedOutcomeReturned` and the reason as its cause.
call_failure!(
    NewRun(RecordedNewRunReason),
    KeyedNewRun(RecordedKeyedNewRunReason),
    Signal(RecordedSignalReason),
    SignalOrStart(RecordedSignalOrStartReason),
    Read(RecordedReadReason),
    PublishedRead(RecordedPublishedReadReason),
    TaskCancel(RecordedTaskCancelReason),
    WorkflowCommand(RecordedWorkflowCommandReason),
    RequestEnd(RecordedRequestEndReason),
    Unblock(RecordedUnblockReason),
    VersionMove(RecordedVersionMoveReason),
    ChangeOfTaskEnd(ChangeOfTaskEndReason),
    ChangeOfWorkflowEnd(ChangeOfWorkflowEndReason),
    ChangeOfStateAfter(ChangeOfStateAfterReason),
    ChangeOfPublished(ChangeOfPublishedReason),
    ChangeOfPublishedAfter(ChangeOfPublishedAfterReason),
    ChangeOfReply(ChangeOfReplyReason),
    Record(InvalidCall<RecordedValueInvalid>),
    NewSegment(NewSegmentReason),
);

/// Why a task body gives no output. The body returns `Result<T, AttemptStop<E>>`: a declared error becomes a stop
/// with `.into()` or `?`, and so does the failed outcome (`Not…` or `Maybe…`) of an `attempt.app()` call or of an
/// attempt read. The retry policy then decides: a declared error by its code, a returned call failure by
/// `BuiltInCode::FailedOutcomeReturned`. A body that saw a stop request ends cleanly with `Stopped`.
// A task body may return the failed outcome of one of its calls, a `Maybe…` too,
// as Python and TypeScript bodies can.
#[derive(Debug, Clone, PartialEq)]
pub enum AttemptStop<E> {
    /// The attempt fails with a declared error.
    Failed(E),
    /// The attempt fails with the failed outcome of a call (`FailedOutcomeReturned`).
    CallFailed(AttemptCallFailure),
    /// The body ends cleanly after the stop request that `attempt.stop_request()` gave it. The end follows the cause
    /// of the request: a cancel cause (`TaskRunCancel`, `TaskRunCancelByRun`, `WorkflowRunEnding`,
    /// `StoppedByWorkflowCode`) ends the run `Cancelled` with that cancel cause; `WorkerDraining` releases the attempt
    /// (no failure, no retry; the run waits for the next claim); `TimeoutPassed`, `WakeUpTimeLimit` and `ClaimLost`
    /// keep the end that horsies writes for them.
    Stopped(StopRequested),
}

/// `Err(requested.into())`: the clean end after a stop request (only horsies makes a `StopRequested`).
impl<E> From<StopRequested> for AttemptStop<E> {
    fn from(requested: StopRequested) -> AttemptStop<E> {
        AttemptStop::Stopped(requested)
    }
}

/// The failed outcome of an `attempt.app()` call or an attempt read, as a task body returns it. Only a conversion
/// from a failed outcome makes one.
#[derive(Debug, Clone, PartialEq)]
pub enum AttemptCallFailure {
    /// A `Not…` outcome: the call wrote nothing (or read nothing).
    Not {
        outcome: OutcomeKind,
        reason: ReasonFacts,
    },
    /// The `Maybe…` outcome of a keyed call: the write may have committed, and the same call again is safe; `runs` are
    /// the runs that may exist.
    Maybe {
        outcome: OutcomeKind,
        runs: Vec<RunId>,
        reason: ReasonFacts,
    },
}

/// The facts of the reason of a returned call failure, copied from its typed reason.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ReasonFacts {
    pub code: ReasonCode,
    pub retry: RetryCondition,
    pub subject: ReasonSubject,
    pub detail: Option<String>,
}

impl<E: HorsiesError> From<E> for AttemptStop<E> {
    fn from(error: E) -> AttemptStop<E> {
        AttemptStop::Failed(error)
    }
}

impl ReasonFacts {
    /// The facts of `reason`: its code, retry condition, subject and detail.
    fn of<R: Reason>(reason: &R) -> ReasonFacts {
        ReasonFacts {
            code: reason.code(),
            retry: reason.retry(),
            subject: reason.subject().clone(),
            detail: reason.detail().map(str::to_owned),
        }
    }
}

// A task body may return only a failed outcome that its
// next attempt can safely repeat. There is a conversion into `AttemptStop` from the reason set of every `Not…` fact
// (nothing was written) and from the Maybe of a KEYED call (`LostReply<RepairBySameCall>`: the same call again is
// safe). There is none from the Maybe of an unkeyed call (`LostReply<RepairByRepeat>`: a repeat would write twice) and
// none from an outcome enum, so `?` on a write has nothing to convert: `attempt.app().send(call).await?` and
// `return Err(unkeyed_maybe.into())` do not compile.
macro_rules! attempt_not_failure_from {
    ($($reason:ident => $outcome:ident),* $(,)?) => {
        $(
            impl<E> From<$reason> for AttemptStop<E> {
                fn from(reason: $reason) -> AttemptStop<E> {
                    AttemptStop::CallFailed(AttemptCallFailure::Not {
                        outcome: OutcomeKind::$outcome,
                        reason: ReasonFacts::of(&reason),
                    })
                }
            }
        )*
    };
}

attempt_not_failure_from!(
    NoWaitSendReason => NotSent,
    NoWaitKeyedSendReason => NotSent,
    NoWaitBatchSendReason => NotSent,
    NoWaitKeyedBatchSendReason => NotSent,
    NoWaitStartReason => NotStarted,
    NoWaitKeyedStartReason => NotStarted,
    NoWaitBatchStartReason => NotStarted,
    NoWaitKeyedBatchStartReason => NotStarted,
    NoWaitSignalReason => NotSignaled,
    NoWaitSignalOrStartReason => NotSignaledOrStarted,
    NoWaitTaskCancelReason => NotApplied,
    NoWaitWorkflowCommandReason => NotApplied,
    NoWaitUnblockReason => NotApplied,
    NoWaitRequestEndReason => NotApplied,
    NoWaitVersionMoveReason => NotApplied,
    ReadReason => NotRead,
    PublishedReadReason => NotRead,
    AttemptReadReason => NotRead,
    WorkflowRunReadReason => NotRead,
);

/// Why the body of a database step gives no output. The body returns `Result<T, DatabaseStepStop<E>>`: a declared error
/// becomes a stop with `.into()` or `?`, and so does the refusal of a call of its transaction (`tx.now().send(..).await?`). The
/// transaction of the step rolls back. The retry policy then decides: a declared error by its code, a returned call
/// failure by `BuiltInCode::FailedOutcomeReturned`.
#[derive(Debug, Clone, PartialEq)]
pub enum DatabaseStepStop<E> {
    /// The step fails with a declared error.
    Failed(E),
    /// The step fails with the refusal of a call of its transaction (`FailedOutcomeReturned`).
    CallFailed(AttemptCallFailure),
}

impl<E: HorsiesError> From<E> for DatabaseStepStop<E> {
    fn from(error: E) -> DatabaseStepStop<E> {
        DatabaseStepStop::Failed(error)
    }
}

// A call of a caller transaction has no `Maybe…` outcome: the commit of the step decides. So there is a conversion from
// the reason set of each call.
macro_rules! step_not_failure_from {
    ($($reason:ident => $outcome:ident),* $(,)?) => {
        $(
            impl<E> From<$reason> for DatabaseStepStop<E> {
                fn from(reason: $reason) -> DatabaseStepStop<E> {
                    DatabaseStepStop::CallFailed(AttemptCallFailure::Not {
                        outcome: OutcomeKind::$outcome,
                        reason: ReasonFacts::of(&reason),
                    })
                }
            }
        )*
    };
}

step_not_failure_from!(
    TxSendReason => NotSent,
    TxKeyedSendReason => NotSent,
    TxBatchSendReason => NotSent,
    TxKeyedBatchSendReason => NotSent,
    TxStartReason => NotStarted,
    TxKeyedStartReason => NotStarted,
    TxBatchStartReason => NotStarted,
    TxSignalReason => NotSignaled,
    TxSignalOrStartReason => NotSignaledOrStarted,
    TxTaskRerunReason => NotRerun,
    TxWorkflowRerunReason => NotRerun,
    TxKeyedRerunReason => NotRerun,
);

macro_rules! attempt_keyed_maybe_from {
    ($($maybe:ident<$param:ident: $bound:path> => $outcome:ident, runs: |$value:ident| $runs:expr),* $(,)?) => {
        $(
            impl<E, $param: $bound> From<$maybe<$param, LostReply<RepairBySameCall>>> for AttemptStop<E> {
                fn from($value: $maybe<$param, LostReply<RepairBySameCall>>) -> AttemptStop<E> {
                    AttemptStop::CallFailed(AttemptCallFailure::Maybe {
                        outcome: OutcomeKind::$outcome,
                        runs: $runs,
                        reason: ReasonFacts::of(&$value.reason),
                    })
                }
            }
        )*
    };
}

attempt_keyed_maybe_from!(
    MaybeSent<R: RunRef> => MaybeSent, runs: |maybe| vec![maybe.run.to_run_id()],
    MaybeBatchSent<R: RunRef> => MaybeBatchSent, runs: |maybe| maybe.runs.iter().map(|run| run.to_run_id()).collect(),
    MaybeStarted<R: RunRef> => MaybeStarted, runs: |maybe| vec![maybe.run.to_run_id()],
    MaybeBatchStarted<R: RunRef> => MaybeBatchStarted, runs: |maybe| maybe.runs.iter().map(|run| run.to_run_id()).collect(),
    MaybeSignaled<R: Send> => MaybeSignaled, runs: |maybe| vec![RunId::Workflow(maybe.run_id.clone())],
);

impl<E, W: WorkflowRef, R> From<MaybeSignaledOrStarted<W, R, LostReply<RepairBySameCall>>>
    for AttemptStop<E>
{
    fn from(maybe: MaybeSignaledOrStarted<W, R, LostReply<RepairBySameCall>>) -> AttemptStop<E> {
        AttemptStop::CallFailed(AttemptCallFailure::Maybe {
            outcome: OutcomeKind::MaybeSignaledOrStarted,
            runs: vec![maybe.run.to_run_id()],
            reason: ReasonFacts::of(&maybe.reason),
        })
    }
}

/// Why a durable body stops with no output. The body returns `Result<T, RunStop<E>>`: a declared error becomes a stop
/// with `.into()`, and so do a step that did not complete (`failure.into()`) and the failed outcome of a `ctx` call.
/// A body also returns the declared-error outcome of a step or child as `RunStop::ReturnedDeclaredError`, which ends
/// the run with `FailedOutcomeReturned`.
/// `?` passes the failure of a step or a child up unchanged: a declared error ends the run with that error, and a step
/// that did not complete is the cause of the end of the run. It compiles when the step declares the error type of the
/// run, or no error. For another error type `?` does not compile: the author maps the error, and a declared error that a
/// task adds later fails the build on that line.
#[derive(Debug, Clone, PartialEq)]
pub enum RunStop<E> {
    /// The run fails with a declared error.
    Failed(E),
    /// The body returned the declared-error outcome of a step or child (`FailedOutcomeReturned`). The outcome names
    /// the declared error as its cause.
    ReturnedDeclaredError(E),
    /// The run fails because a step or a child did not complete; the cause names the step.
    StepNotCompleted(StepNotCompleted),
    /// The run fails with the failed outcome of a `ctx` call (`FailedOutcomeReturned`).
    CallFailed(CallFailure),
    /// The body accepted the end request: the run ends cancelled.
    CancelledByEndRequest(EndRunCancelled),
    /// The body rolls over into a new segment.
    NewSegment(NewSegment),
}

impl<E: HorsiesError> From<E> for RunStop<E> {
    fn from(error: E) -> RunStop<E> {
        RunStop::Failed(error)
    }
}

macro_rules! step_stop_from {
    ($($reason:ident => $variant:ident),* $(,)?) => {$(
        impl<E> From<NotCompleted<$reason>> for RunStop<E> {
            fn from(failure: NotCompleted<$reason>) -> RunStop<E> {
                RunStop::StepNotCompleted(StepNotCompleted::$variant(failure))
            }
        }
        /// `?` on a step or a child whose declared error is the error of the run, or that has none. A step with another
        /// declared error has no conversion.
        impl<E, S: ErrorOfRun<E>> From<StepError<S, $reason>> for RunStop<E> {
            fn from(failure: StepError<S, $reason>) -> RunStop<E> {
                match failure {
                    StepError::Failed(error) => RunStop::Failed(error.into_error_of_run()),
                    StepError::NotCompleted(failure) => RunStop::StepNotCompleted(StepNotCompleted::$variant(failure)),
                }
            }
        }
    )*};
}

step_stop_from!(StepEndReason => Step, DurableChildEndReason => DurableChild, GraphChildEndReason => GraphChild);

impl<E> From<NewSegment> for RunStop<E> {
    fn from(segment: NewSegment) -> RunStop<E> {
        RunStop::NewSegment(segment)
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Durable functions
// ---------------------------------------------------------------------------------------------------------------------

/// What a child run does when its parent ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChildAtParentEnd {
    Cancel,
    KeepRunning,
}

/// A call of `start_steps_with_end_hooks`: the call, with 0 to 8 hooks that start when its step ends.
pub type CallWithEndHooks<In, T, E> =
    (StepCall<In, T, E>, Vec<EndHook<StepEndHookInput<In, T, E>>>);

/// The input of a step end hook of a child step of `S`.
pub type ChildStepEndHookInput<S> = StepEndHookInput<
    <<S as ChildCall>::Run as RunRef>::Input,
    <<S as ChildCall>::Run as RunRef>::Output,
    <<S as ChildCall>::Run as RunRef>::Error,
    <<S as ChildCall>::Run as RunRef>::ChildEndReason,
>;

/// What a wait does with its members that have not finished when its answer comes, also when `until` passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unfinished {
    /// They go on: a step or a child that the body does not stop runs to its end.
    LetRun,
    /// The open steps and children among them are stopped, as `stop_steps` does. The answer comes when they have ended,
    /// so the body never goes on beside one. At most 1,000 members are steps or children.
    Stop,
}

/// The waits of a durable body with the option [`Unfinished`]: `ctx.unfinished(Unfinished::Stop).wait(member, until)`,
/// and `.wait_first_list(members, until)`.
#[derive(Debug)]
#[must_use = "the option belongs to the wait that comes after it"]
pub struct UnfinishedWait<'c> {
    context: &'c WorkflowContext,
    unfinished: Unfinished,
}

impl Unfinished {
    /// The option in the form of the core.
    fn other_members(self) -> OtherMembers {
        match self {
            Unfinished::LetRun => OtherMembers::LetRun,
            Unfinished::Stop => OtherMembers::Stop,
        }
    }
}

impl UnfinishedWait<'_> {
    /// Waits for one member, or for `until` (a `Duration` from now, or an instant).
    pub async fn wait<M: AnyWaitMember>(
        &self,
        member: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answer> {
        let wire = member
            .to_wait_member_wire(CallName::Wait)
            .unwrap_or_else(|invalid| durable_calls::defect_on_invalid(CallName::Wait, invalid));
        let answer = durable_calls::run_wait_first(
            &self.context.inner,
            vec![wire],
            crate::sealed::BoundSource::to_bound(&until),
            self.unfinished.other_members(),
        )
        .await;
        let codec = self.context.inner.codec.as_ref();
        self.context.inner.reading(|| match answer {
            WaitFirstAnswer::TimeReached { reached_at } => {
                BoundedWaitAnswer::TimeReached(TimeReached { reached_at })
            }
            came @ (WaitFirstAnswer::StepEnded { .. }
            | WaitFirstAnswer::SignalReceived { .. }
            | WaitFirstAnswer::EndRequested { .. }
            | WaitFirstAnswer::Changed { .. }) => {
                BoundedWaitAnswer::Member(member.decode_first(came, codec))
            }
        })
    }
    /// Waits for the first member of a runtime-length list that comes, or for `until` (a `Duration` from now, or an
    /// instant).
    pub async fn wait_first_list<M: AnyWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> FirstOfList<M::Answer> {
        let until = crate::sealed::BoundSource::to_bound(&until);
        self.context
            .first_of_list(members, until, self.unfinished.other_members())
            .await
    }
}

/// The context of an `async fn` durable body. Every call is recorded; a replay gives the recorded answer. The body
/// must not read the clock, randomness, files, the network or the database directly (`#[horsies::workflow]` scans).
#[derive(Debug)]
pub struct WorkflowContext {
    pub(crate) inner: DurableInner,
}

impl WorkflowContext {
    /// Runs a task as a queued step (its call carries the start bound and the priority) and waits for its end.
    pub async fn run_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: StepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        durable_calls::run_step(&self.inner, call, std::iter::empty()).await
    }
    /// As `run_step`, with 1 to 8 end hooks that start when the step ends.
    pub async fn run_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: StepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        durable_calls::run_step(&self.inner, call, hooks).await
    }
    /// Starts a queued step and does not wait; wait on the [`Pending`].
    pub async fn start_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: StepCall<In, T, E>,
    ) -> Pending<StepOutcome<T, E>> {
        durable_calls::start_step(&self.inner, call, std::iter::empty()).await
    }
    /// As `start_step`, with 1 to 8 end hooks.
    pub async fn start_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: StepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Pending<StepOutcome<T, E>> {
        durable_calls::start_step(&self.inner, call, hooks).await
    }
    /// Starts one queued step for each of `calls` (1 to 10,000 calls of one task) and does not wait. Gives their
    /// [`Pending`] in the order of the calls, for `wait_all_list`. A call that a full run limit or a passed start bound refuses
    /// is a step that failed; the other calls start.
    pub async fn start_steps<In: Value, T: Value, E: HorsiesError>(
        &self,
        calls: Vec<StepCall<In, T, E>>,
    ) -> Vec<Pending<StepOutcome<T, E>>> {
        let calls = calls.into_iter().map(|call| (call, Vec::new())).collect();
        durable_calls::start_steps(&self.inner, calls).await
    }
    /// As `start_steps`, with 0 to 8 end hooks for each call.
    pub async fn start_steps_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        calls: Vec<CallWithEndHooks<In, T, E>>,
    ) -> Vec<Pending<StepOutcome<T, E>>> {
        durable_calls::start_steps(&self.inner, calls).await
    }
    /// Runs a short task in the wake-up's own seat, with no queue round trip (an isolated or limited task is a check
    /// problem). Its call (`Task::inline_call`) has no deadline and no priority.
    pub async fn run_inline_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: InlineStepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        durable_calls::run_inline_step(&self.inner, call, std::iter::empty()).await
    }
    /// As `run_inline_step`, with 1 to 8 end hooks.
    pub async fn run_inline_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: InlineStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        durable_calls::run_inline_step(&self.inner, call, hooks).await
    }
    /// Reads and writes tables of the horsies database in the step's transaction: once, with the record of the step.
    pub async fn run_database_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        durable_calls::run_database_step(&self.inner, call, std::iter::empty()).await
    }
    /// As `run_database_step`, with 1 to 8 end hooks.
    pub async fn run_database_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        durable_calls::run_database_step(&self.inner, call, hooks).await
    }
    /// Runs a child workflow (cancelled if this run ends) and waits for its end. A graph child can end
    /// `EndJoinNotMet`.
    pub async fn run_child<S: ChildCall>(&self, call: S) -> ChildOutcome<S::Run>
    where
        S::Run: StartCallRunTypes,
    {
        durable_calls::run_child(&self.inner, call, std::iter::empty()).await
    }
    /// As `run_child`, with 1 to 8 end hooks.
    pub async fn run_child_with_end_hooks<S: ChildCall>(
        &self,
        call: S,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildOutcome<S::Run>
    where
        S::Run: StartCallRunTypes,
    {
        durable_calls::run_child(&self.inner, call, hooks).await
    }
    /// Starts a child workflow and does not wait; `when_parent_ends` says whether it is cancelled or keeps running
    /// when this run ends.
    pub async fn start_child<S: ChildCall>(
        &self,
        call: S,
        when_parent_ends: ChildAtParentEnd,
    ) -> ChildPending<ChildOutcome<S::Run>, S::Run>
    where
        S::Run: StartCallRunTypes,
    {
        durable_calls::start_child(&self.inner, call, when_parent_ends, std::iter::empty()).await
    }
    /// As `start_child`, with 1 to 8 end hooks.
    pub async fn start_child_with_end_hooks<S: ChildCall>(
        &self,
        call: S,
        when_parent_ends: ChildAtParentEnd,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildPending<ChildOutcome<S::Run>, S::Run>
    where
        S::Run: StartCallRunTypes,
    {
        durable_calls::start_child(&self.inner, call, when_parent_ends, hooks).await
    }
    /// Sends a task run that lives outside this run; the run does not wait for it. Recorded, so no lost reply: one
    /// failed fact, `Err(reason)`.
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedNewRunReason> {
        crate::recorded_calls::send(&self.inner, call).await
    }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<KeyedSent<TaskRunRef<In, T, E>>, RecordedKeyedNewRunReason> {
        crate::recorded_calls::send_keyed(&self.inner, call, key).await
    }
    pub async fn start<S: StartCall>(
        &self,
        call: S,
    ) -> Result<Started<S::Run>, RecordedNewRunReason> {
        crate::recorded_calls::start(&self.inner, call).await
    }
    pub async fn start_keyed<S: StartCall>(
        &self,
        call: S,
        key: Once,
    ) -> Result<KeyedStarted<S::Run>, RecordedKeyedNewRunReason> {
        crate::recorded_calls::start_keyed(&self.inner, call, key).await
    }
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<Signaled<R>, RecordedSignalReason> {
        crate::recorded_calls::signal(&self.inner, run, signal).await
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction. Recorded.
    /// The dedup key is optional here: the record of this run holds the call, so a replay sends no second signal.
    pub async fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignaledOrStarted<S::Run, R>, RecordedSignalOrStartReason> {
        crate::recorded_calls::signal_or_start(&self.inner, call, key, signal).await
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, RecordedReadReason> {
        crate::recorded_calls::state(&self.inner, run).await
    }
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, RecordedPublishedReadReason> {
        crate::recorded_calls::published(&self.inner, run, value).await
    }
    /// Publishes the latest value of a declared name. No outcome. A value over the registered limit
    /// (`Cluster::stored_value_limit_bytes`) quarantines the run.
    pub async fn publish<V: Value>(&self, value: PublishedValue<V>, current: V) {
        durable_calls::publish(&self.inner, value, current).await;
    }
    /// Sends the reply to a received signal. A second reply to one signal is a defect (a panic with
    /// `HorsiesDefect`).
    pub async fn reply<P, R: Value>(&self, received: &SignalReceived<P, R>, value: R) {
        crate::recorded_calls::reply(&self.inner, received, value).await;
    }
    /// Waits for one member, or for `until` (a `Duration` from now, or an instant). A member that has not finished goes on:
    /// `ctx.unfinished(Unfinished::Stop).wait(member, until)` stops it.
    pub async fn wait<M: AnyWaitMember>(
        &self,
        member: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answer> {
        self.unfinished(Unfinished::LetRun)
            .wait(member, until)
            .await
    }
    /// The wait for one member with a choice of what happens to a member that has not finished.
    pub fn unfinished(&self, unfinished: Unfinished) -> UnfinishedWait<'_> {
        UnfinishedWait {
            context: self,
            unfinished,
        }
    }
    /// The wait that `wait_first!` writes: `Answer` is `FirstOf2` to `FirstOf8`, by the position of the member.
    #[doc(hidden)]
    pub async fn first_of_named_members<M: WaitFirstMembers>(
        &self,
        members: M,
        until: impl TimeBound,
        unfinished: Unfinished,
    ) -> M::Answer {
        let until = crate::sealed::BoundSource::to_bound(&until);
        self.first_of(members, until, unfinished.other_members())
            .await
    }
    /// Waits for the first member of a runtime-length list that comes, or for `until` (a `Duration` from now, or an
    /// instant). The other members go on: `ctx.unfinished(Unfinished::Stop).wait_first_list(members, until)` stops them.
    pub async fn wait_first_list<M: AnyWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> FirstOfList<M::Answer> {
        let until = crate::sealed::BoundSource::to_bound(&until);
        self.first_of_list(members, until, OtherMembers::LetRun)
            .await
    }
    /// Waits for every pending member (1 to 8); answers their ends in order.
    pub async fn wait_all<M: WaitAllMembers>(&self, pending: M) -> M::Answers {
        let wires = pending.to_pending_wires();
        let answer = durable_calls::run_wait_all(&self.inner, wires, Vec::new(), None).await;
        self.inner.reading(|| match answer {
            WaitAllAnswer::AllEnded { members } => pending.decode_pending_tuple(members),
            other @ (WaitAllAnswer::EarlySignal { .. }
            | WaitAllAnswer::EarlyEndRequest { .. }
            | WaitAllAnswer::TimeReached { .. }) => crate::link::defect(
                "wait_all".to_owned(),
                format!("an unbounded wait_all got the answer {other:?}"),
            ),
        })
    }
    /// Waits for every member (1 to 8), or stops at `until`. Never stops the other work.
    pub async fn wait_all_until<M: BoundedWaitMembers>(
        &self,
        members: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answers> {
        let wires = members
            .to_bounded_wires(CallName::Wait)
            .unwrap_or_else(|invalid| durable_calls::defect_on_invalid(CallName::Wait, invalid));
        let bound = crate::sealed::BoundSource::to_bound(&until);
        let answer = durable_calls::run_wait_all(&self.inner, wires, Vec::new(), Some(bound)).await;
        let codec = self.inner.codec.as_ref();
        self.inner.reading(|| {
            bounded_answer("wait_all_until", answer, |answers| {
                members.decode_wait_all_tuple(answers, codec)
            })
        })
    }
    /// Waits for every member (1 to 8), or stops early when a signal of `early` (such as `EndRequest::arrival()`) comes
    /// or `until` passes. `early` is one arrival, or a tuple of 2 to 7.
    pub async fn wait_all_or_signal<M: BoundedWaitMembers, E: EarlySignals>(
        &self,
        members: M,
        early: E,
        until: impl TimeBound,
    ) -> E::Answer<M::Answers> {
        let wires = members
            .to_bounded_wires(CallName::Wait)
            .unwrap_or_else(|invalid| durable_calls::defect_on_invalid(CallName::Wait, invalid));
        let early_wires = early
            .early_wires(CallName::Wait)
            .unwrap_or_else(|invalid| durable_calls::defect_on_invalid(CallName::Wait, invalid));
        let bound = crate::sealed::BoundSource::to_bound(&until);
        let answer =
            durable_calls::run_wait_all(&self.inner, wires, early_wires, Some(bound)).await;
        let codec = self.inner.codec.as_ref();
        self.inner.reading(|| {
            early.decode_early(answer, |answers| {
                members.decode_wait_all_tuple(answers, codec)
            })
        })
    }
    /// Waits for every pending step or child member of one type (1 to 10,000).
    #[must_use = "each member of the list ended with its own outcome"]
    pub async fn wait_all_list<P: WaitAllMember>(&self, pending: Vec<P>) -> Vec<P::Answer> {
        let wires = pending
            .iter()
            .map(ops::WaitAllPendingOps::pending_wire)
            .collect();
        let answer = durable_calls::run_wait_all(&self.inner, wires, Vec::new(), None).await;
        self.inner.reading(|| match answer {
            WaitAllAnswer::AllEnded { members } => answers_of_list(
                "wait_all_list",
                &pending,
                members,
                ops::WaitAllPendingOps::decode_pending_item,
            ),
            other @ (WaitAllAnswer::EarlySignal { .. }
            | WaitAllAnswer::EarlyEndRequest { .. }
            | WaitAllAnswer::TimeReached { .. }) => crate::link::defect(
                "wait_all_list".to_owned(),
                format!("an unbounded wait_all_list got the answer {other:?}"),
            ),
        })
    }
    /// Waits for every member of a list of one type (1 to 10,000), or stops at `until`.
    pub async fn wait_all_list_until<M: BoundedWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<Vec<M::Answer>> {
        let wires = member_wires(&members);
        let bound = crate::sealed::BoundSource::to_bound(&until);
        let answer = durable_calls::run_wait_all(&self.inner, wires, Vec::new(), Some(bound)).await;
        let codec = self.inner.codec.as_ref();
        self.inner.reading(|| {
            let wait = "wait_all_list_until";
            bounded_answer(wait, answer, |answers| {
                answers_of_list(wait, &members, answers, |member, answer| {
                    member.decode_all_item(answer, codec)
                })
            })
        })
    }
    /// As `wait_all_list_until`, stopping early when a signal of `early` comes: one arrival, or a tuple of 2 to 7.
    pub async fn wait_all_list_or_signal<M: BoundedWaitMember, E: EarlySignals>(
        &self,
        members: Vec<M>,
        early: E,
        until: impl TimeBound,
    ) -> E::Answer<Vec<M::Answer>> {
        let wires = member_wires(&members);
        let early_wires = early
            .early_wires(CallName::Wait)
            .unwrap_or_else(|invalid| durable_calls::defect_on_invalid(CallName::Wait, invalid));
        let bound = crate::sealed::BoundSource::to_bound(&until);
        let answer =
            durable_calls::run_wait_all(&self.inner, wires, early_wires, Some(bound)).await;
        let codec = self.inner.codec.as_ref();
        self.inner.reading(|| {
            early.decode_early(answer, |answers| {
                answers_of_list(
                    "wait_all_list_or_signal",
                    &members,
                    answers,
                    |member, answer| member.decode_all_item(answer, codec),
                )
            })
        })
    }
    /// Asks the open steps (`StoppedByWorkflowCode`) and child runs (`CancelledByParent`) to stop. An item that ended
    /// keeps its outcome. 1 to 8 members.
    pub async fn stop_steps<M: WaitAllMembers>(&self, pending: M) {
        durable_calls::stop_steps(&self.inner, pending.handles()).await;
    }
    /// As `stop_steps`, for a list (1 to 1,000).
    pub async fn stop_steps_list<P: WaitAllMember>(&self, items: Vec<P>) {
        let handles = items
            .iter()
            .map(ops::WaitAllPendingOps::core_handle)
            .collect();
        durable_calls::stop_steps(&self.inner, handles).await;
    }
    /// Durable sleep until `until` (a `Duration` from now, or an instant).
    pub async fn sleep(&self, until: impl TimeBound) {
        durable_calls::sleep(&self.inner, crate::sealed::BoundSource::to_bound(&until)).await;
    }
    /// Runs `compute` once and records its value; a replay gives the recorded value. For a local computation that
    /// differs between runs (a random value). `compute` does no I/O and calls no horsies (a step does I/O). Over the
    /// recorded value maximum: `InvalidCall` (`ValueTooLarge`).
    pub async fn record<V: Value>(
        &self,
        compute: impl FnOnce() -> V + Send,
    ) -> Result<V, InvalidCall<RecordedValueInvalid>> {
        durable_calls::record(&self.inner, compute).await
    }
    /// The recorded current UTC time (the same in every replay).
    pub async fn now(&self) -> Timestamp {
        durable_calls::now(&self.inner).await
    }
    /// A recorded random UUID (the same in every replay).
    pub async fn new_id(&self) -> uuid::Uuid {
        durable_calls::new_id(&self.inner).await
    }
    /// Records and answers whether `patch` applies to this run: true in a run that first asks for it after the deploy
    /// that adds the patch, false in a run that passed that first call before the deploy. The first call decides: each
    /// later call gives the same answer, until a new segment.
    pub async fn patch_applies(&self, patch: Patch) -> bool {
        durable_calls::patch_applies(&self.inner, patch.name()).await
    }
    /// The steps left in the current segment before the run must roll over with `new_segment`.
    pub fn segment_steps_left(&self) -> u32 {
        durable_calls::segment_steps_left(&self.inner)
    }
    /// Rolls this run over into a fresh segment of durable function `D` (the same workflow name; this or another
    /// registered version) with `input`. Wait for or stop every open step first, or this gives
    /// `NewSegmentWithOpenSteps`. Return the [`NewSegment`] as the stop of the body (`Err(segment.into())`), right
    /// after this call: an input over the stored value limit gives `InvalidCall` (`ValueTooLarge`), but with another
    /// `ctx` call between the two it holds the run (`WorkflowCodeRaised`).
    pub fn new_segment<D: DurableFunction>(
        &self,
        input: D::Input,
    ) -> Result<NewSegment, NewSegmentReason> {
        durable_calls::new_segment(&self.inner, D::NAME, D::VERSION, &input)
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        &self.inner.origin
    }
    /// The origin of the root run of this run's tree (a rerun starts a new tree).
    pub fn root_origin(&self) -> &Origin {
        &self.inner.root_origin
    }
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, R::RecordedCancelReason> {
        R::recorded_cancel::<R::RecordedCancelReason>(&self.inner, run, how, reason).await
    }
    pub async fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        crate::recorded_calls::pause(
            &self.inner,
            &crate::recorded_calls::OtherRun::of(run),
            reason,
        )
        .await
    }
    pub async fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        crate::recorded_calls::resume(
            &self.inner,
            &crate::recorded_calls::OtherRun::of(run),
            reason,
        )
        .await
    }
    pub async fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, RecordedUnblockReason> {
        crate::recorded_calls::unblock(
            &self.inner,
            &crate::recorded_calls::OtherRun::of(run),
            quarantine,
            reason,
        )
        .await
    }
    /// Ends the workflow run as failed (`FailedByRun`) and cancels its open steps.
    pub async fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        crate::recorded_calls::fail(
            &self.inner,
            &crate::recorded_calls::OtherRun::of(run),
            running_steps,
            reason,
        )
        .await
    }
    /// Asks a durable-function run to end (`window` above 0).
    pub async fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestAnswer, RecordedRequestEndReason> {
        crate::recorded_calls::request_end(
            &self.inner,
            &crate::recorded_calls::OtherRun::of_durable(run),
            window,
            reason,
        )
        .await
    }
    /// Moves an open durable-function run to `version` (checked by replay).
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, RecordedVersionMoveReason> {
        crate::recorded_calls::move_to_version(
            &self.inner,
            &crate::recorded_calls::OtherRun::of_durable(run),
            version,
            reason,
        )
        .await
    }
}

impl WorkflowContext {
    /// The first of `members` or `until`, with `others` for the members that did not come first.
    async fn first_of<M: WaitFirstMembers>(
        &self,
        members: M,
        until: Bound,
        others: OtherMembers,
    ) -> M::Answer {
        let wires = members
            .to_wait_wires(CallName::Wait)
            .unwrap_or_else(|invalid| durable_calls::defect_on_invalid(CallName::Wait, invalid));
        let answer = durable_calls::run_wait_first(&self.inner, wires, until, others).await;
        let codec = self.inner.codec.as_ref();
        self.inner
            .reading(|| members.decode_wait_first(answer, codec))
    }
    /// As `first_of`, for a runtime-length list.
    async fn first_of_list<M: AnyWaitMember>(
        &self,
        members: Vec<M>,
        until: Bound,
        others: OtherMembers,
    ) -> FirstOfList<M::Answer> {
        let wires = member_wires(&members);
        let answer = durable_calls::run_wait_first(&self.inner, wires, until, others).await;
        let codec = self.inner.codec.as_ref();
        self.inner
            .reading(|| decode_wait_first_list(&members, answer, codec))
    }
    pub(crate) fn new(
        handle: horsies_core::host::DurableContextHandle,
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        codec: std::sync::Arc<dyn CoreValueCodec>,
        workflow_name: &'static str,
        suspend_mode: SuspendMode,
    ) -> WorkflowContext {
        WorkflowContext {
            inner: DurableInner::new(handle, specs, codec, workflow_name, suspend_mode),
        }
    }

    /// A context whose calls read `answers` in order. It has no run and no database.
    #[cfg(test)]
    pub(crate) fn recorded(
        answers: durable_calls::CoreContext,
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        codec: std::sync::Arc<dyn CoreValueCodec>,
        workflow_name: &'static str,
    ) -> WorkflowContext {
        WorkflowContext {
            inner: DurableInner {
                handle: answers,
                specs,
                codec,
                origin: Origin::SentByCaller,
                root_origin: Origin::SentByCaller,
                workflow_name,
                suspend_mode: SuspendMode::BlockingUnwind,
                end_run_cancelled: std::sync::Arc::default(),
            },
        }
    }

    /// The slot that holds the end request that the body accepted, so that the body adapter can end the run cancelled.
    pub(crate) fn end_run_cancelled_slot(
        &self,
    ) -> std::sync::Arc<std::sync::Mutex<Option<horsies_core::host::EndRunCancelled>>> {
        std::sync::Arc::clone(&self.inner.end_run_cancelled)
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// End hook inputs
// ---------------------------------------------------------------------------------------------------------------------

/// The input of a run end hook of a durable function: the run, its input and how it ended.
#[derive(Debug, PartialEq)]
#[non_exhaustive]
pub struct RunEndHookInput<In, T, E> {
    pub run: DurableRunRef<In, T, E>,
    pub input: In,
    pub end: Result<T, StepError<E, DurableRunEndReason>>,
}

/// The input of a run end hook of a graph: the run, its input and how it ended.
#[derive(Debug, PartialEq)]
#[non_exhaustive]
pub struct GraphRunEndHookInput<In, T> {
    pub run: GraphRunRef<In, T>,
    pub input: In,
    pub end: Result<T, StepError<NoError, GraphRunEndReason>>,
}

/// How a step ended, as its step end hook sees it.
#[derive(Debug, PartialEq)]
pub enum StepEnd<T, E, N> {
    /// The step's task run or child run ended.
    Ended(Result<T, StepError<E, N>>),
    /// The parent run ended and left the step's child run, which keeps running.
    ChildKeptRunning {
        child: WorkflowRunId,
        parent_ended_at: Timestamp,
    },
}

/// The input of a step end hook: the run, the 1-based step number, the step's input, and how the step ended. `N`:
/// the reasons of `NotCompleted` of the step's kind (`DurableChildEndReason`, `GraphChildEndReason` for a child).
#[derive(Debug, PartialEq)]
#[non_exhaustive]
pub struct StepEndHookInput<In, T, E, N = StepEndReason> {
    pub run_id: WorkflowRunId,
    pub step: u32,
    pub input: In,
    pub end: StepEnd<T, E, N>,
}

/// The workflow name of the run of a sample (`for_check`): the workflow that has the hook names the graph of the sample, so
/// the sample cannot name the workflow.
const WORKFLOW_OF_A_SAMPLE: &str = "sample_of_a_check";

/// The run id of a sample: zeros.
fn run_of_a_sample() -> WorkflowRunId {
    WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(uuid::Uuid::nil()))
}

impl<In, T, E> RunEndHookInput<In, T, E> {
    /// A sample for the check input of a graph that a run end hook starts: a run with the input `input` that ended with
    /// `end`. `run` has an id of zeros, the name `sample_of_a_check` and version 1.
    pub fn for_check(
        input: In,
        end: Result<T, StepError<E, DurableRunEndReason>>,
    ) -> RunEndHookInput<In, T, E> {
        RunEndHookInput {
            run: DurableRunRef::of_parts(run_of_a_sample(), WORKFLOW_OF_A_SAMPLE.to_owned(), 1),
            input,
            end,
        }
    }

    /// How the run ended: a declared error and a system failure are `Failed`.
    pub fn end_kind(&self) -> RunEndKind {
        match &self.end {
            Ok(_) => RunEndKind::Completed,
            Err(StepError::Failed(_)) => RunEndKind::Failed,
            Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
                DurableRunEndReason::BuiltInFailure(_)
                | DurableRunEndReason::FailedOutcomeReturned(_) => RunEndKind::Failed,
                DurableRunEndReason::Cancelled(_) => RunEndKind::Cancelled,
                DurableRunEndReason::DeadlinePassed(_) => RunEndKind::DeadlinePassed,
            },
        }
    }
}

impl<In, T> GraphRunEndHookInput<In, T> {
    /// A sample for the check input of a graph that the run end hook of a graph starts, as [`RunEndHookInput::for_check`].
    pub fn for_check(
        input: In,
        end: Result<T, StepError<NoError, GraphRunEndReason>>,
    ) -> GraphRunEndHookInput<In, T> {
        GraphRunEndHookInput {
            run: GraphRunRef::of_parts(run_of_a_sample(), WORKFLOW_OF_A_SAMPLE.to_owned(), 1),
            input,
            end,
        }
    }

    /// How the graph run ended: a system failure and an end join that was not met are `Failed`.
    pub fn end_kind(&self) -> RunEndKind {
        match &self.end {
            Ok(_) => RunEndKind::Completed,
            Err(StepError::Failed(never)) => match *never {},
            Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
                GraphRunEndReason::BuiltInFailure(_)
                | GraphRunEndReason::FailedOutcomeReturned(_)
                | GraphRunEndReason::EndJoinNotMet(_) => RunEndKind::Failed,
                GraphRunEndReason::Cancelled(_) => RunEndKind::Cancelled,
                GraphRunEndReason::DeadlinePassed(_) => RunEndKind::DeadlinePassed,
            },
        }
    }
}

impl<In, T, E, N> StepEndHookInput<In, T, E, N> {
    /// A sample for the check input of a graph that a step end hook starts: step 1 of a run with an id of zeros, with the
    /// input `input`, that ended with `end`.
    pub fn for_check(input: In, end: StepEnd<T, E, N>) -> StepEndHookInput<In, T, E, N> {
        StepEndHookInput {
            run_id: run_of_a_sample(),
            step: 1,
            input,
            end,
        }
    }
}

impl<In, T, E, N: crate::error_codec::EndReasonWire> StepEndHookInput<In, T, E, N> {
    /// How the step ended. A step end hook starts after the step ended, or after the parent run ended and the child kept running, so a skipped node is a defect.
    pub fn end_kind(&self) -> StepEndKind {
        use crate::error_codec::EndWire;
        match &self.end {
            StepEnd::ChildKeptRunning { .. } => StepEndKind::ChildKeptRunning,
            StepEnd::Ended(Ok(_)) => StepEndKind::Completed,
            StepEnd::Ended(Err(StepError::Failed(_))) => StepEndKind::Failed,
            StepEnd::Ended(Err(StepError::NotCompleted(not_completed))) => {
                match not_completed.reason.to_wire() {
                    EndWire::BuiltInFailure { .. }
                    | EndWire::FailedOutcomeReturned { .. }
                    | EndWire::EndJoinNotMet { .. } => StepEndKind::Failed,
                    EndWire::Cancelled { .. } => StepEndKind::Cancelled,
                    EndWire::DeadlinePassed { .. } => StepEndKind::DeadlinePassed,
                    EndWire::ChildStepKeptRunning { .. } => StepEndKind::ChildKeptRunning,
                    EndWire::NodeSkipped { node } => crate::link::defect(
                        "StepEndHookInput::end_kind".to_owned(),
                        format!(
                            "a step end hook got the skipped node `{node}`; a skipped node has no step end"
                        ),
                    ),
                }
            }
        }
    }
}

impl<In: serde::Serialize, T: serde::Serialize, E: Send + Sync + 'static> serde::Serialize
    for RunEndHookInput<In, T, E>
{
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_run_end_hook(
            (
                self.run.id(),
                self.run.workflow_name_str(),
                self.run.workflow_version_opt().unwrap_or_else(|| {
                    crate::link::defect(
                        "run end hook input".to_owned(),
                        "cannot serialize a run end hook whose ref carries no workflow version"
                            .to_owned(),
                    )
                }),
            ),
            &self.input,
            &self.end,
            serializer,
        )
    }
}
impl<'de, In: serde::de::DeserializeOwned, T: serde::de::DeserializeOwned, E: Send + Sync + 'static>
    serde::Deserialize<'de> for RunEndHookInput<In, T, E>
{
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let parts = crate::error_codec::deserialize_run_end_hook::<In, T, E, DurableRunEndReason, D>(
            deserializer,
        )?;
        Ok(RunEndHookInput {
            run: DurableRunRef::of_parts(parts.run_id, parts.workflow_name, parts.workflow_version),
            input: parts.input,
            end: parts.end,
        })
    }
}
impl<In: serde::Serialize, T: serde::Serialize> serde::Serialize for GraphRunEndHookInput<In, T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_run_end_hook(
            (
                self.run.id(),
                self.run.workflow_name_str(),
                self.run.workflow_version_opt().unwrap_or_else(|| {
                    crate::link::defect(
                        "run end hook input".to_owned(),
                        "cannot serialize a run end hook whose ref carries no workflow version"
                            .to_owned(),
                    )
                }),
            ),
            &self.input,
            &self.end,
            serializer,
        )
    }
}
impl<'de, In: serde::de::DeserializeOwned, T: serde::de::DeserializeOwned> serde::Deserialize<'de>
    for GraphRunEndHookInput<In, T>
{
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let parts =
            crate::error_codec::deserialize_run_end_hook::<In, T, NoError, GraphRunEndReason, D>(
                deserializer,
            )?;
        Ok(GraphRunEndHookInput {
            run: GraphRunRef::of_parts(parts.run_id, parts.workflow_name, parts.workflow_version),
            input: parts.input,
            end: parts.end,
        })
    }
}
impl<
    In: serde::Serialize,
    T: serde::Serialize,
    E: Send + Sync + 'static,
    N: crate::error_codec::EndReasonWire,
> serde::Serialize for StepEndHookInput<In, T, E, N>
{
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_step_end_hook(
            &self.run_id,
            self.step,
            &self.input,
            &self.end,
            serializer,
        )
    }
}
impl<
    'de,
    In: serde::de::DeserializeOwned,
    T: serde::de::DeserializeOwned,
    E: Send + Sync + 'static,
    N: crate::error_codec::EndReasonWire,
> serde::Deserialize<'de> for StepEndHookInput<In, T, E, N>
{
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (run, step, input, end) =
            crate::error_codec::deserialize_step_end_hook::<In, T, E, N, D>(deserializer)?;
        Ok(StepEndHookInput {
            run_id: run,
            step,
            input,
            end,
        })
    }
}

#[cfg(test)]
mod step_failure_passed_up_tests {
    use super::*;
    use crate::error_codec::{EndReasonWire, EndWire};

    /// The declared error of the step and of the run, as `#[derive(HorsiesError)]` writes its conversion.
    #[derive(Debug, Clone, PartialEq)]
    struct OutOfStock;

    impl ErrorOfRun<OutOfStock> for OutOfStock {
        fn into_error_of_run(self) -> OutOfStock {
            self
        }
    }

    fn cancelled() -> EndWire {
        EndWire::Cancelled {
            cause: WorkflowRunEndCancel::ALL[0].into(),
            ended_at: "2026-12-17T10:00:00Z".parse().expect("an instant"),
        }
    }

    fn child<S: ErrorOfRun<OutOfStock>>(
        outcome: Result<u32, StepError<S, DurableChildEndReason>>,
    ) -> Result<u32, RunStop<OutOfStock>> {
        Ok(outcome? + 1)
    }

    fn step(outcome: StepOutcome<u32, OutOfStock>) -> Result<u32, RunStop<OutOfStock>> {
        Ok(outcome? + 1)
    }

    #[test]
    fn a_completed_step_gives_its_value() {
        assert_eq!(step(Ok(1)), Ok(2));
    }

    #[test]
    fn the_declared_error_of_a_step_is_the_error_of_the_run() {
        assert_eq!(
            step(Err(StepError::Failed(OutOfStock))),
            Err(RunStop::Failed(OutOfStock))
        );
    }

    #[test]
    fn a_child_that_did_not_complete_is_the_cause_of_the_end_of_the_run() {
        let failure = NotCompleted {
            reason: DurableChildEndReason::from_wire(cancelled()).expect("a listed reason"),
        };
        let stop = RunStop::StepNotCompleted(StepNotCompleted::DurableChild(failure.clone()));
        let with_error = child::<OutOfStock>(Err(StepError::NotCompleted(failure.clone())));
        let with_no_error = child::<NoError>(Err(StepError::NotCompleted(failure)));
        assert_eq!(with_error, Err(stop.clone()));
        assert_eq!(with_no_error, Err(stop));
    }
}

#[cfg(test)]
mod end_kind_tests {
    use super::*;
    use crate::error_codec::{EndReasonWire, EndWire};

    fn at() -> Timestamp {
        "2026-12-17T10:00:00Z".parse().expect("an instant")
    }

    fn run_id() -> WorkflowRunId {
        WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(uuid::Uuid::nil()))
    }

    fn durable_end(end: Result<u32, StepError<NoError, DurableRunEndReason>>) -> RunEndKind {
        RunEndHookInput {
            run: DurableRunRef::of_parts(run_id(), "flow".to_owned(), 1),
            input: (),
            end,
        }
        .end_kind()
    }

    fn durable_reason(wire: EndWire) -> Result<u32, StepError<NoError, DurableRunEndReason>> {
        Err(StepError::NotCompleted(NotCompleted {
            reason: DurableRunEndReason::from_wire(wire).expect("a listed reason"),
        }))
    }

    #[test]
    fn a_run_end_hook_input_names_how_the_run_ended() {
        let failure = EndWire::BuiltInFailure {
            cause: WorkflowRunEndFailure::ALL[0].into(),
            detail: None,
            ended_at: at(),
        };
        let cancel = EndWire::Cancelled {
            cause: WorkflowRunEndCancel::ALL[0].into(),
            ended_at: at(),
        };
        let deadline = EndWire::DeadlinePassed {
            cause: WorkflowRunEndDeadline::ALL[0].into(),
            ended_at: at(),
        };
        assert_eq!(durable_end(Ok(1)), RunEndKind::Completed);
        assert_eq!(durable_end(durable_reason(failure)), RunEndKind::Failed);
        assert_eq!(durable_end(durable_reason(cancel)), RunEndKind::Cancelled);
        assert_eq!(
            durable_end(durable_reason(deadline)),
            RunEndKind::DeadlinePassed
        );
    }

    #[test]
    fn a_graph_run_that_did_not_meet_its_end_join_ended_failed() {
        let wire = EndWire::EndJoinNotMet {
            not_completed: vec!["a".to_owned()],
            total: 1,
            ended_at: at(),
        };
        let end = Err::<u32, _>(StepError::NotCompleted(NotCompleted {
            reason: GraphRunEndReason::from_wire(wire).expect("listed"),
        }));
        let input = GraphRunEndHookInput {
            run: GraphRunRef::of_parts(run_id(), "graph".to_owned(), 1),
            input: (),
            end,
        };
        assert_eq!(input.end_kind(), RunEndKind::Failed);
    }

    fn step_end(end: StepEnd<u32, NoError, StepEndReason>) -> StepEndKind {
        StepEndHookInput {
            run_id: run_id(),
            step: 1,
            input: (),
            end,
        }
        .end_kind()
    }

    #[test]
    fn a_step_end_hook_input_names_how_the_step_ended() {
        let cancel = StepEndReason::from_wire(EndWire::Cancelled {
            cause: StepEndCancel::ALL[0].into(),
            ended_at: at(),
        })
        .expect("listed");
        assert_eq!(step_end(StepEnd::Ended(Ok(1))), StepEndKind::Completed);
        assert_eq!(
            step_end(StepEnd::Ended(Err(StepError::NotCompleted(NotCompleted {
                reason: cancel
            })))),
            StepEndKind::Cancelled
        );
        let kept = StepEnd::ChildKeptRunning {
            child: run_id(),
            parent_ended_at: at(),
        };
        assert_eq!(step_end(kept), StepEndKind::ChildKeptRunning);
    }

    #[test]
    fn a_step_end_hook_input_with_a_declared_error_ended_failed() {
        #[derive(Debug)]
        struct Declined;
        let input = StepEndHookInput::<(), u32, Declined, StepEndReason> {
            run_id: run_id(),
            step: 1,
            input: (),
            end: StepEnd::Ended(Err(StepError::Failed(Declined))),
        };
        assert_eq!(input.end_kind(), StepEndKind::Failed);
    }
}

#[cfg(test)]
mod first_of_tests {
    use super::ops::WaitFirstMembersOps;
    use super::*;

    fn received(payload: &str) -> ReceivedSignal {
        ReceivedSignal {
            signal_seq: 1,
            payload: payload.as_bytes().to_vec(),
            match_key: None,
            sent_at: "2026-12-17T10:00:00Z".parse().expect("an instant"),
            dedup_digest: uuid::Uuid::nil(),
        }
    }

    fn members() -> (
        SignalArrival<SignalReceived<u32, ()>>,
        SignalArrival<SignalReceived<String, ()>>,
    ) {
        (
            SignalArrival::of_signal("count", None),
            SignalArrival::of_signal("text", None),
        )
    }

    fn decode(
        answer: WaitFirstAnswer,
    ) -> FirstOf2<SignalReceived<u32, ()>, SignalReceived<String, ()>> {
        members().decode_wait_first(answer, crate::bodies::core_codec_of(None).as_ref())
    }

    #[test]
    fn the_member_that_came_first_is_named_by_its_position_not_by_its_payload_type() {
        match decode(WaitFirstAnswer::SignalReceived {
            member: 0,
            signal: received("7"),
        }) {
            FirstOf2::First(signal) => assert_eq!(signal.payload, 7),
            other => panic!("another member: {other:?}"),
        }
        match decode(WaitFirstAnswer::SignalReceived {
            member: 1,
            signal: received("\"a\""),
        }) {
            FirstOf2::Second(signal) => assert_eq!(signal.payload, "a"),
            other => panic!("another member: {other:?}"),
        }
    }

    #[test]
    fn the_time_bound_that_came_first_is_its_own_variant() {
        let reached_at = "2026-12-17T10:00:00Z".parse().expect("an instant");
        assert!(matches!(
            decode(WaitFirstAnswer::TimeReached { reached_at }),
            FirstOf2::TimeReached(_)
        ));
    }

    #[test]
    fn a_member_outside_the_wait_is_a_defect_that_names_the_wait() {
        let caught = std::panic::catch_unwind(|| {
            decode(WaitFirstAnswer::SignalReceived {
                member: 5,
                signal: received("1"),
            })
        });
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::HorsiesDefect>()
            .expect("a HorsiesDefect");
        assert_eq!(defect.subject, "wait_first");
    }

    #[test]
    fn a_list_wait_names_the_member_by_its_index() {
        let members = vec![
            SignalArrival::<SignalReceived<u32, ()>>::of_signal("first", None),
            SignalArrival::<SignalReceived<u32, ()>>::of_signal("second", None),
        ];
        match decode_wait_first_list(
            &members,
            WaitFirstAnswer::SignalReceived {
                member: 1,
                signal: received("9"),
            },
            crate::bodies::core_codec_of(None).as_ref(),
        ) {
            FirstOfList::First { index, answer } => {
                assert_eq!(index, 1);
                assert_eq!(answer.payload, 9);
            }
            other => panic!("another answer: {other:?}"),
        }
        let reached_at = "2026-12-17T10:00:00Z".parse().expect("an instant");
        assert!(matches!(
            decode_wait_first_list(
                &members,
                WaitFirstAnswer::TimeReached { reached_at },
                crate::bodies::core_codec_of(None).as_ref(),
            ),
            FirstOfList::TimeReached(_)
        ));
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            decode_wait_first_list(
                &members,
                WaitFirstAnswer::SignalReceived {
                    member: 2,
                    signal: received("1"),
                },
                crate::bodies::core_codec_of(None).as_ref(),
            )
        }));
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::HorsiesDefect>()
            .expect("a HorsiesDefect");
        assert_eq!(defect.subject, "wait_first_list");
    }

    #[test]
    fn a_root_origin_that_is_no_longer_stored_is_a_defect() {
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            root_origin_of(&horsies_core::host::RootOrigin::NoLongerStored)
        }));
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::HorsiesDefect>()
            .expect("a HorsiesDefect");
        assert_eq!(defect.subject, "attempt.root_origin");
    }
}
