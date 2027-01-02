//! The wake-ups of a task child: a child whose
//! init frame gives it a database runs each wake-up that the worker began
//! and sent to its seat. The child runs the workflow engine of the
//! wake-up's form on its own pool, inside the wake-up host
//! ([`WakeUpHost::run_turn`]), and reports the end with one frame.
//!
//! - The engine of the form: a durable function runs its body from the
//!   child app by name and version; a graph runs the graph engine, which
//!   calls the graph builder of the child app for the version at the
//!   run's first wake-up; a version with no builder is a defect of the
//!   client, so the child fails loud.
//!   The builder runs in the user code phase of the wake-up, the rest of
//!   the graph engine in its database phase.
//! - The code of a host program can leave work behind. A wake-up is over when
//!   nothing of its code runs any more, nor the work that the code left
//!   ([`WakeUpBodyScope`]).
//! - A durable wake-up may linger: the engine keeps its claim at a suspend
//!   whose awaited steps are in flight, and the host runs the engine again
//!   at the wake that the worker routes, or commits the suspend at the end
//!   of its linger time.
//!
//! - The database of the child ([`WakeUpDatabase`]): one pool and one
//!   cache of hook target ids, shared by its wake-ups, and in a shared child
//!   with connections for database steps a second pool, which only those steps
//!   use. A child whose init frame gives no database runs task attempts only;
//!   a wake-up sent to it is a bad parent frame.
//! - The last transaction: the durable engine commits the end of each
//!   wake-up that it runs to its end (the suspend, the yield, the end of the
//!   run, the quarantine, the new segment); the host commits only the ends
//!   that the engine did not reach (the time limit, a cancel of the worker,
//!   a transient database failure). One commit per wake-up
//!   ([`LastTransaction`]).
//! - The report: `wake_up_ended` after a committed end, `wake_up_stuck`
//!   when the body did not stop within its cancel grace after the time limit
//!   (its work can still run, so the wake-up counts for the run lease until the
//!   process ends), and `wake_up_end_not_written` when the host's commit
//!   failed: the worker then writes the end it names. A panic of the engine
//!   outside the body (a defect of the core; the body's own panic is caught in
//!   the engine) sends no report: the child ends itself, and the worker settles
//!   the wake-up by the exit of the child, with its exit facts.
//! - The frames that the parent sends while a wake-up runs: `cancel_wake_up`
//!   and the linger frames of this wake-up go to its host; the same frames of
//!   another wake-up are ignored (that wake-up ended); any other frame is
//!   served after the wake-up ends.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::convert::Infallible;
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{mpsc, Notify};
use uuid::Uuid;

use super::rss::read_rss;
use super::run::HostContext;
use super::wake_up_body_scope::{WakeUpBodyScope, WakeUpTime};
use super::workflows::{engine_codec_of, wake_up_code_of, CodeMissing, WakeUpCode};
use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{
    note_a_body_began, ChildFrame, FailureDetail, NoticeBatch, NoticeForwarding, ParentFrame,
    WakeUpCodeMissingFrame, WakeUpEndNotWrittenFrame, WakeUpFrame,
};
use perennial_core_db::db::{CorePool, FeedTap, Growth, KeptOpen, LoopWork, TapFeedOutcome};
use perennial_core_durable::durable::database_step_app_database;
use perennial_core_durable::durable::engine_failure::{
    end_failed_wake_up, FailedWakeUp, FailedWakeUpEnd, StoppedEngine,
};
use perennial_core_durable::durable::graph_steps::{
    run_graph_wake_up, GraphWakeUpOptions, GraphWakeUpOutcome, GraphWakeUpReport,
};
use perennial_core_durable::durable::wake_up::{LostReplyResolution, WakeUpPolicy};
use perennial_core_durable::durable::{
    drive_hosted_wake_up, DurableRunOptions, DurableTurnEnd, DurableTurnOutcome,
    DurableWakeUpReport, KeptFront, RunEndNote, StepPool,
};
use perennial_core_durable::host::running_body::wake_up_host::{
    BodyHosting, HostedWakeUp, PostgresWakeUpCommitter, SuspendLinger, WakeUpBodyDecision,
    WakeUpBodyPlace, WakeUpCommitError, WakeUpCommitOutcome, WakeUpCommitRequest, WakeUpCommitter,
    WakeUpControlSignal, WakeUpEnginePanic, WakeUpHost, WakeUpHostError, WakeUpPhaseTracker,
    WakeUpSeatKind, WakeUpTurnContext, WakeUpTurnOutcome,
};
use perennial_core_durable::host::running_body::wake_up_report::{
    WakeUpEndedFrame, WakeUpPhase, WakeUpStuckFrame,
};
use perennial_core_durable::host::DurableBody;
use perennial_core_durable::host::{AppCode, HostedCode};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::caught_future::{caught, Panicked};
use perennial_core_model::core::declarations::SegmentStepLimit;
use perennial_core_model::core::defaults::FEED_SEQUENCE_INTERVAL_MS;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_model::core::PostgresConfig;
use perennial_core_operations::client_calls::attempt::AttemptAppFacts;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::{CoreHandle, OpenPools, PoolProfile, PoolSettingsError};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildFuture, GraphBuildUserError, GraphBuilder,
    GraphBuilderRegistry,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The most control signals of the parent that wait for the host of one
/// wake-up: a cancel and the linger frames of one wake-up. A signal past
/// the bound is dropped with a warning; the host's own time limit still
/// ends the wake-up.
pub(super) const WAKE_UP_CONTROL_SIGNALS: usize = 8;

/// The database of a task child.
#[derive(Clone)]
pub enum WakeUpDatabase {
    /// The init frame gave no database: the child runs task attempts only.
    NoDatabase,
    /// The pool of the child's wake-ups.
    Open(Arc<ChildWakeUpCore>),
}

/// The connections of a child that only its database steps use
/// (`database_step_connections` of its init frame).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepConnections {
    /// It has none: a database step uses the pool of the wake-ups.
    NoneOfTheirOwn,
    /// It has this many, in a pool of their own.
    Own(NonZeroU32),
}

/// The core that the wake-ups of one child share, isolated or on the seats of a
/// shared child: its pool, and the pump of the notices that their writes owe.
pub struct ChildWakeUpCore {
    /// Holds the pools of the child.
    _handle: CoreHandle,
    pools: Arc<OpenPools>,
    pool: Arc<CorePool>,
    step_pool: StepPool,
    log: StatementLog,
    registry_cache: Arc<perennial_core_durable::durable::registry_cache::DurableRegistryCache>,
    /// The facts of the client that serves the worker, for the calls that the
    /// steps of the wake-ups make.
    app_facts: AttemptAppFacts,
    /// The feed events that the transactions of the pool committed and the
    /// parent has not got yet; none when the parent does not forward
    /// notices.
    notice_tap: NoticeTap,
    /// Rung by each commit of the pool and of the pool of the steps.
    committed: Arc<Notify>,
}

/// Whether the pool of a child taps the feed events that it commits.
#[derive(Clone)]
pub(super) enum NoticeTap {
    /// The parent forwards no notices: nothing is read or kept.
    NotTapped,
    /// The pool keeps the committed feed events here.
    Tapped(Arc<FeedTap>),
}

impl ChildWakeUpCore {
    /// The pool of the wake-ups, for the tests of the notice tap.
    #[cfg(any(test, feature = "test-support"))]
    pub fn pool(&self) -> &Arc<CorePool> {
        &self.pool
    }

    /// Whether the wake-ups log each statement.
    #[cfg(any(test, feature = "test-support"))]
    pub fn statement_log(&self) -> StatementLog {
        self.log
    }

    /// The pool of the database steps.
    #[cfg(any(test, feature = "test-support"))]
    pub fn step_pool(&self) -> &StepPool {
        &self.step_pool
    }

    /// Resolves after the next commit of a pool of the child.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn next_commit(&self) {
        self.committed.notified().await;
    }

    /// The `notice_events` frames of the feed events that the pool committed
    /// since the last call, one per feed group, in commit order. A group
    /// whose bytes do not make a batch is dropped and logged: its events stay
    /// in the feed.
    pub(super) fn take_notice_frames(&self) -> Vec<ChildFrame> {
        let NoticeTap::Tapped(tap) = &self.notice_tap else {
            return Vec::new();
        };
        let dropped = tap.dropped_groups();
        if dropped > 0 {
            tracing::warn!(
                dropped_groups = dropped,
                "the notice tap of this child dropped feed groups at its bound; the handlers \
                 of the app do not get their events (the feed holds them)"
            );
        }
        tap.take()
            .into_iter()
            .filter_map(|group| {
                match NoticeBatch::of_stored_count(group.event_count, group.packed) {
                    Ok(batch) => Some(ChildFrame::NoticeEvents(batch)),
                    Err(refused) => {
                        tracing::error!("a feed group of this child is not forwarded: {refused}");
                        None
                    }
                }
            })
            .collect()
    }

    /// Send the `notice_events` frames that wait, before the frame that
    /// reports a wake-up end.
    pub(super) async fn send_notices(&self, writer: &FrameWriter) {
        for frame in self.take_notice_frames() {
            writer.send(frame).await;
        }
    }
}

/// Builds the pool of the wake-ups of a child from `config`, keeping
/// `kept_open` connections open, growing as `growth` tells and pinging each at checkout with
/// `check`, and the pool of its database steps when `step_connections` gives them some. The
/// calls that the steps of the wake-ups make read `app_facts`. Must run inside
/// the child's runtime when it keeps connections open.
///
/// Errors: [`PoolSettingsError`] when the settings are refused; no
/// connection is open then.
pub(super) fn open_wake_up_database(
    config: &PostgresConfig,
    kept_open: KeptOpen,
    growth: Growth,
    check: bool,
    forwarding: NoticeForwarding,
    step_connections: StepConnections,
    app_facts: AttemptAppFacts,
) -> Result<WakeUpDatabase, PoolSettingsError> {
    let handle = CoreHandle::open(
        config,
        PoolProfile::Child {
            kept_open,
            growth,
            check,
        },
        LoopWork::NoLoops,
    )?;
    let step_pool = match step_connections {
        StepConnections::NoneOfTheirOwn => StepPool::SameAsWakeUp,
        StepConnections::Own(connections) => StepPool::Separate {
            pool: Arc::new(handle.database_step_pool(connections, check)?),
        },
    };
    let pools = handle.pools()?;
    let pool = pools.pools().main_shared();
    let notice_tap = match forwarding {
        NoticeForwarding::NotForwarded => NoticeTap::NotTapped,
        NoticeForwarding::Forwarded => {
            let tap = Arc::new(FeedTap::new());
            tap_new_pool(&pool, &tap);
            match &step_pool {
                StepPool::SameAsWakeUp => {}
                StepPool::Separate { pool } => tap_new_pool(pool, &tap),
            }
            NoticeTap::Tapped(tap)
        }
    };
    let committed = Arc::new(Notify::new());
    ring_at_commits_of_new_pool(&pool, &committed);
    match &step_pool {
        StepPool::SameAsWakeUp => {}
        StepPool::Separate { pool } => ring_at_commits_of_new_pool(pool, &committed),
    }
    Ok(WakeUpDatabase::Open(Arc::new(ChildWakeUpCore {
        _handle: handle,
        pools,
        pool,
        step_pool,
        log: StatementLog::from_echo(config.echo),
        registry_cache: Arc::new(
            perennial_core_durable::durable::registry_cache::DurableRegistryCache::new(),
        ),
        app_facts,
        notice_tap,
        committed,
    })))
}

/// Gives the feed events that `pool` commits to `tap`.
///
/// # Panics
///
/// When `pool` has a tap: it was built for this child just before.
fn tap_new_pool(pool: &CorePool, tap: &Arc<FeedTap>) {
    match pool.tap_feed(Arc::clone(tap)) {
        TapFeedOutcome::Tapped => {}
        TapFeedOutcome::AlreadyTapped => {
            unreachable!("a pool of a child is made here and tapped once")
        }
    }
}

/// Lets each commit of `pool` ring `bell`.
///
/// # Panics
///
/// When `pool` has a bell: it was built for this child just before.
fn ring_at_commits_of_new_pool(pool: &CorePool, bell: &Arc<Notify>) {
    if pool.ring_at_commits(Arc::clone(bell)).is_err() {
        unreachable!("a pool of a child is made here and gets its bell once");
    }
}

/// Tells the parent of the commits of the wake-ups of `core` while a wake-up
/// runs: one `feed_written` frame for all commits since the last one, at most
/// one for each shortest time between two looks of the sequencer. The frame
/// that reports the end of the wake-up tells of the commits after the last
/// one.
pub(super) async fn tell_commits(core: &ChildWakeUpCore, writer: &FrameWriter) -> Infallible {
    loop {
        core.committed.notified().await;
        writer.send(ChildFrame::FeedWritten).await;
        tokio::time::sleep(Duration::from_millis(FEED_SEQUENCE_INTERVAL_MS)).await;
    }
}

/// How the serve loop of an isolated child goes on after a wake-up.
pub(super) enum WakeUpServed {
    /// Read the next frame.
    ReadOn,
    /// A frame that is not about this wake-up came while it ran: it is
    /// served now.
    Held(Box<ParentFrame>),
    /// The control thread ended while the wake-up ran.
    ParentGone,
    /// The child has no database: a wake-up is a bad parent frame.
    NoDatabase,
    /// The engine of the wake-up panicked outside its body: no end frame
    /// was sent, and the child ends itself (its core stopped).
    EnginePanicked(WakeUpEnginePanic),
}

/// How a wake-up on a seat ended for the child.
pub(super) enum TurnEnd {
    /// The frame that reports the end to the worker. Nothing of the wake-up
    /// runs any more.
    Report(ChildFrame),
    /// The body did not stop within its cancel grace. Its work can still run,
    /// so the wake-up keeps its seat and counts for the run lease until the
    /// process ends: the worker kills the child.
    Stuck(WakeUpStuckFrame),
    /// The engine panicked outside the body: the child ends itself, and
    /// the worker settles the wake-up by the exit of the child.
    EnginePanicked(WakeUpEnginePanic),
}

/// Runs the wake-up `frame` on the seat of an isolated child, routes the
/// parent frames about it to its host while it runs, and queues its end
/// frame.
pub(super) async fn serve_isolated_wake_up(
    context: &HostContext,
    frame: WakeUpFrame,
    frames: &mut mpsc::Receiver<ParentFrame>,
) -> WakeUpServed {
    let core = match &context.wake_ups {
        WakeUpDatabase::NoDatabase => return WakeUpServed::NoDatabase,
        WakeUpDatabase::Open(core) => Arc::clone(core),
    };
    // The wake-up counts for the run lease until its end frame is queued, and
    // until the process ends when its body did not stop.
    let held = context.held_runs.hold_one();
    let key = WakeUpKey::of(&frame);
    let (signals, mut control) = mpsc::channel(WAKE_UP_CONTROL_SIGNALS);
    let turn = run_wake_up_turn(
        &core,
        &context.body_hosting,
        &context.code,
        frame,
        WakeUpSeat::Isolated,
        &mut control,
    );
    tokio::pin!(turn);
    let telling = tell_commits(&core, &context.writer);
    tokio::pin!(telling);
    let (end, next) = loop {
        tokio::select! {
            end = &mut turn => break (end, WakeUpServed::ReadOn),
            never = &mut telling => match never {},
            parent = frames.recv() => match route_frame(parent, key, &signals) {
                FrameRoute::Routed => {}
                FrameRoute::Held(held) => {
                    break (turn.as_mut().await, WakeUpServed::Held(held))
                }
                FrameRoute::ParentGone => break (turn.as_mut().await, WakeUpServed::ParentGone),
            },
        }
    };
    let frame = match end {
        TurnEnd::Report(frame) => frame,
        TurnEnd::Stuck(stuck) => {
            held.keep_until_the_process_ends();
            ChildFrame::WakeUpStuck(stuck)
        }
        TurnEnd::EnginePanicked(panic) => return WakeUpServed::EnginePanicked(panic),
    };
    core.send_notices(&context.writer).await;
    context.writer.send(frame).await;
    next
}

/// The seat that runs a wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WakeUpSeat {
    /// The one seat of an isolated child.
    Isolated,
    /// An async seat of a shared child, with the dispatch number of the
    /// wake-up.
    SharedAsync(DispatchNumber),
    /// A thread seat of a shared child, with the dispatch number of the
    /// wake-up.
    SharedThread(DispatchNumber),
}

impl WakeUpSeat {
    /// The seat kind of the wake-up host. Pure.
    const fn kind(self) -> WakeUpSeatKind {
        match self {
            Self::Isolated => WakeUpSeatKind::Alone,
            Self::SharedAsync(_) | Self::SharedThread(_) => WakeUpSeatKind::Shared,
        }
    }

    /// Where the engine of the wake-up's body runs: a body on a thread seat
    /// is a blocking function and runs on a blocking thread; every other
    /// body runs as a task of the child's runtime. Pure.
    const fn body_place(self) -> WakeUpBodyPlace {
        match self {
            Self::Isolated | Self::SharedAsync(_) => WakeUpBodyPlace::RuntimeTask,
            Self::SharedThread(_) => WakeUpBodyPlace::BlockingThread,
        }
    }

    /// The dispatch number that the end frames carry. Pure.
    const fn dispatch(self) -> Option<DispatchNumber> {
        match self {
            Self::Isolated => None,
            Self::SharedAsync(dispatch) | Self::SharedThread(dispatch) => Some(dispatch),
        }
    }
}

/// The wake-up that a control frame names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct WakeUpKey {
    workflow_run_id: Uuid,
    claim_generation: i64,
}

impl WakeUpKey {
    pub const fn new(workflow_run_id: Uuid, claim_generation: i64) -> Self {
        Self {
            workflow_run_id,
            claim_generation,
        }
    }

    pub fn of(frame: &WakeUpFrame) -> Self {
        Self {
            workflow_run_id: frame.workflow_run_id,
            claim_generation: frame.claim_generation,
        }
    }

    pub fn is(self, workflow_run_id: Uuid, claim_generation: i64) -> bool {
        self.workflow_run_id == workflow_run_id && self.claim_generation == claim_generation
    }
}

/// What the serve loop does with one parent frame while a wake-up runs.
enum FrameRoute {
    /// The frame went to the host of the wake-up, or was ignored.
    Routed,
    /// The frame is served after the wake-up.
    Held(Box<ParentFrame>),
    ParentGone,
}

/// Routes `parent`, read while the wake-up `key` runs.
fn route_frame(
    parent: Option<ParentFrame>,
    key: WakeUpKey,
    signals: &mpsc::Sender<WakeUpControlSignal>,
) -> FrameRoute {
    let (run, generation, signal) = match parent {
        None => return FrameRoute::ParentGone,
        Some(ParentFrame::CancelWakeUp {
            workflow_run_id,
            claim_generation,
            cause,
        }) => (
            workflow_run_id,
            claim_generation,
            WakeUpControlSignal::Cancel(cause),
        ),
        Some(ParentFrame::WakeUpLingerWake {
            workflow_run_id,
            claim_generation,
        }) => (
            workflow_run_id,
            claim_generation,
            WakeUpControlSignal::LingerWake,
        ),
        Some(ParentFrame::SuspendLingerNow {
            workflow_run_id,
            claim_generation,
        }) => (
            workflow_run_id,
            claim_generation,
            WakeUpControlSignal::SuspendLingerNow,
        ),
        Some(
            other @ (ParentFrame::Init(_)
            | ParentFrame::Run { .. }
            | ParentFrame::SharedRun { .. }
            | ParentFrame::RunWakeUp { .. }
            | ParentFrame::SharedRunWakeUp { .. }
            | ParentFrame::CancelRun { .. }
            | ParentFrame::RunLease(_)
            | ParentFrame::Events(_)
            | ParentFrame::AttemptReply(_)
            | ParentFrame::WorkerEndedSpan(_)
            | ParentFrame::Stop),
        ) => return FrameRoute::Held(Box::new(other)),
    };
    match key.is(run, generation) {
        true => give_signal(signals, signal, key),
        false => tracing::debug!(
            workflow_run_id = %run,
            wake_up_generation = generation,
            "a wake-up control frame names a wake-up that this child does not run; it is ignored"
        ),
    }
    FrameRoute::Routed
}

/// Gives `signal` to the host of wake-up `key`. A host that ends its wake-up
/// reads no signal more, so the signal is not needed. A full queue drops it with
/// a warning: the host's own time limit still ends the wake-up.
pub(super) fn give_signal(
    signals: &mpsc::Sender<WakeUpControlSignal>,
    signal: WakeUpControlSignal,
    key: WakeUpKey,
) {
    match signals.try_send(signal) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Closed(signal)) => tracing::debug!(
            workflow_run_id = %key.workflow_run_id,
            wake_up_generation = key.claim_generation,
            "the control signal {signal:?} came to a wake-up that ends already; it is not needed"
        ),
        Err(mpsc::error::TrySendError::Full(signal)) => tracing::warn!(
            workflow_run_id = %key.workflow_run_id,
            wake_up_generation = key.claim_generation,
            "the control signal {signal:?} of the running wake-up was dropped: \
             {WAKE_UP_CONTROL_SIGNALS} signals before it are not read yet; its time limit ends it"
        ),
    }
}

/// Runs one wake-up on `seat` and gives its end: the frame of its end, the
/// report of a body that did not stop, or the panic of its engine.
pub(super) async fn run_wake_up_turn(
    core: &Arc<ChildWakeUpCore>,
    hosting: &BodyHosting,
    code: &Arc<AppCode>,
    frame: WakeUpFrame,
    seat: WakeUpSeat,
    control: &mut mpsc::Receiver<WakeUpControlSignal>,
) -> TurnEnd {
    let wake_up_code = match wake_up_code_of(
        code,
        &frame.workflow_name,
        frame.workflow_version,
        frame.form,
    ) {
        Ok(found) => found,
        Err(CodeMissing) => {
            return TurnEnd::Report(ChildFrame::WakeUpCodeMissing(WakeUpCodeMissingFrame {
                dispatch: seat.dispatch(),
                workflow_run_id: frame.workflow_run_id,
                claim_generation: frame.claim_generation,
            }));
        }
    };
    let hosted = hosted_of(&frame, seat, hosting);
    let max_steps_per_segment = frame.max_steps_per_segment;
    let last = LastTransaction::default();
    let committer = TurnCommitter {
        inner: PostgresWakeUpCommitter::new(Arc::clone(&core.pool), core.log),
        last: last.clone(),
    };
    let turn = WakeUpTurn {
        core: Arc::clone(core),
        begun: begun_of(&frame),
        code: wake_up_code,
        max_steps_per_segment,
        code_name: frame.workflow_name.clone(),
        code_version: frame.workflow_version,
        app_code: Arc::clone(code),
        codec: engine_codec_of(code),
        crash_limit: frame.wake_up_crash_limit,
        cancel_grace: hosted.policy.cancel_grace,
        last: last.clone(),
        kept_front: KeptFront::default(),
    };
    let factory = |context: WakeUpTurnContext| engine_turn(turn.clone(), context);
    match WakeUpHost::run_turn(&hosted, &committer, control, factory).await {
        Ok(WakeUpTurnOutcome::Ended { mut frame, .. }) => {
            frame.rss = read_rss();
            last.name_the_committed_end(&mut frame);
            TurnEnd::Report(ChildFrame::WakeUpEnded(frame))
        }
        Ok(WakeUpTurnOutcome::Stuck(frame)) => TurnEnd::Stuck(frame),
        Ok(WakeUpTurnOutcome::EnginePanicked(panic)) => {
            tracing::error!(
                workflow_run_id = %panic.workflow_run_id,
                wake_up_generation = panic.claim_generation,
                cause = panic.cause.as_str(),
                "the workflow engine of the wake-up panicked outside its body ({}); no end is \
                 sent, and the child ends itself",
                panic.cause
            );
            TurnEnd::EnginePanicked(panic)
        }
        Err(error) => TurnEnd::Report(not_written(&hosted, &last, &error)),
    }
}

/// The host facts of the wake-up `frame` on `seat`, with the policy of the
/// frame.
///
/// # Panics
///
/// When the frame's timing is refused: the worker sends the policy that it
/// checked at its start, and the frame decode checks the same rules.
fn hosted_of(frame: &WakeUpFrame, seat: WakeUpSeat, hosting: &BodyHosting) -> HostedWakeUp {
    let policy = match WakeUpPolicy::new(
        Duration::from_micros(frame.wake_up_time_limit_micros),
        Duration::from_micros(frame.wake_up_time_slice_micros),
        Duration::from_micros(frame.wake_up_linger_micros),
        Duration::from_micros(frame.cancel_grace_micros),
        frame.wake_up_crash_limit,
    ) {
        Ok(policy) => policy,
        Err(refused) => panic!(
            "the wake-up of workflow run {} came with a policy that the worker checked at its \
             start and the child refuses: {refused}",
            frame.workflow_run_id
        ),
    };
    HostedWakeUp {
        dispatch: seat.dispatch(),
        workflow_run_id: frame.workflow_run_id,
        retention_class_id: frame.retention_class_id,
        worker_id: frame.worker_id,
        claim_generation: frame.claim_generation,
        seat_kind: seat.kind(),
        body_place: seat.body_place(),
        body_hosting: hosting.clone(),
        policy,
    }
}

/// The begun wake-up of `frame`, as the worker's begin gave it. Pure.
fn begun_of(frame: &WakeUpFrame) -> BegunWakeUp {
    BegunWakeUp {
        workflow_run_id: frame.workflow_run_id,
        retention_class_id: frame.retention_class_id,
        worker_id: frame.worker_id,
        claim_generation: frame.claim_generation,
        began_at: frame.began_at,
        run_state: frame.run_state,
        workflow_version_id: frame.workflow_version_id,
        pending_version_id: frame.pending_version_id,
        form: frame.form,
        wake_up_placement: frame.wake_up_placement,
        wake_up_crash_count: frame.wake_up_crash_count,
        wake_up_suspect_count: frame.wake_up_suspect_count,
        deadline: frame.deadline,
        end_window_ends_at: frame.end_window_ends_at,
        had_older_running_defect: frame.had_older_running_defect,
        run_trace_id: frame.run_trace_id,
        run_span_id: frame.run_span_id,
        wake_up_span_id: frame.wake_up_span_id,
    }
}

/// Who commits the last transaction of the running wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LastTransactionState {
    /// No end was reached yet.
    NotReached,
    /// The engine committed the end `ended_how` of the wake-up.
    CommittedByEngine { ended_how: SeatEndCode },
    /// The host owes the end `ended_how`, with `steps_recorded`.
    OwedByHost {
        ended_how: SeatEndCode,
        steps_recorded: i32,
    },
}

/// The one record of who commits the end of a wake-up, shared by its body
/// and its committer.
#[derive(Debug, Clone)]
struct LastTransaction(Arc<Mutex<LastTransactionState>>);

impl Default for LastTransaction {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(LastTransactionState::NotReached)))
    }
}

impl LastTransaction {
    fn lock(&self) -> MutexGuard<'_, LastTransactionState> {
        // A panic while the lock was held leaves a whole state.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The engine committed the end that `decision` tells.
    fn committed_by_engine(&self, decision: &WakeUpBodyDecision) {
        *self.lock() = LastTransactionState::CommittedByEngine {
            ended_how: decision.seat_end(),
        };
    }

    /// Names in `frame` the end that the engine committed, if it committed one. After
    /// that end the wake-up can still wait for work that its code left. A time limit
    /// or a stop of the worker in that wait makes the host name an end of its own,
    /// which nobody wrote.
    fn name_the_committed_end(&self, frame: &mut WakeUpEndedFrame) {
        match self.state() {
            LastTransactionState::CommittedByEngine { ended_how } => {
                frame.ended_how = ended_how.to_db_code();
            }
            LastTransactionState::NotReached | LastTransactionState::OwedByHost { .. } => {}
        }
    }

    fn state(&self) -> LastTransactionState {
        *self.lock()
    }

    fn owed_by_host(&self, request: &WakeUpCommitRequest) {
        *self.lock() = LastTransactionState::OwedByHost {
            ended_how: request.ended_how,
            steps_recorded: request.steps_recorded,
        };
    }
}

/// The committer of a wake-up whose engine may have committed its end: an
/// end that the engine committed is not committed again; any other end is
/// committed by the release statements of the wake-up host.
struct TurnCommitter {
    inner: PostgresWakeUpCommitter,
    last: LastTransaction,
}

type CommitFuture<'a> =
    Pin<Box<dyn Future<Output = Result<WakeUpCommitOutcome, WakeUpCommitError>> + Send + 'a>>;
type ReconcileFuture<'a> =
    Pin<Box<dyn Future<Output = Result<LostReplyResolution, BrokerError>> + Send + 'a>>;

impl WakeUpCommitter for TurnCommitter {
    fn commit<'a>(&'a self, request: &'a WakeUpCommitRequest) -> CommitFuture<'a> {
        match self.last.state() {
            LastTransactionState::CommittedByEngine { .. } => {
                Box::pin(async { Ok(WakeUpCommitOutcome::AlreadyCommittedByBody) })
            }
            LastTransactionState::NotReached | LastTransactionState::OwedByHost { .. } => {
                self.last.owed_by_host(request);
                self.inner.commit(request)
            }
        }
    }

    fn reconcile_outcome_unknown<'a>(
        &'a self,
        request: &'a WakeUpCommitRequest,
    ) -> ReconcileFuture<'a> {
        self.inner.reconcile_outcome_unknown(request)
    }
}

/// What one run of the engine for a wake-up needs.
#[derive(Clone)]
struct WakeUpTurn {
    core: Arc<ChildWakeUpCore>,
    begun: BegunWakeUp,
    /// The workflow and the version whose code runs.
    code_name: String,
    code_version: i16,
    /// The code of the app: the registered step bodies of the wire calls.
    app_code: Arc<AppCode>,
    code: WakeUpCode,
    /// The step limit of one segment of a durable function, from the
    /// wake-up frame's checked declaration.
    max_steps_per_segment: Option<SegmentStepLimit>,
    codec: Arc<dyn perennial_core_model::core::value_codec::ValueCodec>,
    /// The crash limit of the worker, from the wake-up frame.
    crash_limit: i16,
    /// The cancel grace of the wake-up policy: the time that the work which the
    /// code of the wake-up left has to end.
    cancel_grace: Duration,
    last: LastTransaction,
    /// The ended steps that the turns of this wake-up read.
    kept_front: KeptFront,
}

/// Runs the engine of the wake-up's form for one run of its body.
async fn engine_turn(turn: WakeUpTurn, context: WakeUpTurnContext) -> WakeUpBodyDecision {
    match turn.code.clone() {
        WakeUpCode::Durable { body } => {
            let Some(max_steps_per_segment) = turn.max_steps_per_segment else {
                panic!(
                    "the wake-up frame of durable function '{}' version {} has no segment limit",
                    turn.code_name, turn.code_version
                );
            };
            Box::pin(durable_turn(turn, body, max_steps_per_segment, context)).await
        }
        WakeUpCode::Graph(builder) => graph_turn(turn, builder, context).await,
    }
}

/// Runs the durable engine with `body` for the wake-up of `turn` within the
/// time, the phase tracker, the cancel and the linger window of `context`,
/// and gives the host its decision.
async fn durable_turn(
    turn: WakeUpTurn,
    body: Arc<dyn DurableBody>,
    max_steps_per_segment: SegmentStepLimit,
    context: WakeUpTurnContext,
) -> WakeUpBodyDecision {
    let options = DurableRunOptions {
        max_steps_per_segment: max_steps_per_segment.as_engine_limit(),
        codec: Arc::clone(&turn.codec),
        wake_up_time_limit: context.remaining_wake_up_time(),
        phase: context.phase.clone(),
        cancel: context.cancel.clone(),
        work_came: context.work_came.clone(),
        cancel_grace: turn.cancel_grace,
        notice_pump: Arc::clone(&turn.core.pools),
        registry_cache: Arc::clone(&turn.core.registry_cache),
        step_pool: turn.core.step_pool.clone(),
        linger: context.linger,
        steps_recorded_before: context.steps_recorded_before,
        run_end: RunEndNote::default(),
        kept_front: turn.kept_front.clone(),
    };
    let report = drive_hosted_wake_up(
        Arc::clone(&turn.core.pool),
        turn.core.log,
        &turn.begun,
        &options,
        HostedCode {
            code: Arc::clone(&turn.app_code),
            database_app: database_step_app_database(),
            app_facts: turn.core.app_facts.clone(),
            faults: FaultSeam::Production,
        },
        body.as_ref(),
    )
    .await;
    decision_of(report, &turn, &context).await
}

/// The host's decision for the engine's `report`.
async fn decision_of(
    report: Result<DurableWakeUpReport, StoppedEngine>,
    turn: &WakeUpTurn,
    context: &WakeUpTurnContext,
) -> WakeUpBodyDecision {
    let report = match report {
        Ok(report) => report,
        Err(stopped) => return Box::pin(decision_of_failure(stopped, turn, context)).await,
    };
    match report.outcome.to_turn_end() {
        DurableTurnEnd::CommittedByEngine(decision) => {
            turn.last.committed_by_engine(&decision);
            decision
        }
        // The engine kept the claim: the host lingers, and commits the
        // suspend itself unless it runs the engine again.
        DurableTurnEnd::Lingering(decision) => decision,
        DurableTurnEnd::NotReached => decision_without_end(&report.outcome, context).await,
    }
}

/// The host's decision for a wake-up whose engine stopped with an error, for
/// both forms of a workflow: the run is due again, or it is quarantined
/// ([`end_failed_wake_up`]). The quarantine is written beside work that does not
/// stop, and the decision comes when that work ended. The child goes on with its
/// other runs.
async fn decision_of_failure(
    stopped: StoppedEngine,
    turn: &WakeUpTurn,
    context: &WakeUpTurnContext,
) -> WakeUpBodyDecision {
    let steps_recorded = context.steps_recorded_before;
    let failed = FailedWakeUp {
        pool: &turn.core.pool,
        log: turn.core.log,
        begun: &turn.begun,
        crash_limit: turn.crash_limit,
        notice_pump: &turn.core.pools,
    };
    let end = {
        let _database = context.phase.enter(WakeUpPhase::PerennialDbCall);
        end_failed_wake_up(&failed, &stopped.error).await
    };
    let decision = match end {
        FailedWakeUpEnd::DueAgain(cause) => WakeUpBodyDecision::EngineStopped {
            cause,
            steps_recorded,
        },
        FailedWakeUpEnd::Settled => {
            let quarantined = WakeUpBodyDecision::QuarantinedWorkflowRun { steps_recorded };
            turn.last.committed_by_engine(&quarantined);
            quarantined
        }
    };
    // A time limit that passes in this wait passed in the code of the run.
    let _user = context.phase.enter(WakeUpPhase::ReplayOrUserCode);
    stopped.left_work.all_ended().await;
    decision
}

/// The decision for an outcome whose end the engine did not commit.
///
/// - The time limit stopped the engine: the body waits for the host's own
///   time limit, which ends the wake-up with the code of its phase and drops
///   this decision.
/// - The claim, the entry or the run was gone, or the end or the release
///   found the run ended: the host's yield finds it gone or ended and writes
///   no end.
async fn decision_without_end(
    outcome: &DurableTurnOutcome,
    context: &WakeUpTurnContext,
) -> WakeUpBodyDecision {
    match outcome {
        DurableTurnOutcome::WakeUpTimeLimit { steps_recorded } => {
            context.cancel.cancelled().await;
            WakeUpBodyDecision::Yield {
                steps_recorded: *steps_recorded,
            }
        }
        DurableTurnOutcome::LostClaim
        | DurableTurnOutcome::RunEndedInAnotherState
        | DurableTurnOutcome::WakeUpAbsent
        | DurableTurnOutcome::RunEndedAtRelease
        | DurableTurnOutcome::RunAbsent => WakeUpBodyDecision::Yield {
            steps_recorded: context.steps_recorded_before,
        },
        committed @ (DurableTurnOutcome::Suspend { .. }
        | DurableTurnOutcome::Lingering { .. }
        | DurableTurnOutcome::Yield { .. }
        | DurableTurnOutcome::RunPausedAtNewSegment { .. }
        | DurableTurnOutcome::RunPausedAtCall { .. }
        | DurableTurnOutcome::Completed { .. }
        | DurableTurnOutcome::Failed { .. }
        | DurableTurnOutcome::Cancelled { .. }
        | DurableTurnOutcome::Ending { .. }
        | DurableTurnOutcome::Quarantined { .. }
        | DurableTurnOutcome::NewSegment { .. }
        | DurableTurnOutcome::VersionMoveRefused { .. }
        | DurableTurnOutcome::VersionMoveSuperseded { .. }) => {
            panic!("the durable outcome {committed:?} gives a host decision, and none was given")
        }
    }
}

/// Runs the graph engine for the wake-up of `turn`, with the graph builder
/// of the child for the version (`builder`), and gives the host its
/// decision. The engine runs in the database phase of the wake-up; the
/// builder, at the run's first wake-up, in its user code phase. The graph goes
/// on beside the work that its builder left; the decision waits for that work.
async fn graph_turn(
    turn: WakeUpTurn,
    builder: Arc<dyn GraphBuilder>,
    context: WakeUpTurnContext,
) -> WakeUpBodyDecision {
    let work = Arc::new(WakeUpBodyScope::new(
        turn.begun.workflow_run_id,
        WakeUpTime {
            left: context.remaining_wake_up_time(),
            cancel_grace: turn.cancel_grace,
        },
        context.cancel.clone(),
    ));
    let builders = builders_of(&turn, builder, &context.phase, &work);
    let options = GraphWakeUpOptions::default();
    let report = {
        let _database = context.phase.enter(WakeUpPhase::PerennialDbCall);
        // Boxed: the future of a wake-up is large, and a debug build keeps a stack slot
        // for it in this frame.
        Box::pin(run_graph_wake_up(
            &turn.core.pool,
            turn.core.log,
            Some(turn.codec.as_ref()),
            &turn.begun,
            &builders,
            options,
            Some(&turn.core.pools),
        ))
        .await
    };
    // A time limit that passes in these waits passed in the code of the run.
    let user = context.phase.enter(WakeUpPhase::ReplayOrUserCode);
    match report {
        Ok(report) => {
            work.all_ended().await;
            graph_decision(&report, &turn, &context)
        }
        Err(error) => {
            work.rounds_over().await;
            drop(user);
            let stopped = StoppedEngine {
                error,
                left_work: work,
            };
            Box::pin(decision_of_failure(stopped, &turn, &context)).await
        }
    }
}

/// The builders that the graph engine reads for the wake-up of `turn`:
/// the child's builder of the version, run as the code of the wake-up of the
/// scope `work`, in the user code phase of `phase`.
fn builders_of(
    turn: &WakeUpTurn,
    builder: Arc<dyn GraphBuilder>,
    phase: &WakeUpPhaseTracker,
    work: &Arc<WakeUpBodyScope>,
) -> GraphBuilderRegistry {
    let mut builders = GraphBuilderRegistry::new();
    let of_wake_up = BuilderOfWakeUp {
        builder,
        phase: phase.clone(),
        work: Arc::clone(work),
    };
    let of_wake_up = Arc::new(of_wake_up);
    builders.register(turn.code_name.clone(), turn.code_version, of_wake_up);
    builders
}

/// A graph builder that runs as the code of its wake-up: in the user code
/// phase, so a time limit in the builder names the user code, and in the scope
/// of the wake-up, which waits for the work that the builder left.
struct BuilderOfWakeUp {
    builder: Arc<dyn GraphBuilder>,
    phase: WakeUpPhaseTracker,
    work: Arc<WakeUpBodyScope>,
}

impl GraphBuilder for BuilderOfWakeUp {
    /// A build that fails quarantines the run, and an operator can let it build
    /// again. So its end waits for the work of the builder, but not for work
    /// that does not stop after its cancel rounds.
    fn build<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
        Box::pin(async move {
            let _user = self.phase.enter(WakeUpPhase::ReplayOrUserCode);
            // The core hands the wake-up to the builder, code of the run: a defect from here on
            // can come from it.
            note_a_body_began();
            let building = caught(async { self.builder.build(ctx).await });
            match self.work.run_body(building).await {
                Ok(Ok(blueprint)) => Ok(blueprint),
                Ok(Err(failure)) => {
                    self.work.rounds_over().await;
                    Err(failure)
                }
                // The panic goes on to the engine, which quarantines the run.
                Err(Panicked(text)) => {
                    self.work.rounds_over().await;
                    std::panic::resume_unwind(Box::new(text))
                }
            }
        })
    }
}

/// The host's decision for the graph engine's `report`. Every end but a
/// lost claim, an absent entry or run, or a run that the engine found ended
/// (at its read or at its release) was committed by the engine; those end as
/// a yield that the host commits, which writes nothing for a claim, an entry
/// or a run that is gone and puts the entry of an ended run back for its end
/// hooks.
fn graph_decision(
    report: &GraphWakeUpReport,
    turn: &WakeUpTurn,
    context: &WakeUpTurnContext,
) -> WakeUpBodyDecision {
    let steps_recorded = context
        .steps_recorded_before
        .saturating_add(report.steps_recorded);
    let committed = |decision: WakeUpBodyDecision| {
        turn.last.committed_by_engine(&decision);
        decision
    };
    match &report.outcome {
        GraphWakeUpOutcome::Completed { .. }
        | GraphWakeUpOutcome::Failed { .. }
        | GraphWakeUpOutcome::Cancelled { .. }
        | GraphWakeUpOutcome::Expired { .. } => {
            committed(WakeUpBodyDecision::WorkflowRunEnded { steps_recorded })
        }
        GraphWakeUpOutcome::Suspended => committed(WakeUpBodyDecision::Suspend {
            steps_recorded,
            next_due_at: None,
            linger: SuspendLinger::CommitNow,
        }),
        GraphWakeUpOutcome::ReArmed { next_due_at } => committed(WakeUpBodyDecision::ReArm {
            steps_recorded,
            next_due_at: *next_due_at,
        }),
        GraphWakeUpOutcome::Yielded => committed(WakeUpBodyDecision::Yield { steps_recorded }),
        GraphWakeUpOutcome::Quarantined { .. } => {
            committed(WakeUpBodyDecision::QuarantinedWorkflowRun { steps_recorded })
        }
        GraphWakeUpOutcome::AlreadyEnded { .. }
        | GraphWakeUpOutcome::LostClaim
        | GraphWakeUpOutcome::WakeUpAbsent
        | GraphWakeUpOutcome::RunEndedAtRelease
        | GraphWakeUpOutcome::RunAbsent => WakeUpBodyDecision::Yield { steps_recorded },
    }
}

/// The `wake_up_end_not_written` frame of a wake-up whose host could not
/// commit its end.
///
/// # Panics
///
/// When the host failed with no end owed by it: the host fails only in
/// the commit of the end that it owes.
fn not_written(
    hosted: &HostedWakeUp,
    last: &LastTransaction,
    error: &WakeUpHostError,
) -> ChildFrame {
    let (ended_how, steps_recorded) = match last.state() {
        LastTransactionState::OwedByHost {
            ended_how,
            steps_recorded,
        } => (ended_how, steps_recorded),
        state @ (LastTransactionState::NotReached
        | LastTransactionState::CommittedByEngine { .. }) => {
            panic!(
                "the wake-up host of workflow run {} failed ({error}) with no end that it owed \
                 ({state:?})",
                hosted.workflow_run_id
            )
        }
    };
    tracing::error!(
        workflow_run_id = %hosted.workflow_run_id,
        wake_up_generation = hosted.claim_generation,
        %error,
        "the end of the wake-up was not committed ({error}); the worker writes it"
    );
    ChildFrame::WakeUpEndNotWritten(WakeUpEndNotWrittenFrame {
        dispatch: hosted.dispatch,
        workflow_run_id: hosted.workflow_run_id,
        claim_generation: hosted.claim_generation,
        ended_how: ended_how.to_db_code(),
        steps_recorded: steps_recorded.max(0),
        detail: FailureDetail::cut(&format!(
            "the last transaction of the wake-up was not committed: {error}"
        )),
    })
}

#[cfg(test)]
mod tests {
    use tokio_util::sync::CancellationToken;

    use super::*;
    use perennial_core_durable::host::running_body::run_work::{current_run, HostWork};
    use perennial_core_durable::host::running_body::wake_up_report::{
        ChildAfterFrame, WakeUpCancelCause,
    };
    use perennial_core_model::catalog::WorkflowRunState;
    use perennial_core_model::core::declarations::WorkflowForm;
    use perennial_core_model::core::reported_work::RssReading;
    use perennial_core_store::workflow_engine::graph_runtime::GraphEndRule;
    use perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin;

    /// A graph builder that leaves host code, and builds a graph or fails.
    struct LeavesCode {
        kept: Arc<Mutex<Vec<HostWork>>>,
        answer: Result<GraphBlueprint, GraphBuildUserError>,
    }

    impl GraphBuilder for LeavesCode {
        fn build<'a>(&'a self, _ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
            Box::pin(async move {
                let code = current_run()
                    .expect("a builder is code of its wake-up")
                    .register_host_work("host code")
                    .expect("the wake-up takes work");
                self.kept.lock().expect("the host code").push(code);
                Ok(self.answer.clone()?)
            })
        }
    }

    /// A graph builder that builds an empty graph and leaves no code.
    struct BuildsEmpty;

    impl GraphBuilder for BuildsEmpty {
        fn build<'a>(&'a self, _ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
            Box::pin(async {
                Ok(GraphBlueprint {
                    nodes: Vec::new(),
                    end: GraphEndRule::all_of(None, Vec::new()),
                })
            })
        }
    }

    const GRAPH_BUILD_PROBE_ENV: &str = "PERENNIAL_TEST_GRAPH_BUILD_PROBE";
    const GRAPH_BUILD_PROBE_TEST: &str =
        "worker::executor::child_host::wake_up_seat::tests::graph_build_probe";

    /// The body of the graph build probe: in a process of its own, in which no
    /// body began, one build of a graph builder as the code of its wake-up,
    /// then the exit of a stopped core, whose code says whether the build noted
    /// a body (`80`) or not (`86`). Without the variable this test returns at
    /// once.
    #[test]
    fn graph_build_probe() {
        use crate::worker::executor::protocol::DefectExit;
        if std::env::var_os(GRAPH_BUILD_PROBE_ENV).is_none() {
            return;
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the runtime of the probe");
        let built = runtime.block_on(async {
            let time = WakeUpTime {
                left: Duration::from_secs(60),
                cancel_grace: Duration::from_secs(1),
            };
            let builder = BuilderOfWakeUp {
                builder: Arc::new(BuildsEmpty),
                phase: WakeUpPhaseTracker::default(),
                work: Arc::new(WakeUpBodyScope::new(
                    Uuid::from_u128(7),
                    time,
                    CancellationToken::new(),
                )),
            };
            builder.build(&build_context()).await.is_ok()
        });
        assert!(built, "the empty graph builds");
        std::process::exit(DefectExit::CoreStopped.exit_code_here());
    }

    /// A graph builder is code of the run: its build notes in the child that a
    /// body began, so a defect of Perennial after it ends the child with the
    /// code of the defect (`80`), which blames a lone run of a fresh child, in
    /// place of `86`, which blames no run. Before, no build noted a body.
    #[test]
    fn a_graph_build_notes_a_body_in_its_child() {
        use crate::worker::executor::protocol::CORE_STOPPED_EXIT_CODE;
        let exit = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                GRAPH_BUILD_PROBE_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(GRAPH_BUILD_PROBE_ENV, "1")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("the probe process runs")
            .code();
        assert_eq!(exit, Some(CORE_STOPPED_EXIT_CODE));
    }

    fn build_context() -> GraphBuildContext {
        GraphBuildContext {
            workflow_run_id: Uuid::from_u128(7),
            root_workflow_run_id: Uuid::from_u128(7),
            parent_workflow_run_id: None,
            workflow_name: "app.flows.order".to_owned(),
            version: 1,
            origin: WorkflowRunOrigin::SentByCaller,
            root_origin: WorkflowRunOrigin::SentByCaller,
            depth: 0,
            plain_input: Some(b"{}".to_vec()),
            stored_input: vec![0, b'{', b'}'],
        }
    }

    /// The code that a builder left never ends. A graph that was built starts
    /// beside it, and a build that failed ends after the cancel rounds. The
    /// wake-up is over when the code ended.
    #[tokio::test(start_paused = true)]
    async fn a_wake_up_waits_for_the_code_that_its_graph_builder_left() {
        const GRACE: Duration = Duration::from_secs(5);
        let empty = GraphBlueprint {
            nodes: Vec::new(),
            end: GraphEndRule::all_of(None, Vec::new()),
        };
        for (answer, waits) in [
            (Ok(empty), false),
            (Err(GraphBuildUserError::new("the order is gone")), true),
        ] {
            let kept = Arc::new(Mutex::new(Vec::new()));
            let stop = CancellationToken::new();
            let time = WakeUpTime {
                left: GRACE * 100,
                cancel_grace: GRACE,
            };
            let work = Arc::new(WakeUpBodyScope::new(Uuid::from_u128(7), time, stop));
            let is_built = answer.is_ok();
            let builder = BuilderOfWakeUp {
                builder: Arc::new(LeavesCode {
                    kept: Arc::clone(&kept),
                    answer,
                }),
                phase: WakeUpPhaseTracker::default(),
                work: Arc::clone(&work),
            };
            let started = tokio::time::Instant::now();
            let built = builder.build(&build_context()).await;
            assert_eq!(built.is_ok(), is_built);
            assert_eq!(started.elapsed() >= GRACE, waits, "built: {is_built}");
            let over = work.all_ended();
            tokio::pin!(over);
            assert!(
                tokio::time::timeout(GRACE * 10, &mut over).await.is_err(),
                "built: {is_built}: the wake-up is over while the code runs"
            );
            kept.lock().expect("the host code").clear();
            over.await;
        }
    }

    fn frame() -> WakeUpFrame {
        WakeUpFrame {
            workflow_run_id: Uuid::from_u128(7),
            retention_class_id: 2,
            workflow_version_id: 11,
            pending_version_id: None,
            workflow_name: "app.flows.order".to_owned(),
            workflow_version: 1,
            form: WorkflowForm::DurableFunction,
            max_steps_per_segment: Some(
                perennial_core_model::core::declarations::TEST_DURABLE_SEGMENT_STEPS,
            ),
            run_state: WorkflowRunState::Active,
            wake_up_placement: 1,
            wake_up_crash_count: 0,
            wake_up_suspect_count: 0,
            deadline: None,
            end_window_ends_at: None,
            had_older_running_defect: false,
            worker_id: 5,
            claim_generation: 3,
            began_at: chrono::Utc::now(),
            wake_up_time_limit_micros: 30_000_000,
            wake_up_time_slice_micros: 10_000_000,
            wake_up_linger_micros: 2_000_000,
            cancel_grace_micros: 1_000_000,
            wake_up_crash_limit: 3,
            trace: perennial_core_model::events::RunTrace::NoCarrier,
            run_trace_id: Uuid::from_u128(0x33),
            run_span_id: 11,
            wake_up_span_id: 12,
        }
    }

    /// The begun wake-up of a frame is the one that the worker's begin
    /// gave, field by field.
    #[test]
    fn the_begun_wake_up_of_a_frame_keeps_every_fact_of_the_begin() {
        let frame = frame();
        let begun = begun_of(&frame);
        assert_eq!(begun.workflow_run_id, frame.workflow_run_id);
        assert_eq!(begun.claim_generation, 3);
        assert_eq!(begun.workflow_version_id, 11);
        assert_eq!(begun.form, WorkflowForm::DurableFunction);
        assert_eq!(begun.run_state, WorkflowRunState::Active);
        let hosted = hosted_of(&frame, WakeUpSeat::Isolated, &BodyHosting::RuntimeTasks);
        assert_eq!(hosted.seat_kind, WakeUpSeatKind::Alone);
        assert_eq!(hosted.dispatch, None);
        assert_eq!(hosted.policy.wake_up_crash_limit, 3);
        let dispatch = DispatchNumber::new(9).expect("a dispatch number");
        let shared = hosted_of(
            &frame,
            WakeUpSeat::SharedAsync(dispatch),
            &BodyHosting::RuntimeTasks,
        );
        assert_eq!(shared.seat_kind, WakeUpSeatKind::Shared);
        assert_eq!(shared.dispatch, Some(dispatch));
        assert_eq!(hosted.body_place, WakeUpBodyPlace::RuntimeTask);
        assert_eq!(shared.body_place, WakeUpBodyPlace::RuntimeTask);
        let thread = hosted_of(
            &frame,
            WakeUpSeat::SharedThread(dispatch),
            &BodyHosting::RuntimeTasks,
        );
        assert_eq!(thread.seat_kind, WakeUpSeatKind::Shared);
        assert_eq!(thread.dispatch, Some(dispatch));
        assert_eq!(thread.body_place, WakeUpBodyPlace::BlockingThread);
    }

    /// A hosted wake-up carries the hosting of its child: two children in one process
    /// (two tests) each host their bodies as their own kind says.
    #[test]
    fn a_hosted_wake_up_carries_the_body_hosting_of_its_child() {
        let frame = frame();
        let seat_threads =
            perennial_core_durable::host::running_body::wake_up_host::SeatThreads::start(
                std::num::NonZeroUsize::MIN,
                "hosting-test",
            )
            .expect("one seat thread starts");
        let threaded = hosted_of(
            &frame,
            WakeUpSeat::SharedThread(DispatchNumber::new(2).expect("a dispatch number")),
            &BodyHosting::SeatThreads(seat_threads),
        );
        assert!(matches!(threaded.body_hosting, BodyHosting::SeatThreads(_)));
        let plain = hosted_of(&frame, WakeUpSeat::Isolated, &BodyHosting::RuntimeTasks);
        assert!(matches!(plain.body_hosting, BodyHosting::RuntimeTasks));
    }

    /// The cancel of the running wake-up goes to its host; the cancel of
    /// another wake-up is ignored; another frame is held for after the
    /// wake-up; a closed control thread ends the serve.
    #[test]
    fn the_frames_of_the_running_wake_up_go_to_its_host_and_others_wait() {
        let frame = frame();
        let key = WakeUpKey::of(&frame);
        let (signals, mut control) = mpsc::channel(WAKE_UP_CONTROL_SIGNALS);
        let cancel = ParentFrame::CancelWakeUp {
            workflow_run_id: frame.workflow_run_id,
            claim_generation: 3,
            cause: WakeUpCancelCause::WorkerStop,
        };
        assert!(matches!(
            route_frame(Some(cancel), key, &signals),
            FrameRoute::Routed
        ));
        assert!(matches!(
            control.try_recv(),
            Ok(WakeUpControlSignal::Cancel(WakeUpCancelCause::WorkerStop))
        ));
        let older = ParentFrame::CancelWakeUp {
            workflow_run_id: frame.workflow_run_id,
            claim_generation: 2,
            cause: WakeUpCancelCause::WorkerStop,
        };
        assert!(matches!(
            route_frame(Some(older), key, &signals),
            FrameRoute::Routed
        ));
        assert!(
            control.try_recv().is_err(),
            "an older generation is ignored"
        );
        assert!(matches!(
            route_frame(Some(ParentFrame::Stop), key, &signals),
            FrameRoute::Held(_)
        ));
        assert!(matches!(
            route_frame(None, key, &signals),
            FrameRoute::ParentGone
        ));
    }

    /// An end that the engine committed is not committed again; the end
    /// that the host owes names its code for the report of a failed commit.
    #[test]
    fn the_last_transaction_names_who_commits_the_end() {
        let last = LastTransaction::default();
        assert_eq!(last.state(), LastTransactionState::NotReached);
        last.owed_by_host(&WakeUpCommitRequest {
            workflow_run_id: Uuid::from_u128(7),
            retention_class_id: 2,
            worker_id: 5,
            claim_generation: 3,
            ended_how: SeatEndCode::DatabaseCallFailed,
            steps_recorded: 2,
            next_due_at: None,
            next_route_id: None,
            crash_limit: 3,
        });
        assert_eq!(
            last.state(),
            LastTransactionState::OwedByHost {
                ended_how: SeatEndCode::DatabaseCallFailed,
                steps_recorded: 2,
            }
        );
        last.committed_by_engine(&WakeUpBodyDecision::Yield { steps_recorded: 2 });
        assert_eq!(
            last.state(),
            LastTransactionState::CommittedByEngine {
                ended_how: SeatEndCode::Yielded
            }
        );
    }

    /// A run ended, and the time limit of its wake-up passed while the wake-up waited
    /// for work that the body left. The frame names the end that the engine committed.
    /// With no such end it keeps the one of the host.
    #[test]
    fn the_frame_of_a_wake_up_names_the_end_that_its_engine_committed() {
        let of_the_host = SeatEndCode::TimeLimitAloneInOwnCode.to_db_code();
        let mut frame = WakeUpEndedFrame {
            dispatch: None,
            workflow_run_id: Uuid::from_u128(7),
            claim_generation: 3,
            ended_how: of_the_host,
            steps_recorded: 2,
            phase_at_end: WakeUpPhase::ReplayOrUserCode,
            body_dropped_before_commit: true,
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        };
        let last = LastTransaction::default();
        last.name_the_committed_end(&mut frame);
        assert_eq!(frame.ended_how, of_the_host);
        last.committed_by_engine(&WakeUpBodyDecision::WorkflowRunEnded { steps_recorded: 2 });
        last.name_the_committed_end(&mut frame);
        assert_eq!(frame.ended_how, SeatEndCode::WorkflowRunEnded.to_db_code());
    }
}
