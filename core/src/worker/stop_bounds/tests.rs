//! The bounds of the worker stop as functions of the profile, and the stop
//! of the outcome writes during a database outage: every end settles within
//! the outcome write drain, none is cancelled.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, TimeZone, Utc};
use tokio::task::JoinSet;
use tokio::time::Instant;
use uuid::Uuid;

use super::*;
use crate::core::config::{ByteSize, HeldResultsBudgetOverride, OutageTolerance, RecoveryConfig};
use crate::core::lifecycle::{
    AttemptPlacement, ObservedTaskState, TerminalizationKind, TerminalizationOutcome,
};
use crate::core::types::TaskStatus;
use crate::db::{PoolSizing, Reserve, WORKER_RESERVED_CONNECTIONS};
use crate::events::SpanEndState;
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::end_write_span::{
    send_within_span, EndHold, EndHolding, EndSend, StageOutcome, StageSends, StageStart,
};
use crate::worker::execution::{FinalizeError, FinalizeStage, WriteFailure};
use crate::worker::finalize_batch::stop::{drain_then_close, DrainEnd, OutcomeWritesStopped};
use crate::worker::finalize_batch::{
    BatchOutcomes, BatchWriteError, CloseReport, FinalizeBatcher, FlusherBound, PlainSuccess,
    RowNotWritten, SpanEnd, SuccessBatch, SuccessBatchWrite,
};
use crate::worker::held_ends::{HeldEnds, HeldEndsCapacity};
use crate::worker::liveness::RideThrough;

fn seconds(count: u64) -> Duration {
    Duration::from_secs(count)
}

fn millis(count: u64) -> Duration {
    Duration::from_millis(count)
}

/// One worker of a test profile: its outage tolerance and the recovery and
/// profile values that its stop bounds read.
#[derive(Clone, Copy)]
struct Profile {
    outage: OutageTolerance,
    /// `I`: the runner heartbeat interval.
    interval_s: u64,
    /// `W`: half of the running stale threshold.
    window_s: u64,
    /// The bound of one session connect: connect timeout times host count.
    connect_bound_s: u64,
    /// `F`: the finalizing stale threshold.
    finalizing_s: u64,
    drain_timeout_s: u64,
}

const FAST: Profile = Profile {
    outage: OutageTolerance::None,
    interval_s: 1,
    window_s: 25,
    connect_bound_s: 1,
    finalizing_s: 30,
    drain_timeout_s: 10,
};

const DEFAULT_ONE_HOST: Profile = Profile {
    outage: OutageTolerance::None,
    interval_s: 30,
    window_s: 150,
    connect_bound_s: 10,
    finalizing_s: 300,
    drain_timeout_s: 300,
};

fn tolerate(duration_s: u64) -> OutageTolerance {
    OutageTolerance::tolerate(seconds(duration_s), ByteSize::from_mebibytes(256))
        .expect("a test tolerance in its bounds")
}

fn with_outage(profile: Profile, outage: OutageTolerance) -> Profile {
    Profile { outage, ..profile }
}

fn ride_through(profile: &Profile) -> RideThrough {
    let recovery = RecoveryConfig {
        runner_heartbeat_interval_ms: profile.interval_s * 1_000,
        running_stale_threshold_ms: profile.window_s * 2 * 1_000,
        finalizing_stale_threshold_ms: profile.finalizing_s * 1_000,
        ..RecoveryConfig::default()
    };
    RideThrough::resolve(
        profile.outage,
        HeldResultsBudgetOverride::NoOverride,
        "default",
        &recovery,
        seconds(profile.connect_bound_s),
    )
    .expect("a test profile within its outage maximum")
}

/// The end writes of a worker of `profile`, as `Worker::serve` derives
/// them: the held span `min(RB, F)`, `I` and `F`.
fn end_writes(profile: &Profile) -> EndWriteBounds {
    let finalizing = seconds(profile.finalizing_s);
    EndWriteBounds {
        held_span: HeldSpan::of_config(ride_through(profile).regain_bound(), finalizing),
        statement_bound: seconds(profile.interval_s),
        single_send_span: finalizing,
    }
}

fn stop_bounds(profile: &Profile) -> StopBounds {
    StopBounds::of_worker(seconds(profile.drain_timeout_s), end_writes(profile))
}

/// One row of the table of values: the held span, the outcome write drain,
/// the lock release bound and the worker stop bound, in milliseconds.
fn assert_row(profile: &Profile, held_span_ms: u64, drain_ms: u64, release_ms: u64, stop_ms: u64) {
    let bounds = stop_bounds(profile);
    assert_eq!(end_writes(profile).held_span.get(), millis(held_span_ms));
    assert_eq!(bounds.outcome_write_drain().get(), millis(drain_ms));
    assert_eq!(bounds.lock_release(), millis(release_ms));
    assert_eq!(bounds.worker_stop(), millis(stop_ms));
}

/// `K` is the bound of each step after the batcher close until the lock
/// release: the handler child stop with its two kill waits (72 s), the
/// joins of the two watchdogs and two session statements.
#[test]
fn the_steps_after_the_batcher_close_are_bounded_by_each_step() {
    assert_eq!(
        HandlerChildBounds::WORKER.stop_bound(CHILD_KILL_WAIT),
        seconds(72)
    );
    assert_eq!(STOP_STEPS_AFTER_BATCHER_CLOSE, millis(82_500));
    assert!(
        STOP_STEPS_AFTER_BATCHER_CLOSE
            >= HandlerChildBounds::WORKER
                .stop_bound(CHILD_KILL_WAIT)
                .saturating_add(BEAT_WATCH_INTERVAL)
                .saturating_add(LIVENESS_WATCH_INTERVAL)
                .saturating_add(SESSION_LOCK_STATEMENT_BOUND.saturating_mul(2))
    );
}

/// The fast profile (`T` = 8 s, `I` = 1 s, `F` = 30 s, a 10 s drain): the
/// single send of an end that is not held may wait in the batcher queue
/// until `F`, so the drain is `F` + `E` = 40 s.
#[test]
fn the_fast_profile() {
    assert_row(
        &with_outage(FAST, tolerate(8)),
        25_000,
        40_000,
        142_500,
        172_500,
    );
}

#[test]
fn the_fast_profile_with_no_outage_tolerance() {
    assert_row(&FAST, 17_000, 40_000, 142_500, 172_500);
}

/// Default bounds, one host (`T` = 60 s): span 95 s, `F` = 300 s.
#[test]
fn default_bounds_with_one_host() {
    assert_row(
        &with_outage(DEFAULT_ONE_HOST, tolerate(60)),
        95_000,
        310_000,
        702_500,
        732_500,
    );
}

/// Default bounds, two hosts: the span grows to 115 s; `F` still sets the
/// drain.
#[test]
fn default_bounds_with_two_hosts() {
    let profile = Profile {
        connect_bound_s: 20,
        ..with_outage(DEFAULT_ONE_HOST, tolerate(60))
    };
    assert_row(&profile, 115_000, 310_000, 702_500, 732_500);
}

#[test]
fn default_bounds_with_no_outage_tolerance() {
    assert_row(&DEFAULT_ONE_HOST, 35_000, 310_000, 702_500, 732_500);
}

/// Each term of the drain sets it when it is the longest: the held span,
/// `I` (a statement bound longer than `F`) and `F`.
#[test]
fn the_drain_is_the_longest_end_write_bound_plus_the_cancel_end() {
    let drain = |held_span_s: u64, statement_s: u64, single_send_s: u64| {
        OutcomeWriteDrain::of_end_writes(EndWriteBounds {
            held_span: HeldSpan::of_config(seconds(held_span_s), seconds(held_span_s)),
            statement_bound: seconds(statement_s),
            single_send_span: seconds(single_send_s),
        })
        .get()
    };
    assert_eq!(drain(95, 30, 300), seconds(310));
    assert_eq!(drain(20, 60, 20), seconds(70));
    assert_eq!(drain(120, 30, 100), seconds(130));
    assert_eq!(WORST_END_AFTER_DEADLINE, seconds(10));
}

/// The lock release bound adds the pool drain, the outcome write drain,
/// the batcher close and `K`; the worker stop bound adds the spawner stop.
#[test]
fn the_stop_bounds_add_the_steps_of_the_stop_in_order() {
    let drain = OutcomeWriteDrain::of_length(seconds(40));
    let release = lock_release_bound(seconds(10), drain);
    assert_eq!(
        release,
        seconds(10) + seconds(40) + FINALIZE_BATCH_CLOSE_TIMEOUT + STOP_STEPS_AFTER_BATCHER_CLOSE
    );
    assert_eq!(worker_stop_bound(release), release + SPAWNER_STOP_WAIT);
    assert_eq!(FINALIZE_BATCH_CLOSE_TIMEOUT, WORST_END_AFTER_DEADLINE);
}

#[test]
fn the_boot_line_names_the_stop_grace() {
    let line = stop_bounds(&with_outage(DEFAULT_ONE_HOST, tolerate(60))).boot_line();
    assert!(line.contains("ends within 732.50s"), "{line}");
    assert!(line.contains("stop grace of at least 733s"), "{line}");
    assert!(line.contains("outcome write drain 310s"), "{line}");
}

// The stop of the outcome writes during an outage, on paused time.

/// The database is down from the start of a test until `up_at`. A
/// statement sent while it is down hangs until its deadline, then for the
/// longest cancel end, and its outcome is unknown: the worst end of a send
/// in a black-hole outage. A statement sent after `up_at` applies at once.
#[derive(Clone, Copy)]
struct Outage {
    up_at: Instant,
    /// `I`: the deadline of a statement with no span cut.
    statement_bound: Duration,
}

impl Outage {
    fn is_down(&self) -> bool {
        Instant::now() < self.up_at
    }

    /// The hang of a statement sent now with `span_left` of its span.
    async fn black_hole(&self, span_left: Duration) {
        let deadline = self.statement_bound.min(span_left);
        tokio::time::sleep(deadline + WORST_END_AFTER_DEADLINE).await;
    }
}

fn claimed_at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 1, 9, 0, 0)
        .single()
        .expect("the test claim generation is a valid instant")
}

fn applied(task_id: Uuid) -> TerminalizationOutcome {
    TerminalizationOutcome::Applied {
        task_id,
        ordinality: Some(1),
        terminal_at: claimed_at(),
        kind: TerminalizationKind::CompleteFused,
        observed: ObservedTaskState {
            status: Some(TaskStatus::Running),
            worker_id: Some("worker-1".to_owned()),
            claimed_at: Some(claimed_at()),
        },
    }
}

/// The batched success statement through [`Outage`]: every row of a batch
/// applies once the database is up.
struct OutageBatchWrite(Outage);

impl SuccessBatchWrite for OutageBatchWrite {
    async fn write(
        &self,
        batch: &SuccessBatch,
        span_end: SpanEnd,
    ) -> Result<BatchOutcomes, BatchWriteError> {
        if self.0.is_down() {
            self.0
                .black_hole(span_end.saturating_duration_since(Instant::now()))
                .await;
            return Err(BatchWriteError::CommitUnknown {
                detail: "the database is down".to_owned(),
                cause: crate::failure_cause::FailureCause::Connection,
            });
        }
        let outcomes = batch
            .rows()
            .iter()
            .map(|row| applied(row.task_id))
            .collect();
        BatchOutcomes::for_batch(batch, outcomes)
    }
}

fn failed_send(task_id: Uuid, failure: WriteFailure) -> FinalizeError {
    FinalizeError {
        stage: FinalizeStage::Phase1Persist,
        task_id,
        message: format!("scripted {failure:?}"),
        failure,
    }
}

/// How one end write settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Settled {
    Written,
    SpanEnded(SpanEndState),
    Refused,
}

fn settled_of(outcome: StageOutcome<()>) -> Settled {
    match outcome {
        StageOutcome::Applied(()) => Settled::Written,
        StageOutcome::SpanEnded(failed) => Settled::SpanEnded(failed.left),
        StageOutcome::Refused { .. } => Settled::Refused,
        StageOutcome::StageSendsSpent(_) => {
            unreachable!("a stage within its span has no send bound")
        }
    }
}

/// One send of a plain success: its row joins the batcher with the span
/// end of the send, as the outcome writer sends it.
async fn plain_success_send(
    batcher: &FinalizeBatcher<OutageBatchWrite>,
    task_id: Uuid,
    send: EndSend,
) -> Result<(), FinalizeError> {
    let row = PlainSuccess {
        task_id,
        claimed_at: claimed_at(),
        result_json: r#"{"__h_task_result__":true,"ok":3,"err":null}"#.into(),
        placement: AttemptPlacement::NotObserved,
    };
    match batcher.complete(row, Instant::now() + send.span_left).await {
        Ok(_) => Ok(()),
        Err(RowNotWritten::WriteFailed(_)) => {
            Err(failed_send(task_id, WriteFailure::CommitUnknown))
        }
        Err(RowNotWritten::SpanEndedInQueue) => {
            Err(failed_send(task_id, WriteFailure::RowUnchanged))
        }
        Err(RowNotWritten::StatementCancelledAtStop | RowNotWritten::NotSentAtStop) => {
            Err(failed_send(task_id, WriteFailure::Refused))
        }
    }
}

/// One send of an end written by its own statement (a failure, a timeout).
async fn own_statement_send(
    outage: Outage,
    task_id: Uuid,
    send: EndSend,
) -> Result<(), FinalizeError> {
    if outage.is_down() {
        outage.black_hole(send.span_left).await;
        return Err(failed_send(task_id, WriteFailure::CommitUnknown));
    }
    Ok(())
}

/// How an end of a test is written.
#[derive(Debug, Clone, Copy)]
enum EndKind {
    PlainSuccess,
    OwnStatement,
}

/// The writes of a test worker and what each settled as.
struct StopRig {
    ends: HeldEnds,
    holding: EndHolding,
    batcher: FinalizeBatcher<OutageBatchWrite>,
    outage: Outage,
    writes: JoinSet<()>,
    settled: Arc<Mutex<Vec<(Uuid, Settled)>>>,
}

impl StopRig {
    fn new(profile: &Profile, outage_s: u64) -> StopRig {
        let end_writes = end_writes(profile);
        let ends = HeldEnds::new(
            HeldEndsCapacity::of_count(NonZeroUsize::new(8).expect("eight")),
            ride_through(profile).held_results(),
            WorkerTelemetry::Off,
        );
        let outage = Outage {
            up_at: Instant::now() + seconds(outage_s),
            statement_bound: end_writes.statement_bound,
        };
        let sizing = PoolSizing::new(
            TEST_FLUSHERS + 3,
            Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS),
        )
        .expect("a test pool keeps a batch connection");
        let batcher = FinalizeBatcher::new(
            OutageBatchWrite(outage),
            end_writes.statement_bound,
            NonZeroUsize::new(64).expect("64"),
            FlusherBound::of_worker_pool(&sizing).expect("a test pool leaves its flushers"),
        );
        StopRig {
            holding: EndHolding::new(
                ends.clone(),
                end_writes.held_span,
                end_writes.single_send_span,
            ),
            ends,
            batcher,
            outage,
            writes: JoinSet::new(),
            settled: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Read one end now and spawn its write, as the outcome writer does.
    fn read_end(&mut self, kind: EndKind) -> Uuid {
        let task_id = Uuid::new_v4();
        let hold = self
            .holding
            .hold(ByteSize::from_bytes(64), &WorkerTelemetry::Off);
        let (ends, batcher, outage) = (self.ends.clone(), self.batcher.clone(), self.outage);
        let settled = Arc::clone(&self.settled);
        let _abort = self.writes.spawn(async move {
            let outcome = write_end(&hold, &ends, &batcher, outage, kind, task_id).await;
            drop(hold);
            settled
                .lock()
                .expect("the settled lock is not poisoned")
                .push((task_id, settled_of(outcome)));
        });
        task_id
    }

    async fn stop(&mut self, drain: OutcomeWriteDrain) -> OutcomeWritesStopped {
        drain_then_close(&mut self.writes, drain, &self.ends, &self.batcher).await
    }

    fn settled(&self) -> Vec<(Uuid, Settled)> {
        self.settled
            .lock()
            .expect("the settled lock is not poisoned")
            .clone()
    }
}

/// The flushers of the test batchers: the two steady flushers, no surge
/// flusher (a pool of these plus the claim pass and the reserve of 2).
const TEST_FLUSHERS: u32 = 2;

async fn write_end(
    hold: &EndHold,
    ends: &HeldEnds,
    batcher: &FinalizeBatcher<OutageBatchWrite>,
    outage: Outage,
    kind: EndKind,
    task_id: Uuid,
) -> StageOutcome<()> {
    send_within_span(
        hold,
        StageStart::First,
        StageSends::WithinSpan,
        ends,
        |send| async move {
            match kind {
                EndKind::PlainSuccess => plain_success_send(batcher, task_id, send).await,
                EndKind::OwnStatement => own_statement_send(outage, task_id, send).await,
            }
        },
        |_again| {},
    )
    .await
}

/// Run every task that is ready until none is.
async fn settle() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

/// Default bounds, one host: span 95 s. The database is down for 60 s and
/// the stop comes 5 s into the outage, with held ends of both kinds. The
/// stop waits for every end: each is sent again after the outage and
/// written, the drain ends with no write left, and the batcher close finds
/// nothing to cancel.
#[tokio::test(start_paused = true)]
async fn every_held_end_settles_at_a_stop_during_an_outage_shorter_than_the_span() {
    let profile = with_outage(DEFAULT_ONE_HOST, tolerate(60));
    let mut rig = StopRig::new(&profile, 60);
    let mut read = Vec::new();
    for kind in [
        EndKind::PlainSuccess,
        EndKind::OwnStatement,
        EndKind::PlainSuccess,
        EndKind::OwnStatement,
    ] {
        read.push(rig.read_end(kind));
        settle().await;
    }
    assert_eq!(rig.ends.ends_in_flight(), read.len());
    tokio::time::sleep(seconds(5)).await;
    let started = Instant::now();

    let stopped = rig.stop(stop_bounds(&profile).outcome_write_drain()).await;

    assert_eq!(
        stopped,
        OutcomeWritesStopped {
            drain: DrainEnd::EveryWriteEnded,
            close: CloseReport::FlushersDrained,
        }
    );
    let mut settled = rig.settled();
    settled.sort_by_key(|(task_id, _)| *task_id);
    read.sort();
    assert_eq!(
        settled,
        read.iter()
            .map(|task_id| (*task_id, Settled::Written))
            .collect::<Vec<_>>()
    );
    assert_eq!(rig.ends.ends_in_flight(), 0);
    assert!(
        started.elapsed() >= seconds(55),
        "the stop waited for the outage"
    );
}

/// Default bounds, one host, outage longer than the span: no held end is
/// written, and each settles as a span that ended within the drain; none
/// is cancelled.
#[tokio::test(start_paused = true)]
async fn every_held_end_settles_at_a_stop_during_an_outage_longer_than_the_span() {
    let profile = with_outage(DEFAULT_ONE_HOST, tolerate(60));
    let mut rig = StopRig::new(&profile, 3_600);
    let mut read = Vec::new();
    for kind in [EndKind::PlainSuccess, EndKind::OwnStatement] {
        read.push(rig.read_end(kind));
        settle().await;
    }
    tokio::time::sleep(seconds(5)).await;

    let stopped = rig.stop(stop_bounds(&profile).outcome_write_drain()).await;

    assert_eq!(stopped.drain, DrainEnd::EveryWriteEnded);
    assert_eq!(stopped.close, CloseReport::FlushersDrained);
    let settled = rig.settled();
    assert_eq!(settled.len(), read.len());
    assert!(
        settled
            .iter()
            .all(|(_, end)| *end == Settled::SpanEnded(SpanEndState::CommitUnknown)),
        "{settled:?}"
    );
}

/// Default bounds with no outage tolerance: every end gets one send. Two
/// plain successes keep both flushers in black-hole statements of `I` + `E`
/// (40 s); a third waits in the batcher queue for a flusher and gets its
/// one send after them, 80 s after its read. The drain covers that wait
/// (`F` + `E`), so the third end settles too: a drain of `I` + `E` would
/// cancel it before its one send ended.
#[tokio::test(start_paused = true)]
async fn a_single_send_that_waits_in_the_batcher_queue_settles_within_the_drain() {
    let profile = DEFAULT_ONE_HOST;
    let mut rig = StopRig::new(&profile, 3_600);
    let mut read = Vec::new();
    for _ in 0..3 {
        read.push(rig.read_end(EndKind::PlainSuccess));
        settle().await;
    }
    tokio::time::sleep(seconds(1)).await;
    let started = Instant::now();

    let stopped = rig.stop(stop_bounds(&profile).outcome_write_drain()).await;

    assert_eq!(stopped.drain, DrainEnd::EveryWriteEnded);
    assert_eq!(stopped.close, CloseReport::FlushersDrained);
    let settled = rig.settled();
    assert_eq!(settled.len(), read.len());
    assert!(
        settled
            .iter()
            .all(|(_, end)| *end == Settled::SpanEnded(SpanEndState::CommitUnknown)),
        "{settled:?}"
    );
    assert!(
        started.elapsed() >= seconds(79),
        "the third end's one send ended about 80 s after its read"
    );
}

/// A write still running when the drain ends is cancelled; while its end
/// is not settled, the drain names the cancel a defect with the count of
/// those ends.
#[tokio::test(start_paused = true)]
async fn a_drain_that_cancels_an_unsettled_end_reports_a_defect() {
    let profile = with_outage(DEFAULT_ONE_HOST, tolerate(60));
    let mut rig = StopRig::new(&profile, 60);
    let _held = rig.read_end(EndKind::OwnStatement);
    settle().await;

    let stopped = rig.stop(OutcomeWriteDrain::of_length(seconds(30))).await;

    assert_eq!(
        stopped.drain,
        DrainEnd::UnsettledEndsCancelled {
            writes: NonZeroUsize::new(1).expect("one"),
            ends: NonZeroUsize::new(1).expect("one"),
        }
    );
    assert_eq!(rig.ends.ends_in_flight(), 0);
    assert!(rig.settled().is_empty());
    let line = crate::worker::finalize_batch::stop::cancelled_writes_line(
        stopped.drain,
        OutcomeWriteDrain::of_length(seconds(30)),
    )
    .expect("a cancel is logged");
    assert!(line.starts_with("defect:"), "{line}");
    assert!(line.contains("1 ends whose write did not settle"), "{line}");
}

/// A write that holds no end (a phase 2, a held-row release) and is still
/// running at the end of the drain is cancelled without a defect.
#[tokio::test(start_paused = true)]
async fn a_drain_that_cancels_a_write_with_no_end_is_not_a_defect() {
    let mut rig = StopRig::new(&with_outage(FAST, tolerate(8)), 60);
    let _abort = rig
        .writes
        .spawn(async { tokio::time::sleep(seconds(3_600)).await });

    let stopped = rig.stop(OutcomeWriteDrain::of_length(seconds(1))).await;

    assert_eq!(
        stopped.drain,
        DrainEnd::SettledWritesCancelled {
            writes: NonZeroUsize::new(1).expect("one"),
        }
    );
    let line = crate::worker::finalize_batch::stop::cancelled_writes_line(
        stopped.drain,
        OutcomeWriteDrain::of_length(seconds(1)),
    )
    .expect("a cancel is logged");
    assert!(!line.contains("defect"), "{line}");
}
