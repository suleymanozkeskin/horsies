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
    BatchFailure, BatchOutcomes, BatchWriteError, CloseReport, FinalizeBatcher, FlusherBound,
    PlainSuccess, RowBatching, RowNotWritten, SpanEnd, SuccessBatch, SuccessBatchWrite,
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
    resolved_ride_through(profile).expect("a test profile within its outage maximum")
}

/// The ride-through of `profile`, or the refusal of its tolerance.
fn resolved_ride_through(
    profile: &Profile,
) -> Result<RideThrough, crate::core::config::RecoveryConfigError> {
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
}

/// The end writes of a worker of `profile`, as `Worker::serve` derives
/// them: the held results budget, the held span `min(RB, F)`, `I` and the
/// single send span `min(I, F)`.
fn end_writes(profile: &Profile) -> EndWriteBounds {
    let finalizing = seconds(profile.finalizing_s);
    let statement_bound = seconds(profile.interval_s);
    let ride_through = ride_through(profile);
    EndWriteBounds {
        held_results: ride_through.held_results(),
        held_span: HeldSpan::of_config(ride_through.regain_bound(), finalizing),
        statement_bound,
        single_send_span: SingleSendSpan::of_config(statement_bound, finalizing),
    }
}

/// The claim budget of the test workers: below the chunk size of the settle
/// and of the return of a pass, so each step of a pass is one statement.
const TEST_CLAIM_BUDGET: usize = 16;

/// The claim work of a worker of `profile`, as `Worker::run` derives it:
/// units of parent work of one runner heartbeat interval (`I`).
fn stop_claims(profile: &Profile) -> StopClaims {
    StopClaims::of_worker(
        NonZeroUsize::new(TEST_CLAIM_BUDGET).expect("a claim budget above zero"),
        seconds(profile.interval_s),
    )
}

fn stop_bounds(profile: &Profile) -> StopBounds {
    StopBounds::of_worker(
        stop_claims(profile),
        seconds(profile.drain_timeout_s),
        end_writes(profile),
    )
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
/// joins of the two watchdogs and the stop of the lock holder (one session
/// statement bound).
#[test]
fn the_steps_after_the_batcher_close_are_bounded_by_each_step() {
    assert_eq!(
        HandlerChildBounds::WORKER.stop_bound(CHILD_KILL_WAIT),
        seconds(72)
    );
    assert_eq!(STOP_STEPS_AFTER_BATCHER_CLOSE, millis(77_500));
    assert_eq!(
        STOP_STEPS_AFTER_BATCHER_CLOSE,
        HandlerChildBounds::WORKER
            .stop_bound(CHILD_KILL_WAIT)
            .saturating_add(BEAT_WATCH_INTERVAL)
            .saturating_add(LIVENESS_WATCH_INTERVAL)
            .saturating_add(SESSION_LOCK_STATEMENT_BOUND)
    );
}

/// A cut claim pass ends with the step in flight: one statement within
/// `I` + `E` for a claim budget up to the chunk size, one more per chunk
/// above it.
#[test]
fn a_claim_pass_is_bounded_by_the_step_in_flight() {
    let bound = |budget: usize, interval_s: u64| {
        ClaimPassBound::of_worker(
            NonZeroUsize::new(budget).expect("a claim budget above zero"),
            seconds(interval_s),
        )
        .get()
    };
    assert_eq!(bound(1, 1), seconds(11));
    assert_eq!(bound(16, 30), seconds(40));
    assert_eq!(bound(MAX_SETTLED_CLAIMS, 30), seconds(40));
    assert_eq!(bound(MAX_SETTLED_CLAIMS + 1, 30), seconds(80));
    assert_eq!(MAX_SETTLED_CLAIMS, MAX_RELEASED_CLAIMS);
}

/// The release of the rows still claimed is one statement of `B` + 1 rows
/// below a budget of 10,000, so its batch comes back short; above, one
/// statement per 10,000 rows.
#[test]
fn the_release_of_the_claimed_rows_reaches_a_short_batch_within_its_statements() {
    let release = |budget: usize| {
        OwnClaimsRelease::of_worker(
            NonZeroUsize::new(budget).expect("a claim budget above zero"),
            seconds(30),
        )
    };
    let small = release(16);
    assert_eq!(small.batch().get(), 17);
    assert_eq!(small.statements().get(), 1);
    assert_eq!(small.bound(), seconds(40));
    let at_limit = release(9_999);
    assert_eq!(at_limit.batch().get(), 10_000);
    assert_eq!(at_limit.statements().get(), 1);
    let above = release(25_000);
    assert_eq!(above.batch().get(), 10_000);
    assert_eq!(above.statements().get(), 3);
    assert_eq!(above.bound(), seconds(120));
}

/// The fast profile (`T` = 8 s, `I` = 1 s, `F` = 30 s, a 10 s drain): the
/// held span `min(RB, F)` = 25 s sets the drain, 35 s; the claim pass and
/// the release of the claimed rows are 1 s + 10 s each.
#[test]
fn the_fast_profile() {
    assert_row(
        &with_outage(FAST, tolerate(8)),
        25_000,
        35_000,
        214_500,
        244_500,
    );
}

/// The advance wait of `horsies upgrade` for one worker of each fault
/// profile: one probe interval, the lock release bound of the row above and
/// the owner-gone span of its regain bound (the regain bound plus 15 s).
/// The observation slack of the run comes on top.
#[test]
fn the_advance_wait_of_a_worker_of_each_fault_profile() {
    use crate::broker::release_line::upgrade::worker_wait_bound;
    use crate::broker::release_line::{LivenessLock, WaitedRecord, WaitedWorker, RELEASE_LINE};

    let two_hosts = Profile {
        connect_bound_s: 20,
        ..with_outage(DEFAULT_ONE_HOST, tolerate(60))
    };
    for (profile, expected_ms) in [
        (with_outage(DEFAULT_ONE_HOST, tolerate(60)), 747_500),
        (two_hosts, 787_500),
        (with_outage(FAST, tolerate(8)), 259_500),
    ] {
        let worker = WaitedWorker {
            worker_id: "older-worker".to_owned(),
            record: WaitedRecord::Recorded {
                line: RELEASE_LINE,
                lock_release_bound: stop_bounds(&profile).lock_release(),
                regain_bound: ride_through(&profile).regain_bound(),
            },
            lock: LivenessLock::Held,
        };
        assert_eq!(worker_wait_bound(&worker), millis(expected_ms));
    }
}

/// With no outage tolerance no end is held: the drain is `I` + `E`.
#[test]
fn the_fast_profile_with_no_outage_tolerance() {
    assert_row(&FAST, 17_000, 11_000, 190_500, 220_500);
}

/// Default bounds, one host (`T` = 60 s): span 95 s, drain 105 s; the claim
/// pass and the release of the claimed rows are 30 s + 10 s each.
#[test]
fn default_bounds_with_one_host() {
    assert_row(
        &with_outage(DEFAULT_ONE_HOST, tolerate(60)),
        95_000,
        105_000,
        632_500,
        662_500,
    );
}

/// Default bounds, two hosts: the span grows to 115 s, and the drain with
/// it.
#[test]
fn default_bounds_with_two_hosts() {
    let profile = Profile {
        connect_bound_s: 20,
        ..with_outage(DEFAULT_ONE_HOST, tolerate(60))
    };
    assert_row(&profile, 115_000, 125_000, 652_500, 682_500);
}

/// Default bounds with no outage tolerance: the drain is `I` + `E` = 40 s.
#[test]
fn default_bounds_with_no_outage_tolerance() {
    assert_row(&DEFAULT_ONE_HOST, 35_000, 40_000, 567_500, 597_500);
}

/// While stale RUNNING recovery is on, a worker takes no tolerance whose
/// held span exceeds half of the running stale threshold (150 s at default
/// bounds). So with default bounds the worker stop bound is at most 717.5 s,
/// whatever the tolerance and the host count. The largest span is 140 s
/// with one host (the beat window caps the tolerance at 105 s) and 150 s
/// with two.
#[test]
fn the_worker_stop_bound_at_default_bounds_is_at_most_717_5_s_for_any_tolerance() {
    let mut largest_spans = Vec::new();
    for connect_bound_s in [10, 20, 30] {
        let mut largest = Duration::ZERO;
        for outage_s in 1..=300 {
            let profile = Profile {
                connect_bound_s,
                ..with_outage(DEFAULT_ONE_HOST, tolerate(outage_s))
            };
            let Ok(_taken) = resolved_ride_through(&profile) else {
                continue;
            };
            let span = end_writes(&profile).held_span.get();
            assert!(span <= seconds(150), "{connect_bound_s} s, {outage_s} s");
            assert!(stop_bounds(&profile).worker_stop() <= millis(717_500));
            largest = largest.max(span);
        }
        largest_spans.push(largest);
    }
    assert_eq!(
        largest_spans,
        vec![seconds(140), seconds(150), seconds(150)]
    );
}

/// Each term of the drain sets it when it is the longest: the held span or
/// `I` (a statement bound longer than the span). With no held results
/// budget the held span is not a term. The single send span never sets it:
/// it is at most `I`.
#[test]
fn the_drain_is_the_longest_end_write_bound_plus_the_cancel_end() {
    let budget = ResolvedHeldResults::Budget(
        crate::core::config::HeldResultsBudget::new(ByteSize::from_mebibytes(256))
            .expect("a budget in its bound"),
    );
    let drain = |held_results: ResolvedHeldResults, held_span_s: u64, statement_s: u64| {
        OutcomeWriteDrain::of_end_writes(EndWriteBounds {
            held_results,
            held_span: HeldSpan::of_config(seconds(held_span_s), seconds(held_span_s)),
            statement_bound: seconds(statement_s),
            single_send_span: SingleSendSpan::of_config(seconds(statement_s), seconds(300)),
        })
        .get()
    };
    assert_eq!(drain(budget, 95, 30), seconds(105));
    assert_eq!(drain(budget, 20, 60), seconds(70));
    assert_eq!(drain(ResolvedHeldResults::NotHeld, 95, 30), seconds(40));
    assert_eq!(WORST_END_AFTER_DEADLINE, seconds(10));
}

/// The lock release bound adds the claim pass, the pool drain and the wait
/// for a slot past it, the outcome write drain, the batcher close, the
/// release of the claimed rows and `K`; the worker stop bound adds the
/// spawner stop.
#[test]
fn the_stop_bounds_add_the_steps_of_the_stop_in_order() {
    let drain = OutcomeWriteDrain::of_length(seconds(40));
    let claims = StopClaims {
        claim_pass: ClaimPassBound::of_length(seconds(7)),
        own_claims: OwnClaimsRelease::of_worker(
            NonZeroUsize::new(16).expect("sixteen"),
            seconds(2),
        ),
    };
    let release = lock_release_bound(claims, seconds(10), drain);
    assert_eq!(
        release,
        seconds(7)
            + seconds(10)
            + POOL_STOP_AFTER_DRAIN_DEADLINE
            + seconds(40)
            + FINALIZE_BATCH_CLOSE_TIMEOUT
            + seconds(12)
            + STOP_STEPS_AFTER_BATCHER_CLOSE
    );
    assert_eq!(worker_stop_bound(release), release + SPAWNER_STOP_WAIT);
    assert_eq!(FINALIZE_BATCH_CLOSE_TIMEOUT, WORST_END_AFTER_DEADLINE);
}

#[test]
fn the_boot_line_names_the_stop_grace() {
    let line = stop_bounds(&with_outage(DEFAULT_ONE_HOST, tolerate(60))).boot_line();
    assert!(line.contains("ends within 662.50s"), "{line}");
    assert!(line.contains("stop grace of at least 663s"), "{line}");
    assert!(line.contains("slots past the drain timeout 60s"), "{line}");
    assert!(line.contains("claim pass 40s"), "{line}");
    assert!(line.contains("release of claimed rows 40s"), "{line}");
    assert!(line.contains("outcome write drain 105s"), "{line}");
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
    fn worker_id_bytes(&self) -> ByteSize {
        ByteSize::from_bytes(36)
    }

    async fn write(
        &self,
        batch: &SuccessBatch,
        span_end: SpanEnd,
    ) -> Result<BatchOutcomes, BatchFailure> {
        if self.0.is_down() {
            self.0
                .black_hole(span_end.saturating_duration_since(Instant::now()))
                .await;
            return Err(BatchFailure::Failed(BatchWriteError::CommitUnknown {
                detail: "the database is down".to_owned(),
                cause: crate::failure_cause::FailureCause::Connection,
            }));
        }
        let outcomes = batch
            .rows()
            .iter()
            .map(|row| applied(row.task_id))
            .collect();
        BatchOutcomes::for_batch(batch, outcomes).map_err(BatchFailure::Failed)
    }
}

fn failed_send(task_id: Uuid, failure: WriteFailure) -> FinalizeError {
    FinalizeError {
        stage: FinalizeStage::Phase1Persist,
        task_id,
        message: format!("scripted {failure:?}"),
        failure,
        leaf_refusal: crate::core::history::errors::HistoryLeafRefusal::OtherCause,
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
    match batcher
        .complete(row, Instant::now() + send.span_left, RowBatching::Batchable)
        .await
    {
        Ok(_) => Ok(()),
        Err(RowNotWritten::WriteFailed { .. }) => {
            Err(failed_send(task_id, WriteFailure::CommitUnknown))
        }
        Err(RowNotWritten::SpanEndedInQueue | RowNotWritten::QueueFull { .. }) => {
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
    /// Each end that settled: its task, how, and when.
    settled: Arc<Mutex<Vec<(Uuid, Settled, Instant)>>>,
}

impl StopRig {
    fn new(profile: &Profile, outage_s: u64) -> StopRig {
        let end_writes = end_writes(profile);
        let ends = HeldEnds::new(
            HeldEndsCapacity::of_count(NonZeroUsize::new(8).expect("eight")),
            ride_through(profile).held_results(),
            crate::worker::reconnect_flush::LockRegains::new(),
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
                .push((task_id, settled_of(outcome), Instant::now()));
        });
        task_id
    }

    async fn stop(&mut self, drain: OutcomeWriteDrain) -> OutcomeWritesStopped {
        drain_then_close(&mut self.writes, drain, &self.ends, &self.batcher).await
    }

    fn settled(&self) -> Vec<(Uuid, Settled)> {
        self.settled_at()
            .into_iter()
            .map(|(task_id, settled, _at)| (task_id, settled))
            .collect()
    }

    fn settled_at(&self) -> Vec<(Uuid, Settled, Instant)> {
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

/// Default bounds with no outage tolerance (`I` = 30 s, drain `I` + `E` =
/// 40 s): every end gets one send. Two plain successes keep both flushers
/// in black-hole statements of `I` + `E`; three more wait behind them in the
/// batcher queue. Their one send must start and end within `I` of the
/// read: the queue answers each as not sent once its span ended, at the
/// first take after it. Every end settles within the drain, and the drain
/// cancels nothing.
#[tokio::test(start_paused = true)]
async fn unheld_rows_behind_statements_past_their_span_are_answered_not_sent() {
    let profile = DEFAULT_ONE_HOST;
    let statement_bound = end_writes(&profile).statement_bound;
    let mut rig = StopRig::new(&profile, 3_600);
    let mut in_statements = Vec::new();
    for _ in 0..TEST_FLUSHERS {
        in_statements.push(rig.read_end(EndKind::PlainSuccess));
        settle().await;
    }
    let mut queued = Vec::new();
    for _ in 0..3 {
        queued.push((rig.read_end(EndKind::PlainSuccess), Instant::now()));
        settle().await;
    }
    tokio::time::sleep(seconds(1)).await;
    let drain = stop_bounds(&profile).outcome_write_drain();
    let started = Instant::now();

    let stopped = rig.stop(drain).await;

    assert_eq!(stopped.drain, DrainEnd::EveryWriteEnded);
    assert_eq!(stopped.close, CloseReport::FlushersDrained);
    assert!(
        started.elapsed() <= drain.get(),
        "the stop waited past the drain"
    );
    let settled = rig.settled_at();
    assert_eq!(settled.len(), in_statements.len() + queued.len());
    for task_id in &in_statements {
        assert!(
            settled
                .iter()
                .any(|(settled_task, end, _at)| settled_task == task_id
                    && *end == Settled::SpanEnded(SpanEndState::CommitUnknown)),
            "{settled:?}"
        );
    }
    for (task_id, read_at) in &queued {
        let (_, end, at) = settled
            .iter()
            .find(|(settled_task, _, _)| settled_task == task_id)
            .expect("every queued end settled");
        assert_eq!(*end, Settled::SpanEnded(SpanEndState::RowUnchanged));
        assert!(
            *at <= *read_at + statement_bound + WORST_END_AFTER_DEADLINE,
            "a queued end was answered {:?} after its read",
            at.duration_since(*read_at)
        );
    }
    assert_eq!(rig.ends.ends_in_flight(), 0);
}

/// The same queue, with the database back while the three rows wait. The
/// flushers are free again only when their statements end, `I` + `E` after
/// they started; each queued row then has less than `I` less
/// `SHORT_SPAN_SLACK` of its span left, so it is written alone with the time
/// it has left, and its one send ends within `I` of its read.
#[tokio::test(start_paused = true)]
async fn unheld_rows_behind_statements_are_sent_within_their_span() {
    let profile = DEFAULT_ONE_HOST;
    let statement_bound = end_writes(&profile).statement_bound;
    let mut rig = StopRig::new(&profile, 20);
    for _ in 0..TEST_FLUSHERS {
        let _in_statement = rig.read_end(EndKind::PlainSuccess);
        settle().await;
    }
    tokio::time::sleep(seconds(15)).await;
    let mut queued = Vec::new();
    for _ in 0..3 {
        queued.push((rig.read_end(EndKind::PlainSuccess), Instant::now()));
        settle().await;
    }
    let drain = stop_bounds(&profile).outcome_write_drain();

    let stopped = rig.stop(drain).await;

    assert_eq!(stopped.drain, DrainEnd::EveryWriteEnded);
    assert_eq!(stopped.close, CloseReport::FlushersDrained);
    let settled = rig.settled_at();
    for (task_id, read_at) in &queued {
        let (_, end, at) = settled
            .iter()
            .find(|(settled_task, _, _)| settled_task == task_id)
            .expect("every queued end settled");
        assert_eq!(*end, Settled::Written);
        assert!(
            *at <= *read_at + statement_bound,
            "a queued end was written {:?} after its read",
            at.duration_since(*read_at)
        );
    }
    assert_eq!(rig.ends.ends_in_flight(), 0);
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
