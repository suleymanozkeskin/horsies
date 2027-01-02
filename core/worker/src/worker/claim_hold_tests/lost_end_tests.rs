//! The look of a living worker for its lost ends
//! ([`crate::worker::worker::lost_ends`]). A test plants a lost end as a
//! failover leaves it: the claim of a begun attempt is settled, and the
//! database still shows the attempt begun by the worker.

use chrono::{DateTime, Utc};

use super::*;
use crate::worker::from_manifest::{write_own_stop_past_lost_ends, ReleasesAtTheStop};
use crate::worker::own_stop::OwnStopWrite;
use crate::worker::worker::lost_ends::{LookCause, LostEndRule, LostEndWatch};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::terminalization::{
    end_task_run_batch, EndTaskRunItem, EndTaskRunItemOutcome, LostWorkCause,
};

const CONFIRM_AFTER: Duration = Duration::from_secs(5);
const LOOK_EVERY: Duration = Duration::from_secs(150);

/// The start time of the worker of the fixture.
async fn booted_at(fx: &TaskSendFixture) -> DateTime<Utc> {
    sql::query_scalar("SELECT booted_at FROM perennial.perennial_workers WHERE worker_id = $1")
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .expect("read the start of the worker")
}

async fn rule(fx: &TaskSendFixture) -> LostEndRule {
    LostEndRule {
        booted_at: booted_at(fx).await,
        confirm_after: CONFIRM_AFTER,
        look_every: LOOK_EVERY,
    }
}

/// The fixture with the code of a lost end, its coordinator, and one attempt
/// that the worker began and holds.
async fn one_begun() -> (TaskSendFixture, WorkerCoordinator, Uuid, WorkerClaimTurn) {
    let fx = TaskSendFixture::new().await;
    registered_code(&fx, BuiltInCode::AttemptLostNotHeldByWorker).await;
    let coordinator = direct_coordinator(&fx).await;
    let run = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    let turn = claim_turn(&coordinator, BeginRoom::unbounded()).await;
    assert_eq!(dispatched(&turn), vec![run]);
    (fx, coordinator, run, turn)
}

/// Settles every claim of `turn` with no end written and gives up its hold, as a worker
/// does after the confirmation of an end that a failover then lost.
fn lose_the_ends(turn: WorkerClaimTurn) {
    for dispatchable in &turn.ready_to_dispatch {
        dispatchable.attempt.hold.settled();
    }
    drop(turn);
}

async fn look(coordinator: &WorkerCoordinator, watch: &mut LostEndWatch, now: Instant) -> u64 {
    coordinator
        .look_for_lost_ends(watch, now, LookCause::Due)
        .await
        .expect("the look runs")
}

#[tokio::test]
async fn a_lost_end_is_ended_by_the_second_look_and_not_before_the_confirm_time() {
    let (fx, coordinator, run, turn) = one_begun().await;
    lose_the_ends(turn);
    let first = Instant::now();
    let mut watch = LostEndWatch::start(rule(&fx).await, first);
    assert_eq!(watch.next_look_at(), first + LOOK_EVERY);

    assert_eq!(look(&coordinator, &mut watch, first).await, 0);
    assert_eq!(watch.next_look_at(), first + CONFIRM_AFTER);
    let too_early = first + CONFIRM_AFTER - Duration::from_millis(1);
    assert_eq!(look(&coordinator, &mut watch, too_early).await, 0);
    assert_eq!(
        end_of(&fx, run).await,
        None,
        "the confirm time did not pass"
    );

    let second = first + CONFIRM_AFTER;
    assert_eq!(look(&coordinator, &mut watch, second).await, 1);
    assert_eq!(
        end_of(&fx, run).await,
        Some((
            RunEndKind::Failed.to_db_code(),
            BuiltInCode::AttemptLostNotHeldByWorker.as_str().to_owned(),
            AttemptEndedBy::Recovery.to_db_code(),
            SeatEndCode::NotHeldByWorker.to_db_code(),
        ))
    );

    let third = second + CONFIRM_AFTER;
    assert_eq!(look(&coordinator, &mut watch, third).await, 0);
    assert_eq!(watch.next_look_at(), third + LOOK_EVERY, "nothing is left");
}

#[tokio::test]
async fn no_look_ends_an_attempt_that_the_worker_holds() {
    let (fx, coordinator, run, turn) = one_begun().await;
    let start = Instant::now();
    let mut watch = LostEndWatch::start(rule(&fx).await, start);
    for looks in 0..4 {
        let now = start + LOOK_EVERY * looks;
        assert_eq!(look(&coordinator, &mut watch, now).await, 0);
        assert_eq!(watch.next_look_at(), now + LOOK_EVERY);
    }
    assert_eq!(end_of(&fx, run).await, None);
    drop(turn);
}

/// A claim that the worker lost sight of can still have a running body: it
/// waits for the death span ([`WorkerCoordinator::end_unsettled_attempts`]).
#[tokio::test]
async fn no_look_ends_an_attempt_that_the_worker_lost_sight_of() {
    let (fx, coordinator, run, turn) = one_begun().await;
    drop(turn);
    let start = Instant::now();
    let mut watch = LostEndWatch::start(rule(&fx).await, start);
    assert_eq!(look(&coordinator, &mut watch, start).await, 0);
    let later = start + CONFIRM_AFTER;
    assert_eq!(look(&coordinator, &mut watch, later).await, 0);
    assert_eq!(end_of(&fx, run).await, None);
}

/// The number of the worker was given to another process: its attempts are not
/// lost ends of this one.
#[tokio::test]
async fn no_look_reads_the_attempts_of_another_registration_of_the_number() {
    let (fx, coordinator, run, turn) = one_begun().await;
    let start = Instant::now();
    let own = rule(&fx).await;
    lose_the_ends(turn);
    let _updated = sql::query(
        "UPDATE perennial.perennial_workers SET booted_at = booted_at + interval '1 microsecond' \
         WHERE worker_id = $1",
    )
    .bind(fx.ids.worker_id)
    .execute(&fx.pool)
    .await
    .expect("register the number again");

    let mut watch = LostEndWatch::start(own, start);
    assert_eq!(look(&coordinator, &mut watch, start).await, 0);
    let later = start + CONFIRM_AFTER;
    assert_eq!(look(&coordinator, &mut watch, later).await, 0);
    let at_the_stop = coordinator.end_lost_ends_at_the_stop(own.booted_at).await;
    assert_eq!(at_the_stop.expect("the look runs"), 0);
    assert_eq!(end_of(&fx, run).await, None);
}

/// An end that was on its way at the first look is not written a second time.
#[tokio::test]
async fn a_candidate_that_ended_before_the_second_look_is_forgotten() {
    let (fx, coordinator, run, turn) = one_begun().await;
    let own = rule(&fx).await;
    lose_the_ends(turn);
    let first = Instant::now();
    let mut watch = LostEndWatch::start(own, first);
    assert_eq!(look(&coordinator, &mut watch, first).await, 0);
    let elsewhere = coordinator.end_lost_ends_at_the_stop(own.booted_at).await;
    assert_eq!(elsewhere.expect("the end is written"), 1);
    let before = end_of(&fx, run).await;

    let second = first + CONFIRM_AFTER;
    assert_eq!(look(&coordinator, &mut watch, second).await, 0);
    assert_eq!(watch.next_look_at(), second + LOOK_EVERY);
    assert_eq!(end_of(&fx, run).await, before);
}

/// A look that fails keeps its candidates and comes again after the confirm
/// time, not after the long wait.
#[tokio::test]
async fn a_failed_look_keeps_its_candidates_and_comes_again_soon() {
    let (fx, coordinator, run, turn) = one_begun().await;
    lose_the_ends(turn);
    let first = Instant::now();
    let mut watch = LostEndWatch::start(rule(&fx).await, first);
    assert_eq!(look(&coordinator, &mut watch, first).await, 0);

    rename_the_queue(
        &fx,
        "perennial_attempt_queue",
        "perennial_attempt_queue_away",
    )
    .await;
    let failed_at = first + CONFIRM_AFTER;
    let failed = coordinator
        .look_for_lost_ends(&mut watch, failed_at, LookCause::Due)
        .await;
    assert!(failed.is_err(), "the read has no table: {failed:?}");
    assert_eq!(watch.next_look_at(), failed_at + CONFIRM_AFTER);
    rename_the_queue(
        &fx,
        "perennial_attempt_queue_away",
        "perennial_attempt_queue",
    )
    .await;

    // The first look still counts: this one confirms at once.
    let next = failed_at + Duration::from_millis(1);
    assert_eq!(look(&coordinator, &mut watch, next).await, 1);
    assert!(end_of(&fx, run).await.is_some());
}

async fn rename_the_queue(fx: &TaskSendFixture, from: &str, to: &str) {
    let statement = format!("ALTER TABLE perennial.{from} RENAME TO {to}");
    let _renamed = sql::query(&statement)
        .execute(&fx.pool)
        .await
        .expect("rename the queue");
}

#[tokio::test]
async fn the_stop_ends_a_lost_end_and_then_writes_itself() {
    let (fx, coordinator, run, turn) = one_begun().await;
    lose_the_ends(turn);
    let first = coordinator.write_own_stop().await;
    assert!(matches!(first, OwnStopWrite::NotMatched), "{first:?}");

    let stopped =
        write_own_stop_past_lost_ends(&coordinator, rule(&fx).await, ReleasesAtTheStop::MayTry)
            .await;
    assert!(
        matches!(stopped, OwnStopWrite::Written { .. }),
        "{stopped:?}"
    );
    assert!(end_of(&fx, run).await.is_some());
}

#[tokio::test]
async fn the_stop_leaves_an_attempt_that_the_worker_lost_sight_of_to_the_reaper() {
    let (fx, coordinator, run, turn) = one_begun().await;
    drop(turn);
    let stopped =
        write_own_stop_past_lost_ends(&coordinator, rule(&fx).await, ReleasesAtTheStop::MayTry)
            .await;
    assert!(matches!(stopped, OwnStopWrite::NotMatched), "{stopped:?}");
    assert_eq!(end_of(&fx, run).await, None);
}

/// The message says that the body may have run: the worker did not die.
#[tokio::test]
async fn the_end_of_a_lost_end_does_not_say_that_the_worker_died() {
    let (fx, coordinator, run, turn) = one_begun().await;
    lose_the_ends(turn);
    let own = rule(&fx).await;
    let ended = coordinator.end_lost_ends_at_the_stop(own.booted_at).await;
    assert_eq!(ended.expect("the end is written"), 1);
    let message: Option<String> = sql::query_scalar(
        "SELECT error_message FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
    )
    .bind(run)
    .fetch_one(&fx.pool)
    .await
    .expect("read the message");
    let message = message.expect("the end has a message");
    assert!(
        message.contains("its body may have run to its end"),
        "{message}"
    );
}

/// Gives `run` two attempts and the stored retry policy that retries `code`.
async fn retry_on(fx: &TaskSendFixture, run: Uuid, options_id: i32, code: BuiltInCode) {
    let policy = format!(
        r#"{{"retry_policy":{{"max_retries":1,"intervals_micros":[1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["{}"]}}}}"#,
        code.as_str()
    );
    let _options = sql::query(
        "INSERT INTO perennial.perennial_task_options (options_id, options_digest, options) \
         VALUES ($1, md5($2)::uuid, $3)",
    )
    .bind(options_id)
    .bind(policy.as_str())
    .bind(policy.as_bytes())
    .execute(&fx.pool)
    .await
    .expect("store the policy");
    let _changed = sql::query(
        "UPDATE perennial.perennial_task_runs SET options_id = $1, max_attempts = 2 WHERE id = $2",
    )
    .bind(options_id)
    .bind(run)
    .execute(&fx.pool)
    .await
    .expect("give the run the policy");
}

/// The body has normally run to its end: only a policy that names the code runs
/// it again, and the history says that its worker did not hold it.
#[tokio::test]
async fn only_a_policy_that_names_the_code_retries_a_lost_end() {
    let fx = TaskSendFixture::new().await;
    registered_code(&fx, BuiltInCode::AttemptLostNotHeldByWorker).await;
    let coordinator = direct_coordinator(&fx).await;
    let after_a_loss = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    retry_on(&fx, after_a_loss, 9301, BuiltInCode::AttemptLostWithWorker).await;
    let by_its_name = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    retry_on(
        &fx,
        by_its_name,
        9302,
        BuiltInCode::AttemptLostNotHeldByWorker,
    )
    .await;
    let turn = claim_turn(&coordinator, BeginRoom::unbounded()).await;
    assert_eq!(dispatched(&turn).len(), 2);
    lose_the_ends(turn);

    let own = rule(&fx).await;
    let ended = coordinator.end_lost_ends_at_the_stop(own.booted_at).await;
    assert_eq!(ended.expect("the ends are written"), 2);
    assert!(
        end_of(&fx, after_a_loss).await.is_some(),
        "no second attempt"
    );
    assert_eq!(
        end_of(&fx, by_its_name).await,
        None,
        "a second attempt waits"
    );
    let replaced: i16 = sql::query_scalar(
        "SELECT ended_how FROM perennial.perennial_task_run_superseded_attempts \
         WHERE task_run_id = $1 AND attempt = 1",
    )
    .bind(by_its_name)
    .fetch_one(&fx.pool)
    .await
    .expect("read the first attempt");
    assert_eq!(replaced, SeatEndCode::NotHeldByWorker.to_db_code());
}

/// No code list of a lost process holds the code of a lost end.
#[test]
fn a_lost_end_is_no_process_loss_and_a_policy_may_name_it() {
    let code = BuiltInCode::AttemptLostNotHeldByWorker;
    assert!(!code.is_process_loss());
    assert!(!perennial_core_model::catalog::PROCESS_LOSS_CODES.contains(&code));
    assert!(code.is_retryable_by_policy());
}

/// A stop was requested for the attempt: its lost end is a cancel. The same end
/// sent again is applied already, and a late end of the worker is not.
#[tokio::test]
async fn a_lost_end_with_a_requested_stop_ends_cancelled_by_the_recovery() {
    let (fx, coordinator, run, turn) = one_begun().await;
    registered_code_as(&fx, 7301, BuiltInCode::TaskCancelled).await;
    let generation = turn.ready_to_dispatch[0].attempt.claim_generation;
    lose_the_ends(turn);
    let _requested = sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 5, stop_cause = 3, stop_requested_at = perennial.perennial_now() \
         WHERE task_run_id = $1",
    )
    .bind(run)
    .execute(&fx.pool)
    .await
    .expect("request the stop");
    let own = rule(&fx).await;
    let ended = coordinator.end_lost_ends_at_the_stop(own.booted_at).await;
    assert_eq!(ended.expect("the end is written"), 1);
    let end = end_of(&fx, run).await.expect("the run ended");
    assert_eq!(end.0, RunEndKind::Cancelled.to_db_code());
    assert_eq!(end.3, SeatEndCode::NotHeldByWorker.to_db_code());

    let fence = AttemptFence::new(run, generation, fx.ids.worker_id, 1).expect("a fence");
    let class = fx.period_14d_class;
    let again = EndTaskRunItem::lost_attempt(fence, class, None, LostWorkCause::NotHeldByWorker);
    let again = outcome_of(&fx, again).await;
    assert!(
        matches!(again, EndTaskRunItemOutcome::AlreadyApplied { .. }),
        "{again:?}"
    );
    let late = outcome_of(&fx, EndTaskRunItem::worker_completed(fence, class, None)).await;
    assert!(
        matches!(late, EndTaskRunItemOutcome::LostClaim { .. }),
        "{late:?}"
    );
}

/// What the end batch of `item` alone gives.
async fn outcome_of(fx: &TaskSendFixture, item: EndTaskRunItem) -> EndTaskRunItemOutcome {
    let options = EndBatchOptions::default();
    let batch = end_task_run_batch(&fx.core, StatementLog::Off, None, &[item], options, None)
        .await
        .expect("the batch runs");
    batch.results[0].1.clone()
}
