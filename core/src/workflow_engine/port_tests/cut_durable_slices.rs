//! A wake-up of a durable run with more work than one slice takes: the slice commits a
//! part, and the next wake-up, due at once, goes on. The journal is the journal of a run
//! that was not cut, also when the process dies after the first slice. The slices of a
//! graph run have their tests in `cut_slices`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::EndingTaskPolicy;
use crate::core::defaults::FRONTIER_TARGETS_MAXIMUM;
use crate::core::history::identity::key_text::canonical_key_text;
use crate::host::hosted_steps::CodeAccess;
use crate::test_support::{pass_time, LogCapture};
use crate::workflow_engine::durable::frontier::dry_replay::{
    dry_replay_run, DryReplayEnd, DryReplayInputs,
};
use crate::workflow_engine::durable::waits::{WaitFirstAnswer, WaitMember, WaitUntil};
use crate::workflow_engine::durable::{
    run_durable_wake_up, DurableBodyResult, DurableChildRequest, DurableContext, DurableRunOptions,
    DurableSleepRequest, DurableTaskRequest, DurableTurnOutcome, InlineStepBodyError,
    InlineStepConfig, StepRetry,
};
use crate::workflow_engine::graph_runtime::{ChildAtParentEnd, GraphTimerTarget};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::gated_wake_ups::{
    dies_after_commit, dies_after_the_commit_after_an_overtaken_one, overtaken_before,
    recover_lost_wake_up, with_locks_counted,
};
use crate::workflow_engine::port_tests::limit_key_locks::{
    config_with_a_keyed_task, KEYED_TASK, KEY_FIELD, LOCKS_OF_A_WAKE_UP,
};
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{
    retrying_task_options, DurableBodyFuture, GraphTestHarness, TaskHandlerOutcome,
};
use crate::workflow_engine::slice_work::PIECES_WITH_STATEMENTS_MAXIMUM;
use crate::workflow_engine::wake_up::BegunWakeUp;

/// The durable function of these tests, and the durable function that it starts as a
/// child.
const WORKFLOW: &str = "dur.cut";
const CHILD: &str = "dur.child";
const TASK: &str = "t.echo";

/// The time of each sleep and of each wait with a time, and what the test clock moves
/// for it.
const HOUR: Duration = Duration::from_secs(3_600);
const PAST_THE_HOUR_SECONDS: i64 = 7_200;

/// More wake-ups than a run of these tests needs.
const WAKE_UPS_MAXIMUM: usize = 8;

/// More repeated ends than two slices of the inbox take.
const REPEATS: usize = 2 * PIECES_WITH_STATEMENTS_MAXIMUM + 1;

/// The statements that read the inbox and the outcomes of the steps.
const LOAD_INBOX: &str = "durable_frontier_load_inbox";
const LOAD_OUTCOMES: &str = "durable_load_active_segment_outcomes";

/// The commit of phase 1, and the one of the drain after it.
const PHASE_1: usize = 1;
const FIRST_DRAIN: usize = 2;

/// The code of a durable function.
type Code = for<'a> fn(&'a mut DurableContext) -> DurableBodyFuture<'a>;

async fn harness() -> GraphTestHarness {
    let config = config_with_a_keyed_task()
        .with_workflow(durable_spec(WORKFLOW))
        .with_workflow(durable_spec(CHILD));
    let h = GraphTestHarness::new(config).await;
    h.install_test_clock().await;
    h
}

fn null() -> DurableBodyResult {
    DurableBodyResult::Completed(b"null".to_vec())
}

/// Runs the wake-up `begun` over `code`.
async fn wake_up(h: &GraphTestHarness, begun: &BegunWakeUp, code: Code) -> DurableTurnOutcome {
    let options = DurableRunOptions::for_test_url(h.db.url());
    let pool = Arc::clone(&h.pool);
    let turn = run_durable_wake_up(pool, StatementLog::Off, begun, &options, code);
    Box::pin(turn).await.expect("the wake-up").outcome
}

/// The outcomes of the wake-ups of a run that are due one after the other, up to the
/// first one that does not yield.
async fn outcomes_up_to_the_last(h: &GraphTestHarness, code: Code) -> Vec<DurableTurnOutcome> {
    let mut outcomes = Vec::new();
    for _wake_up in 0..WAKE_UPS_MAXIMUM {
        let outcome = h.durable_turn_of(WORKFLOW, code).await.outcome;
        let yields = matches!(outcome, DurableTurnOutcome::Yield { .. });
        outcomes.push(outcome);
        if !yields {
            return outcomes;
        }
    }
    panic!("the run goes on after {WAKE_UPS_MAXIMUM} wake-ups: {outcomes:?}")
}

/// Lets more than half of the time of a slice pass that has begun.
async fn pass_half_of_the_time(h: &GraphTestHarness) {
    let time = h.pool.worker_parent_work_deadline().bound();
    pass_time(time / 2 + Duration::from_millis(1)).await;
}

// ---------------------------------------------------------------------------
// The journal
// ---------------------------------------------------------------------------

/// One step of the journal of a run, without its ids and its times.
#[derive(Debug, PartialEq, Eq)]
struct JournalStep {
    step_seq: i32,
    kind: i16,
    state: i16,
    ended_rank: Option<i32>,
    outcome_kind: Option<i16>,
    outcome: Option<Vec<u8>>,
}

async fn journal_of(h: &GraphTestHarness, run: Uuid) -> Vec<JournalStep> {
    h.db.client()
        .query(
            "SELECT s.step_seq, s.kind, s.state, s.ended_rank, o.outcome_kind, o.envelope \
             FROM perennial.perennial_workflow_run_steps s \
             LEFT JOIN perennial.perennial_workflow_run_step_outcomes o \
               ON o.workflow_run_id = s.workflow_run_id AND o.step_seq = s.step_seq \
             WHERE s.workflow_run_id = $1 ORDER BY s.step_seq",
            &[&run],
        )
        .await
        .expect("read the journal")
        .iter()
        .map(|row| JournalStep {
            step_seq: row.get("step_seq"),
            kind: row.get("kind"),
            state: row.get("state"),
            ended_rank: row.get("ended_rank"),
            outcome_kind: row.get("outcome_kind"),
            outcome: row.get("envelope"),
        })
        .collect()
}

async fn open_steps(h: &GraphTestHarness, run: Uuid) -> usize {
    let journal = journal_of(h, run).await;
    let open = journal.iter().filter(|step| step.ended_rank.is_none());
    open.count()
}

/// The dry replay of `code` over the journal of `run`.
async fn dry_replay(h: &GraphTestHarness, run: Uuid, code: Code) -> DryReplayEnd {
    let options = DurableRunOptions::for_test_url(h.db.url());
    let inputs = DryReplayInputs {
        pool: &h.pool,
        log: StatementLog::Off,
        codec: options.codec,
        notice_pump: options.notice_pump,
        max_steps_per_segment: options.max_steps_per_segment,
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        code: CodeAccess::NoCode,
    };
    Box::pin(dry_replay_run(&inputs, code))
        .await
        .expect("the dry replay")
}

// ---------------------------------------------------------------------------
// The slices of the inbox
// ---------------------------------------------------------------------------

/// Starts four task steps, sleeps an hour, and waits for all four.
fn sleeps_and_waits_for_four_tasks(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let mut tasks = Vec::new();
        for _task in 0..4 {
            let request = DurableTaskRequest::new(TASK, b"1".to_vec());
            tasks.push(WaitMember::Step(ctx.start_task(request).await?));
        }
        ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
        let _answers = ctx.wait_all(&tasks, &[], WaitUntil::NoTimeBound).await?;
        Ok(null())
    })
}

/// Starts two task steps, and waits an hour for the second one.
fn waits_an_hour_for_its_second_task(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let request = DurableTaskRequest::new(TASK, b"1".to_vec());
        let _first = ctx.start_task(request.clone()).await?;
        let second = ctx.start_task(request).await?;
        let until = WaitUntil::Bound(GraphTimerTarget::after_duration(HOUR));
        let answer = ctx.wait_first(&[WaitMember::Step(second)], until).await?;
        assert!(
            matches!(answer, WaitFirstAnswer::StepEnded { .. }),
            "got {answer:?}"
        );
        Ok(null())
    })
}

/// Runs and ends the next `count` task steps.
async fn end_tasks(h: &GraphTestHarness, count: usize) {
    for _task in 0..count {
        let running = h.claim_and_begin_one_task().await.expect("a step task");
        let result = TaskHandlerOutcome::ok_json(&json!(1));
        h.finish_running_attempt(&running, result, None).await;
    }
}

/// Writes the first item of the inbox of `run` again, `count` times. A slice writes an
/// event for each repeated end, so each one is a piece with statements of its own.
async fn repeat_the_first_end(h: &GraphTestHarness, run: Uuid, count: usize) {
    let count = i32::try_from(count).expect("an item count");
    let _written =
        h.db.client()
            .execute(
                "INSERT INTO perennial.perennial_workflow_run_inbox \
                     (workflow_run_id, seq, step_seq, kind, outcome_kind) \
                 SELECT first.workflow_run_id, \
                        nextval('perennial.perennial_workflow_run_inbox_seq'), \
                        first.step_seq, first.kind, first.outcome_kind \
                 FROM (SELECT * FROM perennial.perennial_workflow_run_inbox \
                       WHERE workflow_run_id = $1 ORDER BY seq LIMIT 1) AS first \
                 CROSS JOIN generate_series(1, $2::integer)",
                &[&run, &count],
            )
            .await
            .expect("write the repeated ends");
}

/// Starts a run of [`sleeps_and_waits_for_four_tasks`]. Its inbox holds the ends of two
/// tasks, `repeats` repeated ends, and the ends of the other two. The time of its sleep
/// has passed.
async fn run_with_four_ended_tasks(h: &GraphTestHarness, repeats: usize) -> Uuid {
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let _sleeps = h
        .durable_turn_of(WORKFLOW, sleeps_and_waits_for_four_tasks)
        .await;
    end_tasks(h, 2).await;
    repeat_the_first_end(h, run, repeats).await;
    end_tasks(h, 2).await;
    h.advance_clock(PAST_THE_HOUR_SECONDS).await;
    run
}

/// The journal of a run with four ended tasks whose inbox fits into one slice. The
/// run has a database of its own, because it moves the clock.
async fn journal_of_an_uncut_run() -> Vec<JournalStep> {
    let h = harness().await;
    let run = run_with_four_ended_tasks(&h, 0).await;
    let outcomes = outcomes_up_to_the_last(&h, sleeps_and_waits_for_four_tasks).await;
    assert!(
        matches!(outcomes.as_slice(), [DurableTurnOutcome::Completed { .. }]),
        "{outcomes:?}"
    );
    let journal = journal_of(&h, run).await;
    h.teardown().await;
    journal
}

/// The sleep of the run is due in the first slice. It ends after the ends that came
/// before it, so in the last slice.
#[tokio::test]
async fn an_inbox_above_the_bound_of_a_slice_takes_more_than_one_wake_up() {
    let h = harness().await;
    let uncut = journal_of_an_uncut_run().await;
    let cut = run_with_four_ended_tasks(&h, REPEATS).await;
    let outcomes = outcomes_up_to_the_last(&h, sleeps_and_waits_for_four_tasks).await;
    assert!(
        matches!(
            outcomes.as_slice(),
            [
                DurableTurnOutcome::Yield { .. },
                DurableTurnOutcome::Yield { .. },
                DurableTurnOutcome::Completed { .. },
            ]
        ),
        "{outcomes:?}"
    );
    assert_eq!(journal_of(&h, cut).await, uncut);
    h.teardown().await;
}

#[tokio::test]
async fn a_death_after_the_first_slice_of_the_inbox_leaves_the_journal_of_an_uncut_run() {
    let h = harness().await;
    let code = sleeps_and_waits_for_four_tasks;
    let uncut = journal_of_an_uncut_run().await;
    let cut = run_with_four_ended_tasks(&h, REPEATS).await;
    let lost = h.begin_next_wake_up_of(WORKFLOW).await;
    dies_after_commit(PHASE_1, wake_up(&h, &lost, code)).await;
    assert_eq!(open_steps(&h, cut).await, 3, "two tasks and the sleep");
    let between = dry_replay(&h, cut, code).await;
    assert!(
        matches!(between, DryReplayEnd::Matched { .. }),
        "{between:?}"
    );

    recover_lost_wake_up(&h, &lost).await;
    let outcomes = outcomes_up_to_the_last(&h, code).await;
    assert!(
        matches!(
            outcomes.as_slice(),
            [
                DurableTurnOutcome::Yield { .. },
                DurableTurnOutcome::Completed { .. },
            ]
        ),
        "{outcomes:?}"
    );
    assert_eq!(journal_of(&h, cut).await, uncut);
    let after = dry_replay(&h, cut, code).await;
    assert!(matches!(after, DryReplayEnd::Matched { .. }), "{after:?}");
    h.teardown().await;
}

/// The end of the member came before the time of the wait. A slice that leaves its item
/// in the inbox does not end the wait by its time.
#[tokio::test]
async fn an_end_that_a_slice_left_in_the_inbox_answers_its_wait_after_the_time_passed() {
    let h = harness().await;
    let code = waits_an_hour_for_its_second_task;
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let _waits = h.durable_turn_of(WORKFLOW, code).await;
    end_tasks(&h, 1).await;
    repeat_the_first_end(&h, run, REPEATS).await;
    end_tasks(&h, 1).await;
    h.advance_clock(PAST_THE_HOUR_SECONDS).await;
    let outcomes = outcomes_up_to_the_last(&h, code).await;
    assert!(
        matches!(
            outcomes.as_slice(),
            [
                DurableTurnOutcome::Yield { .. },
                DurableTurnOutcome::Yield { .. },
                DurableTurnOutcome::Completed { .. },
            ]
        ),
        "{outcomes:?}"
    );
    h.teardown().await;
}

/// An item with statements of its own needs half of the time of the slice. A slice with
/// less commits the items before it, so the next one does not meet them again.
#[tokio::test]
async fn a_late_slice_of_the_inbox_commits_the_items_before_the_one_that_has_no_time() {
    let h = harness().await;
    let code = sleeps_and_waits_for_four_tasks;
    let run = run_with_four_ended_tasks(&h, 1).await;
    let begun = h.begin_next_wake_up_of(WORKFLOW).await;
    let turn = wake_up(&h, &begun, code);
    let late = overtaken_before(LOAD_INBOX, turn, pass_half_of_the_time(&h)).await;
    assert!(matches!(late, DurableTurnOutcome::Yield { .. }), "{late:?}");
    assert_eq!(open_steps(&h, run).await, 3, "two tasks and the sleep");
    let outcomes = outcomes_up_to_the_last(&h, code).await;
    assert!(
        matches!(outcomes.as_slice(), [DurableTurnOutcome::Completed { .. }]),
        "{outcomes:?}"
    );
    h.teardown().await;
}

/// Whether the next wake-up of the run reads the outcomes of its steps.
async fn next_wake_up_reads_the_outcomes(h: &GraphTestHarness, code: Code) -> bool {
    let begun = h.begin_next_wake_up_of(WORKFLOW).await;
    let options = DurableRunOptions::for_test_url(h.db.url());
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        let pool = Arc::clone(&h.pool);
        let turn = run_durable_wake_up(pool, StatementLog::Info, &begun, &options, code);
        let _report = Box::pin(turn).await.expect("the wake-up");
    }
    let events = capture.events();
    let mut names = events.iter().filter_map(|event| event.field("statement"));
    names.any(|name| name == LOAD_OUTCOMES)
}

/// The outcomes of a run can be large, and only its body needs them.
#[tokio::test]
async fn a_wake_up_that_leaves_items_in_the_inbox_reads_no_outcome() {
    for (repeats, reads_them) in [(0, true), (REPEATS, false)] {
        // The clock of the database moves on, so each round has a database of its own.
        let h = harness().await;
        let _run = run_with_four_ended_tasks(&h, repeats).await;
        let reads = next_wake_up_reads_the_outcomes(&h, sleeps_and_waits_for_four_tasks).await;
        assert_eq!(reads, reads_them, "{repeats} repeated ends");
        h.teardown().await;
    }
}

// ---------------------------------------------------------------------------
// The slices of the drain
// ---------------------------------------------------------------------------

/// A child run that goes on after the end of its parent.
fn released_child() -> DurableChildRequest {
    let mut request = DurableChildRequest::new(CHILD, b"{}".to_vec());
    request.when_parent_ends = ChildAtParentEnd::KeepRunning;
    request
}

/// Starts a child run that goes on after the end of this run. Then it starts one task
/// step more than one slice locks limit keys for, each under a key of its own, and one
/// with no limit. It waits for the tasks.
fn waits_for_a_task_of_each_tenant(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _child = ctx.start_child(released_child()).await?;
        let mut tasks = Vec::new();
        for tenant in 0..=FRONTIER_TARGETS_MAXIMUM {
            let key = format!("\"tenant{tenant}\"");
            let input = format!("{{\"{KEY_FIELD}\":{key}}}").into_bytes();
            let mut request = DurableTaskRequest::new(KEYED_TASK, input);
            let key = canonical_key_text(key.as_bytes()).expect("a key text");
            request.limit_key_json = Some(key);
            tasks.push(WaitMember::Step(ctx.start_task(request).await?));
        }
        let with_no_limit = DurableTaskRequest::new(TASK, b"1".to_vec());
        tasks.push(WaitMember::Step(ctx.start_task(with_no_limit).await?));
        let _answers = ctx.wait_all(&tasks, &[], WaitUntil::NoTimeBound).await?;
        Ok(null())
    })
}

/// Starts two child runs that go on after the end of this run, and waits for both.
fn waits_for_two_released_children(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let first = ctx.start_child(released_child()).await?;
        let second = ctx.start_child(released_child()).await?;
        let children = [WaitMember::Step(first), WaitMember::Step(second)];
        let _answers = ctx.wait_all(&children, &[], WaitUntil::NoTimeBound).await?;
        Ok(null())
    })
}

/// Starts a child run that goes on after the end of this run, and runs an inline step
/// whose first attempt fails. The step waits for its next attempt.
fn waits_for_the_next_attempt_of_a_step(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _child = ctx.start_child(released_child()).await?;
        let config = InlineStepConfig {
            retry: StepRetry::from_stored_options(&retrying_task_options(2, &["FLAKY"])),
            ..InlineStepConfig::default()
        };
        let fails = |_input: Vec<u8>| async {
            Err::<Vec<u8>, _>(InlineStepBodyError::Declared {
                error_code: "FLAKY".to_owned(),
                error_message: None,
                error_data: None,
                retryable: true,
            })
        };
        let _outcome = ctx
            .inline_step(TASK, b"1".to_vec(), config, &[], fails)
            .await?;
        Ok(null())
    })
}

/// Runs the first wake-up of a run of `code`, and cancels the run.
async fn cancelled_run(h: &GraphTestHarness, code: Code) -> Uuid {
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let _waits = h.durable_turn_of(WORKFLOW, code).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(run, cancel).await;
    run
}

/// Runs the next wake-up of a cancelled run, which ends it.
async fn ends_in_its_next_wake_up(h: &GraphTestHarness, code: Code) {
    let outcome = h.durable_turn_of(WORKFLOW, code).await.outcome;
    assert!(
        matches!(outcome, DurableTurnOutcome::Cancelled { .. }),
        "{outcome:?}"
    );
}

/// The steps of `journal` in the order of their ends.
fn in_the_order_of_their_ends(journal: &[JournalStep]) -> Vec<i32> {
    let mut ends: Vec<(Option<i32>, i32)> = journal
        .iter()
        .map(|step| (step.ended_rank, step.step_seq))
        .collect();
    ends.sort_unstable();
    ends.into_iter()
        .map(|(_place, step_seq)| step_seq)
        .collect()
}

/// The limit key locks cut the drain. The task with no limit and the child come after the
/// task whose key has no lock, so they stay too: the steps end in one order, however many
/// drains end them.
#[tokio::test]
async fn a_drain_of_more_limit_keys_than_one_slice_locks_goes_on_after_a_death() {
    let h = harness().await;
    let observer = h.db.connect().await;
    let code = waits_for_a_task_of_each_tenant;

    let alive = cancelled_run(&h, code).await;
    let begun = h.begin_next_wake_up_of(WORKFLOW).await;
    let (cut, locks) = with_locks_counted(&observer, wake_up(&h, &begun, code)).await;
    assert!(matches!(cut, DurableTurnOutcome::Yield { .. }), "{cut:?}");
    let locks = usize::try_from(locks).expect("a count");
    assert!(locks <= LOCKS_OF_A_WAKE_UP, "the drain held {locks} locks");
    ends_in_its_next_wake_up(&h, code).await;

    let died = cancelled_run(&h, code).await;
    let lost = h.begin_next_wake_up_of(WORKFLOW).await;
    dies_after_commit(FIRST_DRAIN, wake_up(&h, &lost, code)).await;
    assert_eq!(open_steps(&h, died).await, 3, "two tasks and the child");
    recover_lost_wake_up(&h, &lost).await;
    ends_in_its_next_wake_up(&h, code).await;

    let journal = journal_of(&h, alive).await;
    assert_eq!(journal_of(&h, died).await, journal);
    // The child is step 1, the tasks come after it, and the wait is the last step.
    let last = i32::try_from(journal.len()).expect("a step count");
    let expected: Vec<i32> = [last].into_iter().chain(2..last).chain([1]).collect();
    assert_eq!(in_the_order_of_their_ends(&journal), expected);
    h.teardown().await;
}

/// The journal of a cancelled run of `code` with two open steps. Its first drain has
/// time for one of them only, and its process dies after the commit of the drain.
async fn journal_after_a_late_drain_and_a_death(
    h: &GraphTestHarness,
    code: Code,
) -> Vec<JournalStep> {
    let run = cancelled_run(h, code).await;
    let lost = h.begin_next_wake_up_of(WORKFLOW).await;
    dies_after_the_commit_after_an_overtaken_one(
        PHASE_1,
        wake_up(h, &lost, code),
        pass_half_of_the_time(h),
    )
    .await;
    assert_eq!(open_steps(h, run).await, 1, "the drain left one step");
    recover_lost_wake_up(h, &lost).await;
    ends_in_its_next_wake_up(h, code).await;
    journal_of(h, run).await
}

/// The journal of a cancelled run of `code` that one drain ends.
async fn journal_of_one_drain(h: &GraphTestHarness, code: Code) -> Vec<JournalStep> {
    let run = cancelled_run(h, code).await;
    ends_in_its_next_wake_up(h, code).await;
    journal_of(h, run).await
}

#[tokio::test]
async fn a_drain_that_released_one_of_two_children_goes_on_after_a_death() {
    let h = harness().await;
    let code = waits_for_two_released_children;
    let cut = journal_after_a_late_drain_and_a_death(&h, code).await;
    assert_eq!(cut, journal_of_one_drain(&h, code).await);
    h.teardown().await;
}

#[tokio::test]
async fn a_drain_that_left_a_step_between_two_attempts_goes_on_after_a_death() {
    let h = harness().await;
    let code = waits_for_the_next_attempt_of_a_step;
    let cut = journal_after_a_late_drain_and_a_death(&h, code).await;
    assert_eq!(cut, journal_of_one_drain(&h, code).await);
    h.teardown().await;
}
