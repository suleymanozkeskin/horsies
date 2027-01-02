//! Races of the change notice with the paths around it: the end of a task
//! run (by its worker's end and by the deadline pass) against an end wait's
//! registration on its entry, the change-waiter pass against the end of its
//! waiter in both orders, and the pass against a new registration and a
//! second change of the same fact.
//!
//! A task run's end writes its notice in a statement after its entry delete,
//! so a waiter row that commits while the end waits for the entry is seen. A
//! pass deletes a notice only when no waiter row of its fact is left, also a
//! waiter row that commits while the pass deletes the notice. Two passes take
//! different notices, and one pass delivers a bounded batch.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use uuid::Uuid;

use super::change_waits::{
    command, end_in, pass_delivers, register, registration_first, waiters_and_notices, watched,
};
use super::harness::{
    count, finishes_without_waiting, wait_until_blocked_by, Holder, LockWait, BLOCKED_POLL_INTERVAL,
};
use super::support::{signals_fixture, DURABLE};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, TaskHandlerOutcome,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::defaults::{
    CHANGE_WAITER_BATCH, RUN_CHANGED_NOTICE_PAYLOAD, WAITING_RUNS_NOTICE_CHANNEL,
};
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::expiry_and_orphans::run_deadline_pass;
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, TaskSendDeadline, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::change_waiters::{
    run_change_waiter_pass, MemberFactRead, SeenToken, TaskRunFact, TaskRunLocation, WatchedFact,
    WorkflowRunFact,
};
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, WorkflowRunCommandAction,
};

/// The task of the task run targets.
const TASK: &str = "t.echo";

/// The deadline of a task run whose deadline pass races: just after its due
/// time, so the pass finds it expired at once.
const SHORT_DEADLINE: Duration = Duration::from_millis(1);

/// The longest time a test waits for the database clock to pass a deadline.
const DEADLINE_WAIT_LIMIT: Duration = Duration::from_secs(5);

/// The deadline pass batch of these races.
const DEADLINE_PASS_BATCH: i32 = 16;

/// The advisory lock that a delete of a change notice waits for while a gate
/// ([`gate_on_notice_delete`]) holds it. The number has no meaning.
const NOTICE_DELETE_GATE: i64 = 730_196_422;

/// The fact kind of an end (`fact_kind` 1) and of a state (`fact_kind` 2).
const END_FACT: i16 = 1;
const STATE_FACT: i16 = 2;

/// Sends one task run of [`TASK`] with `deadline`; returns its location.
async fn sent_task(h: &GraphTestHarness, deadline: Option<TaskSendDeadline>) -> TaskRunLocation {
    let mut item = TaskSendItem::new(TASK, h.task_class_id, b"\"x\"".to_vec());
    item.deadline = deadline;
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
    let answer = send_task(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the send");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => TaskRunLocation {
            task_run_id,
            retention_class_id: h.task_class_id,
        },
        other @ SendItemOutcome::Replayed { .. } => {
            panic!("expected a new task run, got {other:?}")
        }
    }
}

const fn task_end(run: TaskRunLocation) -> WatchedFact {
    WatchedFact::TaskRun {
        run,
        fact: TaskRunFact::End,
    }
}

/// The error code of the end of `task_run`.
async fn end_code(h: &GraphTestHarness, task_run: Uuid) -> Option<String> {
    let observer = h.db.connect().await;
    observer
        .query_one(
            "SELECT c.code FROM perennial.perennial_task_run_ends e \
             LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1",
            &[&task_run],
        )
        .await
        .expect("read the end")
        .get(0)
}

/// Waits until the database clock passes the deadline of `task_run`'s entry.
async fn until_deadline_passed(h: &GraphTestHarness, task_run: Uuid) {
    let observer = h.db.connect().await;
    let started = Instant::now();
    loop {
        let passed: bool = observer
            .query_one(
                "SELECT deadline <= now() FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
                &[&task_run],
            )
            .await
            .expect("read the entry's deadline")
            .get(0);
        if passed {
            return;
        }
        assert!(
            started.elapsed() < DEADLINE_WAIT_LIMIT,
            "the deadline of {task_run} did not pass within {DEADLINE_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(BLOCKED_POLL_INTERVAL).await;
    }
}

#[tokio::test]
async fn a_task_run_end_that_waits_for_an_end_wait_registration_writes_the_notice_and_the_pass_wakes_the_waiter(
) {
    let h = signals_fixture().await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let target = sent_task(&h, None).await;
    let running = h.claim_and_begin_one_task().await.expect("the task runs");
    assert_eq!(running.claimed.task_run_id, target.task_run_id);
    let finished = TaskHandlerOutcome::Completed(b"1".to_vec());
    registration_first(
        &h,
        task_end(target),
        SeenToken::NotSeenYet,
        waiter,
        h.finish_running_attempt(&running, finished, None),
        LockWait::Row,
    )
    .await;
    assert_eq!(end_code(&h, target.task_run_id).await, None, "completed");
    assert_eq!(
        waiters_and_notices(&h, target.task_run_id, END_FACT).await,
        (1, 1),
        "the end's notice statement saw the waiter row that committed during its wait"
    );
    assert_eq!(pass_delivers(&h, waiter, END_FACT).await, (1, 1));
    h.teardown().await;
}

#[tokio::test]
async fn a_deadline_pass_that_waits_for_an_end_wait_registration_writes_the_notice_and_the_pass_wakes_the_waiter(
) {
    let h = signals_fixture().await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let deadline = TaskSendDeadline::AfterDue {
        duration: SHORT_DEADLINE,
        scope: DeadlineScope::BeforeFirstAttempt,
    };
    let target = sent_task(&h, Some(deadline)).await;
    until_deadline_passed(&h, target.task_run_id).await;
    let report = registration_first(
        &h,
        task_end(target),
        SeenToken::NotSeenYet,
        waiter,
        run_deadline_pass(
            &h.pool,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::try_from(
                DEADLINE_PASS_BATCH,
            )
            .expect("positive batch"),
        ),
        LockWait::Row,
    )
    .await
    .expect("the deadline pass");
    assert_eq!(report.expired_before_attempt, 1);
    assert_eq!(
        end_code(&h, target.task_run_id).await.as_deref(),
        Some("DEADLINE_PASSED_BEFORE_ATTEMPT")
    );
    assert_eq!(
        waiters_and_notices(&h, target.task_run_id, END_FACT).await,
        (1, 1)
    );
    assert_eq!(pass_delivers(&h, waiter, END_FACT).await, (1, 1));
    h.teardown().await;
}

/// A waiter with one waiter row on the end of a target run, and the target
/// ended: one notice owes the waiter an item. Returns (waiter, target).
async fn waiter_owed_an_end(h: &GraphTestHarness) -> (Uuid, Uuid) {
    let target = h.start_graph(DURABLE, 1, b"{}").await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let end = watched(h, target, WorkflowRunFact::End);
    let read = register(h, end, SeenToken::NotSeenYet, waiter).await;
    assert!(matches!(read, MemberFactRead::Unchanged(_)), "got {read:?}");
    let ender = Holder::connect(h.db.url()).await;
    ender.begin().await;
    end_in(h, &ender, target).await;
    ender.commit().await;
    assert_eq!(waiters_and_notices(h, target, END_FACT).await, (1, 1));
    (waiter, target)
}

/// A session that holds the wake-up entry of `run` with `FOR SHARE`, which stops
/// the `FOR NO KEY UPDATE` of an arm (`FOR KEY SHARE` lets it pass): a pass
/// that wakes `run` waits for it after its lock S of `run`, its waiter row
/// delete and its item.
async fn gate_on_wake_up_entry(h: &GraphTestHarness, run: Uuid) -> Holder {
    let gate = Holder::connect(h.db.url()).await;
    gate.begin().await;
    let held = gate
        .query(
            "SELECT 1 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1 FOR SHARE",
            &[&run],
        )
        .await;
    assert_eq!(held.len(), 1, "the run has its wake-up entry");
    gate
}

async fn waiter_rows_of(h: &GraphTestHarness, waiter: Uuid) -> i64 {
    let observer = h.db.connect().await;
    count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_run_change_waiters WHERE waiter_run_id = $1",
        &[&waiter],
    )
    .await
}

#[tokio::test]
async fn a_waiters_end_that_waits_for_a_held_change_waiter_pass_finds_no_waiter_row_of_its_own() {
    let h = signals_fixture().await;
    let (waiter, target) = waiter_owed_an_end(&h).await;
    let observer = h.db.connect().await;
    let gate = gate_on_wake_up_entry(&h, waiter).await;
    let ender = Holder::connect(h.db.url()).await;
    ender.begin().await;
    let (report, ()) = tokio::join!(run_change_waiter_pass(&h.pool, StatementLog::Off), async {
        let pass = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
        let ((), ()) = tokio::join!(end_in(&h, &ender, waiter), async {
            let _end_waits = wait_until_blocked_by(&observer, pass, LockWait::Advisory).await;
            gate.rollback().await;
        });
        ender.commit().await;
    });
    let report = report.expect("the pass");
    assert_eq!(
        (report.waiters_woken, report.notices_deleted),
        (1, 1),
        "the pass wrote the item while the waiter was open"
    );
    assert_eq!(waiter_rows_of(&h, waiter).await, 0);
    assert_eq!(waiters_and_notices(&h, target, END_FACT).await, (0, 0));
    h.teardown().await;
}

#[tokio::test]
async fn a_change_waiter_pass_that_waits_for_the_waiters_end_writes_no_item_and_deletes_the_spent_notice(
) {
    let h = signals_fixture().await;
    let (waiter, target) = waiter_owed_an_end(&h).await;
    let observer = h.db.connect().await;
    let ender = Holder::connect(h.db.url()).await;
    ender.begin().await;
    end_in(&h, &ender, waiter).await;
    let (report, ()) = tokio::join!(run_change_waiter_pass(&h.pool, StatementLog::Off), async {
        let _pass_waits = wait_until_blocked_by(&observer, ender.pid(), LockWait::Advisory).await;
        ender.commit().await;
    });
    let report = report.expect("the pass");
    assert_eq!(
        (report.waiters_woken, report.notices_deleted),
        (0, 1),
        "the waiter's end deleted its own waiter row"
    );
    let items = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1 AND kind = 5",
        &[&waiter],
    )
    .await;
    assert_eq!(items, 0, "no item for the ended waiter");
    assert_eq!(waiters_and_notices(&h, target, END_FACT).await, (0, 0));
    h.teardown().await;
}

/// The target is paused while `first` waits on its state: one notice owes
/// `first` an item.
async fn paused_with_a_waiter(h: &GraphTestHarness, target: Uuid, first: Uuid) {
    let state = watched(h, target, WorkflowRunFact::State);
    let read = register(h, state, SeenToken::StateChangeSeq(1), first).await;
    assert!(matches!(read, MemberFactRead::Unchanged(_)), "got {read:?}");
    let pause = command(h, target, WorkflowRunCommandAction::Pause);
    let paused = run_workflow_run_command(&h.pool, StatementLog::Off, None, &pause).await;
    assert!(
        matches!(paused, Ok(CommandAnswer::Applied { .. })),
        "got {paused:?}"
    );
    assert_eq!(waiters_and_notices(h, target, STATE_FACT).await, (1, 1));
}

/// Registers `second` on the state of `target` with the token `paused` and
/// resumes `target`; neither waits for the held pass.
async fn register_and_resume(h: &GraphTestHarness, target: Uuid, second: Uuid) {
    let state = watched(h, target, WorkflowRunFact::State);
    let paused = SeenToken::StateChangeSeq(2);
    let read = finishes_without_waiting(
        "the second registration",
        register(h, state, paused, second),
    )
    .await;
    assert!(matches!(read, MemberFactRead::Unchanged(_)), "got {read:?}");
    let resume = command(h, target, WorkflowRunCommandAction::Resume);
    let resumed = finishes_without_waiting(
        "the resume",
        run_workflow_run_command(&h.pool, StatementLog::Off, None, &resume),
    )
    .await;
    assert!(
        matches!(resumed, Ok(CommandAnswer::Applied { .. })),
        "got {resumed:?}"
    );
}

#[tokio::test]
async fn a_pass_beside_a_new_registration_and_a_second_change_keeps_the_notice_and_the_next_pass_wakes_the_new_waiter(
) {
    let h = signals_fixture().await;
    let target = h.start_graph(DURABLE, 1, b"{}").await;
    let first = h.start_graph(DURABLE, 1, b"{}").await;
    let second = h.start_graph(DURABLE, 1, b"{}").await;
    paused_with_a_waiter(&h, target, first).await;
    let observer = h.db.connect().await;
    let gate = gate_on_wake_up_entry(&h, first).await;
    let (report, ()) = tokio::join!(run_change_waiter_pass(&h.pool, StatementLog::Off), async {
        let _pass = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
        register_and_resume(&h, target, second).await;
        gate.rollback().await;
    });
    let report = report.expect("the pass");
    assert_eq!(
        (report.waiters_woken, report.notices_deleted),
        (1, 0),
        "the notice stays: a waiter row of its fact is left"
    );
    assert_eq!(
        waiters_and_notices(&h, target, STATE_FACT).await,
        (1, 1),
        "the resume added no notice beside the kept one"
    );
    assert_eq!(pass_delivers(&h, second, STATE_FACT).await, (1, 1));
    h.teardown().await;
}

/// A session that stops each delete of a change notice between the read of
/// its row and the delete: a row trigger waits there for a lock of the
/// session.
async fn gate_on_notice_delete(h: &GraphTestHarness) -> Holder {
    h.db.client()
        .batch_execute(&format!(
            "CREATE FUNCTION races_wait_at_notice_delete() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN PERFORM pg_advisory_xact_lock({NOTICE_DELETE_GATE}); RETURN OLD; END $$; \
             CREATE TRIGGER races_wait_at_notice_delete \
             BEFORE DELETE ON perennial.perennial_run_change_notices \
             FOR EACH ROW EXECUTE FUNCTION races_wait_at_notice_delete()"
        ))
        .await
        .expect("a gate at the delete of a notice");
    let gate = Holder::connect(h.db.url()).await;
    gate.begin().await;
    gate.batch(&format!(
        "SELECT pg_advisory_xact_lock({NOTICE_DELETE_GATE})"
    ))
    .await;
    gate
}

#[tokio::test]
async fn a_change_that_finds_the_notice_while_a_pass_deletes_it_still_wakes_its_new_waiter() {
    let h = signals_fixture().await;
    let target = h.start_graph(DURABLE, 1, b"{}").await;
    let first = h.start_graph(DURABLE, 1, b"{}").await;
    let second = h.start_graph(DURABLE, 1, b"{}").await;
    paused_with_a_waiter(&h, target, first).await;
    let observer = h.db.connect().await;
    let gate = gate_on_notice_delete(&h).await;
    let (report, ()) = tokio::join!(run_change_waiter_pass(&h.pool, StatementLog::Off), async {
        let _pass = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
        register_and_resume(&h, target, second).await;
        gate.rollback().await;
    });
    let report = report.expect("the pass");
    assert_eq!(
        report.waiters_woken, 1,
        "the pass delivers to the first waiter"
    );
    assert_eq!(
        waiters_and_notices(&h, target, STATE_FACT).await,
        (1, 1),
        "the resume found the live notice and added none, so the pass keeps it: {report:?}"
    );
    assert!(report.asks_for_another_pass(), "{report:?}");
    assert_eq!(pass_delivers(&h, second, STATE_FACT).await, (1, 1));
    h.teardown().await;
}

/// The waiter rows of `count` made-up runs on the end of a made-up target,
/// with the notice that the target's end owes them; returns the target. A
/// waiter with no run gets its item and no wake.
async fn owed_waiters_without_runs(h: &GraphTestHarness, count: usize) -> Uuid {
    let target = mint_workflow_id().expect("a target id");
    let waiters: Vec<Uuid> = (0..count)
        .map(|_| mint_workflow_id().expect("a waiter id"))
        .collect();
    let writer = Holder::connect(h.db.url()).await;
    let registered = writer
        .execute(
            "INSERT INTO perennial.perennial_run_change_waiters ( \
                 target_id, waiter_run_id, waiter_step_seq, value_name_id, seen_state_change_seq, \
                 seen_publish_count, waiter_retention_class_id, target_kind, fact_kind \
             ) \
             SELECT $1, waiter, 1, 0, NULL, NULL, $2, 2, 1 FROM unnest($3::uuid[]) AS waiter",
            &[&target, &h.workflow_class_id, &waiters],
        )
        .await;
    assert_eq!(usize::try_from(registered), Ok(count));
    let notices = writer
        .execute(
            "INSERT INTO perennial.perennial_run_change_notices ( \
                 target_id, noticed_at, value_name_id, target_kind, fact_kind \
             ) VALUES ($1, now(), 0, 2, 1)",
            &[&target],
        )
        .await;
    assert_eq!(notices, 1);
    target
}

#[tokio::test]
async fn a_pass_delivers_a_bounded_batch_over_all_its_notices_and_asks_for_another_until_none_is_left(
) {
    let h = signals_fixture().await;
    let first = owed_waiters_without_runs(&h, CHANGE_WAITER_BATCH - 1).await;
    let second = owed_waiters_without_runs(&h, 3).await;

    let bounded = run_change_waiter_pass(&h.pool, StatementLog::Off)
        .await
        .expect("the pass");
    assert_eq!(
        (bounded.notices_read, bounded.waiters_woken),
        (2, CHANGE_WAITER_BATCH)
    );
    assert_eq!(waiters_and_notices(&h, first, END_FACT).await, (0, 0));
    assert_eq!(waiters_and_notices(&h, second, END_FACT).await, (2, 1));
    assert!(bounded.asks_for_another_pass(), "{bounded:?}");

    let rest = run_change_waiter_pass(&h.pool, StatementLog::Off)
        .await
        .expect("the pass");
    assert_eq!((rest.waiters_woken, rest.notices_deleted), (2, 1));
    assert_eq!(waiters_and_notices(&h, second, END_FACT).await, (0, 0));
    assert!(!rest.asks_for_another_pass(), "{rest:?}");
    h.teardown().await;
}

#[tokio::test]
async fn a_pass_leaves_the_notice_that_another_pass_holds_and_delivers_the_next_one() {
    let h = signals_fixture().await;
    let held = owed_waiters_without_runs(&h, 1).await;
    let free = owed_waiters_without_runs(&h, 1).await;
    let other_pass = Holder::connect(h.db.url()).await;
    other_pass.begin().await;
    let locked = other_pass
        .query(
            "SELECT 1 FROM perennial.perennial_run_change_notices WHERE target_id = $1 FOR UPDATE",
            &[&held],
        )
        .await;
    assert_eq!(locked.len(), 1);
    let pass = run_change_waiter_pass(&h.pool, StatementLog::Off);
    let report = finishes_without_waiting("a second pass", pass)
        .await
        .expect("the pass");
    assert_eq!((report.notices_read, report.waiters_woken), (1, 1));
    assert_eq!(waiters_and_notices(&h, held, END_FACT).await, (1, 1));
    assert_eq!(waiters_and_notices(&h, free, END_FACT).await, (0, 0));
    other_pass.rollback().await;
    h.teardown().await;
}

/// The owed notices that wake a change-waiter pass; reads and deletes them.
async fn take_owed_wakes(h: &GraphTestHarness) -> i64 {
    let reader = Holder::connect(h.db.url()).await;
    let taken = reader
        .execute(
            "DELETE FROM perennial.perennial_notice_outbox WHERE channel = $1 AND payload = $2",
            &[&WAITING_RUNS_NOTICE_CHANNEL, &RUN_CHANGED_NOTICE_PAYLOAD],
        )
        .await;
    i64::try_from(taken).expect("a count of notices")
}

/// Every writer of a change that a run waits for owes the notice that wakes a
/// pass of a worker: a state change and the end of a workflow run, and the end
/// of a task run. A change that no run waits for owes none.
#[tokio::test]
async fn a_change_owes_the_notice_that_wakes_a_pass_only_when_a_run_waits_for_it() {
    let h = signals_fixture().await;
    let target = h.start_graph(DURABLE, 1, b"{}").await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let task = sent_task(&h, None).await;
    let pause = command(&h, target, WorkflowRunCommandAction::Pause);
    let paused = run_workflow_run_command(&h.pool, StatementLog::Off, None, &pause).await;
    assert!(
        matches!(paused, Ok(CommandAnswer::Applied { .. })),
        "got {paused:?}"
    );
    assert_eq!(take_owed_wakes(&h).await, 0, "no run waits for the pause");

    register_and_resume(&h, target, waiter).await;
    assert_eq!(take_owed_wakes(&h).await, 1, "the state change");
    assert_eq!(pass_delivers(&h, waiter, STATE_FACT).await, (1, 1));

    let end = watched(&h, target, WorkflowRunFact::End);
    let read = register(&h, end, SeenToken::NotSeenYet, waiter).await;
    assert!(matches!(read, MemberFactRead::Unchanged(_)), "got {read:?}");
    let ender = Holder::connect(h.db.url()).await;
    ender.begin().await;
    end_in(&h, &ender, target).await;
    ender.commit().await;
    assert_eq!(take_owed_wakes(&h).await, 1, "the end of the workflow run");

    let read = register(&h, task_end(task), SeenToken::NotSeenYet, waiter).await;
    assert!(matches!(read, MemberFactRead::Unchanged(_)), "got {read:?}");
    let running = h.claim_and_begin_one_task().await.expect("the task runs");
    let finished = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&running, finished, None).await;
    assert_eq!(take_owed_wakes(&h).await, 1, "the end of the task run");
    h.teardown().await;
}
