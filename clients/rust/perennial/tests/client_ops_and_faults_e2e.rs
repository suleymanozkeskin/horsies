//! End-to-end PostgreSQL tests (`TestRuntime`) covering queues, run limits, runtime-managed schedules
//! (`create`/`change`/`pause`/`resume`/`fire`/`fires`/`remove`), `ops().list_runs` filters, `send_batch`/`start_batch`,
//! `refuse_sends_and_starts`, the use-after-close defect guard, `TestRuntime` fault injection (`crash_at`,
//! `lose_next_reply`, `with_body`), and `Task::parse_lost_send` repair.
//!
//! Each test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL` (`perennial_test_support::database::TestDatabase`,
//! named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops it at the end.

use std::sync::OnceLock;
use std::time::Duration;

use chrono_tz::Tz;
use perennial::{
    Attempt, AttemptStop, CallName, CancelScope, CloseOutcome, Config, CrashPoint, Database,
    Definitions, DurableFunction, DurableFunctionSpec, DurableRunRef, Execution, KeyedRerunOutcome,
    LimitKey, NoError, Once, PageRequest, PerennialDefect, Queue, QueueStateCode, Reason,
    RerunOutcome, Retention, Retry, RunFilter, RunLimit, RunRef, RunStop, RunningSteps,
    RunsAloneCause, Schedule, SchedulePattern, ScheduleSet, ScheduleStateCode, Task, TaskRunRef,
    TaskSpec, TaskState, TestRuntime, TestSettings, WaitAnswer, WhenFull, WorkflowContext,
    sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

const Q: Queue = Queue::new("ops_q", 1);
const LIM: RunLimit = RunLimit::new("ops_limit", 2, WhenFull::Refuse);

struct DoubleTask;

#[perennial::task]
impl Task for DoubleTask {
    const NAME: &'static str = "ops_double";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
            .run_limit(LIM)
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input * 2)
    }
}

struct SimpleWf;

#[perennial::workflow]
impl DurableFunction for SimpleWf {
    const NAME: &'static str = "ops_simple_wf";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(60))
            .queue(Q)
            .retention(Retention::days(7))
    }
    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        let doubled = ctx
            .run_step(DoubleTask::step_call(input))
            .await
            .expect("step succeeds");
        Ok(doubled + 1)
    }
}

fn defs() -> Definitions {
    Definitions::new()
        .task::<DoubleTask>()
        .durable_function::<SimpleWf>()
}

/// The output of a completed run; any other answer ends the test.
async fn completed<R: perennial::RunRef>(runtime: &TestRuntime, run: &R) -> R::Output
where
    R::Output: std::fmt::Debug,
    R::Error: std::fmt::Debug,
    R::EndReason: std::fmt::Debug,
{
    match runtime
        .app()
        .wait(run, Duration::from_secs(5))
        .await
        .expect("the run completes")
    {
        WaitAnswer::Completed(output) => output,
        WaitAnswer::StillOpen(open) => panic!("the run is still open: {open:?}"),
    }
}

/// The command was applied (not found in its target state already).
fn assert_applied<N: std::fmt::Debug>(answer: perennial::CommandOutcome<N>) {
    match answer {
        perennial::CommandOutcome::Applied { .. } => (),
        other => panic!("expected Applied, got {other:?}"),
    }
}

fn assert_schedule_changed<N: std::fmt::Debug>(answer: perennial::ScheduleChangeOutcome<N>) {
    match answer {
        perennial::ScheduleChangeOutcome::Applied { .. } => (),
        other => panic!("expected Applied, got {other:?}"),
    }
}

/// The batch send that committed; any other outcome fails the test with its facts.
fn batch_sent<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: perennial::BatchSendOutcome<R, N, M>,
    what: &str,
) -> perennial::BatchSent<R> {
    match outcome {
        perennial::BatchSendOutcome::BatchSent(sent) => sent,
        other => panic!("{what}: {other:?}"),
    }
}

/// The batch start that committed; any other outcome fails the test with its facts.
fn batch_started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: perennial::BatchStartOutcome<R, N, M>,
    what: &str,
) -> perennial::BatchStarted<R> {
    match outcome {
        perennial::BatchStartOutcome::BatchStarted(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

/// The core stores this expression as JSON text of 282 bytes, above the bound of an expression.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cron_expression_whose_stored_form_is_longer_than_255_bytes_fires() {
    let database = TestDatabase::create().await;
    let schedule = Schedule::new(
        "days_and_weekdays",
        DoubleTask::call(10),
        SchedulePattern::cron("0 9 1,15 * 1-5"),
        Tz::UTC,
        1,
    );
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs().schedules(ScheduleSet::new("test").schedule(schedule)),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            // Seven days hold a weekday, so the schedule is due at least one time.
            let _now = rt
                .clock()
                .advance(Duration::from_secs(7 * 24 * 3600))
                .await
                .expect("the time moves");
            let _steps = rt.run_until_idle(100).await.expect("the engine is idle");
            let fires = rt
                .app()
                .schedules()
                .fires("days_and_weekdays", None, None, PageRequest::first(10))
                .await
                .expect("read fires");
            assert!(!fires.items.is_empty());
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queues_limits_schedules_batches_and_list_runs_work_e2e() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            let app = rt.app();

            // Queues: pause -> state -> resume -> state
            assert_applied(app.queues().pause("ops_q", "ops test pause").await);
            let q_paused = app.queues().state("ops_q").await.expect("queue state");
            assert_eq!(q_paused.state, QueueStateCode::Paused);
            assert_applied(app.queues().resume("ops_q", "ops test resume").await);
            let q_active = app.queues().state("ops_q").await.expect("queue state");
            assert_eq!(q_active.state, QueueStateCode::Claiming);

            // Tasks: state -> run_alone -> state -> share_again -> state
            let shares = app.tasks().state("ops_double").await.expect("task state");
            assert_eq!(shares, TaskState::SharesProcess);
            assert_applied(app.tasks().run_alone("ops_double", "it crashes").await);
            let alone = app.tasks().state("ops_double").await.expect("task state");
            assert!(
                matches!(
                    &alone,
                    TaskState::RunsAlone {
                        cause: RunsAloneCause::SetByOperator { reason },
                        runs_without_crash: 0,
                        ..
                    } if reason == "it crashes"
                ),
                "{alone:?}"
            );
            assert_applied(app.tasks().share_again("ops_double", "repaired").await);
            let shares = app.tasks().state("ops_double").await.expect("task state");
            assert_eq!(shares, TaskState::SharesProcess);

            // Limits: state -> set_max_open -> state -> list_runs
            let lim_before = app.limits().state("ops_limit").await.expect("limit state");
            assert_eq!(lim_before.max_open, 2);
            assert_eq!(lim_before.initial_max_open, 2);
            let changed = match app.limits().set_max_open("ops_limit", 5, "raise cap").await {
                perennial::LimitSetMaxOpenOutcome::MaxOpenChanged(changed) => changed,
                other => panic!("set_max_open: {other:?}"),
            };
            assert_eq!(changed.max_open, 5);
            let lim_after = app.limits().state("ops_limit").await.expect("limit state");
            assert_eq!(lim_after.max_open, 5);
            let _holders = app
                .limits()
                .list_runs("ops_limit", LimitKey::All, None, PageRequest::first(20))
                .await
                .expect("limit list_runs");

            // Schedules: create -> state -> change -> pause -> resume -> fire -> fires -> remove
            let created = app
                .schedules()
                .create(
                    Schedule::new(
                        "dyn_sched",
                        DoubleTask::call(10),
                        SchedulePattern::interval(Duration::from_secs(3600)),
                        Tz::UTC,
                        1,
                    ),
                    "create runtime schedule",
                )
                .await;
            assert!(
                matches!(
                    created,
                    perennial::ScheduleCreateOutcome::ScheduleCreated { .. }
                ),
                "{created:?}"
            );
            let s_state = app
                .schedules()
                .state("dyn_sched")
                .await
                .expect("sched state");
            assert_eq!(s_state.state, ScheduleStateCode::Firing);

            let changed_pattern = SchedulePattern::hourly(0, 0);
            assert_schedule_changed(
                app.schedules()
                    .change(
                        Schedule::new(
                            "dyn_sched",
                            DoubleTask::call(20),
                            changed_pattern.clone(),
                            Tz::UTC,
                            2,
                        ),
                        "update runtime schedule",
                    )
                    .await,
            );
            assert_applied(app.schedules().pause("dyn_sched", "pause sched").await);
            assert_eq!(
                app.schedules()
                    .state("dyn_sched")
                    .await
                    .expect("state")
                    .state,
                ScheduleStateCode::Paused
            );
            assert_applied(app.schedules().resume("dyn_sched", "resume sched").await);
            let now = app.ops().database_time().await.expect("db time");
            let valid_fire_time = changed_pattern
                .fire_times(Tz::UTC, now - chrono::Duration::hours(1), now, 1)
                .expect("fire_times")[0];
            let fired = app
                .schedules()
                .fire("dyn_sched", valid_fire_time, "manual fire")
                .await;
            let fired_run = match fired {
                perennial::ScheduleFireOutcome::Fired {
                    run: perennial::AnyRunRef::Task(run),
                    ..
                } => {
                    assert_eq!(run.task_name(), perennial::RefFact::Known("ops_double"));
                    run
                }
                other => panic!("expected a fired task run, got {other:?}"),
            };
            let again = app
                .schedules()
                .fire("dyn_sched", valid_fire_time, "manual fire")
                .await;
            match again {
                perennial::ScheduleFireOutcome::AlreadyFired {
                    run: perennial::AnyRunRef::Task(run),
                    ..
                } => assert_eq!(run.id(), fired_run.id()),
                other => panic!("expected an already fired task run, got {other:?}"),
            }
            let fires = app
                .schedules()
                .fires("dyn_sched", None, None, PageRequest::first(10))
                .await
                .expect("read fires");
            assert_eq!(fires.items.len(), 1);
            assert_schedule_changed(app.schedules().remove("dyn_sched", "cleanup sched").await);

            // send_batch & start_batch + ops().list_runs
            let unkeyed_batch = batch_sent(
                app.send_batch(vec![DoubleTask::call(3)]).await,
                "send_batch",
            );
            assert_eq!(unkeyed_batch.answers.len(), 1);
            let keyed_batch = app
                .send_batch_keyed(vec![(
                    DoubleTask::call(4),
                    Once::keep("b4", Duration::from_secs(3600)),
                )])
                .await;
            let perennial::KeyedBatchSendOutcome::KeyedBatchSent(keyed_batch) = keyed_batch else {
                panic!("send_batch_keyed: {keyed_batch:?}");
            };
            let [perennial::KeyedBatchItemSent::Sent(keyed_sent)] = keyed_batch.answers.as_slice()
            else {
                panic!("one new run of the keyed batch: {keyed_batch:?}");
            };

            let wf_batch = batch_started(
                app.start_batch(vec![SimpleWf::call(5), SimpleWf::call(6)])
                    .await,
                "start_batch",
            );
            assert_eq!(wf_batch.answers.len(), 2);

            rt.run_until_idle(200).await.expect("run_until_idle");
            assert_eq!(completed(rt, &fired_run).await.text, "40");
            assert_eq!(completed(rt, &unkeyed_batch.answers[0].run).await, 6);
            assert_eq!(completed(rt, &keyed_sent.run).await, 8);
            assert_eq!(completed(rt, &wf_batch.answers[0].run).await, 11);
            assert_eq!(completed(rt, &wf_batch.answers[1].run).await, 13);

            let wf_page = app
                .ops()
                .list_runs(
                    RunFilter::ended_workflow_runs(perennial::ChildRuns::Included)
                        .definition(SimpleWf::definition()),
                    PageRequest::first(10),
                )
                .await
                .expect("list workflow runs");
            assert_eq!(wf_page.items.len(), 2);

            let reg = app
                .ops()
                .registered_workflow("ops_simple_wf", Some(1))
                .await
                .expect("registered_workflow");
            assert_eq!(reg.name, "ops_simple_wf");
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fault_injection_lost_send_repair_and_stand_in_body_work() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            rt.with_body::<DoubleTask, _, _>(|_attempt, x| async move { Ok(x * 10) });
            rt.crash_at(CrashPoint::AfterClaimCommit);
            rt.lose_next_reply(CallName::Send);

            // The call repairs a lost reply inside `give_up_after`: the answer is the sent run, and it runs once.
            let run = match rt.app().send(DoubleTask::call(7)).await {
                perennial::SendOutcome::Sent(sent) => sent.run,
                other => panic!("expected the repaired send, got {other:?}"),
            };

            rt.run_until_idle(100).await.expect("run_until_idle");
            assert_eq!(
                completed(rt, &run).await,
                70,
                "the stand-in body returns 70"
            );
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fault_that_never_happened_is_a_defect_after_a_body_that_worked() {
    let database = TestDatabase::create().await;
    let url = database.url().to_owned();
    // The defect is a panic of the thread that runs the test runtime.
    let ended = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a tokio runtime");
        std::thread::spawn(move || {
            let _scope: Result<(), TestRuntimeReason> = runtime.block_on(TestRuntime::run(
                defs(),
                TestSettings::new(url),
                async |rt| {
                    rt.crash_at(CrashPoint::AfterQuarantineCommit);
                    rt.lose_next_reply(CallName::Signal);
                    rt.run_until_idle(100).await.expect("run_until_idle");
                    Ok(())
                },
            ));
        })
        .join()
    })
    .await
    .expect("the waiting task ends");
    let payload = ended.expect_err("an armed fault that never happened is a defect");
    let defect = payload
        .downcast::<PerennialDefect>()
        .expect("the panic is a defect of Perennial");
    assert_eq!(defect.subject, "TestRuntime::run");
    assert!(
        defect
            .cause
            .contains("the crash point AFTER_QUARANTINE_COMMIT; no SIGNAL call lost its reply"),
        "{}",
        defect.cause
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_failed_keeps_its_failure_when_a_fault_never_happened() {
    let database = TestDatabase::create().await;
    let scope: Result<(), String> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            rt.crash_at(CrashPoint::AfterQuarantineCommit);
            Err(BodyFailure("planned".to_owned()))
        },
    )
    .await
    .map_err(|BodyFailure(text)| text);
    assert_eq!(scope, Err("planned".to_owned()));
}

/// The failure of a test body, in words.
struct BodyFailure(String);

impl From<TestRuntimeReason> for BodyFailure {
    fn from(reason: TestRuntimeReason) -> BodyFailure {
        BodyFailure(format!("{reason:?}"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_lost_until_give_up_answers_maybe_sent_and_its_text_repairs_the_send() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url().to_owned()).give_up_after(Duration::from_millis(300)),
        async |rt| {
            rt.with_body::<DoubleTask, _, _>(|_attempt, x| async move { Ok(x * 10) });
            rt.lose_reply_until_give_up(CallName::Send);
            let lost = match rt.app().send(DoubleTask::call(7)).await {
                perennial::SendOutcome::MaybeSent(lost) => lost,
                other => panic!("expected a lost reply, got {other:?}"),
            };
            let parsed =
                DoubleTask::parse_lost_send(&lost.to_text()).expect("parse_lost_send round-trips");
            let run = match rt.app().repeat(parsed).await {
                perennial::SendOutcome::Sent(sent) => sent.run,
                other => panic!("repeat repairs the lost send: {other:?}"),
            };
            rt.run_until_idle(100).await.expect("run_until_idle");
            assert_eq!(completed(rt, &run).await, 70, "the committed run ran once");
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_call_read_back_from_its_text_has_the_definition_of_its_runs() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(
            defs(),
            TestSettings::new(database.url().to_owned()).give_up_after(Duration::from_millis(300)),
            async |rt| {
                rt.lose_reply_until_give_up(CallName::Send);
                let lost_send = match rt.app().send(DoubleTask::call(7)).await {
                    perennial::SendOutcome::MaybeSent(lost) => lost,
                    other => panic!("expected a lost send, got {other:?}"),
                };
                match lost_send
                    .to_text()
                    .parse::<perennial::LostCall>()
                    .expect("a lost send reads back")
                {
                    perennial::LostCall::Send(read) => {
                        assert_eq!(
                            read.run.task_name(),
                            perennial::RefFact::Known(DoubleTask::NAME)
                        );
                        assert_eq!(read.run.id().to_string(), lost_send.run.id().to_string());
                    }
                    other => panic!("expected a lost send, got {other:?}"),
                }

                // The run of the lost send ends, so the run limit of the task has room for the batch.
                rt.run_until_idle(100).await.expect("run_until_idle");
                rt.lose_reply_until_give_up(CallName::SendBatch);
                let lost_batch = match rt
                    .app()
                    .send_batch(vec![DoubleTask::call(1), DoubleTask::call(2)])
                    .await
                {
                    perennial::BatchSendOutcome::MaybeBatchSent(lost) => lost,
                    other => panic!("expected a lost batch, got {other:?}"),
                };
                match lost_batch
                    .to_text()
                    .parse::<perennial::LostCall>()
                    .expect("a lost batch reads back")
                {
                    perennial::LostCall::SendBatch(read) => {
                        assert_eq!(read.runs.len(), 2);
                        assert!(
                            read.runs.iter().all(|run| run.task_name()
                                == perennial::RefFact::Known(DoubleTask::NAME))
                        );
                    }
                    other => panic!("expected a lost batch, got {other:?}"),
                }

                rt.lose_reply_until_give_up(CallName::Start);
                let lost_start = match rt.app().start(SimpleWf::call(3)).await {
                    perennial::StartOutcome::MaybeStarted(lost) => lost,
                    other => panic!("expected a lost start, got {other:?}"),
                };
                match lost_start
                    .to_text()
                    .parse::<perennial::LostCall>()
                    .expect("a lost start reads back")
                {
                    perennial::LostCall::StartDurable(read) => {
                        assert_eq!(
                            read.run.workflow_name(),
                            perennial::RefFact::Known(SimpleWf::NAME)
                        );
                        assert_eq!(
                            read.run.workflow_version(),
                            perennial::RefFact::Known(SimpleWf::VERSION)
                        );
                    }
                    other => panic!("expected a lost durable start, got {other:?}"),
                }
                let typed = SimpleWf::parse_lost_start(&lost_start.to_text())
                    .expect("the typed parse reads the start");
                assert_eq!(
                    typed.run.workflow_name(),
                    perennial::RefFact::Known(SimpleWf::NAME)
                );
                let refused = DoubleTask::parse_lost_send(&lost_start.to_text())
                    .expect_err("a start is no send");
                assert_eq!(
                    refused.code,
                    perennial::sets::ParseLostInvalid::TextOfAnotherKind
                );
                Ok(())
            },
        )
        .await;
    scope.expect("scope");
}

/// A run of the task and a run of the workflow that a cancel ended: sources that a rerun takes.
async fn cancelled_runs(
    rt: &TestRuntime,
) -> (
    TaskRunRef<i64, i64, NoError>,
    DurableRunRef<i64, i64, NoError>,
) {
    let task = match rt.app().send(DoubleTask::call(1)).await {
        perennial::SendOutcome::Sent(sent) => sent.run,
        other => panic!("send: {other:?}"),
    };
    let workflow = match rt.app().start(SimpleWf::call(1)).await {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("start: {other:?}"),
    };
    let reason = "a source to rerun";
    assert_applied(
        rt.app()
            .cancel(&task, CancelScope::StopIfRunning, reason)
            .await,
    );
    assert_applied(
        rt.app()
            .cancel(&workflow, RunningSteps::StopRunningSteps, reason)
            .await,
    );
    rt.run_until_idle(200).await.expect("run_until_idle");
    (task, workflow)
}

/// The first rerun committed and its reply was lost. No key named an earlier rerun, so the repeat answers that a new run
/// was made, for the lost outcome and for its text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeat_of_a_committed_rerun_answers_what_the_first_rerun_answered() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url().to_owned()).give_up_after(Duration::from_millis(300)),
        async |rt| {
            let (task, workflow) = cancelled_runs(rt).await;

            rt.lose_reply_until_give_up(CallName::Rerun);
            let lost_task = match rt.app().rerun(&task, "again").await {
                RerunOutcome::MaybeRerun(lost) => lost,
                other => panic!("expected a lost task rerun, got {other:?}"),
            };
            let read_task = match lost_task.to_text().parse::<perennial::LostCall>() {
                Ok(perennial::LostCall::RerunTask(read)) => read,
                other => panic!("the text of a lost task rerun: {other:?}"),
            };
            match rt.app().repeat(lost_task).await {
                RerunOutcome::Rerun(_) => {}
                other => panic!("the repeat of the task rerun: {other:?}"),
            }
            match rt.app().repeat(read_task).await {
                RerunOutcome::Rerun(_) => {}
                other => panic!("the repeat of the read task rerun: {other:?}"),
            }

            rt.lose_reply_until_give_up(CallName::Rerun);
            let lost_workflow = match rt.app().rerun(&workflow, "again").await {
                RerunOutcome::MaybeRerun(lost) => lost,
                other => panic!("expected a lost workflow rerun, got {other:?}"),
            };
            match rt.app().repeat(lost_workflow).await {
                RerunOutcome::Rerun(_) => {}
                other => panic!("the repeat of the workflow rerun: {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

/// Loses the reply of a keyed rerun of `source`: the outcome names the run that the lost call made, and the same call
/// again answers that run. A call that loses one reply repairs it itself and answers a new run.
async fn lose_a_keyed_rerun_and_call_again<R: RunRef + PartialEq>(rt: &TestRuntime, source: &R) {
    let day = Duration::from_secs(86_400);
    let key = Once::keep("lost-until-give-up", day);
    let soon_gives_up = rt
        .app()
        .with_give_up_after(Duration::from_millis(300))
        .expect("a whole bound");
    rt.lose_reply_until_give_up(CallName::Rerun);
    let lost = match soon_gives_up
        .rerun_keyed(source, key.clone(), "again")
        .await
    {
        KeyedRerunOutcome::MaybeKeyedRerun(lost) => lost,
        other => panic!("expected a lost rerun of {source:?}, got {other:?}"),
    };
    match rt.app().rerun_keyed(source, key, "again").await {
        KeyedRerunOutcome::AlreadyRerun(again) => {
            assert_eq!(again.run, lost.run);
        }
        other => panic!("the same call again for {source:?}: {other:?}"),
    }
    let run = lost.run.clone();
    match rt.app().repeat(lost).await {
        KeyedRerunOutcome::Rerun(again) => assert_eq!(again.run, run),
        other => panic!("the repeat for {source:?}: {other:?}"),
    }
    rt.lose_next_reply(CallName::Rerun);
    let key = Once::keep("lost-once", day);
    match rt.app().rerun_keyed(source, key, "again").await {
        KeyedRerunOutcome::Rerun(_) => {}
        other => panic!("the call that repairs its lost reply for {source:?}: {other:?}"),
    }
}

/// A send of `x` with `key` whose reply is lost.
async fn lost_keyed_send(
    rt: &TestRuntime,
    x: i64,
    key: &Once,
) -> perennial::MaybeKeyedSent<perennial::TaskRunRef<i64, i64, NoError>> {
    rt.lose_reply_until_give_up(CallName::Send);
    match rt.app().send_keyed(DoubleTask::call(x), key.clone()).await {
        perennial::KeyedSendOutcome::MaybeKeyedSent(lost) => lost,
        other => panic!("expected a lost keyed send, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_typed_parse_call_reads_a_text_of_its_own_kind_and_refuses_the_other_with_a_key_or_with_none()
 {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url().to_owned()).give_up_after(Duration::from_millis(300)),
        async |rt| {
            let key = Once::keep("keyed-lost-text", Duration::from_secs(3600));
            let keyed = lost_keyed_send(rt, 3, &key).await.to_text();
            rt.run_until_idle(100).await.expect("run_until_idle");
            rt.lose_reply_until_give_up(CallName::Send);
            let unkeyed = match rt.app().send(DoubleTask::call(3)).await {
                perennial::SendOutcome::MaybeSent(lost) => lost.to_text(),
                other => panic!("expected a lost send, got {other:?}"),
            };

            let refused = DoubleTask::parse_lost_send(&keyed).expect_err("the send had a key");
            assert_eq!(
                refused.code,
                perennial::sets::ParseLostInvalid::TextOfAnotherKind
            );
            let refused =
                DoubleTask::parse_lost_keyed_send(&unkeyed).expect_err("the send had no key");
            assert_eq!(
                refused.code,
                perennial::sets::ParseLostInvalid::TextOfAnotherKind
            );
            let read = DoubleTask::parse_lost_keyed_send(&keyed).expect("a keyed send reads back");
            assert_eq!(
                read.reason.retry(),
                perennial::RetryCondition::SameCallAgain
            );
            assert_eq!(read.to_text(), keyed);
            assert!(matches!(
                keyed.parse::<perennial::LostCall>(),
                Ok(perennial::LostCall::KeyedSend(_))
            ));
            assert!(matches!(
                unkeyed.parse::<perennial::LostCall>(),
                Ok(perennial::LostCall::Send(_))
            ));
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_repeat_of_a_keyed_send_names_the_run_that_has_its_key_or_the_conflict_with_it() {
    let key = Once::keep("repeat-of-a-keyed-send", Duration::from_secs(3600));
    let other_db = TestDatabase::create().await;
    let other_key = key.clone();
    let another_input: perennial::MaybeKeyedSent<perennial::TaskRunRef<i64, i64, NoError>> =
        TestRuntime::run(
            defs(),
            TestSettings::new(other_db.url().to_owned()).give_up_after(Duration::from_millis(300)),
            async |rt| Ok::<_, TestRuntimeReason>(lost_keyed_send(rt, 4, &other_key).await),
        )
        .await
        .expect("other scope");

    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url().to_owned()).give_up_after(Duration::from_millis(300)),
        async |rt| {
            let first = match rt.app().send_keyed(DoubleTask::call(3), key.clone()).await {
                perennial::KeyedSendOutcome::Sent(sent) => sent.run,
                other => panic!("the first send: {other:?}"),
            };

            let equal = lost_keyed_send(rt, 3, &key).await;
            let parsed = DoubleTask::parse_lost_keyed_send(&equal.to_text()).expect("reads back");
            for maybe in [equal, parsed] {
                match rt.app().repeat(maybe).await {
                    perennial::KeyedSendOutcome::AlreadySent(already) => {
                        assert_eq!(already.run, first);
                    }
                    other => panic!("the repeat of an equal send: {other:?}"),
                }
            }

            let parsed_conflict =
                DoubleTask::parse_lost_keyed_send(&another_input.to_text()).expect("reads back");
            // Inside the 5-minute clock-skew window, a conflicting repeat stays MaybeKeyedSent with KeyConflict.
            let early = match rt.app().repeat(another_input.clone()).await {
                perennial::KeyedSendOutcome::MaybeKeyedSent(maybe) => maybe,
                other => panic!("early conflict repeat must stay unknown: {other:?}"),
            };
            match &early.reason {
                perennial::sets::MaybeKeyedReason::LostReply(lost_reply) => assert!(
                    matches!(
                        lost_reply.why(),
                        perennial::WhyUnknown::RepeatRefusedFirstMayArrive {
                            refusal: perennial::RepeatRefusalCode::KeyConflict,
                            ..
                        }
                    ),
                    "unexpected why: {:?}",
                    lost_reply.why()
                ),
                other => panic!("expected LostReply, got {other:?}"),
            }

            // Past the 5-minute clock-skew window, the first copy can no longer arrive: KeyConflict is final.
            rt.clock()
                .advance(Duration::from_secs(360))
                .await
                .expect("advance past clock skew");
            for maybe in [another_input, parsed_conflict] {
                match rt.app().repeat(maybe).await {
                    perennial::KeyedSendOutcome::KeyConflict(conflict) => {
                        assert_eq!(conflict.run, first);
                    }
                    other => panic!("the repeat of a send with another input: {other:?}"),
                }
            }
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_repeat_of_a_keyed_start_names_the_run_that_has_its_key() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url().to_owned()).give_up_after(Duration::from_millis(300)),
        async |rt| {
            let key = Once::keep("repeat-of-a-keyed-start", Duration::from_secs(3600));
            let first = match rt.app().start_keyed(SimpleWf::call(3), key.clone()).await {
                perennial::KeyedStartOutcome::Started(started) => started.run,
                other => panic!("the first start: {other:?}"),
            };
            rt.lose_reply_until_give_up(CallName::Start);
            let lost = match rt.app().start_keyed(SimpleWf::call(3), key).await {
                perennial::KeyedStartOutcome::MaybeKeyedStarted(lost) => lost,
                other => panic!("expected a lost keyed start, got {other:?}"),
            };
            let text = lost.to_text();
            let refused = SimpleWf::parse_lost_start(&text).expect_err("the start had a key");
            assert_eq!(
                refused.code,
                perennial::sets::ParseLostInvalid::TextOfAnotherKind
            );
            let parsed = SimpleWf::parse_lost_keyed_start(&text).expect("reads back");
            for maybe in [lost, parsed] {
                match rt.app().repeat(maybe).await {
                    perennial::KeyedStartOutcome::AlreadyStarted(already) => {
                        assert_eq!(already.run, first);
                    }
                    other => panic!("the repeat of an equal start: {other:?}"),
                }
            }
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_keyed_rerun_names_its_run_and_the_same_call_again_answers_that_run() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            let (task, workflow) = cancelled_runs(rt).await;
            lose_a_keyed_rerun_and_call_again(rt, &task).await;
            lose_a_keyed_rerun_and_call_again(rt, &workflow).await;
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuse_sends_and_starts_and_use_after_close_guards_work() {
    let database = TestDatabase::create().await;
    let url = database.url().to_owned();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |_rt| {
            // A client with refuse_sends_and_starts() refuses send, send_keyed and start.
            let refused_client = perennial::Client::create(defs(), Config::new(Database::new(&url)).refuse_sends_and_starts())
                .expect("create refused_client");
            assert!(matches!(
                refused_client.send(DoubleTask::call(1)).await,
                perennial::SendOutcome::NotSent(perennial::sets::SendReason::DeployError(ref d)) if matches!(d.code, perennial::sets::SendDeploy::SendsAndStartsTurnedOff)
            ));
            assert!(matches!(
                refused_client.send_keyed(DoubleTask::call(1), Once::keep("k1", Duration::from_secs(60))).await,
                perennial::KeyedSendOutcome::NotSent(perennial::sets::KeyedSendReason::DeployError(ref d)) if matches!(d.code, perennial::sets::KeyedSendDeploy::SendsAndStartsTurnedOff)
            ));
            assert!(matches!(
                refused_client.start(SimpleWf::call(1)).await,
                perennial::StartOutcome::NotStarted(perennial::sets::StartReason::DeployError(ref d)) if matches!(d.code, perennial::sets::StartDeploy::SendsAndStartsTurnedOff)
            ));
            // `close` takes `&self`, so the client itself and a client made from it both stay reachable after close.
            let client_for_close = refused_client
                .with_give_up_after(Duration::from_secs(1))
                .expect("a whole bound");
            assert_eq!(refused_client.close().await, CloseOutcome::NeverConnected);
            assert_eq!(refused_client.close().await, CloseOutcome::AlreadyClosed);

            // Using the closed client through its reference raises PerennialDefect.
            let handle = tokio::spawn(async move {
                let _ = refused_client.ops().database_time().await;
            });
            let join_err = handle
                .await
                .expect_err("calling a closed client must panic with PerennialDefect");
            assert!(
                join_err.into_panic().downcast_ref::<PerennialDefect>().is_some(),
                "expected PerennialDefect panic payload"
            );

            // A client that shares the closed connections also raises PerennialDefect.
            let handle = tokio::spawn(async move {
                let _ = client_for_close.ops().database_time().await;
            });
            let join_err = handle
                .await
                .expect_err("calling a client sharing closed connections must panic with PerennialDefect");
            assert!(
                join_err.into_panic().downcast_ref::<PerennialDefect>().is_some(),
                "expected PerennialDefect panic payload"
            );
            Ok(())
        })
        .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_through_static_reference_closes_once_and_reports_already_closed() {
    static APP: OnceLock<perennial::Client> = OnceLock::new();
    let database = TestDatabase::create().await;
    let url = database.url().to_owned();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |_rt| {
            let client = perennial::Client::create(defs(), Config::new(Database::new(&url)))
                .expect("create client");
            let app: &'static perennial::Client = APP.get_or_init(|| client);
            app.ops()
                .database_time()
                .await
                .expect("database_time connects the pool");
            assert_eq!(app.close().await, CloseOutcome::Closed);
            assert_eq!(app.close().await, CloseOutcome::AlreadyClosed);
            Ok(())
        })
        .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_close_through_static_reference_closes_once_and_reports_already_closed() {
    static APP: OnceLock<perennial::blocking::Client> = OnceLock::new();
    let database = TestDatabase::create().await;
    let url = database.url().to_owned();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |_rt| {
            let handle = std::thread::spawn(move || {
                let client =
                    perennial::blocking::Client::create(defs(), Config::new(Database::new(&url)))
                        .expect("create blocking client");
                let app: &'static perennial::blocking::Client = APP.get_or_init(|| client);
                app.ops()
                    .database_time()
                    .expect("database_time connects the pool");
                assert_eq!(app.close(), CloseOutcome::Closed);
                assert_eq!(app.close(), CloseOutcome::AlreadyClosed);
            });
            handle.join().expect("blocking thread succeeds");
            Ok(())
        })
        .await;
    scope.expect("scope");
}
