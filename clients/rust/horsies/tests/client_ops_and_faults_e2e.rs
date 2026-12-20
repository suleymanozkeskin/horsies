//! End-to-end PostgreSQL tests (`TestRuntime`) covering queues, run limits, runtime-managed schedules
//! (`create`/`change`/`pause`/`resume`/`fire`/`fires`/`remove`), `ops().list_runs` filters, `send_batch`/`start_batch`,
//! `refuse_sends_and_starts`, the use-after-close defect guard, `TestRuntime` fault injection (`crash_at`,
//! `lose_next_reply`, `with_body`), and `Task::parse_lost_send` repair.
//!
//! Each test makes its own database named with the prefix of `HORSIES_TEST_DATABASE_PREFIX` (default `horsies_l3m_`) and drops it at the end.

use std::time::Duration;

use chrono_tz::Tz;
use horsies::{
    Attempt, AttemptStop, CallName, Config, CrashPoint, Database, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, HorsiesDefect, LimitKey, NoError, Once, PageRequest, Queue,
    QueueStateCode, Retention, Retry, RunFilter, RunLimit, RunStop, Schedule, SchedulePattern,
    ScheduleStateCode, Task, TaskSpec, TestRuntime, TestRuntimeReason, TestSettings, WaitAnswer,
    WhenFull, WorkflowContext,
};

const PSQL: &str = "/Applications/Postgres.app/Contents/Versions/18/bin/psql";
const Q: Queue = Queue::new("ops_q", 1);
const LIM: RunLimit = RunLimit::new("ops_limit", 2, WhenFull::Refuse);

/// A scratch database of one test; dropped when it goes out of scope.
struct ScratchDatabase {
    admin_url: String,
    name: String,
    url: String,
}

impl ScratchDatabase {
    fn create(suffix: &str) -> ScratchDatabase {
        let admin_url = std::env::var("HORSIES_TEST_DATABASE_URL")
            .expect("HORSIES_TEST_DATABASE_URL must be set");
        let prefix = std::env::var("HORSIES_TEST_DATABASE_PREFIX")
            .unwrap_or_else(|_| "horsies_l3m_".to_owned());
        let name = format!("{prefix}{suffix}");
        let (server, _) = admin_url
            .rsplit_once('/')
            .expect("the URL ends with a database name");
        let scratch = ScratchDatabase {
            url: format!("{server}/{name}"),
            admin_url,
            name,
        };
        scratch.statement(&format!("DROP DATABASE IF EXISTS {}", scratch.name));
        scratch.statement(&format!("CREATE DATABASE {}", scratch.name));
        scratch
    }

    fn statement(&self, sql: &str) {
        let status = std::process::Command::new(PSQL)
            .args([self.admin_url.as_str(), "-v", "ON_ERROR_STOP=1", "-qc", sql])
            .status()
            .expect("psql starts");
        assert!(status.success(), "{sql} failed");
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        self.statement(&format!("DROP DATABASE IF EXISTS {}", self.name));
    }
}

struct DoubleTask;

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

#[horsies::workflow]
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
            .run_step(DoubleTask::call(input))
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
async fn completed<R: horsies::RunRef>(runtime: &TestRuntime, run: &R) -> R::Output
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
fn assert_applied<N: std::fmt::Debug>(answer: horsies::CommandOutcome<N>) {
    match answer {
        horsies::CommandOutcome::Applied { .. } => (),
        other => panic!("expected Applied, got {other:?}"),
    }
}

/// The batch send that committed; any other outcome fails the test with its facts.
fn batch_sent<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: horsies::BatchSendOutcome<R, N, M>,
    what: &str,
) -> horsies::BatchSent<R> {
    match outcome {
        horsies::BatchSendOutcome::BatchSent(sent) => sent,
        other => panic!("{what}: {other:?}"),
    }
}

/// The batch start that committed; any other outcome fails the test with its facts.
fn batch_started<R: std::fmt::Debug, N: std::fmt::Debug, M: std::fmt::Debug>(
    outcome: horsies::BatchStartOutcome<R, N, M>,
    what: &str,
) -> horsies::BatchStarted<R> {
    match outcome {
        horsies::BatchStartOutcome::BatchStarted(started) => started,
        other => panic!("{what}: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queues_limits_schedules_batches_and_list_runs_work_e2e() {
    let database = ScratchDatabase::create("ops_surface");
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |rt| {
            let app = rt.app();

            // Queues: pause -> state -> resume -> state
            assert_applied(app.queues().pause("ops_q", "ops test pause").await);
            let q_paused = app.queues().state("ops_q").await.expect("queue state");
            assert_eq!(q_paused.state, QueueStateCode::Paused);
            assert_applied(app.queues().resume("ops_q", "ops test resume").await);
            let q_active = app.queues().state("ops_q").await.expect("queue state");
            assert_eq!(q_active.state, QueueStateCode::Claiming);

            // Limits: state -> set_max_open -> state -> list_runs
            let lim_before = app.limits().state("ops_limit").await.expect("limit state");
            assert_eq!(lim_before.max_open, 2);
            assert_eq!(lim_before.initial_max_open, 2);
            let changed = match app.limits().set_max_open("ops_limit", 5, "raise cap").await {
                horsies::SetMaxOpenOutcome::MaxOpenChanged(changed) => changed,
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
                matches!(created, horsies::ScheduleCreateOutcome::Created { .. }),
                "{created:?}"
            );
            let s_state = app
                .schedules()
                .state("dyn_sched")
                .await
                .expect("sched state");
            assert_eq!(s_state.state, ScheduleStateCode::Firing);

            let changed_pattern = SchedulePattern::hourly(0, 0);
            assert_applied(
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
                .fire_times(Tz::UTC, now - chrono::Duration::hours(2), now, 1)
                .expect("fire_times")[0];
            let fired = app
                .schedules()
                .fire("dyn_sched", valid_fire_time, "manual fire")
                .await;
            let fired_run = match fired {
                horsies::FireOutcome::Fired {
                    run: horsies::AnyRunRef::Task(run),
                    ..
                } => {
                    assert_eq!(run.task_name(), horsies::RefFact::Known("ops_double"));
                    run
                }
                other => panic!("expected a fired task run, got {other:?}"),
            };
            let again = app
                .schedules()
                .fire("dyn_sched", valid_fire_time, "manual fire")
                .await;
            match again {
                horsies::FireOutcome::AlreadyFired {
                    run: horsies::AnyRunRef::Task(run),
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
            assert_applied(app.schedules().remove("dyn_sched", "cleanup sched").await);

            // send_batch & start_batch + ops().list_runs
            let unkeyed_batch = batch_sent(
                app.send_batch(vec![DoubleTask::call(3)]).await,
                "send_batch",
            );
            assert_eq!(unkeyed_batch.answers.len(), 1);
            let keyed_batch = batch_sent(
                app.send_batch_keyed(vec![(
                    DoubleTask::call(4),
                    Once::keep("b4", Duration::from_secs(3600)),
                )])
                .await,
                "send_batch_keyed",
            );
            assert_eq!(keyed_batch.answers.len(), 1);

            let wf_batch = batch_started(
                app.start_batch(vec![SimpleWf::call(5), SimpleWf::call(6)])
                    .await,
                "start_batch",
            );
            assert_eq!(wf_batch.answers.len(), 2);

            rt.run_until_idle(200).await.expect("run_until_idle");
            assert_eq!(completed(rt, &fired_run).await.text, "40");
            assert_eq!(completed(rt, &unkeyed_batch.answers[0].run).await, 6);
            assert_eq!(completed(rt, &keyed_batch.answers[0].run).await, 8);
            assert_eq!(completed(rt, &wf_batch.answers[0].run).await, 11);
            assert_eq!(completed(rt, &wf_batch.answers[1].run).await, 13);

            let wf_page = app
                .ops()
                .list_runs(
                    RunFilter::workflow_runs().definition(SimpleWf::definition()),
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
    let database = ScratchDatabase::create("ops_fault");
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()),
        async |rt| {
            rt.with_body::<DoubleTask, _, _>(|_attempt, x| async move { Ok(x * 10) });
            rt.crash_at(CrashPoint::AfterClaimCommit);
            rt.lose_next_reply(CallName::Send);

            // The call repairs a lost reply inside `give_up_after`: the answer is the sent run, and it runs once.
            let run = match rt.app().send(DoubleTask::call(7)).await {
                horsies::SendOutcome::Sent(sent) => sent.run,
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
async fn a_reply_lost_until_give_up_answers_maybe_sent_and_its_text_repairs_the_send() {
    let database = ScratchDatabase::create("ops_fault_until");
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()).give_up_after(Duration::from_millis(300)),
        async |rt| {
            rt.with_body::<DoubleTask, _, _>(|_attempt, x| async move { Ok(x * 10) });
            rt.lose_reply_until_give_up(CallName::Send);
            let lost = match rt.app().send(DoubleTask::call(7)).await {
                horsies::SendOutcome::MaybeSent(lost) => lost,
                other => panic!("expected a lost reply, got {other:?}"),
            };
            let parsed =
                DoubleTask::parse_lost_send(&lost.to_text()).expect("parse_lost_send round-trips");
            let run = match rt.app().repeat(parsed).await {
                horsies::SendOutcome::Sent(sent) => sent.run,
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
    let database = ScratchDatabase::create("ops_lost_definition");
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        defs(),
        TestSettings::new(database.url.clone()).give_up_after(Duration::from_millis(300)),
        async |rt| {
            rt.lose_reply_until_give_up(CallName::Send);
            let lost_send = match rt.app().send(DoubleTask::call(7)).await {
                horsies::SendOutcome::MaybeSent(lost) => lost,
                other => panic!("expected a lost send, got {other:?}"),
            };
            match horsies::parse_lost_call(&lost_send.to_text()).expect("a lost send reads back") {
                horsies::LostCall::Send(read) => {
                    assert_eq!(
                        read.run.task_name(),
                        horsies::RefFact::Known(DoubleTask::NAME)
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
                horsies::BatchSendOutcome::MaybeBatchSent(lost) => lost,
                other => panic!("expected a lost batch, got {other:?}"),
            };
            match horsies::parse_lost_call(&lost_batch.to_text()).expect("a lost batch reads back")
            {
                horsies::LostCall::SendBatch(read) => {
                    assert_eq!(read.runs.len(), 2);
                    assert!(
                        read.runs
                            .iter()
                            .all(|run| run.task_name() == horsies::RefFact::Known(DoubleTask::NAME))
                    );
                }
                other => panic!("expected a lost batch, got {other:?}"),
            }

            rt.lose_reply_until_give_up(CallName::Start);
            let lost_start = match rt.app().start(SimpleWf::call(3)).await {
                horsies::StartOutcome::MaybeStarted(lost) => lost,
                other => panic!("expected a lost start, got {other:?}"),
            };
            match horsies::parse_lost_call(&lost_start.to_text()).expect("a lost start reads back")
            {
                horsies::LostCall::StartDurable(read) => {
                    assert_eq!(
                        read.run.workflow_name(),
                        horsies::RefFact::Known(SimpleWf::NAME)
                    );
                    assert_eq!(
                        read.run.workflow_version(),
                        horsies::RefFact::Known(SimpleWf::VERSION)
                    );
                }
                other => panic!("expected a lost durable start, got {other:?}"),
            }
            let typed = SimpleWf::parse_lost_start(&lost_start.to_text())
                .expect("the typed parse reads the start");
            assert_eq!(
                typed.run.workflow_name(),
                horsies::RefFact::Known(SimpleWf::NAME)
            );
            let refused =
                DoubleTask::parse_lost_send(&lost_start.to_text()).expect_err("a start is no send");
            assert_eq!(refused.code, horsies::ParseLostInvalid::TextOfAnotherKind);
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuse_sends_and_starts_and_use_after_close_guards_work() {
    let database = ScratchDatabase::create("ops_refuse");
    let url = database.url.clone();
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(url.clone()), async |_rt| {
            // A client with refuse_sends_and_starts() refuses send, send_keyed and start.
            let refused_client = horsies::Client::create(defs(), Config::new(Database::new(&url)).refuse_sends_and_starts())
                .expect("create refused_client");
            assert!(matches!(
                refused_client.send(DoubleTask::call(1)).await,
                horsies::SendOutcome::NotSent(horsies::SendReason::DeployError(ref d)) if matches!(d.code, horsies::SendDeploy::SendsAndStartsTurnedOff)
            ));
            assert!(matches!(
                refused_client.send_keyed(DoubleTask::call(1), Once::keep("k1", Duration::from_secs(60))).await,
                horsies::KeyedSendOutcome::NotSent(horsies::KeyedSendReason::DeployError(ref d)) if matches!(d.code, horsies::SendKeyedDeploy::SendsAndStartsTurnedOff)
            ));
            assert!(matches!(
                refused_client.start(SimpleWf::call(1)).await,
                horsies::StartOutcome::NotStarted(horsies::StartReason::DeployError(ref d)) if matches!(d.code, horsies::StartDeploy::SendsAndStartsTurnedOff)
            ));
            // `close` takes the client by value, so only a client made from it can be used after the close.
            let client_for_close = refused_client.with_give_up_after(Duration::from_secs(1));
            refused_client.close().await;

            // Using a closed client raises HorsiesDefect.
            let handle = tokio::spawn(async move {
                let _ = client_for_close.ops().database_time().await;
            });
            let join_err = handle.await.expect_err("calling a closed client must panic with HorsiesDefect");
            let payload = join_err.into_panic();
            assert!(payload.downcast_ref::<HorsiesDefect>().is_some(), "expected HorsiesDefect panic payload");
            Ok(())
        })
        .await;
    scope.expect("scope");
}
