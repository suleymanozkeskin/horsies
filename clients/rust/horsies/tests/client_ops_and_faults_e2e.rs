//! End-to-end PostgreSQL tests (`TestRuntime`) covering queues, run limits, runtime-managed schedules
//! (`create`/`change`/`pause`/`resume`/`fire`/`fires`/`remove`), `ops().list_runs` filters, `send_batch`/`start_batch`,
//! `refuse_sends_and_starts`, the use-after-close defect guard, `TestRuntime` fault injection (`crash_at`,
//! `lose_next_reply`, `with_body`), and `Task::parse_lost_send` repair.
//!
//! Each test makes its own database with the prefix `horsies_l3j_` and drops it at the end.

use std::time::Duration;

use chrono_tz::Tz;
use horsies::{
    Attempt, AttemptStop, CallName, CommandApplied, Config, CrashPoint, Database, Definitions,
    DurableFunction, DurableFunctionSpec, Execution, HorsiesDefect, LimitKey, NoError, Once, PageRequest, Queue,
    QueueStateCode, Retention, Retry, RunFilter, RunLimit, RunStop, Schedule, ScheduleStateCode, SchedulePattern,
    SendError, StartError, Task, TaskSpec, TestRuntime, TestRuntimeReason, TestSettings, WaitAnswer, WhenFull,
    WorkflowContext,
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
        let admin_url = std::env::var("HORSIES_TEST_DATABASE_URL").expect("HORSIES_TEST_DATABASE_URL must be set");
        let name = format!("horsies_l3j_{suffix}");
        let (server, _) = admin_url.rsplit_once('/').expect("the URL ends with a database name");
        let scratch = ScratchDatabase { url: format!("{server}/{name}"), admin_url, name };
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
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(60)).queue(Q).retention(Retention::days(7))
    }
    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        let doubled = ctx.run_step(DoubleTask::call(input)).await.expect("step succeeds");
        Ok(doubled + 1)
    }
}

fn defs() -> Definitions {
    Definitions::new().task::<DoubleTask>().durable_function::<SimpleWf>()
}

/// The output of a completed run; any other answer ends the test.
async fn completed<R: horsies::RunRef>(runtime: &TestRuntime, run: &R) -> R::Output
where
    R::Output: std::fmt::Debug,
    R::Error: std::fmt::Debug,
    R::EndReason: std::fmt::Debug,
{
    match runtime.app().wait(run, Duration::from_secs(5)).await.expect("the run completes") {
        WaitAnswer::Completed(output) => output,
        WaitAnswer::StillOpen(open) => panic!("the run is still open: {open:?}"),
    }
}

/// The command was applied (not found in its target state already).
fn assert_applied(answer: CommandApplied) {
    match answer {
        CommandApplied::Applied { .. } => (),
        other => panic!("expected Applied, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queues_limits_schedules_batches_and_list_runs_work_e2e() {
    let database = ScratchDatabase::create("ops_surface");
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(database.url.clone()), async |rt| {
            let app = rt.app();

            // Queues: pause -> state -> resume -> state
            assert_applied(app.queues().pause("ops_q", "ops test pause").await.expect("pause queue"));
            let q_paused = app.queues().state("ops_q").await.expect("queue state");
            assert_eq!(q_paused.state, QueueStateCode::Paused);
            assert_applied(app.queues().resume("ops_q", "ops test resume").await.expect("resume queue"));
            let q_active = app.queues().state("ops_q").await.expect("queue state");
            assert_eq!(q_active.state, QueueStateCode::Claiming);

            // Limits: state -> set_max_open -> state -> list_runs
            let lim_before = app.limits().state("ops_limit").await.expect("limit state");
            assert_eq!(lim_before.max_open, 2);
            assert_eq!(lim_before.initial_max_open, 2);
            let changed = app.limits().set_max_open("ops_limit", 5, "raise cap").await.expect("set_max_open");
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
                    Schedule::new("dyn_sched", DoubleTask::call(10), SchedulePattern::interval(Duration::from_secs(3600)), Tz::UTC, 1),
                    "create runtime schedule",
                )
                .await
                .expect("create runtime schedule");
            assert!(matches!(created, horsies::ScheduleCreateAnswer::Created { .. }), "{created:?}");
            let s_state = app.schedules().state("dyn_sched").await.expect("sched state");
            assert_eq!(s_state.state, ScheduleStateCode::Firing);

            let changed_pattern = SchedulePattern::hourly(0, 0);
            assert_applied(
                app.schedules()
                    .change(
                        Schedule::new("dyn_sched", DoubleTask::call(20), changed_pattern.clone(), Tz::UTC, 2),
                        "update runtime schedule",
                    )
                    .await
                    .expect("change runtime schedule"),
            );
            assert_applied(app.schedules().pause("dyn_sched", "pause sched").await.expect("pause sched"));
            assert_eq!(app.schedules().state("dyn_sched").await.expect("state").state, ScheduleStateCode::Paused);
            assert_applied(app.schedules().resume("dyn_sched", "resume sched").await.expect("resume sched"));
            let now = app.ops().database_time().await.expect("db time");
            let valid_fire_time =
                changed_pattern.fire_times(Tz::UTC, now, now + chrono::Duration::hours(2), 1).expect("fire_times")[0];
            let fired = app.schedules().fire("dyn_sched", valid_fire_time, "manual fire").await.expect("manual fire");
            assert!(matches!(fired, horsies::FireAnswer::Fired { .. }), "{fired:?}");
            let fires = app
                .schedules()
                .fires("dyn_sched", None, None, PageRequest::first(10))
                .await
                .expect("read fires");
            assert_eq!(fires.items.len(), 1);
            assert_applied(app.schedules().remove("dyn_sched", "cleanup sched").await.expect("remove sched"));

            // send_batch & start_batch + ops().list_runs
            let unkeyed_batch = app.send_batch(vec![DoubleTask::call(3)]).await.expect("send_batch");
            assert_eq!(unkeyed_batch.answers.len(), 1);
            let keyed_batch = app
                .send_batch_keyed(vec![(DoubleTask::call(4), Once::keep("b4", Duration::from_secs(3600)))])
                .await
                .expect("send_batch_keyed");
            assert_eq!(keyed_batch.answers.len(), 1);

            let wf_batch = app
                .start_batch(vec![SimpleWf::call(5), SimpleWf::call(6)])
                .await
                .expect("start_batch");
            assert_eq!(wf_batch.answers.len(), 2);

            rt.run_until_idle(200).await.expect("run_until_idle");
            assert_eq!(completed(rt, &unkeyed_batch.answers[0].run).await, 6);
            assert_eq!(completed(rt, &keyed_batch.answers[0].run).await, 8);
            assert_eq!(completed(rt, &wf_batch.answers[0].run).await, 11);
            assert_eq!(completed(rt, &wf_batch.answers[1].run).await, 13);

            let wf_page = app
                .ops()
                .list_runs(RunFilter::workflow_runs().definition(SimpleWf::definition()), PageRequest::first(10))
                .await
                .expect("list workflow runs");
            assert_eq!(wf_page.items.len(), 2);

            let reg = app.ops().registered_workflow("ops_simple_wf", Some(1)).await.expect("registered_workflow");
            assert_eq!(reg.name, "ops_simple_wf");
            Ok(())
        })
        .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fault_injection_lost_send_repair_and_stand_in_body_work() {
    let database = ScratchDatabase::create("ops_fault");
    let scope: Result<(), TestRuntimeReason> =
        TestRuntime::run(defs(), TestSettings::new(database.url.clone()), async |rt| {
            rt.with_body::<DoubleTask, _, _>(|_attempt, x| async move { Ok(x * 10) });
            rt.crash_at(CrashPoint::AfterClaimCommit);
            rt.lose_next_reply(CallName::Send);

            // The call repairs a lost reply inside `give_up_after` (core package: in-call repair). Until then it answers
            // the lost reply as `MaybeSent`; either way the run of the call is repaired, and runs once.
            let run = match rt.app().send(DoubleTask::call(7)).await {
                Ok(sent) => sent.run,
                Err(SendError::MaybeSent(lost)) => {
                    let lost_text = lost.to_text();
                    let parsed = DoubleTask::parse_lost_send(&lost_text).expect("parse_lost_send round-trips");
                    rt.app().repeat(parsed).await.expect("repeat repairs lost send").run
                }
                Err(other) => panic!("expected a send or a lost reply, got {other:?}"),
            };

            rt.run_until_idle(100).await.expect("run_until_idle");
            assert_eq!(completed(rt, &run).await, 70, "the stand-in body returns 70");
            Ok(())
        })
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
                Err(SendError::NotSent(horsies::SendReason::DeployError(ref d))) if matches!(d.code, horsies::SendDeploy::SendsAndStartsTurnedOff)
            ));
            assert!(matches!(
                refused_client.send_keyed(DoubleTask::call(1), Once::keep("k1", Duration::from_secs(60))).await,
                Err(SendError::NotSent(horsies::KeyedSendReason::DeployError(ref d))) if matches!(d.code, horsies::SendKeyedDeploy::SendsAndStartsTurnedOff)
            ));
            assert!(matches!(
                refused_client.start(SimpleWf::call(1)).await,
                Err(StartError::NotStarted(horsies::StartReason::DeployError(ref d))) if matches!(d.code, horsies::StartDeploy::SendsAndStartsTurnedOff)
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
