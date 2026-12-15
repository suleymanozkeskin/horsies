//! End-to-end PostgreSQL tests (`TestRuntime`) covering queues, run limits,
//! runtime-managed schedules (`create`/`change`/`pause`/`resume`/`fire`/`fires`/`remove`),
//! `ops().list_runs` filters, `send_batch`/`start_batch`, `refuse_sends_and_starts`,
//! `Client::close` defect guard, `TestRuntime` fault injection (`crash_at`,
//! `lose_next_reply`, `with_body`), and `Task::parse_lost_send` repair.

use std::time::Duration;

use chrono_tz::Tz;
use horsies::{
    Attempt, BatchItem, CallName, Config, CrashPoint, Database, Definitions, DeployCode,
    DurableFunction, DurableFunctionDefinitionSpec, Execution, HorsiesDefect, KeyedSendError,
    LimitKey, NoError, Once, PageRequest, Queue, QueueStateCode, Retention, Retry, RunFilter,
    RunLimit, SchedulePattern, ScheduleStateCode, SendError, Task, TaskDefinitionSpec, TestRuntime,
    WhenFull, WorkflowContext, WorkflowExecution, WorkflowResult,
};

const Q: Queue = Queue::new("ops_q", 1);
const LIM: RunLimit = RunLimit::new("ops_limit", 2, WhenFull::Refuse);

struct DoubleTask;
impl Task for DoubleTask {
    const NAME: &'static str = "ops_double";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(Q, Duration::from_secs(2)),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
        .run_limit(LIM)
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, NoError> {
        Ok(input * 2)
    }
}

struct SimpleWf;
impl DurableFunction for SimpleWf {
    const NAME: &'static str = "ops_simple_wf";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionDefinitionSpec<Self> {
        DurableFunctionDefinitionSpec::new(
            WorkflowExecution::shared_async(Q),
            Some(Duration::from_secs(60)),
            Retention::days(7),
        )
    }
    async fn run(ctx: WorkflowContext, input: i64) -> WorkflowResult<i64, NoError> {
        let doubled = ctx
            .run_step(DoubleTask::call(input))
            .await
            .expect("step succeeds");
        WorkflowResult::Completed(doubled + 1)
    }
}

fn defs() -> Definitions {
    Definitions::new()
        .task::<DoubleTask>()
        .durable_function::<SimpleWf>()
}

fn test_db_url() -> String {
    std::env::var("HORSIES_TEST_DATABASE_URL").expect("HORSIES_TEST_DATABASE_URL must be set")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queues_limits_schedules_batches_and_list_runs_work_e2e() {
    let rt = TestRuntime::create(defs(), &test_db_url())
        .await
        .expect("create TestRuntime");
    let app = rt.app();

    // Queues: pause -> state -> resume -> state
    app.queues()
        .pause("ops_q", "ops test pause")
        .await
        .expect("pause queue");
    let q_paused = app.queues().state("ops_q").await.expect("queue state");
    assert_eq!(q_paused.state, QueueStateCode::Paused);
    app.queues()
        .resume("ops_q", "ops test resume")
        .await
        .expect("resume queue");
    let q_active = app.queues().state("ops_q").await.expect("queue state");
    assert_eq!(q_active.state, QueueStateCode::Claiming);

    // Limits: state -> set_max_open -> state -> list_runs
    let lim_before = app.limits().state("ops_limit").await.expect("limit state");
    assert_eq!(lim_before.max_open, 2);
    assert_eq!(lim_before.initial_max_open, 2);
    let changed = app
        .limits()
        .set_max_open("ops_limit", 5, "raise cap")
        .await
        .expect("set_max_open");
    assert_eq!(changed.max_open, 5);
    let lim_after = app.limits().state("ops_limit").await.expect("limit state");
    assert_eq!(lim_after.max_open, 5);
    let _holders = app
        .limits()
        .list_runs("ops_limit", LimitKey::All, None, PageRequest::first(20))
        .await
        .expect("limit list_runs");

    // Schedules: create -> state -> change -> pause -> resume -> fire -> fires -> remove
    app.schedules()
        .create(
            "dyn_sched",
            DoubleTask::call(10),
            SchedulePattern::interval(Duration::from_secs(3600)),
            Tz::UTC,
            1,
            None,
            None,
            None,
            "create runtime schedule",
        )
        .await
        .expect("create runtime schedule");
    let s_state = app
        .schedules()
        .state("dyn_sched")
        .await
        .expect("sched state");
    assert_eq!(s_state.state, ScheduleStateCode::Firing);

    let changed_pattern = SchedulePattern::hourly(0, 0);
    app.schedules()
        .change(
            "dyn_sched",
            DoubleTask::call(20),
            changed_pattern.clone(),
            Tz::UTC,
            2,
            None,
            None,
            None,
            "update runtime schedule",
        )
        .await
        .expect("change runtime schedule");
    app.schedules()
        .pause("dyn_sched", "pause sched")
        .await
        .expect("pause sched");
    assert_eq!(
        app.schedules()
            .state("dyn_sched")
            .await
            .expect("state")
            .state,
        ScheduleStateCode::Paused
    );
    app.schedules()
        .resume("dyn_sched", "resume sched")
        .await
        .expect("resume sched");
    let now = app.ops().database_time().await.expect("db time");
    let valid_fire_time = changed_pattern
        .fire_times(Tz::UTC, now, now + chrono::Duration::hours(2), 1)
        .expect("fire_times")[0];
    let fired = app
        .schedules()
        .fire("dyn_sched", valid_fire_time, "manual fire")
        .await
        .expect("manual fire");
    assert!(!fired.already_fired);
    let fires = app
        .schedules()
        .fires("dyn_sched", None, None, PageRequest::first(10))
        .await
        .expect("read fires");
    assert_eq!(fires.items.len(), 1);
    app.schedules()
        .remove("dyn_sched", "cleanup sched")
        .await
        .expect("remove sched");

    // send_batch & start_batch + ops().list_runs
    let task_batch = app
        .send_batch(vec![
            BatchItem::new(DoubleTask::call(3)),
            BatchItem::keyed(
                DoubleTask::call(4),
                Once::new("b4", Duration::from_secs(3600)),
            ),
        ])
        .await
        .expect("send_batch");
    assert_eq!(task_batch.answers.len(), 2);

    let wf_batch = app
        .start_batch(vec![
            BatchItem::new(SimpleWf::call(5)),
            BatchItem::new(SimpleWf::call(6)),
        ])
        .await
        .expect("start_batch");
    assert_eq!(wf_batch.answers.len(), 2);

    rt.run_until_idle(200).await.expect("run_until_idle");
    assert_eq!(
        app.wait(&task_batch.answers[0].run, Duration::from_secs(5))
            .await
            .expect("batch[0]"),
        6
    );
    assert_eq!(
        app.wait(&task_batch.answers[1].run, Duration::from_secs(5))
            .await
            .expect("batch[1]"),
        8
    );
    assert_eq!(
        app.wait(&wf_batch.answers[0].run, Duration::from_secs(5))
            .await
            .expect("wf_batch[0]"),
        11
    );
    assert_eq!(
        app.wait(&wf_batch.answers[1].run, Duration::from_secs(5))
            .await
            .expect("wf_batch[1]"),
        13
    );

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

    rt.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fault_injection_lost_send_repair_and_stand_in_body_work() {
    let rt = TestRuntime::create(defs(), &test_db_url())
        .await
        .expect("create TestRuntime");
    rt.with_body::<DoubleTask, _, _>(|_attempt, x| async move { Ok(x * 10) });
    rt.crash_at(CrashPoint::AfterClaimCommit);
    rt.lose_next_reply(CallName::Send);

    let lost = match rt.app().send(DoubleTask::call(7)).await {
        Err(SendError::OutcomeUnknown(lost)) => lost,
        other => panic!("expected OutcomeUnknown after lose_next_reply, got {other:?}"),
    };
    let lost_text = lost.to_text();
    let parsed = DoubleTask::parse_lost_send(&lost_text).expect("parse_lost_send round-trips");
    let repaired = rt
        .app()
        .repeat(parsed)
        .await
        .expect("repeat repairs lost send");

    rt.run_until_idle(100).await.expect("run_until_idle");
    let value = rt
        .app()
        .wait(&repaired.answer.run, Duration::from_secs(5))
        .await
        .expect("stand-in body should return 70");
    assert_eq!(value, 70);

    rt.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuse_sends_and_starts_and_use_after_close_guards_work() {
    let rt = TestRuntime::create(defs(), &test_db_url())
        .await
        .expect("create TestRuntime");
    let url = test_db_url();

    // Client with refuse_sends_and_starts() refuses send & send_keyed & start
    let refused_client = horsies::Client::create(
        defs(),
        Config::new(Database::new(&url)).refuse_sends_and_starts(),
    )
    .expect("create refused_client");
    assert!(matches!(
        refused_client.send(DoubleTask::call(1)).await,
        Err(SendError::DeployError(ref d)) if d.code == DeployCode::SendsAndStartsTurnedOff
    ));
    assert!(matches!(
        refused_client
            .send_keyed(
                DoubleTask::call(1),
                Once::new("k1", Duration::from_secs(60))
            )
            .await,
        Err(KeyedSendError::DeployError(ref d)) if d.code == DeployCode::SendsAndStartsTurnedOff
    ));
    assert!(matches!(
        refused_client.start(SimpleWf::call(1)).await,
        Err(SendError::DeployError(ref d)) if d.code == DeployCode::SendsAndStartsTurnedOff
    ));
    let client_for_close = refused_client.clone();
    refused_client.close().await;

    // Using a closed client raises HorsiesDefect
    let handle = tokio::spawn(async move {
        let _ = client_for_close.ops().database_time().await;
    });
    let join_err = handle
        .await
        .expect_err("calling a closed client must panic with HorsiesDefect");
    let payload = join_err.into_panic();
    assert!(
        payload.downcast_ref::<HorsiesDefect>().is_some(),
        "expected HorsiesDefect panic payload"
    );

    rt.close().await;
}
