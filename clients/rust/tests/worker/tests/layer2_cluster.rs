//! Layer 2: multi-worker distribution, custom queues + caps, cluster-wide cap,
//! soft-cap prefetch, and worker crash recovery on live v0.9 workers.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use horsies::{
    AttemptEnd, AttemptEnded, AttemptFacts, BlockingTask, BuiltInCode, Client, NoError,
    QueueStateCode, Task, TaskRunEndFailure, TaskRunOpenCode, TaskRunQueue, TaskRunRef,
    TaskRunStatus, Timestamp, WaitAnswer, WaitError,
};
use horsies_test_support::process::TestProcess;
use horsies_test_support::{poll, rows};
use horsies_test_worker::harness::{
    Must, READY_LIMIT, Suite, failed, succeeded, system_failure, wait_claimed, wait_running,
};
use horsies_test_worker::instance::{
    CLUSTER_WIDE_CAP, HIGH_QUEUE, INSTANCE_ENV, Instance, LOW_QUEUE, Profile,
};
use horsies_test_worker::tasks::basic::{
    DurationInput, Idempotent, Pid, PidInput, Slow, SlowIdempotent, SlowRetriedOnLoss,
    SlowTokenInput, Stamp, TokenInput,
};
use horsies_test_worker::tasks::custom::{
    HighTask, LowTask, NormalTask, SlowHighTask, SlowLowTask, SlowNormalTask,
};
use horsies_test_worker::tasks::retry::{RetryCode, RetryExhausted};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
#[serial]
async fn test_multiple_workers_distribute_tasks_in_parallel() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _w1 = suite.worker(Profile::Isolated2).await;
    let _w2 = suite.worker(Profile::Isolated2).await;

    let mut runs = Vec::new();
    for _ in 0..8 {
        runs.push(
            suite
                .app
                .send(Pid::call(PidInput { sleep_ms: 400 }))
                .await
                .must("send pid")
                .run,
        );
    }
    let mut pids = BTreeSet::new();
    for run in &runs {
        pids.insert(succeeded(&suite.app, run, RESULT_WAIT).await);
    }
    assert!(
        pids.len() >= 2,
        "expected tasks distributed across multiple child processes, got {pids:?}"
    );
}

#[tokio::test]
#[serial]
async fn test_custom_queues_run_and_pause_resume_works() {
    let suite = Suite::start(BIN, Instance::CustomQueues).await;
    let _worker = suite.worker(Profile::Isolated4).await;

    let h = suite.app.send(HighTask::call(())).await.must("send high");
    let n = suite
        .app
        .send(NormalTask::call(()))
        .await
        .must("send normal");
    let l = suite.app.send(LowTask::call(())).await.must("send low");
    assert_eq!(succeeded(&suite.app, &h.run, RESULT_WAIT).await, "high");
    assert_eq!(succeeded(&suite.app, &n.run, RESULT_WAIT).await, "normal");
    assert_eq!(succeeded(&suite.app, &l.run, RESULT_WAIT).await, "low");

    suite
        .app
        .queues()
        .pause("high", "layer2 pause test")
        .await
        .must("pause high queue");
    let state = suite
        .app
        .queues()
        .state("high")
        .await
        .must("read high queue state");
    assert_eq!(state.state, QueueStateCode::Paused);
    suite
        .app
        .queues()
        .resume("high", "layer2 resume test")
        .await
        .must("resume high queue");

    let slow = suite
        .app
        .send(SlowHighTask::call(DurationInput { duration_ms: 200 }))
        .await
        .must("send slow high");
    assert_eq!(
        succeeded(&suite.app, &slow.run, RESULT_WAIT).await,
        "slept_200"
    );
}

/// A worker whose definitions put a task on a queue of priority 0 exits at `Client::create` with one problem: the
/// check's `VALUE_OUT_OF_BOUND` of the queue's priority (the worker serves the queues of the definitions, so its
/// settings hold no second copy to refuse). The refusal comes before any write, and the same database then serves a
/// worker whose definitions pass the check.
#[tokio::test]
#[serial]
async fn test_a_queue_priority_outside_its_bound_refuses_the_worker_with_one_problem() {
    let suite = Suite::start(BIN, Instance::CustomQueues).await;
    let refused_env: Vec<(&'static str, String)> = suite
        .process_env()
        .into_iter()
        .map(|(name, value)| match name {
            INSTANCE_ENV => (name, Instance::QueuePriorityOutOfBound.name().to_owned()),
            _ => (name, value),
        })
        .collect();
    let mut refused = TestProcess::spawn(
        "worker of a refused queue",
        Path::new(BIN),
        ["worker", "--profile", Profile::Isolated1.name()],
        &refused_env,
    );
    let status = match refused.wait_exit_with_output(READY_LIMIT).await {
        Some(status) => status,
        None => panic!(
            "the refused worker did not exit within {READY_LIMIT:?}\n{}",
            refused.report()
        ),
    };
    assert_eq!(status.code(), Some(1), "{}", refused.report());
    let problems: usize = refused
        .logs()
        .iter()
        .map(|line| line.matches("VALUE_OUT_OF_BOUND").count())
        .sum();
    assert_eq!(problems, 1, "{}", refused.report());
    assert!(
        refused.logs_contain(
            "invalid horsies config (1 item(s)); VALUE_OUT_OF_BOUND [queue priority_zero]: \
             `priority` is 0; the bound is 1..=100"
        ),
        "{}",
        refused.report()
    );

    let horsies_schemas: i64 = suite
        .client()
        .await
        .query_one(
            "SELECT count(*) FROM pg_namespace WHERE nspname = 'horsies'",
            &[],
        )
        .await
        .must("count the horsies schema")
        .get(0);
    assert_eq!(horsies_schemas, 0, "the refused worker wrote nothing");

    let _worker = suite.worker(Profile::Isolated1).await;
    let sent = suite.app.send(HighTask::call(())).await.must("send high");
    assert_eq!(succeeded(&suite.app, &sent.run, RESULT_WAIT).await, "high");
}

#[tokio::test]
#[serial]
async fn test_soft_cap_worker_completes_a_task() {
    let suite = Suite::start(BIN, Instance::SoftCap).await;
    let _worker = suite.worker(Profile::Isolated2).await;
    let slow = suite
        .app
        .send(Slow::call(DurationInput { duration_ms: 300 }))
        .await
        .must("send slow");
    assert_eq!(
        succeeded(&suite.app, &slow.run, RESULT_WAIT).await,
        "slept_300"
    );
}

/// The queue and the end instant of the first attempt of `run`.
async fn queue_and_end(
    app: &Client,
    run: &TaskRunRef<DurationInput, String, NoError>,
) -> (String, Timestamp) {
    let state = app.state(run).await.must("state of an ended run");
    let TaskRunQueue::OnQueue(on) = &state.queue else {
        panic!("a sent run waits on a queue: {state:?}");
    };
    let attempts = app.attempts(run).await.must("attempts of an ended run");
    let AttemptFacts::Ended(first) = &attempts[0] else {
        panic!("expected an ended attempt: {attempts:?}");
    };
    let ended_at = match &first.end {
        AttemptEnd::Completed { ended_at } => *ended_at,
        other => panic!("expected a completed attempt, got {other:?}"),
    };
    (on.name.clone(), ended_at)
}

#[tokio::test]
#[serial]
async fn test_queue_priority_routing_and_caps() {
    let suite = Suite::start(BIN, Instance::CustomQueues).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let queues = suite.app.queues();

    // (a) queue priority: with the queues paused, five low-priority runs are sent before five high-priority
    // runs; after the resume the high queue is claimed first.
    queues
        .pause("high", "priority order")
        .await
        .must("pause high");
    queues
        .pause("low", "priority order")
        .await
        .must("pause low");
    let mut low_runs = Vec::new();
    let mut high_runs = Vec::new();
    for _ in 0..5 {
        low_runs.push(
            suite
                .app
                .send(SlowLowTask::call(DurationInput { duration_ms: 100 }))
                .await
                .must("send low")
                .run,
        );
    }
    for _ in 0..5 {
        high_runs.push(
            suite
                .app
                .send(SlowHighTask::call(DurationInput { duration_ms: 100 }))
                .await
                .must("send high")
                .run,
        );
    }
    // The high queue is resumed first and the low queue once a high run is claimed: no low run can be claimed
    // between the two resumes.
    queues
        .resume("high", "priority order")
        .await
        .must("resume high");
    wait_claimed(&suite.app, &high_runs[0], RESULT_WAIT).await;
    queues
        .resume("low", "priority order")
        .await
        .must("resume low");
    let mut ends = Vec::new();
    for run in low_runs.iter().chain(high_runs.iter()) {
        succeeded(&suite.app, run, RESULT_WAIT).await;
        ends.push(queue_and_end(&suite.app, run).await);
    }
    ends.sort_by_key(|(_, ended_at)| *ended_at);
    let high_first = ends
        .iter()
        .take(4)
        .filter(|(queue, _)| queue.as_str() == HIGH_QUEUE.name())
        .count();
    assert_eq!(
        high_first, 4,
        "the first four ends belong to the high queue: {ends:?}"
    );

    // (b) run priority inside one queue: priority 1 starts before priority 100 although it was sent later.
    queues
        .pause("normal", "run priority")
        .await
        .must("pause normal");
    let late_priority = suite
        .app
        .send(SlowNormalTask::call(DurationInput { duration_ms: 100 }).priority(100))
        .await
        .must("send priority 100")
        .run;
    let early_priority = suite
        .app
        .send(SlowNormalTask::call(DurationInput { duration_ms: 100 }).priority(1))
        .await
        .must("send priority 1")
        .run;
    queues
        .resume("normal", "run priority")
        .await
        .must("resume normal");
    succeeded(&suite.app, &late_priority, RESULT_WAIT).await;
    succeeded(&suite.app, &early_priority, RESULT_WAIT).await;
    let (_, first_end) = queue_and_end(&suite.app, &early_priority).await;
    let (_, second_end) = queue_and_end(&suite.app, &late_priority).await;
    assert!(
        first_end <= second_end,
        "priority 1 ends before priority 100"
    );

    // (c) the queue of one call overrides the queue of the task.
    let rerouted = suite
        .app
        .send(HighTask::call(()).queue(LOW_QUEUE))
        .await
        .must("send a high task to the low queue")
        .run;
    assert_eq!(succeeded(&suite.app, &rerouted, RESULT_WAIT).await, "high");
    let state = suite
        .app
        .state(&rerouted)
        .await
        .must("state of the rerouted run");
    assert!(
        matches!(&state.queue, TaskRunQueue::OnQueue(on) if on.name == LOW_QUEUE.name()),
        "{state:?}"
    );
}

#[tokio::test]
#[serial]
async fn test_queue_caps_hold_and_are_independent() {
    let suite = Suite::start(BIN, Instance::CustomQueues).await;
    let _worker = suite.worker(Profile::Isolated8).await;
    let mut runs = Vec::new();
    for _ in 0..8 {
        runs.push(
            suite
                .app
                .send(SlowHighTask::call(DurationInput { duration_ms: 400 }))
                .await
                .must("send slow high")
                .run,
        );
        runs.push(
            suite
                .app
                .send(SlowNormalTask::call(DurationInput { duration_ms: 400 }))
                .await
                .must("send slow normal")
                .run,
        );
    }
    let mut largest_high = 0_u64;
    let mut largest_normal = 0_u64;
    let mut both_at_once = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(6);
    while std::time::Instant::now() < deadline {
        let high = suite
            .app
            .queues()
            .state("high")
            .await
            .must("high state")
            .claimed;
        let normal = suite
            .app
            .queues()
            .state("normal")
            .await
            .must("normal state")
            .claimed;
        largest_high = largest_high.max(high);
        largest_normal = largest_normal.max(normal);
        both_at_once |= high > 0 && normal > 0;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        largest_high > 0 && largest_normal > 0,
        "both queues ran: {largest_high} {largest_normal}"
    );
    assert!(
        largest_high <= 5,
        "the high queue is capped at 5, saw {largest_high}"
    );
    assert!(
        largest_normal <= 10,
        "the normal queue is capped at 10, saw {largest_normal}"
    );
    assert!(
        both_at_once,
        "the caps are independent: both queues ran at once"
    );
    for run in &runs {
        succeeded(&suite.app, run, RESULT_WAIT).await;
    }
}

#[tokio::test]
#[serial]
async fn test_cluster_cap_holds_across_two_workers() {
    let suite = Suite::start(BIN, Instance::ClusterCap).await;
    let _w1 = suite.worker(Profile::Isolated2).await;
    let _w2 = suite.worker(Profile::Isolated2).await;
    let mut runs = Vec::new();
    for _ in 0..6 {
        runs.push(
            suite
                .app
                .send(Stamp::call(DurationInput { duration_ms: 500 }))
                .await
                .must("send stamp")
                .run,
        );
    }
    let database = suite.client().await;
    let largest = poll::max_during(
        Duration::from_secs(4),
        Duration::from_millis(50),
        async || {
            rows::count_tasks(&database, "e2e_stamp", "CLAIMED").await
                + rows::count_tasks(&database, "e2e_stamp", "RUNNING").await
        },
    )
    .await;
    assert!(largest > 0, "the stamps ran");
    assert!(
        largest <= i64::from(CLUSTER_WIDE_CAP),
        "at most {CLUSTER_WIDE_CAP} attempts claimed or running in the cluster, saw {largest}"
    );
    for run in &runs {
        let stamp = succeeded(&suite.app, run, RESULT_WAIT).await;
        assert!(stamp.contains(':'));
    }
}

#[tokio::test]
#[serial]
async fn test_two_workers_run_every_task_once() {
    let suite = Suite::start(BIN, Instance::Recovery).await;
    let _first = suite.worker(Profile::Isolated2).await;
    let _second = suite.worker(Profile::Isolated2).await;
    let mut idempotent = Vec::new();
    for index in 0..20 {
        idempotent.push(
            suite
                .app
                .send(Idempotent::call(TokenInput {
                    token: format!("share-{index}"),
                }))
                .await
                .must("send idempotent")
                .run,
        );
    }
    let exhausted = suite
        .app
        .send(RetryExhausted::call(()))
        .await
        .must("send retry_exhausted")
        .run;
    for run in &idempotent {
        succeeded(&suite.app, run, RESULT_WAIT).await;
    }
    assert_eq!(suite.markers.count("idempotent-share-"), 20);
    assert!(matches!(
        failed(&suite.app, &exhausted, RESULT_WAIT).await,
        WaitError::Failed(RetryCode::Transient { .. })
    ));
    assert_eq!(
        suite.app.attempts(&exhausted).await.must("attempts").len(),
        4
    );
}

#[tokio::test]
#[serial]
async fn test_a_killed_worker_loses_its_runs_and_a_retry_policy_recovers_them() {
    let suite = Suite::start(BIN, Instance::Recovery).await;
    let first = suite.worker(Profile::Isolated2).await;
    let token = format!("loss-{}", Uuid::new_v4().simple());
    let plain = suite
        .app
        .send(Slow::call(DurationInput { duration_ms: 8_000 }))
        .await
        .must("send slow")
        .run;
    let resilient = suite
        .app
        .send(SlowRetriedOnLoss::call(SlowTokenInput {
            token: token.clone(),
            duration_ms: 8_000,
        }))
        .await
        .must("send slow retried on loss")
        .run;
    wait_running(&suite.app, &plain, RESULT_WAIT).await;
    wait_running(&suite.app, &resilient, RESULT_WAIT).await;

    // The worker dies with its children; a second worker takes over the recovery.
    first.kill_group();
    let _replacement = suite.worker(Profile::Isolated2).await;

    let plain_end = failed(&suite.app, &plain, Duration::from_secs(90)).await;
    assert_eq!(
        system_failure(&plain_end),
        TaskRunEndFailure::AttemptLostWithWorker
    );
    let plain_attempts = suite.app.attempts(&plain).await.must("attempts");
    assert_eq!(plain_attempts.len(), 1, "{plain_attempts:?}");

    assert_eq!(
        succeeded(&suite.app, &resilient, Duration::from_secs(90)).await,
        format!("done_{token}")
    );
    let attempts = suite.app.attempts(&resilient).await.must("attempts");
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    assert!(
        matches!(
            ended_attempt_of(&attempts[0]).end,
            AttemptEnd::EndedByHorsies {
                code: BuiltInCode::AttemptLostWithWorker,
                ..
            }
        ),
        "{attempts:?}"
    );
    assert!(matches!(
        ended_attempt_of(&attempts[1]).end,
        AttemptEnd::Completed { .. }
    ));
    assert_eq!(
        suite
            .markers
            .read(&format!("{token}-started"))
            .map_or(0, |text| text
                .lines()
                .filter(|line| !line.is_empty())
                .count()),
        2,
        "the body started once on each worker"
    );
}

#[tokio::test]
#[serial]
async fn test_three_workers_one_killed_loses_at_most_its_own_runs() {
    let suite = Suite::start(BIN, Instance::Recovery).await;
    let _first = suite.worker(Profile::Isolated2).await;
    let victim = suite.worker(Profile::Isolated2).await;
    let _third = suite.worker(Profile::Isolated2).await;
    let mut runs = Vec::new();
    for _ in 0..20 {
        runs.push(
            suite
                .app
                .send(Slow::call(DurationInput { duration_ms: 300 }))
                .await
                .must("send slow")
                .run,
        );
    }
    poll::poll_until(RESULT_WAIT, "a run is running", async || {
        let mut running = false;
        for run in &runs {
            let state = suite.app.state(run).await.ok()?;
            running |= matches!(&state.state, TaskRunStatus::Open(open) if open.code == TaskRunOpenCode::Running);
        }
        running.then_some(())
    })
    .await;
    victim.kill_group();
    let mut completed = 0;
    for run in &runs {
        match suite.app.wait(run, Duration::from_secs(90)).await {
            Ok(WaitAnswer::Completed(_)) => completed += 1,
            Err(end) => assert_eq!(
                system_failure(&end),
                TaskRunEndFailure::AttemptLostWithWorker
            ),
            other => panic!("a run is stuck after the crash: {other:?}"),
        }
    }
    assert!(completed >= 18, "only {completed} of 20 runs completed");
}

fn ended_attempt_of(facts: &AttemptFacts) -> &AttemptEnded {
    match facts {
        AttemptFacts::Ended(ended) => ended,
        other => panic!("expected an ended attempt, got {other:?}"),
    }
}

fn started_lines(suite: &Suite, token: &str) -> usize {
    suite
        .markers
        .read(&format!("{token}-started"))
        .map_or(0, |text| {
            text.lines().filter(|line| !line.is_empty()).count()
        })
}

#[tokio::test]
#[serial]
async fn test_soft_cap_claims_run_each_task_once() {
    let suite = Suite::start(BIN, Instance::SoftCap).await;
    let _first = suite.worker(Profile::Isolated1).await;
    let _second = suite.worker(Profile::Isolated1).await;
    let mut runs = Vec::new();
    for index in 0..20 {
        let token = format!("soft-{index}");
        let run = suite
            .app
            .send(SlowIdempotent::call(SlowTokenInput {
                token: token.clone(),
                duration_ms: 100,
            }))
            .await
            .must("send slow idempotent")
            .run;
        runs.push((token, run));
    }
    for (token, run) in &runs {
        assert_eq!(
            succeeded(&suite.app, run, RESULT_WAIT).await,
            format!("done_{token}")
        );
        assert_eq!(
            started_lines(&suite, token),
            1,
            "{token} ran more than once"
        );
    }
}

#[tokio::test]
#[serial]
async fn test_a_prefetched_claim_of_a_killed_worker_runs_once_on_the_other_worker() {
    let suite = Suite::start(BIN, Instance::SoftCap).await;
    let first = suite.worker(Profile::Isolated1).await;
    let blocker = suite
        .app
        .send(Slow::call(DurationInput {
            duration_ms: 20_000,
        }))
        .await
        .must("send the blocker")
        .run;
    wait_running(&suite.app, &blocker, RESULT_WAIT).await;
    let token = format!("prefetched-{}", Uuid::new_v4().simple());
    let waiting = suite
        .app
        .send(SlowIdempotent::call(SlowTokenInput {
            token: token.clone(),
            duration_ms: 300,
        }))
        .await
        .must("send the run that waits behind the blocker")
        .run;
    // The only child process is busy: the run is claimed ahead (prefetch) and has not started.
    poll::poll_until(
        RESULT_WAIT,
        "the run is claimed ahead of a free child",
        async || match suite.app.state(&waiting).await.ok()?.state {
            TaskRunStatus::Open(open) if open.code == TaskRunOpenCode::Claimed => Some(()),
            TaskRunStatus::Open(_) | TaskRunStatus::Ended(_) => None,
        },
    )
    .await;
    assert_eq!(started_lines(&suite, &token), 0);

    first.kill_group();
    let _second = suite.worker(Profile::Isolated1).await;
    assert_eq!(
        succeeded(&suite.app, &waiting, Duration::from_secs(90)).await,
        format!("done_{token}")
    );
    assert_eq!(
        started_lines(&suite, &token),
        1,
        "the claim ran more than once"
    );
    assert_eq!(
        system_failure(&failed(&suite.app, &blocker, Duration::from_secs(90)).await),
        TaskRunEndFailure::AttemptLostWithWorker
    );
}
