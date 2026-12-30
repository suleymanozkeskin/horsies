//! The end hooks of the steps that one transaction ends: the statements of their
//! start do not grow with the steps, the places of a run limit go to the hooks in the
//! order of the ends, and a step that starts and ends in one transaction starts its
//! hooks too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::DateTime;
use uuid::Uuid;

use super::model::{EndHookList, HookStart};
use super::steps::StepHookPlan;
use super::tests::{
    harness, harness_config, hook_task_runs, hook_workflow_runs, limit, not_started_events,
    one_task_graph, owner_of, step_hook_target, task_target, workflow_target,
};
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::test_support::LogCapture;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, TaskHandlerOutcome};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::events::feed_codes::HookNotStartedCause;

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("hooks_set_start_tests_checkout", "SELECT 1", &[]);

/// The hook starts of the steps 1 to `steps` of `run`, each with the hooks `list`,
/// in one transaction: the starts of each step, and the number of the statements.
async fn start_for_steps(
    h: &GraphTestHarness,
    run: Uuid,
    steps: i32,
    list: &EndHookList,
) -> (Vec<Vec<HookStart>>, usize) {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("a transaction");
    let ended: Vec<i32> = (1..=steps).collect();
    let lists = ended.iter().map(|step| (*step, list.clone())).collect();
    let plan = StepHookPlan::read_in(
        &mut tx,
        StatementLog::Off,
        owner_of(h, run, 0),
        lists,
        deadline,
    )
    .await
    .expect("the plan of the hooks");
    plan.lock_limit_keys_in(&mut tx, StatementLog::Off, deadline)
        .await
        .expect("the limit key locks");
    let capture = LogCapture::new();
    let reports = {
        let _capturing = capture.set_default();
        let start = plan.start_for_ended_in(
            &mut tx,
            StatementLog::Info,
            &ended,
            chrono::Utc::now(),
            deadline,
        );
        Box::pin(start).await.expect("the hooks start")
    };
    tx.commit(deadline).await.expect("the commit");
    let starts = reports
        .into_iter()
        .map(|(_step, report)| report.starts)
        .collect();
    let events = capture.events();
    let statements = events
        .iter()
        .filter(|event| event.field("statement").is_some());
    (starts, statements.count())
}

#[tokio::test]
async fn the_hooks_of_forty_steps_start_with_the_statements_of_one_step() {
    let h = harness().await;
    let task = step_hook_target(&h, &task_target("t.hook", None)).await;
    let workflow = step_hook_target(&h, &workflow_target("wf.hooked")).await;
    let list = EndHookList::new(vec![task, workflow]).expect("a list");
    let mut statements = Vec::new();
    for steps in [1, 40] {
        let run = h.start_graph("wf.plain", 1, b"{}").await;
        let (_starts, sent) = start_for_steps(&h, run, steps, &list).await;
        statements.push(sent);
        let expected = usize::try_from(steps).expect("a count");
        assert_eq!(hook_task_runs(&h, run).await.len(), expected);
        assert_eq!(hook_workflow_runs(&h, run).await.len(), expected);
    }
    assert_eq!(statements[0], statements[1]);
    h.teardown().await;
}

/// The one place of `t.paced` can be taken again one hour after it was taken. The
/// hook of a later end gets that time for its entry, and its deadline of five minutes
/// comes before. The end is written, and the hook run passes its deadline while it
/// waits, as a send does.
#[tokio::test]
async fn an_end_is_written_when_the_deadline_of_its_hook_comes_before_the_place_of_the_hook() {
    let paced_limit = RunLimitDeclaration {
        place_reuse: Some(
            perennial_core_model::core::declarations::PlaceReuse::from_take(Duration::from_secs(
                3_600,
            )),
        ),
        ..limit("hooks.paced", RunLimitWhenFull::Wait)
    };
    let binding = RunLimitBinding {
        limit_name: "hooks.paced".to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    let config = harness_config()
        .with_run_limit(paced_limit)
        .with_task("t.paced", Some(binding));
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder("wf.plain", 1, |_| {
        Ok(one_task_graph(GraphTaskNodeSpec::new("t.a")))
    });
    let five_minutes = Some(Duration::from_secs(300));
    let paced = step_hook_target(&h, &task_target("t.paced", five_minutes)).await;
    let list = EndHookList::new(vec![paced]).expect("a list");
    let first = h.start_graph("wf.plain", 1, b"{}").await;
    let _first_starts = start_for_steps(&h, first, 1, &list).await;
    let holder = h
        .claim_and_begin_one_task()
        .await
        .expect("the hook run of the first end");
    h.finish_running_attempt(&holder, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
    let second = h.start_graph("wf.plain", 1, b"{}").await;

    let (starts, _statements) = start_for_steps(&h, second, 1, &list).await;

    assert!(matches!(starts[0].as_slice(), [HookStart::Started { .. }]));
    let client = crate::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT t.due_at < t.deadline, q.due_at > t.deadline \
             FROM perennial.perennial_task_runs t \
             JOIN perennial.perennial_attempt_queue q ON q.task_run_id = t.id \
             WHERE t.workflow_run_id = $1 AND t.origin = 5",
            &[&second],
        )
        .await
        .expect("the hook run of the second end");
    assert_eq!(
        (row.get::<_, bool>(0), row.get::<_, bool>(1)),
        (true, true),
        "the run is due at its end, and its place comes after its deadline"
    );
    h.teardown().await;
}

/// The limit of `t.refused` has one place and refuses when it is full.
#[tokio::test]
async fn the_hook_of_the_first_ended_step_takes_the_place_and_the_other_steps_get_their_event() {
    let h = harness().await;
    let refused = step_hook_target(&h, &task_target("t.refused", None)).await;
    let list = EndHookList::new(vec![refused]).expect("a list");
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let (starts, _statements) = start_for_steps(&h, run, 3, &list).await;
    let started: Vec<bool> = starts
        .iter()
        .map(|of_step| matches!(of_step.as_slice(), [HookStart::Started { .. }]))
        .collect();
    assert_eq!(started, vec![true, false, false], "{starts:?}");
    let limit_full = HookNotStartedCause::RunLimitFull.to_db_code();
    assert_eq!(
        not_started_events(&h, run).await,
        vec![(Some(2), limit_full, 1), (Some(3), limit_full, 1)]
    );
    h.teardown().await;
}

/// A task with an end hook, and a signal wait whose time is over. The end rule needs
/// both.
fn a_hooked_task_and_a_wait_that_is_over() -> GraphBlueprint {
    let mut task = GraphTaskNodeSpec::new("t.a");
    task.end_hooks.push(task_target("t.hook", None));
    let long_ago = DateTime::from_timestamp_micros(0).expect("a time");
    let wait = GraphSignalWaitNodeSpec {
        signal_name: "ping".to_owned(),
        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
        match_key: crate::workflow_engine::signals::WaitMatchKey::NotGiven,
        until: GraphTimerTarget::Until(long_ago),
        publish_as: None,
    };
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "task", task, vec![]),
            GraphNodeSpec::signal_wait(2, "wait", wait, vec![]),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
    }
}

/// The first wake-up starts the task, and the wait fails at its start. The end rule
/// can hold no more, so the same transaction cancels the task run.
#[tokio::test]
async fn a_step_that_starts_and_is_cancelled_in_one_transaction_starts_its_hook() {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        Ok(a_hooked_task_and_a_wait_that_is_over())
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _only_wake_up = h.pump_one_wake_up(None).await;
    let hooks = hook_task_runs(&h, run).await;
    let origins_and_steps: Vec<(i16, Option<i32>)> =
        hooks.iter().map(|hook| (hook.0, hook.1)).collect();
    assert_eq!(origins_and_steps, vec![(5, Some(1))]);
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Failed
    );
    h.teardown().await;
}
