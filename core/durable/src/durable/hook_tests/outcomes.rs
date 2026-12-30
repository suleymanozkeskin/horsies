//! Live tests of the read of what each run hook did.

use crate::durable_test_support::graph_harness::{GraphTestHarness, WorkflowSpecConfig};
use crate::durable_test_support::hooks::{
    at, harness_config, one_task_graph, read, task_target, workflow_target,
};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_model::events::feed_codes::HookNotStartedCause;
use perennial_core_store::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use perennial_core_store::workflow_engine::graph_runtime::GraphTaskNodeSpec;
use perennial_core_store::workflow_engine::hooks::model::HookRun;
use perennial_core_store::workflow_engine::hooks::outcomes::{
    read_run_hook_outcomes_in, HookTargetName, RunHook, RunHookOutcome,
};
use perennial_core_store::workflow_engine::hooks::read::{EndHooksRead, EndHooksSubject};
use perennial_core_store::workflow_engine::signals::target_run::workflow_run_leaves_in;
use uuid::Uuid;

static CHECKOUT: TypedStatement =
    TypedStatement::new("hook_outcomes_tests_checkout", "SELECT 1", &[]);

/// `wf.both` has a task hook and a workflow hook. `wf.refused` has two hooks
/// on a task whose limit has one place and refuses the second run.
async fn fixture() -> GraphTestHarness {
    let config = harness_config()
        .with_workflow(
            WorkflowSpecConfig::graph("wf.both")
                .with_run_hook(task_target("t.hook", None))
                .with_run_hook(workflow_target("wf.hooked")),
        )
        .with_workflow(
            WorkflowSpecConfig::graph("wf.refused")
                .with_run_hook(task_target("t.refused", None))
                .with_run_hook(task_target("t.refused", None)),
        );
    let mut h = GraphTestHarness::new(config).await;
    for name in ["wf.both", "wf.refused", "wf.plain", "wf.hooked"] {
        h.register_builder(name, 1, |_| {
            Ok(one_task_graph(GraphTaskNodeSpec::new("t.a")))
        });
    }
    h
}

async fn outcomes(h: &GraphTestHarness, run: Uuid) -> Vec<RunHook> {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .expect("a transaction");
    let location = at(h, run);
    let leaves = workflow_run_leaves_in(&mut tx, StatementLog::Off, location, deadline)
        .await
        .expect("the leaves read")
        .expect("the run has its leaves");
    let hooks =
        read_run_hook_outcomes_in(&mut tx, StatementLog::Off, &leaves, location, deadline).await;
    roll_back(tx, deadline).await.expect("the rollback");
    hooks.expect("the hooks read")
}

fn targets(hooks: &[RunHook]) -> Vec<(i16, HookTargetName)> {
    hooks
        .iter()
        .map(|hook| (hook.index.get(), hook.target.clone()))
        .collect()
}

fn results(hooks: &[RunHook]) -> Vec<RunHookOutcome> {
    hooks.iter().map(|hook| hook.outcome).collect()
}

#[tokio::test]
async fn a_run_hook_starts_at_the_end_and_then_names_the_run_that_it_started() {
    let h = fixture().await;
    let run = h.start_graph("wf.both", 1, b"{}").await;

    let before = outcomes(&h, run).await;
    let _report = h.drive_until_quiescent(None, 40).await;
    let after = outcomes(&h, run).await;

    assert_eq!(
        targets(&before),
        vec![
            (
                1,
                HookTargetName::Task {
                    name: "t.hook".to_owned()
                }
            ),
            (
                2,
                HookTargetName::WorkflowVersion {
                    name: "wf.hooked".to_owned(),
                    version: 1
                }
            ),
        ]
    );
    assert_eq!(results(&before), [RunHookOutcome::StartsAtTheEnd; 2]);
    assert_eq!(targets(&after), targets(&before));
    let EndHooksRead::Started(started) = read(&h, run, EndHooksSubject::Run).await else {
        panic!("the run {run} ended");
    };
    assert!(
        matches!(started.as_slice(), [HookRun::Task(_), HookRun::Workflow(_)]),
        "{started:?}"
    );
    assert_eq!(
        results(&after),
        started
            .into_iter()
            .map(RunHookOutcome::Started)
            .collect::<Vec<_>>()
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_hook_that_a_full_limit_refused_names_its_cause() {
    let h = fixture().await;
    let run = h.start_graph("wf.refused", 1, b"{}").await;
    let _report = h.drive_until_quiescent(None, 40).await;

    let hooks = outcomes(&h, run).await;

    assert!(
        matches!(
            results(&hooks).as_slice(),
            [
                RunHookOutcome::Started(HookRun::Task(_)),
                RunHookOutcome::NotStarted(HookNotStartedCause::RunLimitFull),
            ]
        ),
        "{hooks:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_hook_with_neither_a_run_nor_an_event_is_not_recorded() {
    let h = fixture().await;
    let run = h.start_graph("wf.refused", 1, b"{}").await;
    let _report = h.drive_until_quiescent(None, 40).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let deleted = client
        .execute(
            "DELETE FROM perennial.perennial_workflow_run_events \
             WHERE workflow_run_id = $1 AND kind = 10",
            &[&run],
        )
        .await
        .expect("delete the event of the refused hook");
    assert_eq!(deleted, 1);

    let hooks = outcomes(&h, run).await;

    assert_eq!(
        hooks.last().map(|hook| hook.outcome),
        Some(RunHookOutcome::NotRecorded),
        "{hooks:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_whose_version_declares_no_hook_has_none() {
    let h = fixture().await;
    let run = h.start_graph("wf.plain", 1, b"{}").await;

    assert_eq!(outcomes(&h, run).await, Vec::new());
    h.teardown().await;
}
