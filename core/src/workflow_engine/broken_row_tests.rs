//! Live PostgreSQL tests of the commands, the starts, the app's reads and a graph
//! wake-up that meet a stored row that breaks its contract: each is refused by an
//! error that names the row and what is wrong with it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::caller_transaction::runner::CallerRun;
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::history_reads::{read_task_run_input, TaskReadError};
use crate::broker::workflow_reads::{
    read_workflow_run_input, WorkflowReadError, WorkflowRunLocation,
};
use crate::durable::graph_steps::execute_graph_wake_up;
use crate::history::identity::uuid7::mint_workflow_id;
use crate::operations::caller::test_adapter::TestCallerTransaction;
use crate::test_support::broken_rows::{breach_text, change_one_row, lift_checks};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandError, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use crate::workflow_engine::start_statement::inline::{
    apply_start_inline_in_caller, InlineStartError,
};
use crate::workflow_engine::start_statement::{start_workflow, StartMode};
use crate::workflow_engine::start_statement::{StartLineage, StartWorkflowError};
use perennial_core_model::core::declarations::WorkflowForm;

/// A durable function of two versions.
const MOVABLE: &str = "dur.movable";

async fn harness() -> GraphTestHarness {
    let version = |version: i16| WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        version,
        ..WorkflowSpecConfig::graph(MOVABLE)
    };
    let config = HarnessConfig::default()
        .with_workflow(version(1))
        .with_workflow(version(2));
    GraphTestHarness::new(config).await
}

/// The breach that refuses the command `action` on `run`.
async fn refused_command(
    h: &GraphTestHarness,
    run: Uuid,
    action: WorkflowRunCommandAction,
) -> String {
    match h.command(run, action).await {
        Err(CommandError::Broker(refused)) => breach_text(&refused),
        other => panic!("{action:?} on run {run}: expected a broken row, got {other:?}"),
    }
}

/// Gives the version `version` of [`MOVABLE`] a run limit scope with no run limit,
/// and gives its id.
async fn break_the_run_limit_of(h: &GraphTestHarness, version: i16) -> i32 {
    let version_id = h.ids.workflow_versions[&(MOVABLE.to_owned(), version)];
    change_one_row(
        h.db.client(),
        "UPDATE perennial.perennial_workflow_versions SET run_limit_scope = 1 \
         WHERE workflow_version_id = $1",
        &[&version_id],
    )
    .await;
    version_id
}

#[tokio::test]
async fn a_version_with_half_a_run_limit_refuses_the_move_to_it_and_each_command_on_its_runs() {
    let h = harness().await;
    let run = h.start_graph(MOVABLE, 1, b"{}").await;
    let client = h.db.client();
    lift_checks(
        client,
        "perennial_workflow_versions",
        &["perennial_workflow_versions_run_limit_shape"],
    )
    .await;

    let second = break_the_run_limit_of(&h, 2).await;
    let workflow_id: i32 = client
        .query_one(
            "SELECT workflow_id FROM perennial.perennial_workflow_versions \
             WHERE workflow_version_id = $1",
            &[&second],
        )
        .await
        .expect("the version row")
        .get(0);
    let move_to_the_second = WorkflowRunCommandAction::MoveToVersion { version: 2 };
    assert_eq!(
        refused_command(&h, run, move_to_the_second).await,
        format!(
            "version 2 of workflow {workflow_id} breaks its contract: it has the run limit None \
             with the scope Some(1)"
        )
    );

    let _first = break_the_run_limit_of(&h, 1).await;
    assert_eq!(
        refused_command(&h, run, WorkflowRunCommandAction::Pause).await,
        format!(
            "the version of workflow run {run} breaks its contract: it has the run limit None \
             with the scope Some(1)"
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_quarantined_run_with_no_quarantine_facts_refuses_a_command_with_the_run() {
    let h = harness().await;
    let run = h.start_graph(MOVABLE, 1, b"{}").await;
    let client = h.db.client();
    lift_checks(
        client,
        "perennial_workflow_runs",
        &["perennial_workflow_runs_quarantine_by_state"],
    )
    .await;
    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_runs SET state = 3 WHERE id = $1",
        &[&run],
    )
    .await;

    assert_eq!(
        refused_command(&h, run, WorkflowRunCommandAction::Pause).await,
        format!("workflow run {run} in state Quarantined has no current quarantine")
    );
    h.teardown().await;
}

/// The repeat of a command reads the stored answer of its first call.
#[tokio::test]
async fn a_repeated_command_with_a_broken_stored_answer_is_refused_with_the_command() {
    let h = harness().await;
    let run = h.start_graph(MOVABLE, 1, b"{}").await;
    let command = WorkflowRunCommand {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a test".to_owned(),
        issuer: CommandIssuer::Operator,
        action: WorkflowRunCommandAction::Pause,
    };
    let send = || {
        Box::pin(run_workflow_run_command(
            &h.pool,
            StatementLog::Off,
            None,
            &command,
        ))
    };
    let first = send().await;
    assert!(
        matches!(first, Ok(CommandAnswer::Applied { .. })),
        "{first:?}"
    );
    let client = h.db.client();
    lift_checks(
        client,
        "perennial_operator_commands",
        &["perennial_operator_commands_answer_by_kind"],
    )
    .await;
    change_one_row(
        client,
        "UPDATE perennial.perennial_operator_commands SET answer = 99 WHERE command_id = $1",
        &[&command.command_id],
    )
    .await;

    let repeated = send().await;

    let Err(CommandError::Broker(refused)) = &repeated else {
        panic!("expected a broken row, got {repeated:?}");
    };
    assert_eq!(
        breach_text(refused),
        format!(
            "command {} of kind 1 has the answer 99, outside its CHECK",
            command.command_id
        )
    );
    h.teardown().await;
}

/// Gives the version 1 of `workflow` a run deadline of no known kind. Gives the
/// text that refuses it.
async fn break_the_run_deadline_of(h: &GraphTestHarness, workflow: &str) -> String {
    let version = h.ids.workflow_versions[&(workflow.to_owned(), 1)];
    let client = h.db.client();
    lift_checks(
        client,
        "perennial_workflow_versions",
        &["perennial_workflow_versions_run_deadline_shape"],
    )
    .await;
    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_versions SET run_deadline_kind = 9 \
         WHERE workflow_version_id = $1",
        &[&version],
    )
    .await;
    format!(
        "the run deadline of workflow version {version} does not decode: stored deadline kind 9 \
         with length None µs"
    )
}

/// The start of an app and the start inside a caller's own transaction read the
/// run deadline of the version.
#[tokio::test]
async fn a_version_with_a_broken_run_deadline_refuses_both_forms_of_a_start_with_the_version() {
    let h = harness().await;
    let refusal = break_the_run_deadline_of(&h, "wf.main").await;
    let item = WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
    let prepared =
        prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a start");

    let of_the_app = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await;
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let of_a_caller = apply_start_inline_in_caller(
        &mut CallerRun::new(&mut caller),
        &prepared,
        StartLineage::Caller,
    )
    .await
    .map(|_written| ());
    caller.rollback().await;

    let Err(StartWorkflowError::Broker(refused)) = &of_the_app else {
        panic!("expected a broken row, got {of_the_app:?}");
    };
    assert_eq!(breach_text(refused), refusal);
    let Err(InlineStartError::Start(StartWorkflowError::Broker(refused))) = &of_a_caller else {
        panic!("expected a broken row, got {of_a_caller:?}");
    };
    assert_eq!(breach_text(refused), refusal);
    h.teardown().await;
}

/// The breach that stops the next wake-up of a graph run of `workflow`.
async fn refused_graph_wake_up(h: &GraphTestHarness, workflow: &str) -> String {
    let begun = h.begin_next_wake_up_of(workflow).await;
    let stopped = Box::pin(execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    ))
    .await;
    breach_text(&stopped.expect_err("a broken row stops the wake-up"))
}

/// The wake-up that starts a graph child reads the run deadline of the version of
/// the child.
#[tokio::test]
async fn a_child_version_with_a_broken_run_deadline_stops_the_wake_up_of_its_parent() {
    let mut h = harness().await;
    h.register_builder("wf.main", 1, |_| {
        let child = GraphChildNodeSpec::new("wf.child");
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(1, "child", child, vec![])],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        })
    });
    let refusal = break_the_run_deadline_of(&h, "wf.child").await;
    let _run = h.start_graph("wf.main", 1, b"{}").await;

    assert_eq!(refused_graph_wake_up(&h, "wf.main").await, refusal);
    h.teardown().await;
}

/// The end of a step writes the published value that its node names, and the name
/// has its row.
#[tokio::test]
async fn a_published_value_with_no_name_row_stops_the_wake_up_with_the_step() {
    let publishes = WorkflowSpecConfig::graph("wf.publishes").with_published_value("total");
    let config = HarnessConfig::default().with_workflow(publishes);
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder("wf.publishes", 1, |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.publish_as = Some("total".to_owned());
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "only", node, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = h.start_graph("wf.publishes", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("the step task");
    let done = TaskHandlerOutcome::Completed(b"5".to_vec());
    h.finish_running_attempt(&running, done, None).await;
    let delete = "DELETE FROM perennial.perennial_value_names WHERE name = $1";
    change_one_row(h.db.client(), delete, &[&"total"]).await;

    assert_eq!(
        refused_graph_wake_up(&h, "wf.publishes").await,
        format!(
            "the published value \"total\" of step 1 of workflow run {run} has no row in \
             perennial_value_names"
        )
    );
    h.teardown().await;
}

/// The breach that refuses the read of the input of the workflow run `run`.
async fn refused_run_input(h: &GraphTestHarness, run: Uuid) -> String {
    let class = Some(h.workflow_class_id);
    let read = read_workflow_run_input(&h.pool, StatementLog::Off, run, class, None).await;
    match read {
        Err(WorkflowReadError::Broker(refused)) => breach_text(&refused),
        other => panic!("run {run}: expected a broken row, got {other:?}"),
    }
}

#[tokio::test]
async fn a_run_with_a_broken_origin_refuses_the_read_of_its_input_with_the_run() {
    let h = harness().await;
    let run = h.start_graph(MOVABLE, 1, b"{}").await;
    let client = h.db.client();
    lift_checks(
        client,
        "perennial_workflow_runs",
        &[
            "perennial_workflow_runs_schedule_by_origin",
            "perennial_workflow_runs_fire_by_origin",
            "perennial_workflow_runs_origin_shape",
        ],
    )
    .await;
    let set_origin = "UPDATE perennial.perennial_workflow_runs SET origin = $2 WHERE id = $1";

    let fired_by_a_schedule: i16 = 2;
    change_one_row(client, set_origin, &[&run, &fired_by_a_schedule]).await;
    assert_eq!(
        refused_run_input(&h, run).await,
        format!("the scheduled workflow run {run} has no schedule name")
    );

    let of_no_build: i16 = 99;
    change_one_row(client, set_origin, &[&run, &of_no_build]).await;
    assert_eq!(
        refused_run_input(&h, run).await,
        format!("workflow run {run} has the origin 99, outside its CHECK")
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_task_run_with_a_broken_origin_refuses_the_read_of_its_input_with_the_task_run() {
    let mut h = harness().await;
    h.register_builder("wf.main", 1, |_| {
        let node = GraphNodeSpec::task(1, "only", GraphTaskNodeSpec::new("t.a"), vec![]);
        Ok(GraphBlueprint {
            nodes: vec![node],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let client = h.db.client();
    let task_run: Uuid = client
        .query_one(
            "SELECT id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the run has one task run")
        .get(0);
    lift_checks(
        client,
        "perennial_task_runs",
        &[
            "perennial_task_runs_origin_known",
            "perennial_task_runs_step_by_origin",
            "perennial_task_runs_owner_by_origin",
            "perennial_task_runs_sent_by_shape",
        ],
    )
    .await;
    change_one_row(
        client,
        "UPDATE perennial.perennial_task_runs SET origin = 99 WHERE id = $1",
        &[&task_run],
    )
    .await;

    let read = read_task_run_input(&h.pool, StatementLog::Off, task_run, None, None, None).await;

    let Err(TaskReadError::Broker(refused)) = &read else {
        panic!("task run {task_run}: expected a broken row, got {read:?}");
    };
    assert_eq!(
        breach_text(refused),
        format!("task run {task_run} has the origin 99, outside its CHECK")
    );
    h.teardown().await;
}
