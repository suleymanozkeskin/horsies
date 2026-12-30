//! Live PostgreSQL tests of the commands that a parent run sends to its open
//! child runs, in the graph form and in the durable form: a pause, a resume, a
//! cancel and a `stop_steps`. A command reaches the child when the wake-up of
//! the parent dies before it sent it, when the child is quarantined, when the
//! child waits for a place of its run limit, and when it waits for a worker of
//! another version.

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

use serde_json::Value;
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::{WorkflowStepState, WorkflowStepsReadOutcome};
use crate::durable::graph_steps::execute_graph_wake_up;
use crate::durable::wake_up::{
    record_wake_up_crash_or_quarantine, BeginWakeUpOutcome, WakeUpCrashRecordRequest,
    WakeUpFailureKind,
};
use crate::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext,
    DurableRunOptions, DurableSleepRequest,
};
use crate::history::enqueue::DeclaredRunLimitBinding;
use crate::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphBlueprint, GraphBuildContext, GraphBuildUserError, GraphChildNodeSpec,
    GraphEdge, GraphEndRule, GraphNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::lifecycle::{CommandAnswer, WorkflowRunCommandAction};
use crate::workflow_engine::port_tests::gated_wake_ups::{
    dies_after_commit, overtaken_after_commit, recover_lost_wake_up,
};
use crate::workflow_engine::port_tests::run_end_support::{durable_spec, try_begin_wake_up_of};
use crate::workflow_engine::port_tests::run_state_notices::{
    send_parent_command, PARENT_PAUSE_COMMAND, PARENT_RESUME_COMMAND,
};
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::workflow_engine::quarantine::{CodePlace, QuarantineDetail};
use crate::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use crate::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowItemOutcome,
};
use crate::workflow_engine::unbegun_wake_up::{BegunWakeUp, StepsRecorded, WakeUpReleaseOutcome};
use perennial_core_model::catalog::{
    EndingTaskPolicy, SeatEndCode, WorkflowEventKind, WorkflowRunState, WorkflowStateChangeCause,
};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WaitTarget,
};

/// The most wake-ups of one workflow that one step of a test runs.
const TURN_BOUND: usize = 64;

/// The wake-up crash limit of these tests.
const CRASH_LIMIT: i16 = 3;

/// The run limit of one place whose runs wait in line.
const ONE_PLACE: &str = "lim.one_place";

const AN_HOUR: Duration = Duration::from_secs(3_600);

const CANCEL: WorkflowRunCommandAction = WorkflowRunCommandAction::Cancel {
    running_steps: EndingTaskPolicy::IncludeRunning,
};

// ---------------------------------------------------------------------------
// The families
// ---------------------------------------------------------------------------

type DurableBody = for<'a> fn(&'a mut DurableContext) -> DurableBodyFuture<'a>;

/// The code of the runs of one workflow.
#[derive(Clone, Copy)]
enum Code {
    /// A graph: the harness holds its builder.
    Graph,
    Durable(DurableBody),
}

/// One workflow with its code.
#[derive(Clone, Copy)]
struct Program {
    workflow: &'static str,
    code: Code,
}

/// A parent workflow and the workflow of its child runs.
#[derive(Clone, Copy)]
struct Family {
    parent: Program,
    parent_input: &'static [u8],
    child: Program,
}

const fn graphs(parent_input: &'static [u8], child: &'static str) -> Family {
    Family {
        parent: Program {
            workflow: "wf.main",
            code: Code::Graph,
        },
        parent_input,
        child: Program {
            workflow: child,
            code: Code::Graph,
        },
    }
}

const fn durables(parent: DurableBody, child: &'static str, child_body: DurableBody) -> Family {
    Family {
        parent: Program {
            workflow: "dur.parent",
            code: Code::Durable(parent),
        },
        parent_input: b"{}",
        child: Program {
            workflow: child,
            code: Code::Durable(child_body),
        },
    }
}

/// A parent whose one child sleeps for an hour.
const GRAPHS: Family = graphs(br#"{"child":"wf.child","count":1}"#, "wf.child");
const DURABLES: Family = durables(awaits_its_child, "dur.child", sleeps_an_hour);

/// A parent whose one child is quarantined at its first wake-up.
const GRAPHS_WITH_A_QUARANTINED_CHILD: Family = graphs(
    br#"{"child":"wf.raising_child","count":1}"#,
    "wf.raising_child",
);
const DURABLES_WITH_A_QUARANTINED_CHILD: Family = durables(awaits_its_child, "dur.child", raises);

/// A parent whose one child takes a place of [`ONE_PLACE`].
const GRAPHS_WITH_A_LIMITED_CHILD: Family = graphs(
    br#"{"child":"wf.limited_child","count":1}"#,
    "wf.limited_child",
);
const DURABLES_WITH_A_LIMITED_CHILD: Family = durables(
    awaits_its_limited_child,
    "dur.limited_child",
    sleeps_an_hour,
);

impl Program {
    /// Runs the begun wake-up `begun` of a run of the workflow.
    async fn run(self, h: &GraphTestHarness, begun: &BegunWakeUp) -> Result<(), BrokerError> {
        // Boxed: the future of a wake-up is large, and a debug build keeps a stack slot
        // for it in this frame.
        match self.code {
            Code::Graph => {
                let _outcome = Box::pin(execute_graph_wake_up(
                    &h.pool,
                    StatementLog::Off,
                    None,
                    begun,
                    &h.builders,
                    h.wake_up_options.clone(),
                    None,
                ))
                .await?;
            }
            Code::Durable(body) => {
                let options = DurableRunOptions::for_test_url(h.db.url());
                let _report = Box::pin(run_durable_wake_up(
                    Arc::clone(&h.pool),
                    StatementLog::Off,
                    begun,
                    &options,
                    body,
                ))
                .await?;
            }
        }
        Ok(())
    }

    /// Runs the due wake-ups of the workflow until none is due.
    async fn run_due(self, h: &GraphTestHarness) {
        for _turn in 0..TURN_BOUND {
            let Some(begun) = try_begin_wake_up_of(h, self.workflow).await else {
                return;
            };
            self.run(h, &begun).await.expect("the wake-up");
        }
        panic!(
            "more than {TURN_BOUND} wake-ups of {} are due",
            self.workflow
        );
    }

    async fn begin(self, h: &GraphTestHarness) -> BegunWakeUp {
        h.begin_next_wake_up_of(self.workflow).await
    }
}

impl Family {
    /// Starts a parent, and runs the first wake-ups of the parent and of its
    /// child. Gives the parent run and the child run.
    async fn start(self, h: &GraphTestHarness) -> (Uuid, Uuid) {
        let parent = h
            .start_graph(self.parent.workflow, 1, self.parent_input)
            .await;
        self.parent.run_due(h).await;
        let children = children_of(h, parent).await;
        assert_eq!(children.len(), 1, "the parent started one child");
        self.child.run_due(h).await;
        (parent, children[0])
    }

    /// Runs the wake-ups that the end of a cancelled parent takes: the parent
    /// tells its child, the child ends, the parent ends.
    async fn run_to_the_end(self, h: &GraphTestHarness) {
        self.parent.run_due(h).await;
        self.child.run_due(h).await;
        self.parent.run_due(h).await;
    }
}

fn sleeps_an_hour(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.sleep(DurableSleepRequest::after(AN_HOUR)).await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

fn raises(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { Err(raised()) })
}

fn raised() -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::code_raised(
        CodePlace::DurableFunctionBody,
        "the body raised",
    ))
}

fn awaits_its_child(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(awaits_a_child(ctx, "dur.child"))
}

fn awaits_its_limited_child(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(awaits_a_child(ctx, "dur.limited_child"))
}

async fn awaits_a_child(
    ctx: &mut DurableContext,
    workflow: &'static str,
) -> Result<DurableBodyResult, DurableBodyError> {
    let child = ctx
        .start_child(DurableChildRequest::new(workflow, b"{}".to_vec()))
        .await?;
    ctx.await_step(child)?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// The graph of a parent, from its input: `count` nodes that run the workflow
/// `child`. With `keep` they keep running when the parent ends.
fn graph_of_children(ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    let input: Value = serde_json::from_slice(ctx.plain_input.as_deref().unwrap_or_default())
        .map_err(|error| GraphBuildUserError::new(format!("the input of a parent: {error}")))?;
    let child = input["child"].as_str().unwrap_or("wf.child");
    let count = i32::try_from(input["count"].as_i64().unwrap_or(1)).unwrap_or(1);
    let when_parent_ends = match input["keep"].as_bool() {
        Some(true) => ChildAtParentEnd::KeepRunning,
        Some(false) | None => ChildAtParentEnd::Cancel,
    };
    let nodes = (1..=count)
        .map(|step_seq| {
            let spec = GraphChildNodeSpec {
                when_parent_ends,
                ..GraphChildNodeSpec::new(child)
            };
            GraphNodeSpec::child(step_seq, format!("child_{step_seq}"), spec, vec![])
        })
        .collect();
    let every_child = (1..=count).map(GraphEdge::ended).collect();
    Ok(GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, every_child),
    })
}

fn graph_of_a_long_sleep(_: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    Ok(GraphBlueprint {
        nodes: vec![GraphNodeSpec::sleep(
            1,
            "nap",
            GraphTimerTarget::after_duration(AN_HOUR),
            vec![],
        )],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
    })
}

fn one_place() -> RunLimitBinding {
    RunLimitBinding {
        limit_name: ONE_PLACE.to_owned(),
        scope: RunLimitScope::WholeLimit,
    }
}

async fn harness() -> GraphTestHarness {
    let children = ["dur.child", "dur.limited_child"];
    let cfg = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: ONE_PLACE.to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_workflow(WorkflowSpecConfig::graph("wf.raising_child"))
        .with_workflow(WorkflowSpecConfig::graph("wf.limited_child").with_run_limit(one_place()))
        .with_workflow(
            durable_spec("dur.parent").with_step_definitions(
                children
                    .iter()
                    .map(|name| WaitTarget::Workflow((*name).to_owned()))
                    .collect(),
            ),
        )
        .with_workflow(durable_spec("dur.child").with_step_definitions(vec![]))
        .with_workflow(WorkflowSpecConfig {
            version: 2,
            ..durable_spec("dur.child").with_step_definitions(vec![])
        })
        .with_workflow(
            durable_spec("dur.limited_child")
                .with_run_limit(one_place())
                .with_step_definitions(vec![]),
        );
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder("wf.main", 1, graph_of_children);
    h.register_builder("wf.child", 1, graph_of_a_long_sleep);
    h.register_builder("wf.limited_child", 1, graph_of_a_long_sleep);
    h.register_builder("wf.raising_child", 1, |_| {
        Err(GraphBuildUserError::new("the builder raised"))
    });
    h
}

// ---------------------------------------------------------------------------
// What the database holds
// ---------------------------------------------------------------------------

async fn state_of(h: &GraphTestHarness, run: Uuid) -> WorkflowRunState {
    h.read_run(run, None).await.run.state
}

async fn children_of(h: &GraphTestHarness, parent: Uuid) -> Vec<Uuid> {
    h.db.client()
        .query(
            "SELECT id FROM perennial.perennial_workflow_runs \
             WHERE parent_workflow_run_id = $1 ORDER BY id",
            &[&parent],
        )
        .await
        .expect("read the children of a run")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// How many items of `command` wait in the inbox of each run of `runs`.
async fn waiting_commands(h: &GraphTestHarness, runs: &[Uuid], command: i16) -> Vec<i64> {
    let runs = runs.to_vec();
    h.db.client()
        .query(
            "SELECT count(i.seq) FROM unnest($1::uuid[]) AS u(run_id) \
             LEFT JOIN perennial.perennial_workflow_run_inbox i \
               ON i.workflow_run_id = u.run_id AND i.kind = 4 AND i.command = $2 \
             GROUP BY u.run_id ORDER BY u.run_id",
            &[&runs, &command],
        )
        .await
        .expect("count the commands in the inboxes")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// One count that `sql` reads for `run`.
async fn count_of(h: &GraphTestHarness, sql: &str, run: Uuid) -> i64 {
    h.db.client()
        .query_one(sql, &[&run])
        .await
        .expect("count the rows of a run")
        .get(0)
}

/// The items in the inbox of `run`.
async fn inbox_size(h: &GraphTestHarness, run: Uuid) -> i64 {
    let items =
        "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1";
    count_of(h, items, run).await
}

async fn set_crash_count_to_the_limit(h: &GraphTestHarness, run: Uuid) {
    let changed =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_runs \
                 SET wake_up_crash_count = $2, wake_up_placement = 2 WHERE id = $1",
                &[&run, &CRASH_LIMIT],
            )
            .await
            .expect("set the crash count of a run");
    assert_eq!(changed, 1);
}

/// The holders and the waiters of [`ONE_PLACE`].
async fn holders_and_waiters(h: &GraphTestHarness) -> (i32, i32) {
    let row =
        h.db.client()
            .query_one(
                "SELECT coalesce(sum(k.holders), 0)::int4, coalesce(sum(k.waiters), 0)::int4 \
                 FROM perennial.perennial_run_limit_keys k \
                 JOIN perennial.perennial_run_limits l ON l.run_limit_id = k.run_limit_id \
                 WHERE l.name = $1",
                &[&ONE_PLACE],
            )
            .await
            .expect("read the counts of the run limit");
    (row.get(0), row.get(1))
}

// ---------------------------------------------------------------------------
// A wake-up that dies before it sent its commands
// ---------------------------------------------------------------------------

/// Who pauses and resumes the parent of a family.
#[derive(Clone, Copy)]
enum PausedBy {
    Operator,
    /// The parent's own parent: the run applies the command in its wake-up.
    ItsParent,
}

/// Pauses and resumes the parent of `family`. Each time, the wake-up of the
/// parent dies between its commit and the first command to its child, and the
/// next wake-up must send the command.
async fn a_lost_wake_up_loses_no_pause_and_no_resume(family: Family, paused_by: PausedBy) {
    let h = harness().await;
    let (parent, child) = family.start(&h).await;
    for (action, command, reached) in [
        (
            WorkflowRunCommandAction::Pause,
            PARENT_PAUSE_COMMAND,
            WorkflowRunState::Paused,
        ),
        (
            WorkflowRunCommandAction::Resume,
            PARENT_RESUME_COMMAND,
            WorkflowRunState::Active,
        ),
    ] {
        match paused_by {
            PausedBy::Operator => h.command_applies(parent, action).await,
            PausedBy::ItsParent => send_parent_command(&h, parent, command).await,
        }
        let lost = family.parent.begin(&h).await;
        dies_after_commit(1, family.parent.run(&h, &lost)).await;
        assert_eq!(state_of(&h, parent).await, reached, "{action:?}: applied");

        recover_lost_wake_up(&h, &lost).await;
        family.parent.run_due(&h).await;
        family.child.run_due(&h).await;
        assert_eq!(
            state_of(&h, child).await,
            reached,
            "{action:?} of the parent reaches its child"
        );
    }
    assert_eq!(
        inbox_size(&h, parent).await,
        0,
        "the deliveries took the items out of the inbox"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_pause_and_a_resume_of_a_graph_that_died_before_it_told_its_child_reach_the_child() {
    a_lost_wake_up_loses_no_pause_and_no_resume(GRAPHS, PausedBy::Operator).await;
}

#[tokio::test]
async fn a_pause_and_a_resume_of_a_durable_run_that_died_before_it_told_its_child_reach_the_child()
{
    a_lost_wake_up_loses_no_pause_and_no_resume(DURABLES, PausedBy::Operator).await;
}

#[tokio::test]
async fn a_graph_that_died_after_it_applied_its_parents_pause_or_resume_passes_it_on() {
    a_lost_wake_up_loses_no_pause_and_no_resume(GRAPHS, PausedBy::ItsParent).await;
}

#[tokio::test]
async fn a_durable_run_that_died_after_it_applied_its_parents_pause_or_resume_passes_it_on() {
    a_lost_wake_up_loses_no_pause_and_no_resume(DURABLES, PausedBy::ItsParent).await;
}

fn stops_its_child(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let child = ctx
            .start_child(DurableChildRequest::new("dur.child", b"{}".to_vec()))
            .await?;
        ctx.stop_steps(&[child]).await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// The commits of the first wake-up of [`stops_its_child`] up to its
/// `stop_steps`: the inbox, the start of the child, and the stop.
const COMMITS_UP_TO_THE_STOP: usize = 3;

#[tokio::test]
async fn a_stopped_child_ends_when_its_parent_died_before_it_told_the_child() {
    let h = harness().await;
    let family = durables(stops_its_child, "dur.child", sleeps_an_hour);
    let parent = h.start_graph(family.parent.workflow, 1, b"{}").await;
    let lost = family.parent.begin(&h).await;
    dies_after_commit(COMMITS_UP_TO_THE_STOP, family.parent.run(&h, &lost)).await;
    let children = children_of(&h, parent).await;
    assert_eq!(children.len(), 1, "the start of the child is recorded");
    let open_stops = "SELECT count(*) FROM perennial.perennial_workflow_run_open_waits \
                      WHERE workflow_run_id = $1 AND kind = 15";
    assert_eq!(count_of(&h, open_stops, parent).await, 1, "and its stop");

    recover_lost_wake_up(&h, &lost).await;
    family.run_to_the_end(&h).await;
    assert_eq!(
        state_of(&h, children[0]).await,
        WorkflowRunState::Cancelled,
        "the stop reaches the child"
    );
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Completed);
    h.teardown().await;
}

/// A wake-up that lost its claim between its commit and its delivery delivers
/// late: the next wake-up passed the pause on, and the parent runs again.
#[tokio::test]
async fn a_late_delivery_of_a_lost_wake_up_pauses_no_child_of_a_resumed_parent() {
    let h = harness().await;
    let (parent, child) = GRAPHS.start(&h).await;
    h.command_applies(parent, WorkflowRunCommandAction::Pause)
        .await;
    let lost = GRAPHS.parent.begin(&h).await;
    let answer = overtaken_after_commit(1, GRAPHS.parent.run(&h, &lost), async {
        recover_lost_wake_up(&h, &lost).await;
        GRAPHS.parent.run_due(&h).await;
        h.command_applies(parent, WorkflowRunCommandAction::Resume)
            .await;
        GRAPHS.parent.run_due(&h).await;
    })
    .await;
    assert!(answer.is_ok(), "the late wake-up: {answer:?}");

    GRAPHS.child.run_due(&h).await;
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Active);
    assert_eq!(
        state_of(&h, child).await,
        WorkflowRunState::Active,
        "a late pause stops no child of a parent that runs"
    );
    h.teardown().await;
}

/// More children than one delivery transaction serves.
const MANY_CHILDREN: usize = 40;

/// The delivery to many children takes several transactions. One that dies
/// between two of them is repeated for every child.
#[tokio::test]
async fn a_pause_that_died_between_two_deliveries_reaches_every_child() {
    let h = harness().await;
    let family = graphs(br#"{"child":"wf.child","count":40}"#, "wf.child");
    let parent = h
        .start_graph(family.parent.workflow, 1, family.parent_input)
        .await;
    family.parent.run_due(&h).await;
    let children = children_of(&h, parent).await;
    assert_eq!(children.len(), MANY_CHILDREN);

    h.command_applies(parent, WorkflowRunCommandAction::Pause)
        .await;
    let lost = family.parent.begin(&h).await;
    dies_after_commit(2, family.parent.run(&h, &lost)).await;
    recover_lost_wake_up(&h, &lost).await;
    family.parent.run_due(&h).await;

    let pauses = waiting_commands(&h, &children, PARENT_PAUSE_COMMAND).await;
    assert_eq!(pauses.len(), MANY_CHILDREN);
    assert!(
        pauses.iter().all(|&waiting| waiting >= 1),
        "each child has the pause: {pauses:?}"
    );
    assert_eq!(
        inbox_size(&h, parent).await,
        0,
        "the last delivery took the item out of the inbox"
    );
    h.teardown().await;
}

/// The parent wakes up each time that a child ends. It tells the children that
/// are still open nothing new.
#[tokio::test]
async fn an_ending_parent_sends_each_child_one_cancel() {
    let h = harness().await;
    let family = graphs(br#"{"child":"wf.child","count":3}"#, "wf.child");
    let parent = h
        .start_graph(family.parent.workflow, 1, family.parent_input)
        .await;
    family.parent.run_due(&h).await;
    family.child.run_due(&h).await;
    h.command_applies(parent, CANCEL).await;
    family.parent.run_due(&h).await;

    let first = family.child.begin(&h).await;
    family.child.run(&h, &first).await.expect("the first child");
    assert_eq!(
        state_of(&h, first.workflow_run_id).await,
        WorkflowRunState::Cancelled
    );
    family.parent.run_due(&h).await;
    let open: Vec<Uuid> = children_of(&h, parent)
        .await
        .into_iter()
        .filter(|child| *child != first.workflow_run_id)
        .collect();
    assert_eq!(
        waiting_commands(&h, &open, 3).await,
        [1_i64, 1],
        "one cancel waits for each open child"
    );
    family.run_to_the_end(&h).await;
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Cancelled);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The cancel of a quarantined child
// ---------------------------------------------------------------------------

/// Cancels the parent of `family`, whose child is quarantined: both runs end
/// cancelled, the child by its parent's cancel.
async fn a_cancel_ends_a_quarantined_child(family: Family) {
    let h = harness().await;
    let (parent, child) = family.start(&h).await;
    assert_eq!(state_of(&h, child).await, WorkflowRunState::Quarantined);

    h.command_applies(parent, CANCEL).await;
    family.run_to_the_end(&h).await;
    assert_eq!(
        state_of(&h, child).await,
        WorkflowRunState::Cancelled,
        "the cancel of the parent ends its quarantined child"
    );
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Cancelled);
    let by_its_parent = h.read_events(child).await.into_iter().any(|event| {
        event.kind == WorkflowEventKind::StateChange
            && event.code == Some(WorkflowStateChangeCause::EndingByParentCancel.to_db_code())
    });
    assert!(by_its_parent, "the child names the cancel of its parent");
    h.teardown().await;
}

#[tokio::test]
async fn a_cancel_of_a_graph_ends_its_quarantined_child() {
    a_cancel_ends_a_quarantined_child(GRAPHS_WITH_A_QUARANTINED_CHILD).await;
}

#[tokio::test]
async fn a_cancel_of_a_durable_run_ends_its_quarantined_child() {
    a_cancel_ends_a_quarantined_child(DURABLES_WITH_A_QUARANTINED_CHILD).await;
}

/// The crashes that the code of the child caused do not stop its ending.
#[tokio::test]
async fn a_cancel_ends_a_child_that_is_quarantined_at_the_crash_limit() {
    let h = harness().await;
    let parent = h
        .start_graph(GRAPHS.parent.workflow, 1, GRAPHS.parent_input)
        .await;
    GRAPHS.parent.run_due(&h).await;
    let child = children_of(&h, parent).await[0];
    set_crash_count_to_the_limit(&h, child).await;
    let stopped = h.claim_and_begin_wake_up(Some(CRASH_LIMIT)).await;
    assert!(
        matches!(
            stopped,
            Some(BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. })
        ),
        "{stopped:?}"
    );

    h.command_applies(parent, CANCEL).await;
    GRAPHS.parent.run_due(&h).await;
    let begun = match h.claim_and_begin_wake_up(Some(CRASH_LIMIT)).await {
        Some(BeginWakeUpOutcome::Begun(begun)) => begun,
        other => panic!("the cancelled child begins its ending, got {other:?}"),
    };
    assert_eq!(begun.workflow_run_id, child);
    GRAPHS.child.run(&h, &begun).await.expect("the ending");
    GRAPHS.parent.run_due(&h).await;
    assert_eq!(state_of(&h, child).await, WorkflowRunState::Cancelled);
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Cancelled);
    h.teardown().await;
}

/// The cancel arrives while the body of the child runs, and the body raises
/// then: the child does not wait in its quarantine for an operator.
#[tokio::test]
async fn a_cancel_that_waits_in_the_inbox_ends_a_child_whose_code_raises_then() {
    let h = harness().await;
    let parent = h.start_graph(DURABLES.parent.workflow, 1, b"{}").await;
    DURABLES.parent.run_due(&h).await;
    let child = children_of(&h, parent).await[0];
    let begun = DURABLES.child.begin(&h).await;
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let options = DurableRunOptions::for_test_url(h.db.url());
    let child_turn = Box::pin(run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        move |_ctx| {
            Box::pin(async move {
                let _ = started_tx.send(());
                let _ = release_rx.await;
                Err(raised())
            })
        },
    ));
    let (report, ()) = tokio::join!(child_turn, async {
        started_rx.await.expect("the body of the child started");
        h.command_applies(parent, CANCEL).await;
        DURABLES.parent.run_due(&h).await;
        assert_eq!(
            waiting_commands(&h, &[child], 3).await,
            [1_i64],
            "the cancel waits in the inbox of the child"
        );
        release_tx.send(()).expect("release the body");
    });
    let _report = report.expect("the wake-up of the child");

    DURABLES.run_to_the_end(&h).await;
    assert_eq!(
        state_of(&h, child).await,
        WorkflowRunState::Cancelled,
        "the cancel ends the child that its raise quarantined"
    );
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Cancelled);
    h.teardown().await;
}

/// The cancel arrives while a wake-up of the child runs, and that wake-up
/// crashes at the crash limit then.
#[tokio::test]
async fn a_cancel_that_waits_in_the_inbox_ends_a_child_that_crashes_at_the_crash_limit_then() {
    let h = harness().await;
    let parent = h
        .start_graph(GRAPHS.parent.workflow, 1, GRAPHS.parent_input)
        .await;
    GRAPHS.parent.run_due(&h).await;
    let child = children_of(&h, parent).await[0];
    let begun = GRAPHS.child.begin(&h).await;
    h.command_applies(parent, CANCEL).await;
    GRAPHS.parent.run_due(&h).await;
    let crash = WakeUpCrashRecordRequest {
        workflow_run_id: child,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        crash_limit: 1,
        failure: WakeUpFailureKind::BlamedCrash {
            ended_how: SeatEndCode::TimeLimitAloneInOwnCode,
            exit: None,
            steps_recorded: StepsRecorded::Known(0),
            next_due_at: None,
            next_route_id: None,
        },
    };
    let released = record_wake_up_crash_or_quarantine(&h.pool, StatementLog::Off, &crash)
        .await
        .expect("record the crash");
    assert_eq!(released, WakeUpReleaseOutcome::Quarantined);

    GRAPHS.run_to_the_end(&h).await;
    assert_eq!(
        state_of(&h, child).await,
        WorkflowRunState::Cancelled,
        "the cancel ends the child that its crash quarantined"
    );
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Cancelled);
    h.teardown().await;
}

/// A worker with a lower crash limit begins the wake-up of the cancelled child:
/// that wake-up ends the child and runs none of its code.
#[tokio::test]
async fn a_cancelled_child_over_the_crash_limit_begins_the_wake_up_that_ends_it() {
    let h = harness().await;
    let (parent, child) = GRAPHS.start(&h).await;
    set_crash_count_to_the_limit(&h, child).await;
    h.command_applies(parent, CANCEL).await;
    GRAPHS.parent.run_due(&h).await;

    let begun = match h.claim_and_begin_wake_up(Some(CRASH_LIMIT)).await {
        Some(BeginWakeUpOutcome::Begun(begun)) => begun,
        other => panic!("the cancelled child begins its ending, got {other:?}"),
    };
    assert_eq!(begun.workflow_run_id, child);
    GRAPHS.child.run(&h, &begun).await.expect("the ending");
    GRAPHS.parent.run_due(&h).await;
    assert_eq!(state_of(&h, child).await, WorkflowRunState::Cancelled);
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Cancelled);
    h.teardown().await;
}

#[tokio::test]
async fn a_stop_of_a_quarantined_child_ends_it() {
    let h = harness().await;
    let family = durables(stops_its_child, "dur.child", raises);
    let parent = h.start_graph(family.parent.workflow, 1, b"{}").await;
    let begun = family.parent.begin(&h).await;
    // The child is quarantined between its start and the `stop_steps` of the parent.
    let answer = overtaken_after_commit(2, family.parent.run(&h, &begun), async {
        family.child.run_due(&h).await;
    })
    .await;
    assert!(answer.is_ok(), "the wake-up of the parent: {answer:?}");
    let child = children_of(&h, parent).await[0];

    family.run_to_the_end(&h).await;
    assert_eq!(
        state_of(&h, child).await,
        WorkflowRunState::Cancelled,
        "the stop ends the quarantined child"
    );
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Completed);
    h.teardown().await;
}

/// Whether the wake-up entry of `run` is on a route of the run's own version.
async fn waits_for_its_own_version(h: &GraphTestHarness, run: Uuid) -> bool {
    h.db.client()
        .query_one(
            "SELECT r.workflow_version_id = w.workflow_version_id \
             FROM perennial.perennial_workflow_runs w \
             JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = w.id \
             JOIN perennial.perennial_claim_routes r ON r.route_id = q.route_id \
             WHERE w.id = $1",
            &[&run],
        )
        .await
        .expect("read the route of a wake-up entry")
        .get(0)
}

/// A version move waits for a worker of the named version, and none has to
/// exist. The cancel clears the move: a worker of the child's own version ends
/// the child.
#[tokio::test]
async fn a_cancel_ends_a_child_whose_version_move_waits_for_a_worker() {
    let h = harness().await;
    let (parent, child) = DURABLES.start(&h).await;
    // A child starts on the newest version, 2.
    let moved = h
        .command(
            child,
            WorkflowRunCommandAction::MoveToVersion { version: 1 },
        )
        .await;
    assert!(
        matches!(
            moved,
            Ok(CommandAnswer::VersionMoveRecorded { version: 1, .. })
        ),
        "{moved:?}"
    );
    assert!(!waits_for_its_own_version(&h, child).await);

    h.command_applies(parent, CANCEL).await;
    DURABLES.parent.run_due(&h).await;
    assert!(
        waits_for_its_own_version(&h, child).await,
        "a worker of the child's own version ends it"
    );
    DURABLES.run_to_the_end(&h).await;
    assert_eq!(state_of(&h, child).await, WorkflowRunState::Cancelled);
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Cancelled);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The cancel of a child in the wait line of its run limit
// ---------------------------------------------------------------------------

/// Starts a run of `workflow` that holds the one place of [`ONE_PLACE`].
async fn hold_the_place(h: &GraphTestHarness, workflow: &str) -> Uuid {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole(ONE_PLACE));
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    let started = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("start the holder of the place");
    match started.item {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        other @ StartWorkflowItemOutcome::Replayed { .. } => {
            panic!("expected a new run, got {other:?}")
        }
    }
}

/// Cancels the parent of `family`, whose child waits in the wait line of its run
/// limit: the child ends now, and not when another run gives its place back.
async fn a_cancel_ends_a_child_in_the_wait_line(family: Family) {
    let h = harness().await;
    let holder = hold_the_place(&h, family.child.workflow).await;
    let (parent, child) = family.start(&h).await;
    assert_eq!(holders_and_waiters(&h).await, (1, 1), "the child waits");

    h.command_applies(parent, CANCEL).await;
    family.run_to_the_end(&h).await;
    assert_eq!(
        state_of(&h, child).await,
        WorkflowRunState::Cancelled,
        "the cancel of the parent ends the waiting child"
    );
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Cancelled);
    assert_eq!(state_of(&h, holder).await, WorkflowRunState::Active);
    assert_eq!(
        holders_and_waiters(&h).await,
        (1, 0),
        "the other run keeps its place and the line is empty"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_cancel_of_a_graph_ends_its_child_in_the_wait_line_of_a_run_limit() {
    a_cancel_ends_a_child_in_the_wait_line(GRAPHS_WITH_A_LIMITED_CHILD).await;
}

#[tokio::test]
async fn a_cancel_of_a_durable_run_ends_its_child_in_the_wait_line_of_a_run_limit() {
    a_cancel_ends_a_child_in_the_wait_line(DURABLES_WITH_A_LIMITED_CHILD).await;
}

// ---------------------------------------------------------------------------
// The step of a child that ended with its parent
// ---------------------------------------------------------------------------

/// Cancels a parent with one child: the step of the child is cancelled, and the parent
/// has no failed step.
async fn the_step_of_a_child_that_ended_with_its_parent_is_cancelled(family: Family) {
    let h = harness().await;
    let (parent, _child) = family.start(&h).await;
    h.command_applies(parent, CANCEL).await;
    family.run_to_the_end(&h).await;
    let run = h.read_run(parent, None).await.run;
    assert_eq!(run.state, WorkflowRunState::Cancelled);
    let WorkflowStepsReadOutcome::Found(steps) = h.read_steps(parent, None).await else {
        panic!("the parent has the step of its child");
    };
    let states: Vec<WorkflowStepState> = steps.iter().map(|step| step.state).collect();
    assert_eq!(
        (states, run.failed_steps),
        (vec![WorkflowStepState::Cancelled], 0)
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_step_of_a_child_that_ended_with_its_graph_is_cancelled() {
    the_step_of_a_child_that_ended_with_its_parent_is_cancelled(GRAPHS).await;
}

#[tokio::test]
async fn the_step_of_a_child_that_ended_with_its_durable_function_is_cancelled() {
    the_step_of_a_child_that_ended_with_its_parent_is_cancelled(DURABLES).await;
}

// ---------------------------------------------------------------------------
// A child that keeps running
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_ending_graph_records_the_child_that_it_leaves_running() {
    let h = harness().await;
    let family = graphs(br#"{"child":"wf.child","count":1,"keep":true}"#, "wf.child");
    let (parent, child) = family.start(&h).await;
    h.command_applies(parent, CANCEL).await;
    family.parent.run_due(&h).await;
    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Cancelled);
    assert_eq!(state_of(&h, child).await, WorkflowRunState::Active);

    let released: Vec<(Option<i32>, Option<Vec<u8>>)> = h
        .read_events(parent)
        .await
        .into_iter()
        .filter(|event| event.kind == WorkflowEventKind::ChildStepKeptRunning)
        .map(|event| (event.step_seq, event.data))
        .collect();
    assert_eq!(
        released,
        vec![(Some(1), Some(child.as_bytes().to_vec()))],
        "one event names the step and its child"
    );
    h.teardown().await;
}

fn lets_its_child_go_on(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let mut request = DurableChildRequest::new("dur.child", b"{}".to_vec());
        request.when_parent_ends = ChildAtParentEnd::KeepRunning;
        let child = ctx.start_child(request).await?;
        ctx.await_step(child)?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// A parent whose one child sleeps for an hour and goes on after its parent.
const GRAPHS_THAT_LET_GO: Family =
    graphs(br#"{"child":"wf.child","count":1,"keep":true}"#, "wf.child");
const DURABLES_THAT_LET_GO: Family = durables(lets_its_child_go_on, "dur.child", sleeps_an_hour);

/// Who paused the child of a parent that is paused and then cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildPause {
    /// The child applied the pause of its parent.
    ParentPauseApplied,
    /// The pause of the parent waits in the inbox of the child.
    ParentPauseInItsInbox,
    /// An operator paused the child itself, before its parent.
    OperatorPause,
}

/// Pauses the parent of `family` and cancels it. Its child goes on after it: the
/// child runs again when its parent paused it, and stays paused when an
/// operator did.
async fn a_child_that_goes_on_is_held_by_no_pause_of_its_parent(family: Family, pause: ChildPause) {
    let h = harness().await;
    let (parent, child) = family.start(&h).await;
    if pause == ChildPause::OperatorPause {
        h.command_applies(child, WorkflowRunCommandAction::Pause)
            .await;
    }
    h.command_applies(parent, WorkflowRunCommandAction::Pause)
        .await;
    family.parent.run_due(&h).await;
    if pause != ChildPause::ParentPauseInItsInbox {
        family.child.run_due(&h).await;
        assert_eq!(state_of(&h, child).await, WorkflowRunState::Paused);
    }

    h.command_applies(parent, CANCEL).await;
    family.parent.run_due(&h).await;
    family.child.run_due(&h).await;

    assert_eq!(state_of(&h, parent).await, WorkflowRunState::Cancelled);
    let goes_on = match pause {
        ChildPause::ParentPauseApplied | ChildPause::ParentPauseInItsInbox => {
            WorkflowRunState::Active
        }
        ChildPause::OperatorPause => WorkflowRunState::Paused,
    };
    assert_eq!(state_of(&h, child).await, goes_on, "{pause:?}");
    assert_eq!(inbox_size(&h, child).await, 0, "{pause:?}");
    h.teardown().await;
}

const CHILD_PAUSES: [ChildPause; 3] = [
    ChildPause::ParentPauseApplied,
    ChildPause::ParentPauseInItsInbox,
    ChildPause::OperatorPause,
];

#[tokio::test]
async fn a_cancelled_paused_graph_resumes_the_child_that_goes_on() {
    for pause in CHILD_PAUSES {
        a_child_that_goes_on_is_held_by_no_pause_of_its_parent(GRAPHS_THAT_LET_GO, pause).await;
    }
}

#[tokio::test]
async fn a_cancelled_paused_durable_run_resumes_the_child_that_goes_on() {
    for pause in CHILD_PAUSES {
        a_child_that_goes_on_is_held_by_no_pause_of_its_parent(DURABLES_THAT_LET_GO, pause).await;
    }
}

/// Pauses the child of `family`, and then pauses and resumes the parent. The
/// resume of the parent leaves the operator's own pause of the child; the
/// operator's resume ends it.
async fn a_resume_of_the_parent_leaves_the_own_pause_of_its_child(family: Family) {
    let h = harness().await;
    let (parent, child) = family.start(&h).await;
    h.command_applies(child, WorkflowRunCommandAction::Pause)
        .await;
    for (action, reached) in [
        (WorkflowRunCommandAction::Pause, WorkflowRunState::Paused),
        (WorkflowRunCommandAction::Resume, WorkflowRunState::Active),
    ] {
        h.command_applies(parent, action).await;
        family.parent.run_due(&h).await;
        family.child.run_due(&h).await;
        assert_eq!(state_of(&h, parent).await, reached);
        assert_eq!(state_of(&h, child).await, WorkflowRunState::Paused);
    }
    h.command_applies(child, WorkflowRunCommandAction::Resume)
        .await;
    assert_eq!(state_of(&h, child).await, WorkflowRunState::Active);
    h.teardown().await;
}

#[tokio::test]
async fn a_resume_of_a_graph_leaves_the_own_pause_of_its_child() {
    a_resume_of_the_parent_leaves_the_own_pause_of_its_child(GRAPHS).await;
}

#[tokio::test]
async fn a_resume_of_a_durable_run_leaves_the_own_pause_of_its_child() {
    a_resume_of_the_parent_leaves_the_own_pause_of_its_child(DURABLES).await;
}
