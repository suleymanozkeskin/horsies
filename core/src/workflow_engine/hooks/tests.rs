//! Live PostgreSQL tests of end hooks: run hooks and step hooks, task and
//! workflow targets, the depth bound, run limits at the hook target, repeated
//! ends, the `end_hooks` read and the resolved input.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::model::{
    EndHookList, HookIndex, HookOwnerRun, HookRun, HookStart, HookSubject, HookTargetId,
};
use super::read::{read_end_hooks, EndHooksRead, EndHooksSubject};
use super::reference::EndHookReference;
use super::resolve::{
    resolve_end_hook_input, ResolvedEndHookInput, ResolvedStepOutcome, ResolvedStepState,
};
use super::start::{start_end_hooks_in, HookStartInput};
use super::targets::read_hook_targets_in;
use crate::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use crate::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::{StepSelector, WorkflowRunLocation};
use crate::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::durable::{
    run_durable_wake_up, DatabaseStepConfig, DatabaseStepTarget, DurableBodyError,
    DurableBodyResult, DurableChildRequest, DurableContext, DurableRunOptions, DurableTaskRequest,
    DurableTurnOutcome, InlineStepConfig,
};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::hooks::model::DeclaredEndHooks;
use crate::workflow_engine::hooks::target_ids::{resolve_end_hook_targets, HookTargetCache};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::dropped_leaf::drop_leaf;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartDeadline, WorkflowStartItem,
};
use crate::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowItemOutcome,
};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::catalog::{EndingTaskPolicy, RunEndKind, WorkflowRunState};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::declarations::{EndHookDeadline, WorkflowRunDeadline};
use perennial_core_model::core::declarations::{
    HookTargetSpec, RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::events::feed_codes::HookNotStartedCause;

static TEST_CHECKOUT: TypedStatement = TypedStatement::new("hooks_tests_checkout", "SELECT 1", &[]);

pub(super) type BodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

pub(super) fn task_target(name: &str, deadline: Option<Duration>) -> HookTargetSpec {
    HookTargetSpec::Task {
        task_name: name.to_owned(),
        deadline: deadline.map_or(EndHookDeadline::NoDeadline, EndHookDeadline::AfterEnd),
    }
}

pub(super) fn workflow_target(name: &str) -> HookTargetSpec {
    HookTargetSpec::WorkflowVersion {
        workflow_name: name.to_owned(),
        version: 1,
    }
}

/// The harness of these tests: `wf.with_hooks` (a graph with two run hooks:
/// the task `t.hook` with a one-hour deadline and the workflow `wf.hooked`),
/// `wf.plain` (a graph with no run hook), `dur.main` (a durable function),
/// `dur.with_hooks` (a durable function with the run hook `t.hook`), and the
/// limited tasks `t.refused` (REFUSE, one place), `t.waits` (WAIT, one place)
/// and `t.keyed` (keyed by an input field).
pub(super) async fn harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::new(harness_config()).await;
    for name in ["wf.with_hooks", "wf.plain", "wf.timed"] {
        h.register_builder(name, 1, |_| {
            Ok(one_task_graph(GraphTaskNodeSpec::new("t.a")))
        });
    }
    h
}

/// The definitions of [`harness`].
pub(super) fn harness_config() -> HarnessConfig {
    HarnessConfig::default()
        .with_task("t.hook", None)
        .with_task(
            "t.refused",
            Some(RunLimitBinding {
                limit_name: "hooks.refuse".to_owned(),
                scope: RunLimitScope::WholeLimit,
            }),
        )
        .with_task(
            "t.waits",
            Some(RunLimitBinding {
                limit_name: "hooks.wait".to_owned(),
                scope: RunLimitScope::WholeLimit,
            }),
        )
        .with_task(
            "t.keyed",
            Some(RunLimitBinding {
                limit_name: "hooks.keyed".to_owned(),
                scope: RunLimitScope::InputField,
            }),
        )
        .with_run_limit(RunLimitDeclaration {
            key_field: Some("tenant".to_owned()),
            scope: RunLimitScope::InputField,
            ..limit("hooks.keyed", RunLimitWhenFull::Wait)
        })
        .with_run_limit(limit("hooks.refuse", RunLimitWhenFull::Refuse))
        .with_run_limit(limit("hooks.wait", RunLimitWhenFull::Wait))
        .with_database_step_task("db.write")
        .with_workflow(WorkflowSpecConfig::graph("wf.hooked"))
        .with_workflow(
            WorkflowSpecConfig::graph("wf.timed")
                .with_run_deadline(WorkflowRunDeadline::AfterDue(Duration::from_secs(3600))),
        )
        .with_workflow(WorkflowSpecConfig::graph("wf.plain").with_signal("ping", 2))
        .with_workflow(
            WorkflowSpecConfig::graph("wf.with_hooks")
                .with_run_hook(task_target("t.hook", Some(Duration::from_secs(3600))))
                .with_run_hook(workflow_target("wf.hooked")),
        )
        .with_workflow(WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph("dur.main")
        })
        .with_workflow(WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph("dur.with_hooks").with_run_hook(task_target("t.hook", None))
        })
        .observing_all_definitions()
}

pub(super) fn limit(name: &str, when_full: RunLimitWhenFull) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: 1,
        place_reuse: None,
        when_full,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

pub(super) fn one_task_graph(node: GraphTaskNodeSpec) -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(1, "only", node, vec![])],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

pub(super) fn at(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

/// The registered id of one hook target, through the production path of a
/// step's end hook (registered on first use).
pub(super) async fn step_hook_target(h: &GraphTestHarness, spec: &HookTargetSpec) -> HookTargetId {
    let cache = HookTargetCache::new();
    let deadline = h.pool.caller_work_deadline();
    let declared = resolve_end_hook_targets(
        &h.pool,
        &cache,
        StatementLog::Off,
        std::slice::from_ref(spec),
        deadline,
    )
    .await
    .expect("hook target");
    match declared {
        DeclaredEndHooks::Listed(list) => list.targets()[0],
        DeclaredEndHooks::NoHooks => panic!("one declared hook gave no list"),
    }
}

/// Runs the one-task graph `run` to its end: build, the task, the end.
pub(super) async fn run_one_task_graph(h: &GraphTestHarness) {
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"7".to_vec()), None)
        .await;
    let _ended = h.pump_one_wake_up(None).await.expect("end wake-up");
}

/// The hook task runs of `owner`: (origin, step, index, deadline scope, input).
pub(super) async fn hook_task_runs(
    h: &GraphTestHarness,
    owner: Uuid,
) -> Vec<(i16, Option<i32>, i16, Option<i16>, Vec<u8>)> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query(
            "SELECT origin, step_seq, hook_index, deadline_scope, input FROM perennial.perennial_task_runs \
             WHERE workflow_run_id = $1 AND origin IN (5, 6) ORDER BY step_seq, hook_index",
            &[&owner],
        )
        .await
        .expect("hook task runs")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4)))
        .collect()
}

/// The hook workflow runs of `owner`: (depth, root, step, index).
pub(super) async fn hook_workflow_runs(
    h: &GraphTestHarness,
    owner: Uuid,
) -> Vec<(i16, Uuid, Option<i32>, i16)> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query(
            "SELECT r.depth, r.root_workflow_run_id, r.hook_of_step_seq, r.hook_index \
             FROM perennial.perennial_workflow_runs r JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id \
             WHERE r.hook_of_workflow_run_id = $1 AND r.origin = 6 ORDER BY r.hook_index",
            &[&owner],
        )
        .await
        .expect("hook workflow runs")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

/// The hook task runs and the hook workflow runs of `owner`, each as a pair:
/// all of them, and those with the trace of the owner run and a carrier of that
/// trace under the span of their step, or under the span of the run for a hook
/// of the run end.
pub(super) async fn hook_runs_with_the_trace_of_their_owner(
    h: &GraphTestHarness,
    owner: Uuid,
) -> ((i64, i64), (i64, i64)) {
    let client = crate::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT \
                 (SELECT count(*) FROM perennial.perennial_task_runs t \
                  WHERE t.workflow_run_id = r.id AND t.origin IN (5, 6)), \
                 (SELECT count(*) FROM perennial.perennial_task_runs t \
                  WHERE t.workflow_run_id = r.id AND t.origin IN (5, 6) \
                    AND t.trace_id = r.run_trace_id \
                    AND t.trace_carrier = perennial.perennial_span_carrier(r.run_trace_id, \
                        CASE WHEN t.step_seq IS NOT NULL \
                             THEN perennial.perennial_step_span_id(r.id, t.step_seq) \
                             ELSE r.run_span_id END)), \
                 (SELECT count(*) FROM perennial.perennial_workflow_runs c \
                  WHERE c.hook_of_workflow_run_id = r.id AND c.origin = 6), \
                 (SELECT count(*) FROM perennial.perennial_workflow_runs c \
                  WHERE c.hook_of_workflow_run_id = r.id AND c.origin = 6 \
                    AND c.trace_id = r.run_trace_id AND c.run_trace_id = r.run_trace_id \
                    AND c.trace_carrier = perennial.perennial_span_carrier(r.run_trace_id, \
                        CASE WHEN c.hook_of_step_seq IS NOT NULL \
                             THEN perennial.perennial_step_span_id(r.id, c.hook_of_step_seq) \
                             ELSE r.run_span_id END)) \
             FROM perennial.perennial_workflow_runs r WHERE r.id = $1",
            &[&owner],
        )
        .await
        .expect("the traces of the hook runs");
    ((row.get(0), row.get(1)), (row.get(2), row.get(3)))
}

/// The 'end hook not started' events of `owner`: (step, code, hook index).
pub(super) async fn not_started_events(
    h: &GraphTestHarness,
    owner: Uuid,
) -> Vec<(Option<i32>, i16, i16)> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query(
            "SELECT step_seq, code, (get_byte(data, 0) * 256 + get_byte(data, 1))::smallint \
             FROM perennial.perennial_workflow_run_events WHERE workflow_run_id = $1 AND kind = 10 ORDER BY seq",
            &[&owner],
        )
        .await
        .expect("events")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

pub(super) async fn read(
    h: &GraphTestHarness,
    run: Uuid,
    subject: EndHooksSubject,
) -> EndHooksRead {
    read_end_hooks(&h.pool, StatementLog::Off, at(h, run), &subject)
        .await
        .expect("end hooks read")
}

#[tokio::test]
async fn a_run_end_starts_its_task_hook_and_workflow_hook_with_a_reference_input_and_end_hooks_lists_them(
) {
    let h = harness().await;
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    assert_eq!(
        read(&h, run, EndHooksSubject::Run).await,
        EndHooksRead::SubjectNotEnded
    );
    run_one_task_graph(&h).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );

    let tasks = hook_task_runs(&h, run).await;
    assert_eq!(tasks.len(), 1, "one task hook run: {tasks:?}");
    let (origin, step, index, scope, input) = &tasks[0];
    assert_eq!((*origin, *step, *index, *scope), (6, None, 1, Some(2)));
    let reference = EndHookReference::decode(input).expect("reference input");
    assert_eq!(reference.owner, at(&h, run));
    assert_eq!(reference.subject, HookSubject::RunEnd);

    let workflows = hook_workflow_runs(&h, run).await;
    assert_eq!(workflows, vec![(1, run, None, 2)]);
    assert_eq!(
        hook_runs_with_the_trace_of_their_owner(&h, run).await,
        ((1, 1), (1, 1)),
        "the hook runs of the run end, and those with the trace of the run under its span"
    );

    let EndHooksRead::Started(runs) = read(&h, run, EndHooksSubject::Run).await else {
        panic!("the run ended");
    };
    assert!(matches!(
        runs.as_slice(),
        [HookRun::Task(_), HookRun::Workflow(_)]
    ));

    let resolved = resolve_end_hook_input(&h.pool, StatementLog::Off, reference)
        .await
        .expect("resolve");
    let ResolvedEndHookInput::Run(end) = resolved else {
        panic!("a run end reference resolves to the run end");
    };
    assert_eq!(end.end, RunEndKind::Completed);
    assert_eq!(end.run, at(&h, run));
    let _events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_cancel_that_lets_running_steps_finish_ends_cancelled_after_the_step_and_starts_the_run_hooks(
) {
    let h = harness().await;
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("step task");
    let cancel = EndingTaskPolicy::WaitingOrClaimedOnly;
    h.command_applies(
        run,
        WorkflowRunCommandAction::Cancel {
            running_steps: cancel,
        },
    )
    .await;
    let _ending = h.pump_one_wake_up(None).await.expect("ending wake-up");
    assert!(
        hook_task_runs(&h, run).await.is_empty(),
        "no hook before the end"
    );
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
    let _ended = h.pump_one_wake_up(None).await.expect("end wake-up");
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    assert_eq!(hook_task_runs(&h, run).await.len(), 1);
    assert_eq!(hook_workflow_runs(&h, run).await.len(), 1);
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_step_end_starts_its_step_hooks_once_and_end_hooks_reads_the_step() {
    let mut h = harness().await;
    let hooks = vec![task_target("t.hook", None), workflow_target("wf.hooked")];
    h.register_builder("wf.plain", 1, move |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.end_hooks = hooks.clone();
        Ok(one_task_graph(node))
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let step = EndHooksSubject::Step(StepSelector::BySeq(1));
    assert_eq!(
        read(&h, run, step.clone()).await,
        EndHooksRead::GraphNotBuiltYet
    );
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    assert_eq!(
        read(&h, run, step.clone()).await,
        EndHooksRead::SubjectNotEnded
    );
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"5".to_vec()), None)
        .await;
    let _ended = h.pump_one_wake_up(None).await.expect("step end wake-up");

    let tasks = hook_task_runs(&h, run).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(
        (tasks[0].0, tasks[0].1, tasks[0].2, tasks[0].3),
        (5, Some(1), 1, None)
    );
    assert_eq!(
        hook_workflow_runs(&h, run).await,
        vec![(1, run, Some(1), 2)]
    );
    assert_eq!(
        hook_runs_with_the_trace_of_their_owner(&h, run).await,
        ((1, 1), (1, 1)),
        "the hook runs of the step end, and those with the trace of the run under the span \
         of the step"
    );
    let EndHooksRead::Started(runs) = read(&h, run, step).await else {
        panic!("the step ended");
    };
    assert_eq!(runs.len(), 2);
    let missing = EndHooksSubject::Step(StepSelector::BySeq(9));
    assert_eq!(read(&h, run, missing).await, EndHooksRead::StepNotInGraph);

    let reference = EndHookReference::decode(&tasks[0].4).expect("reference");
    let resolved = resolve_end_hook_input(&h.pool, StatementLog::Off, reference)
        .await
        .expect("resolve");
    let ResolvedEndHookInput::Step(end) = resolved else {
        panic!("a step end reference resolves to the step end");
    };
    assert_eq!(end.step_state, ResolvedStepState::Succeeded);
    assert!(matches!(end.outcome, ResolvedStepOutcome::Succeeded { .. }));
    let _events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    h.teardown().await;
}

pub(super) async fn begin_durable(
    h: &GraphTestHarness,
) -> crate::workflow_engine::unbegun_wake_up::BegunWakeUp {
    let request = ClaimWakeUpsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_wake_up_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let entry = claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim")
        .claimed
        .into_iter()
        .next()
        .expect("a wake-up is due");
    let begin = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    match begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("begin")
    {
        BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => begun,
        other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("no begun wake-up: {other:?}"),
    }
}

/// Gives a body closure the signature that a durable wake-up takes.
pub(super) fn durable_body<F>(body: F) -> F
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    body
}

pub(super) fn hooked_step_body(
    hooks: Vec<HookTargetSpec>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            let mut request = DurableTaskRequest::new("t.a", b"3".to_vec());
            request.end_hooks = hooks;
            let _value = ctx.run_task(request).await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

#[tokio::test]
async fn a_durable_task_step_writes_its_hook_list_and_its_end_in_phase_one_starts_the_hooks() {
    let h = harness().await;
    let hooks = vec![task_target("t.hook", Some(Duration::from_secs(60)))];
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let options = DurableRunOptions::for_test_url(h.db.url());
    let begun = begin_durable(&h).await;
    let _first = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        hooked_step_body(hooks.clone()),
    )
    .await
    .expect("first wake-up");
    assert!(hook_task_runs(&h, run).await.is_empty(), "the step is open");
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"3".to_vec()), None)
        .await;
    let begun = begin_durable(&h).await;
    let _second = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        hooked_step_body(hooks),
    )
    .await
    .expect("second wake-up");
    let tasks = hook_task_runs(&h, run).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(
        (tasks[0].0, tasks[0].1, tasks[0].2, tasks[0].3),
        (5, Some(1), 1, Some(2))
    );
    h.teardown().await;
}

/// Starts the hooks of `list` for `subject` of `owner` in one transaction.
async fn start_once(
    h: &GraphTestHarness,
    owner: &HookOwnerRun,
    subject: HookSubject,
    list: &EndHookList,
) -> Vec<HookStart> {
    try_start_once(h, owner, subject, list)
        .await
        .expect("start")
}

/// As [`start_once`]; a refused start leaves nothing written.
pub(super) async fn try_start_once(
    h: &GraphTestHarness,
    owner: &HookOwnerRun,
    subject: HookSubject,
    list: &EndHookList,
) -> Result<Vec<HookStart>, BrokerError> {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("conn");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("tx");
    let targets = read_hook_targets_in(&mut tx, StatementLog::Off, list.targets(), deadline)
        .await
        .expect("targets");
    let keys = targets.limit_keys(owner.run.workflow_run_id);
    super::steps::lock_limit_key_pairs_in(&mut tx, StatementLog::Off, &keys, deadline)
        .await
        .expect("limit locks");
    let input = HookStartInput {
        owner,
        subject,
        list,
        targets: &targets,
        now: chrono::Utc::now(),
    };
    match start_end_hooks_in(&mut tx, StatementLog::Off, input, deadline).await {
        Ok(report) => {
            tx.commit(deadline).await.expect("commit");
            Ok(report.starts)
        }
        Err(refused) => {
            roll_back(tx, deadline).await.expect("roll back");
            Err(refused)
        }
    }
}

/// The owner facts of `run` for a test that starts hooks by hand. The trace and
/// the span are stand-ins: the tests that take this owner do not read them.
pub(super) fn owner_of(h: &GraphTestHarness, run: Uuid, depth: i16) -> HookOwnerRun {
    HookOwnerRun {
        run: at(h, run),
        root_workflow_run_id: run,
        depth,
        wake_up_priority: 50,
        run_trace_id: run,
        run_span_id: 1,
    }
}

#[tokio::test]
async fn a_hook_workflow_run_past_the_depth_bound_starts_nothing_and_writes_the_not_started_event()
{
    let h = harness().await;
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let target = step_hook_target(&h, &workflow_target("wf.hooked")).await;
    let list = EndHookList::new(vec![target]).expect("list");
    let deepest = owner_of(&h, run, 32);
    let starts = start_once(&h, &deepest, HookSubject::StepEnd { step_seq: 4 }, &list).await;
    let index = HookIndex::from_stored(1).expect("index");
    let cause = HookNotStartedCause::DepthLimitReached;
    assert_eq!(starts, vec![HookStart::NotStarted { index, cause }]);
    assert!(hook_workflow_runs(&h, run).await.is_empty());
    assert_eq!(not_started_events(&h, run).await, vec![(Some(4), 1, 1)]);

    let one_below = owner_of(&h, run, 31);
    let starts = start_once(&h, &one_below, HookSubject::RunEnd, &list).await;
    assert!(matches!(starts.as_slice(), [HookStart::Started { .. }]));
    assert_eq!(
        hook_workflow_runs(&h, run).await.first().map(|r| r.0),
        Some(32)
    );
    let _events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_full_refuse_limit_starts_no_hook_run_and_writes_the_event_while_a_full_wait_limit_parks_the_hook(
) {
    let h = harness().await;
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let refused = step_hook_target(&h, &task_target("t.refused", None)).await;
    let waits = step_hook_target(&h, &task_target("t.waits", None)).await;
    let list = EndHookList::new(vec![refused, refused, waits, waits]).expect("list");
    let starts = start_once(&h, &owner_of(&h, run, 0), HookSubject::RunEnd, &list).await;
    let index = |stored: i16| HookIndex::from_stored(stored).expect("index");
    assert!(matches!(starts[0], HookStart::Started { .. }));
    assert_eq!(
        starts[1],
        HookStart::NotStarted {
            index: index(2),
            cause: HookNotStartedCause::RunLimitFull
        }
    );
    assert!(matches!(starts[2], HookStart::Started { .. }));
    assert!(matches!(starts[3], HookStart::Started { .. }));
    assert_eq!(not_started_events(&h, run).await, vec![(None, 2, 2)]);
    let client = crate::test_support::connect(h.db.url()).await;
    let states: Vec<i16> = client
        .query(
            "SELECT q.state FROM perennial.perennial_attempt_queue q JOIN perennial.perennial_task_runs t ON t.id = q.task_run_id \
             WHERE t.workflow_run_id = $1 AND t.origin = 6 ORDER BY t.hook_index",
            &[&run],
        )
        .await
        .expect("entries")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        states,
        vec![1, 1, 6],
        "hook 2 has no entry; hook 4 waits for a place"
    );
    h.teardown().await;
}

/// Registers `t.hook` again as a database step task, as a later deploy does.
/// The deploy lists no workflow version: a version's definition lists are
/// written once, and a deploy that lists the version again must list the same
/// definitions.
async fn redeploy_the_hook_task_as_a_database_step_task(h: &GraphTestHarness) {
    let mut redeploy = HarnessConfig::default().with_database_step_task("t.hook");
    redeploy.workflows.clear();
    let registered = h.register(redeploy).await;
    assert!(registered.is_ok(), "{registered:?}");
    let client = crate::test_support::connect(h.db.url()).await;
    let kind: i16 = client
        .query_one(
            "SELECT kind FROM perennial.perennial_task_names WHERE name = 't.hook'",
            &[],
        )
        .await
        .expect("task name")
        .get(0);
    assert_eq!(kind, 2, "a database step task");
}

#[tokio::test]
async fn a_run_hook_whose_task_a_later_deploy_made_a_database_step_task_starts_nothing_and_the_run_ends(
) {
    let h = harness().await;
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    redeploy_the_hook_task_as_a_database_step_task(&h).await;
    run_one_task_graph(&h).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed,
        "the end is written"
    );
    assert!(
        hook_task_runs(&h, run).await.is_empty(),
        "hook 1 starts nothing"
    );
    assert_eq!(
        not_started_events(&h, run).await,
        vec![(None, 3, 1)],
        "TARGET_IS_NOT_A_QUEUED_TASK at the 1-based hook 1"
    );
    assert_eq!(
        hook_workflow_runs(&h, run).await,
        vec![(1, run, None, 2)],
        "hook 2, a workflow target, starts"
    );
    let EndHooksRead::Started(runs) = read(&h, run, EndHooksSubject::Run).await else {
        panic!("the run ended");
    };
    assert!(
        matches!(runs.as_slice(), [HookRun::Workflow(_)]),
        "{runs:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_step_hook_whose_task_a_later_deploy_made_a_database_step_task_starts_nothing_and_the_step_ends(
) {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.end_hooks = vec![task_target("t.hook", None)];
        Ok(one_task_graph(node))
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    redeploy_the_hook_task_as_a_database_step_task(&h).await;
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"5".to_vec()), None)
        .await;
    let _ended = h.pump_one_wake_up(None).await.expect("step end wake-up");
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed,
        "the step's end and the run's end are written"
    );
    assert!(
        hook_task_runs(&h, run).await.is_empty(),
        "the hook starts nothing"
    );
    assert_eq!(not_started_events(&h, run).await, vec![(Some(1), 3, 1)]);
    let step = EndHooksSubject::Step(StepSelector::BySeq(1));
    assert_eq!(read(&h, run, step).await, EndHooksRead::Started(Vec::new()));
    let code = HookNotStartedCause::from_db_code(3);
    assert_eq!(code, Some(HookNotStartedCause::TargetIsNotAQueuedTask));
    h.teardown().await;
}

/// The hook of the ended step starts nothing, and its event
/// (`end_hooks_insert_not_started_events`) has no leaf. The entry of the engine reads
/// that the leaf is gone, and the wake-up answers that the run is absent.
#[tokio::test]
async fn a_hook_of_a_graph_step_that_starts_nothing_with_no_events_leaf_answers_that_the_run_is_absent(
) {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.end_hooks = vec![task_target("t.hook", None)];
        Ok(one_task_graph(node))
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    redeploy_the_hook_task_as_a_database_step_task(&h).await;
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"5".to_vec()), None)
        .await;
    let begun = h.begin_next_wake_up_of("wf.plain").await;
    drop_leaf(h.db.client(), run, "perennial_workflow_run_events").await;

    let outcome = Box::pin(execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    ))
    .await;

    assert!(
        matches!(outcome, Ok(GraphWakeUpOutcome::RunAbsent)),
        "the wake-up of a run with no events leaf: {outcome:?}"
    );
    h.teardown().await;
}

/// As the test before it, for a step of a durable function: phase 1 ends the step, and
/// starts its hooks after its other writes.
#[tokio::test]
async fn a_hook_of_a_durable_step_that_starts_nothing_with_no_events_leaf_answers_that_the_run_is_absent(
) {
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let runs_the_step = || hooked_step_body(vec![task_target("t.hook", None)]);
    let waits = h.durable_turn_of("dur.main", runs_the_step()).await;
    assert!(
        matches!(waits.outcome, DurableTurnOutcome::Suspend { .. }),
        "the function waits for its step: {:?}",
        waits.outcome
    );
    redeploy_the_hook_task_as_a_database_step_task(&h).await;
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"5".to_vec()), None)
        .await;
    let begun = h.begin_next_wake_up_of("dur.main").await;
    drop_leaf(h.db.client(), run, "perennial_workflow_run_events").await;

    let options = DurableRunOptions::for_test_url(h.db.url());
    let outcome = Box::pin(run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        runs_the_step(),
    ))
    .await
    .map(|report| report.outcome);

    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::RunAbsent)),
        "the turn of a run with no events leaf: {outcome:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_repeated_end_finds_its_hook_runs_and_writes_nothing_more() {
    let h = harness().await;
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let task = step_hook_target(&h, &task_target("t.hook", None)).await;
    let workflow = step_hook_target(&h, &workflow_target("wf.hooked")).await;
    let list = EndHookList::new(vec![task, workflow]).expect("list");
    let owner = owner_of(&h, run, 0);
    let subject = HookSubject::StepEnd { step_seq: 2 };
    let first = start_once(&h, &owner, subject, &list).await;
    let second = start_once(&h, &owner, subject, &list).await;
    let runs = |starts: &[HookStart]| -> Vec<HookRun> {
        starts
            .iter()
            .filter_map(|start| match start {
                HookStart::Started { run, .. } | HookStart::AlreadyStarted { run, .. } => {
                    Some(*run)
                }
                HookStart::NotStarted { .. } => None,
            })
            .collect()
    };
    assert_eq!(runs(&first), runs(&second));
    assert!(second
        .iter()
        .all(|start| matches!(start, HookStart::AlreadyStarted { .. })));
    assert_eq!(hook_task_runs(&h, run).await.len(), 1);
    assert_eq!(hook_workflow_runs(&h, run).await.len(), 1);
    h.teardown().await;
}

#[tokio::test]
async fn end_hooks_answers_not_recorded_for_a_durable_step_and_absent_for_an_unknown_run() {
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let step = EndHooksSubject::Step(StepSelector::BySeq(3));
    assert_eq!(read(&h, run, step).await, EndHooksRead::StepNotRecordedYet);
    let by_node = EndHooksSubject::Step(StepSelector::ByNodeId("x".to_owned()));
    assert_eq!(
        read(&h, run, by_node).await,
        EndHooksRead::NodeIdOnDurableFunctionRun
    );
    let unknown = crate::history::identity::uuid7::mint_workflow_id().expect("id");
    assert!(matches!(
        read(&h, unknown, EndHooksSubject::Run).await,
        EndHooksRead::Absent(_)
    ));
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// An absent run id: the state of its id range decides the answer of the
// signal, the recorded read and the change-member registration.
// ---------------------------------------------------------------------------

/// Sets the range that covers `id` in the workflow class to `state` (2 closed,
/// 4 dropped), with the stamps that its CHECK needs.
async fn set_covering_range(h: &GraphTestHarness, id: Uuid, state: i16) {
    let client = crate::test_support::connect(h.db.url()).await;
    let changed = client
        .execute(
            "UPDATE perennial.perennial_partition_ranges SET state = $3::smallint, closed_at = now(), \
                    dropped_at = CASE WHEN $3::smallint = 4 THEN now() END \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&h.workflow_class_id, &id, &state],
        )
        .await
        .expect("range state");
    assert_eq!(changed, 1, "one range covers the id");
}

/// The answers of the three paths for the absent workflow run `absent`: the
/// signal send, the recorded read (from the open durable run) and the
/// change-member fact read.
async fn absent_answers(
    h: &GraphTestHarness,
    absent: Uuid,
) -> (
    crate::broker::workflow_reads::WorkflowAbsenceReason,
    crate::durable::recorded_calls::RecordedRead,
    crate::workflow_engine::change_waiters::MemberFactRead,
) {
    (
        signal_answer(h, absent).await,
        recorded_read_answer(h, absent).await,
        member_answer(h, absent).await,
    )
}

async fn signal_answer(
    h: &GraphTestHarness,
    absent: Uuid,
) -> crate::broker::workflow_reads::WorkflowAbsenceReason {
    use crate::workflow_engine::signals::{
        prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendError,
        SignalSendRequest, SignalSender,
    };
    let request = SignalSendRequest {
        target: at(h, absent),
        expected: crate::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "wf.plain".to_owned(),
        ),
        signal_name: "ping".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: crate::history::identity::uuid7::mint_workflow_id().expect("id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("valid signal");
    match send_signal(&h.pool, StatementLog::Off, None, None, &prepared).await {
        Err(SignalSendError::Absent(reason)) => reason,
        other => panic!("an absent target: {other:?}"),
    }
}

async fn recorded_read_answer(
    h: &GraphTestHarness,
    absent: Uuid,
) -> crate::durable::recorded_calls::RecordedRead {
    use crate::durable::recorded_calls::{RecordedReadTarget, RecordedReadWhat};
    let seen = Arc::new(std::sync::Mutex::new(None));
    let seen_in_body = Arc::clone(&seen);
    let target = RecordedReadTarget::WorkflowRun {
        run: at(h, absent),
        workflow_name: "wf.plain".to_owned(),
    };
    let begun = begin_durable(h).await;
    let body = durable_body(move |ctx| {
        Box::pin(async move {
            let read = ctx.read_other_run(target, RecordedReadWhat::State).await?;
            *seen_in_body.lock().expect("seen") = Some(read);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    });
    let options = DurableRunOptions::for_test_url(h.db.url());
    let _turn = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        body,
    )
    .await
    .expect("durable wake-up");
    let answer = seen.lock().expect("seen").clone();
    answer.expect("the read answered")
}

async fn member_answer(
    h: &GraphTestHarness,
    absent: Uuid,
) -> crate::workflow_engine::change_waiters::MemberFactRead {
    use crate::workflow_engine::change_waiters::{
        read_change_fact_in_tx, SeenToken, WatchedFact, WorkflowRunFact,
    };
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("conn");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("tx");
    let watched = WatchedFact::WorkflowRun {
        run: at(h, absent),
        fact: WorkflowRunFact::End,
    };
    let token = SeenToken::NotSeenYet;
    let member = read_change_fact_in_tx(&mut tx, StatementLog::Off, watched, token, deadline)
        .await
        .expect("member fact");
    crate::broker::core_rows::roll_back(tx, deadline)
        .await
        .expect("end the read transaction");
    member
}

#[tokio::test]
async fn an_absent_id_in_an_open_range_answers_may_still_commit_on_the_signal_the_recorded_read_and_the_change_member(
) {
    use crate::broker::workflow_reads::WorkflowAbsenceReason;
    use crate::durable::recorded_calls::{RecordedRead, RecordedReadRefusal};
    use crate::workflow_engine::change_waiters::{ChangeMemberRefusal, MemberFactRead};
    let h = harness().await;
    let _reader = h.start_graph("dur.main", 1, b"{}").await;
    let absent = crate::history::identity::uuid7::mint_workflow_id().expect("id");
    let (signal, recorded, member) = absent_answers(&h, absent).await;
    assert_eq!(signal, WorkflowAbsenceReason::RunNotFoundMayStillCommit);
    assert_eq!(
        recorded,
        RecordedRead::Refused(RecordedReadRefusal::RunNotFoundMayStillCommit)
    );
    assert_eq!(
        member,
        MemberFactRead::Refused(ChangeMemberRefusal::RunNotFoundMayStillCommit)
    );
    h.teardown().await;
}

#[tokio::test]
async fn an_absent_id_in_a_closed_range_answers_run_not_found_on_the_signal_the_recorded_read_and_the_change_member(
) {
    use crate::broker::workflow_reads::WorkflowAbsenceReason;
    use crate::durable::recorded_calls::{RecordedRead, RecordedReadRefusal};
    use crate::workflow_engine::change_waiters::{ChangeMemberRefusal, MemberFactRead};
    let h = harness().await;
    let _reader = h.start_graph("dur.main", 1, b"{}").await;
    let absent = crate::history::identity::uuid7::mint_workflow_id().expect("id");
    set_covering_range(&h, absent, 2).await;
    let (signal, recorded, member) = absent_answers(&h, absent).await;
    assert_eq!(signal, WorkflowAbsenceReason::RunNotFound);
    assert_eq!(
        recorded,
        RecordedRead::Refused(RecordedReadRefusal::RunNotFound)
    );
    assert_eq!(
        member,
        MemberFactRead::Refused(ChangeMemberRefusal::RunNotFound)
    );
    h.teardown().await;
}

#[tokio::test]
async fn an_absent_id_in_a_dropped_range_answers_dropped_by_retention_on_the_signal_the_recorded_read_and_the_change_member(
) {
    use crate::broker::workflow_reads::WorkflowAbsenceReason;
    use crate::durable::recorded_calls::{RecordedRead, RecordedReadRefusal};
    use crate::workflow_engine::change_waiters::{ChangeMemberRefusal, MemberFactRead};
    let h = harness().await;
    let _reader = h.start_graph("dur.main", 1, b"{}").await;
    let absent = crate::history::identity::uuid7::mint_workflow_id().expect("id");
    set_covering_range(&h, absent, 4).await;
    let (signal, recorded, member) = absent_answers(&h, absent).await;
    assert_eq!(signal, WorkflowAbsenceReason::RunDroppedByRetention);
    assert_eq!(
        recorded,
        RecordedRead::Refused(RecordedReadRefusal::RunDroppedByRetention)
    );
    assert_eq!(
        member,
        MemberFactRead::Refused(ChangeMemberRefusal::RunDroppedByRetention)
    );
    h.teardown().await;
}

/// The database time.
async fn database_time(client: &tokio_postgres::Client) -> chrono::DateTime<chrono::Utc> {
    client
        .query_one("SELECT perennial.perennial_now()", &[])
        .await
        .expect("the database time")
        .get(0)
}

/// The id range opens at a later pass of the partition maintenance, so the run
/// is not due at once: a wake-up in between would only defer the call again.
#[tokio::test]
async fn a_recorded_send_into_a_task_range_that_is_not_open_defers_the_call_for_a_time_with_nothing_recorded(
) {
    use crate::durable::DurableTurnOutcome;
    use crate::history::enqueue::TaskSendItem;
    use perennial_core_model::core::worker_bounds::UNHOSTED_OR_CODEC_RELEASE_DELAY;
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let now_id = crate::history::identity::uuid7::mint_task_id().expect("id");
    let client = crate::test_support::connect(h.db.url()).await;
    let closed = client
        .execute(
            "UPDATE perennial.perennial_partition_ranges SET state = 2, closed_at = now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&h.task_class_id, &now_id],
        )
        .await
        .expect("close the task range");
    assert_eq!(closed, 1);
    let task_class = h.task_class_id;
    let begun = begin_durable(&h).await;
    let body = durable_body(move |ctx| {
        Box::pin(async move {
            let item = TaskSendItem::new("t.echo", task_class, b"1".to_vec());
            let _sent = ctx.send(item).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    });
    let before = database_time(&client).await;
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("durable wake-up");
    let after = database_time(&client).await;
    let DurableTurnOutcome::Suspend {
        steps_recorded: 0,
        next_due_at: Some(next_due_at),
    } = report.outcome
    else {
        panic!("the call is deferred for a time: {:?}", report.outcome);
    };
    assert!(
        next_due_at >= before + UNHOSTED_OR_CODEC_RELEASE_DELAY
            && next_due_at <= after + UNHOSTED_OR_CODEC_RELEASE_DELAY,
        "{next_due_at} is the release delay after a time between {before} and {after}"
    );
    let entry_due_at: chrono::DateTime<chrono::Utc> = client
        .query_one(
            "SELECT due_at FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("the waiting wake-up entry")
        .get(0);
    assert_eq!(entry_due_at, next_due_at);
    assert_no_step_and_no_sent_task(&client, run).await;
    h.teardown().await;
}

/// Asserts that the record of `run` has no step, and that the run sent no task.
async fn assert_no_step_and_no_sent_task(client: &tokio_postgres::Client, run: Uuid) {
    for table_and_column in [
        "perennial_workflow_run_steps WHERE workflow_run_id",
        "perennial_task_runs WHERE sent_by_workflow_run_id",
    ] {
        let rows: i64 = client
            .query_one(
                &format!("SELECT count(*) FROM perennial.{table_and_column} = $1"),
                &[&run],
            )
            .await
            .expect("count the rows of the call")
            .get(0);
        assert_eq!(rows, 0, "{table_and_column}");
    }
}

#[tokio::test]
async fn a_durable_function_end_starts_its_run_hook_in_the_end_transaction_for_a_completed_and_a_failed_run(
) {
    let h = harness().await;
    let options = DurableRunOptions::for_test_url(h.db.url());
    let completed = h.start_graph("dur.with_hooks", 1, b"{}").await;
    let begun = begin_durable(&h).await;
    let body = durable_body(|_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"1".to_vec())) })
    });
    let _done = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        body,
    )
    .await
    .expect("wake-up");
    assert_eq!(
        h.read_run(completed, None).await.run.state,
        WorkflowRunState::Completed
    );
    let tasks = hook_task_runs(&h, completed).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(
        (tasks[0].0, tasks[0].1, tasks[0].2, tasks[0].3),
        (6, None, 1, None)
    );

    let failed = h.start_graph("dur.with_hooks", 1, b"{}").await;
    let begun = begin_durable(&h).await;
    let body = durable_body(|_ctx| {
        Box::pin(async move {
            Ok(DurableBodyResult::Failed {
                error_code: "USER_ERR".to_owned(),
                error_message: None,
                error_data: None,
            })
        })
    });
    let _done = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        body,
    )
    .await
    .expect("wake-up");
    assert_eq!(
        h.read_run(failed, None).await.run.state,
        WorkflowRunState::Failed
    );
    assert_eq!(hook_task_runs(&h, failed).await.len(), 1);
    assert_the_ends_are_events_with_their_causes(&h, completed, failed).await;
    h.teardown().await;
}

/// The end of a completed run has no cause; the end of a run that failed
/// with a code of its code carries the code (the end function registers it
/// and packs its id in the end event).
async fn assert_the_ends_are_events_with_their_causes(
    h: &GraphTestHarness,
    completed: Uuid,
    failed: Uuid,
) {
    use crate::feed::event::{DeclaredErrorCode, FeedEvent, WorkflowRunEndCause, WorkflowRunEvent};
    let events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    let end_of = |run: Uuid| {
        events.iter().find_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
                run: ended,
                end,
                cause,
                ..
            }) if *ended == run => Some((*end, cause.clone())),
            FeedEvent::WorkflowRun(_)
            | FeedEvent::TaskRun(_)
            | FeedEvent::ChildProcessIncident(_)
            | FeedEvent::ScheduleFireRefused(_)
            | FeedEvent::HeldCallRefused(_) => None,
        })
    };
    assert_eq!(
        end_of(completed),
        Some((RunEndKind::Completed, WorkflowRunEndCause::NoCause))
    );
    assert_eq!(
        end_of(failed),
        Some((
            RunEndKind::Failed,
            WorkflowRunEndCause::DeclaredError(DeclaredErrorCode::of("USER_ERR"))
        )),
        "{events:?}"
    );
}

// ---------------------------------------------------------------------------
// Hook targets registered on first use; inline and database step hooks; the
// run deadline of a version
// ---------------------------------------------------------------------------

/// A body that runs one inline step of `t.a` with a task end hook.
fn inline_step_body() -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            let hooks = [task_target("t.hook", None)];
            let _out = ctx
                .inline_step(
                    "t.a",
                    b"1".to_vec(),
                    InlineStepConfig::default(),
                    &hooks,
                    |input| async move { Ok(input) },
                )
                .await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

/// A body that runs one database step of `db.write` with a workflow end hook.
fn database_step_body(
    target: DatabaseStepTarget,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            let hooks = [workflow_target("wf.hooked")];
            let _out = ctx
                .database_step(
                    &target,
                    "db.write",
                    b"1".to_vec(),
                    DatabaseStepConfig::default(),
                    &hooks,
                    move |_db_tx| Box::pin(async move { Ok(b"2".to_vec()) }),
                )
                .await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

/// A body that starts one child run of `wf.timed`.
fn child_start_body() -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            let _handle = ctx
                .start_child(DurableChildRequest::new("wf.timed", b"{}".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

/// One `perennial_hook_targets` row: (id, key (kind, task name id, version id,
/// deadline kind, deadline in µs)).
pub(super) type TargetRow = (
    i32,
    (i16, Option<i32>, Option<i32>, Option<i16>, Option<i64>),
);

pub(super) async fn hook_target_rows(h: &GraphTestHarness) -> Vec<TargetRow> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query(
            "SELECT hook_target_id, kind, task_name_id, workflow_version_id, deadline_kind, \
                    (EXTRACT(EPOCH FROM deadline_length) * 1000000)::int8 \
             FROM perennial.perennial_hook_targets ORDER BY hook_target_id",
            &[],
        )
        .await
        .expect("hook targets")
        .iter()
        .map(|row| {
            (
                row.get(0),
                (row.get(1), row.get(2), row.get(3), row.get(4), row.get(5)),
            )
        })
        .collect()
}

async fn hook_target_sequence_value(h: &GraphTestHarness) -> i64 {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT last_value FROM perennial.perennial_hook_target_id",
            &[],
        )
        .await
        .expect("sequence")
        .get(0)
}

/// (state, quarantine reason) of `run`.
pub(super) async fn run_state_and_reason(h: &GraphTestHarness, run: Uuid) -> (i16, Option<i16>) {
    let client = crate::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT state, quarantine_reason FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run row");
    (row.get(0), row.get(1))
}

/// The steps of `run`.
pub(super) async fn step_count(h: &GraphTestHarness, run: Uuid) -> i64 {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("steps")
        .get(0)
}

/// (deadline - due_at) of a workflow run in seconds, or none.
async fn run_deadline_seconds(h: &GraphTestHarness, run: Uuid) -> Option<f64> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT EXTRACT(EPOCH FROM deadline - due_at)::float8 FROM perennial.perennial_workflow_runs \
             WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run deadline")
        .get(0)
}

#[tokio::test]
async fn a_step_end_hook_registers_its_new_targets_at_first_use_in_key_order_from_the_shared_sequence(
) {
    let h = harness().await;
    let registered = hook_target_rows(&h).await;
    let registered_max = registered
        .iter()
        .map(|row| row.0)
        .max()
        .expect("run hook targets");
    assert_eq!(
        hook_target_sequence_value(&h).await,
        i64::from(registered_max),
        "registration takes its ids from the sequence"
    );
    let declared = vec![
        workflow_target("wf.plain"),
        task_target("t.b", Some(Duration::from_secs(90))),
        task_target("t.a", None),
        task_target("t.b", Some(Duration::from_secs(90))),
    ];
    let cache = HookTargetCache::new();
    let deadline = h.pool.caller_work_deadline();
    let hooks = resolve_end_hook_targets(&h.pool, &cache, StatementLog::Off, &declared, deadline)
        .await
        .expect("first use");
    let rows = hook_target_rows(&h).await;
    let new: Vec<&TargetRow> = rows.iter().filter(|row| row.0 > registered_max).collect();
    assert_eq!(new.len(), 3, "one row per distinct target: {new:?}");
    let mut by_key = new.clone();
    by_key.sort_by_key(|row| row.1);
    assert_eq!(by_key, new, "ids follow the ascending key: {new:?}");
    let DeclaredEndHooks::Listed(list) = &hooks else {
        panic!("four declared hooks give a list");
    };
    let ids: Vec<i32> = list.targets().iter().map(|id| id.get()).collect();
    assert_eq!(
        ids[1], ids[3],
        "a repeated target is one row with two hooks"
    );
    for spec in &declared {
        assert!(cache.get(spec).is_some(), "{spec:?} is cached");
    }
    let again = resolve_end_hook_targets(
        &h.pool,
        &HookTargetCache::new(),
        StatementLog::Off,
        &declared,
        deadline,
    )
    .await
    .expect("second use");
    assert_eq!(again, hooks);
    assert_eq!(
        hook_target_rows(&h).await.len(),
        rows.len(),
        "no second row"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_step_whose_end_hook_names_an_unregistered_task_quarantines_the_run_with_reason_13_and_writes_no_step(
) {
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let targets_before = hook_target_rows(&h).await.len();
    let begun = begin_durable(&h).await;
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        hooked_step_body(vec![task_target("t.never_registered", None)]),
    )
    .await
    .expect("wake-up");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::EndHookTargetNotInDefinitions,
                ..
            }
        ),
        "got {:?}",
        report.outcome
    );
    assert_eq!(run_state_and_reason(&h, run).await, (3, Some(13)));
    assert_eq!(step_count(&h, run).await, 0, "no step is written");
    assert_eq!(hook_target_rows(&h).await.len(), targets_before);
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_node_whose_end_hook_names_an_unregistered_workflow_version_quarantines_the_build_with_reason_13(
) {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.end_hooks = vec![HookTargetSpec::WorkflowVersion {
            workflow_name: "wf.hooked".to_owned(),
            version: 9,
        }];
        Ok(one_task_graph(node))
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    assert_eq!(run_state_and_reason(&h, run).await, (3, Some(13)));
    assert_eq!(step_count(&h, run).await, 0, "the graph is not built");
    h.teardown().await;
}

#[tokio::test]
async fn an_inline_step_end_starts_its_step_hooks_in_the_transaction_that_writes_its_end() {
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let begun = begin_durable(&h).await;
    let _report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        inline_step_body(),
    )
    .await
    .expect("wake-up");
    let tasks = hook_task_runs(&h, run).await;
    assert_eq!(tasks.len(), 1, "one step hook task run: {tasks:?}");
    assert_eq!(
        (tasks[0].0, tasks[0].1, tasks[0].2, tasks[0].3),
        (5, Some(1), 1, None)
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_database_step_end_starts_its_step_hooks_in_its_own_transaction() {
    let h = harness().await;
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let begun = begin_durable(&h).await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&h.pool),
        app_database: AppDatabaseName::parse("main_db").expect("name"),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let _report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        database_step_body(target),
    )
    .await
    .expect("wake-up");
    let workflows = hook_workflow_runs(&h, run).await;
    assert_eq!(workflows, vec![(1, run, Some(1), 1)]);
    h.teardown().await;
}

#[tokio::test]
async fn a_root_start_with_no_deadline_takes_the_version_run_deadline_and_a_named_deadline_replaces_it_earlier_or_later(
) {
    let h = harness().await;
    let root = h.start_graph("wf.timed", 1, b"{}").await;
    assert_eq!(run_deadline_seconds(&h, root).await, Some(3600.0));
    let mut item = WorkflowStartItem::new("wf.timed", Some(1), h.workflow_class_id, b"{}".to_vec());
    item.deadline = WorkflowStartDeadline::AfterDue(Duration::from_secs(60));
    let prepared =
        prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("prepare");
    let named = match start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("start")
    .item
    {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        other => panic!("expected a start, got {other:?}"),
    };
    assert_eq!(run_deadline_seconds(&h, named).await, Some(60.0));
    let mut later = item.clone();
    later.workflow_run_id = None;
    later.deadline = WorkflowStartDeadline::AfterDue(Duration::from_secs(7200));
    let prepared =
        prepare_workflow_start(&later, &PrepareWorkflowStartConfig::default()).expect("prepare");
    let extended = match start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("start")
    .item
    {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        other => panic!("expected a start, got {other:?}"),
    };
    assert_eq!(
        run_deadline_seconds(&h, extended).await,
        Some(7200.0),
        "a named deadline later than the version's is the run's deadline"
    );
    let plain = h.start_graph("wf.plain", 1, b"{}").await;
    assert_eq!(run_deadline_seconds(&h, plain).await, None);
    h.teardown().await;
}

/// The run that `column` of `perennial_workflow_runs` names as `owner`.
async fn run_named_by(h: &GraphTestHarness, column: &str, owner: Uuid) -> Uuid {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_one(
            &format!("SELECT id FROM perennial.perennial_workflow_runs WHERE {column} = $1"),
            &[&owner],
        )
        .await
        .expect("run")
        .get(0)
}

#[tokio::test]
async fn a_graph_child_run_takes_its_version_run_deadline() {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "kid",
                GraphChildNodeSpec::new("wf.timed"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let parent = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let child = run_named_by(&h, "parent_workflow_run_id", parent).await;
    assert_eq!(run_deadline_seconds(&h, child).await, Some(3600.0));
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_child_run_takes_its_version_run_deadline() {
    let h = harness().await;
    let parent = h.start_graph("dur.main", 1, b"{}").await;
    let begun = begin_durable(&h).await;
    let _report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        child_start_body(),
    )
    .await
    .expect("wake-up");
    let child = run_named_by(&h, "parent_workflow_run_id", parent).await;
    assert_eq!(run_deadline_seconds(&h, child).await, Some(3600.0));
    h.teardown().await;
}

#[tokio::test]
async fn a_hook_workflow_run_takes_its_version_run_deadline() {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.end_hooks = vec![workflow_target("wf.timed")];
        Ok(one_task_graph(node))
    });
    let parent = h.start_graph("wf.plain", 1, b"{}").await;
    run_one_task_graph(&h).await;
    let hook = run_named_by(&h, "hook_of_workflow_run_id", parent).await;
    assert_eq!(run_deadline_seconds(&h, hook).await, Some(3600.0));
    h.teardown().await;
}
