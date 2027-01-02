//! Helpers of the tests of `workflow_engine::hooks`.

use crate::durable::frontier::{DurableContext, DurableTaskRequest};
use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::durable::{DurableBodyError, DurableBodyResult};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_model::core::declarations::{
    EndHookDeadline, HookTargetSpec, RunLimitBinding, RunLimitDeclaration, RunLimitScope,
    RunLimitWhenFull, WorkflowForm, WorkflowRunDeadline,
};
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::hooks::model::{
    DeclaredEndHooks, EndHookList, HookOwnerRun, HookStart, HookSubject, HookTargetId,
};
use perennial_core_store::workflow_engine::hooks::read::{
    read_end_hooks, EndHooksRead, EndHooksSubject,
};
use perennial_core_store::workflow_engine::hooks::start::{start_end_hooks_in, HookStartInput};
use perennial_core_store::workflow_engine::hooks::target_ids::{
    resolve_end_hook_targets, HookTargetCache,
};
use perennial_core_store::workflow_engine::hooks::targets::read_hook_targets_in;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;
use uuid::Uuid;

pub(crate) static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("hooks_tests_checkout", "SELECT 1", &[]);

pub type BodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

pub fn task_target(name: &str, deadline: Option<Duration>) -> HookTargetSpec {
    HookTargetSpec::Task {
        task_name: name.to_owned(),
        deadline: deadline.map_or(EndHookDeadline::NoDeadline, EndHookDeadline::AfterEnd),
    }
}

pub fn workflow_target(name: &str) -> HookTargetSpec {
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
pub async fn harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::new(harness_config()).await;
    for name in ["wf.with_hooks", "wf.plain", "wf.timed"] {
        h.register_builder(name, 1, |_| {
            Ok(one_task_graph(GraphTaskNodeSpec::new("t.a")))
        });
    }
    h
}

/// The definitions of [`harness`].
pub fn harness_config() -> HarnessConfig {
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

pub(crate) fn limit(name: &str, when_full: RunLimitWhenFull) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: 1,
        place_reuse: None,
        when_full,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

pub fn one_task_graph(node: GraphTaskNodeSpec) -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(1, "only", node, vec![])],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

pub(crate) fn at(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

/// The registered id of one hook target, through the production path of a
/// step's end hook (registered on first use).
pub(crate) async fn step_hook_target(h: &GraphTestHarness, spec: &HookTargetSpec) -> HookTargetId {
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
pub async fn run_one_task_graph(h: &GraphTestHarness) {
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("step task");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"7".to_vec()), None)
        .await;
    let _ended = h.pump_one_wake_up(None).await.expect("end wake-up");
}

/// The hook task runs of `owner`: (origin, step, index, deadline scope, input).
pub async fn hook_task_runs(
    h: &GraphTestHarness,
    owner: Uuid,
) -> Vec<(i16, Option<i32>, i16, Option<i16>, Vec<u8>)> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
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
pub(crate) async fn hook_workflow_runs(
    h: &GraphTestHarness,
    owner: Uuid,
) -> Vec<(i16, Uuid, Option<i32>, i16)> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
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

/// The 'end hook not started' events of `owner`: (step, code, hook index).
pub(crate) async fn not_started_events(
    h: &GraphTestHarness,
    owner: Uuid,
) -> Vec<(Option<i32>, i16, i16)> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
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

pub(crate) async fn read(
    h: &GraphTestHarness,
    run: Uuid,
    subject: EndHooksSubject,
) -> EndHooksRead {
    read_end_hooks(&h.pool, StatementLog::Off, at(h, run), &subject)
        .await
        .expect("end hooks read")
}

pub async fn begin_durable(
    h: &GraphTestHarness,
) -> perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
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
pub fn durable_body<F>(body: F) -> F
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    body
}

pub(crate) fn hooked_step_body(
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

/// As [`start_once`]; a refused start leaves nothing written.
pub(crate) async fn try_start_once(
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
    perennial_core_store::workflow_engine::hooks::steps::lock_limit_key_pairs_in(
        &mut tx,
        StatementLog::Off,
        &keys,
        deadline,
    )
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
pub(crate) fn owner_of(h: &GraphTestHarness, run: Uuid, depth: i16) -> HookOwnerRun {
    HookOwnerRun {
        run: at(h, run),
        root_workflow_run_id: run,
        depth,
        wake_up_priority: 50,
        run_trace_id: run,
        run_span_id: 1,
    }
}

/// (state, quarantine reason) of `run`.
pub async fn run_state_and_reason(h: &GraphTestHarness, run: Uuid) -> (i16, Option<i16>) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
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
pub(crate) async fn step_count(h: &GraphTestHarness, run: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("steps")
        .get(0)
}
