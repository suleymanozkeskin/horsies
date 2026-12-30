//! Live PostgreSQL tests of end hooks whose stored rows break their contract (a hook target, a task name, a run end, an ending event, a hook list, a hook run that exists): each read refuses the row by an error that names it and what is wrong with it.

use crate::durable::DurableBodyResult;
use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::hooks::{
    at, durable_body, harness, owner_of, run_state_and_reason, step_hook_target, task_target,
    try_start_once, workflow_target,
};
use crate::durable_test_support::hooks_end_promise::durable_turn;
use perennial_core_db::db::{CheckoutClass, IsolationLevel};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowStateChangeCause};
use perennial_core_store::broker::core_rows::{roll_back, StatementLog};
use perennial_core_store::test_support::broken_rows::{breach_text, change_one_row, lift_checks};
use perennial_core_store::workflow_engine::hooks::model::{
    EndHookList, HookRun, HookStart, HookSubject, HookTargetId,
};
use perennial_core_store::workflow_engine::hooks::read::{
    read_end_hooks, EndHooksReadError, EndHooksSubject,
};
use perennial_core_store::workflow_engine::hooks::reference::EndHookReference;
use perennial_core_store::workflow_engine::hooks::resolve::{
    resolve_end_hook_input_text, StoredHookInput,
};
use perennial_core_store::workflow_engine::hooks::run_end::read_run_hook_plan_in;
use perennial_core_store::workflow_engine::hooks::target_ids::{
    resolve_end_hook_targets, HookTargetCache, ResolveEndHooksError,
};
use perennial_core_store::workflow_engine::hooks::targets::read_hook_targets_in;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use uuid::Uuid;

/// The refusal of the read of the hook target `id`.
async fn refused_target(h: &GraphTestHarness, id: HookTargetId) -> String {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = h
        .pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let refused = read_hook_targets_in(&mut tx, StatementLog::Off, &[id], deadline)
        .await
        .expect_err("a broken target");
    roll_back(tx, deadline).await.expect("roll back");
    breach_text(&refused)
}

/// The refusal of the read of the run hooks that the end of `run` starts.
async fn refused_run_hooks(h: &GraphTestHarness, run: Uuid) -> String {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = h
        .pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let refused = read_run_hook_plan_in(&mut tx, StatementLog::Off, at(h, run), deadline)
        .await
        .expect_err("a broken hook list");
    roll_back(tx, deadline).await.expect("roll back");
    breach_text(&refused)
}

#[tokio::test]
async fn a_broken_hook_target_is_refused_with_its_id_and_a_broken_task_name_with_its_own() {
    let h = harness().await;
    let client = h.db.client();
    let spec = task_target("t.hook", None);
    let target = step_hook_target(&h, &spec).await;
    let id = target.get();

    lift_checks(
        client,
        "perennial_task_names",
        &["perennial_task_names_shape_by_kind"],
    )
    .await;
    let set_kind = "UPDATE perennial.perennial_task_names SET kind = 9 WHERE name = $1";
    change_one_row(client, set_kind, &[&"t.hook"]).await;
    assert_eq!(
        refused_target(&h, target).await,
        format!("end hook target {id} has the task kind 9, outside its CHECK")
    );
    let deadline = h.pool.caller_work_deadline();
    let declared = resolve_end_hook_targets(
        &h.pool,
        &HookTargetCache::new(),
        StatementLog::Off,
        std::slice::from_ref(&spec),
        deadline,
    )
    .await;
    let Err(ResolveEndHooksError::Database(refused)) = &declared else {
        panic!("a broken task name names no hook target: {declared:?}");
    };
    let task_name_id = h.ids.task_names["t.hook"];
    assert_eq!(
        breach_text(refused),
        format!("task name {task_name_id} has the kind 9, outside its CHECK")
    );

    lift_checks(
        client,
        "perennial_hook_targets",
        &["perennial_hook_targets_shape"],
    )
    .await;
    let set_kind = "UPDATE perennial.perennial_hook_targets SET kind = 9 WHERE hook_target_id = $1";
    change_one_row(client, set_kind, &[&id]).await;
    assert_eq!(
        refused_target(&h, target).await,
        format!("end hook target {id} has the kind 9, outside its CHECK")
    );
    let delete = "DELETE FROM perennial.perennial_hook_targets WHERE hook_target_id = $1";
    change_one_row(client, delete, &[&id]).await;
    assert_eq!(
        refused_target(&h, target).await,
        format!(
            "end hook target {id} has no row in perennial_hook_targets, and a stored hook list \
             names it"
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_broken_run_hook_list_is_refused_with_its_workflow_version() {
    let h = harness().await;
    let run = h.start_graph("dur.with_hooks", 1, b"{}").await;
    let version = h.ids.workflow_versions[&("dur.with_hooks".to_owned(), 1)];
    change_one_row(
        h.db.client(),
        "UPDATE perennial.perennial_workflow_versions SET hook_target_ids = ARRAY[0] \
         WHERE workflow_version_id = $1",
        &[&version],
    )
    .await;

    let read = read_end_hooks(
        &h.pool,
        StatementLog::Off,
        at(&h, run),
        &EndHooksSubject::Run,
    )
    .await;

    let refusal = format!(
        "the end hook list of workflow version {version} does not decode: hook target id 0 is \
         not a registered id (ids start at 1)"
    );
    let EndHooksReadError::Database(refused) = read.expect_err("a broken hook list");
    assert_eq!(breach_text(&refused), refusal);
    assert_eq!(refused_run_hooks(&h, run).await, refusal);
    h.teardown().await;
}

/// A run of `dur.main` that an operator failed, after the wake-up that ended it.
async fn run_failed_by_an_operator(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, fail).await;
    let body = durable_body(|_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"0".to_vec())) })
    });
    durable_turn(h, body).await;
    assert_eq!(run_state_and_reason(h, run).await, (8, None));
    run
}

/// The refusal of the input of a hook of the end of `run`.
async fn refused_hook_input(h: &GraphTestHarness, run: Uuid) -> String {
    let reference = EndHookReference {
        owner: at(h, run),
        subject: HookSubject::RunEnd,
    }
    .encode();
    let stored = StoredHookInput {
        hook_run: HookRun::Task(Uuid::from_u128(1)),
        stored: &reference,
    };
    let refused = resolve_end_hook_input_text(&h.pool, StatementLog::Off, stored, None)
        .await
        .expect_err("a broken run end");
    breach_text(&refused)
}

/// The stored error, the event of the fail command and the state of an ended run
/// break one after the other: each is refused with the run.
#[tokio::test]
async fn each_broken_row_of_a_run_end_refuses_the_input_of_its_hook_with_the_run() {
    let h = harness().await;
    let client = h.db.client();
    let run = run_failed_by_an_operator(&h).await;

    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_runs SET result_or_error = '\\x7b' WHERE id = $1",
        &[&run],
    )
    .await;
    assert_eq!(
        refused_hook_input(&h, run).await,
        format!(
            "the stored error of workflow run {run} does not decode: malformed step envelope: \
             missing HSTE v1 header"
        )
    );

    let fail_command = WorkflowStateChangeCause::EndingByOperatorFail.to_db_code();
    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_run_events SET operator_reason = NULL \
         WHERE workflow_run_id = $1 AND kind = 1 AND code = $2",
        &[&run, &fail_command],
    )
    .await;
    assert_eq!(
        refused_hook_input(&h, run).await,
        format!("workflow run {run} has no reason in the event of the command that failed it")
    );

    lift_checks(
        client,
        "perennial_workflow_runs",
        &[
            "perennial_workflow_runs_state_known",
            "perennial_workflow_runs_end_time_by_state",
            "perennial_workflow_runs_ending_cause_shape",
            "perennial_workflow_runs_outcome_by_state",
        ],
    )
    .await;
    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_runs SET state = 99 WHERE id = $1",
        &[&run],
    )
    .await;
    assert_eq!(
        refused_hook_input(&h, run).await,
        format!("workflow run {run} has the state 99, outside its CHECK")
    );
    h.teardown().await;
}

/// The id of a hook run names one hook of one end, so a stored run with this id
/// and another hook index is not its run.
#[tokio::test]
async fn a_hook_run_that_exists_as_another_hook_refuses_the_repeated_end() {
    let h = harness().await;
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let target = step_hook_target(&h, &task_target("t.hook", None)).await;
    let list = EndHookList::new(vec![target]).expect("list");
    let owner = owner_of(&h, run, 0);
    let first = try_start_once(&h, &owner, HookSubject::RunEnd, &list)
        .await
        .expect("the first end");
    let [HookStart::Started {
        run: HookRun::Task(hook_run),
        ..
    }] = first.as_slice()
    else {
        panic!("the first end starts one hook task run: {first:?}");
    };
    change_one_row(
        h.db.client(),
        "UPDATE perennial.perennial_task_runs SET hook_index = 2 WHERE id = $1",
        &[hook_run],
    )
    .await;

    let refused = try_start_once(&h, &owner, HookSubject::RunEnd, &list)
        .await
        .expect_err("another hook");

    let text = breach_text(&refused);
    let subject = format!("end hook run {hook_run} breaks its contract: it exists with ");
    assert!(text.starts_with(&subject), "{text}");
    assert!(
        text.contains("hook_index: Some(2)") && text.contains("hook_index: Some(1)"),
        "{text}"
    );
    h.teardown().await;
}

/// A hook that starts no run writes an event of its owner, and an owner whose
/// retention class has no row has no partition for it.
#[tokio::test]
async fn an_owner_of_no_registered_class_refuses_the_event_of_a_hook_that_starts_no_run() {
    let h = harness().await;
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let target = step_hook_target(&h, &workflow_target("wf.hooked")).await;
    let list = EndHookList::new(vec![target]).expect("list");
    let past_the_depth_bound = 32;
    let mut owner = owner_of(&h, run, past_the_depth_bound);
    owner.run.retention_class_id = i16::MAX;

    let refused = try_start_once(&h, &owner, HookSubject::RunEnd, &list)
        .await
        .expect_err("no partition");

    assert_eq!(
        breach_text(&refused),
        format!("workflow run {run} has no partition while this transaction writes its end")
    );
    h.teardown().await;
}
