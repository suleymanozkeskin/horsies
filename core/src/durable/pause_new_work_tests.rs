//! Tests of the pause check at each new-work call of a durable body: a call
//! that would start or write new work checks the run under its lock, finds a
//! pause or an ending recorded under the held claim, and answers
//! `RunNotActive` without writing; a call answered from the recorded history
//! still answers; a paused wake-up yields and a resumed one continues at the
//! call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::recorded_calls::DurableSignalOrStartRequest;
use super::tests::DurableFixture;
use super::waits::{SignalArrival, WaitMember, WaitUntil};
use super::*;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec};
use perennial_core_model::core::defaults::DEFAULT_STORED_VALUE_LIMIT_BYTES;
use perennial_core_model::core::task::SendOnce;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{
    SignalDedup, SignalMatchKey, SignalSendRequest,
};
use perennial_core_store::workflow_engine::start::WorkflowStartItem;

pub(super) async fn command(
    pool: &CorePool,
    run: Uuid,
    class: i16,
    action: WorkflowRunCommandAction,
) {
    let request = WorkflowRunCommand {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: class,
        },
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "pause check test".to_owned(),
        issuer: CommandIssuer::Operator,
        action,
    };
    let answer = Box::pin(run_workflow_run_command(
        pool,
        StatementLog::Off,
        None,
        &request,
    ))
    .await;
    assert!(
        matches!(answer, Ok(CommandAnswer::Applied { .. })),
        "the command {action:?} applies, got {answer:?}"
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WorkCall {
    RunStep,
    StartStep,
    StartSteps,
    Inline,
    Database,
    Child,
    Send,
    Start,
    SignalOrStart,
}

impl WorkCall {
    const fn body_runs_when_active(self) -> usize {
        match self {
            Self::Inline | Self::Database => 1,
            Self::RunStep
            | Self::StartStep
            | Self::StartSteps
            | Self::Child
            | Self::Send
            | Self::Start
            | Self::SignalOrStart => 0,
        }
    }

    const fn workflow_runs_when_active(self) -> i64 {
        match self {
            Self::Child | Self::Start | Self::SignalOrStart => 2,
            Self::RunStep
            | Self::StartStep
            | Self::StartSteps
            | Self::Inline
            | Self::Database
            | Self::Send => 1,
        }
    }

    pub(super) async fn invoke(
        self,
        ctx: &mut DurableContext,
        env: &WorkEnv,
    ) -> Result<(), DurableBodyError> {
        match self {
            Self::RunStep => invoke_run_step(ctx).await,
            Self::StartStep => invoke_start_step(ctx).await,
            Self::StartSteps => invoke_start_steps(ctx).await,
            Self::Inline => invoke_inline_step(ctx, env).await,
            Self::Database => invoke_database_step(ctx, env).await,
            Self::Child => invoke_child(ctx).await,
            Self::Send => invoke_send(ctx, env).await,
            Self::Start => invoke_start(ctx, env).await,
            Self::SignalOrStart => invoke_signal_or_start(ctx, env).await,
        }
    }
}

#[derive(Clone)]
pub(super) struct WorkEnv {
    pub(super) pool: Arc<CorePool>,
    pub(super) run: Uuid,
    pub(super) wf_rc: i16,
    pub(super) task_rc: i16,
    pub(super) body_runs: Arc<AtomicUsize>,
}

async fn invoke_run_step(ctx: &mut DurableContext) -> Result<(), DurableBodyError> {
    let _ = ctx
        .run_task(DurableTaskRequest::new("work.echo", b"\"x\"".to_vec()))
        .await?;
    Ok(())
}

async fn invoke_start_step(ctx: &mut DurableContext) -> Result<(), DurableBodyError> {
    let handle = ctx
        .start_task(DurableTaskRequest::new("work.echo", b"\"x\"".to_vec()))
        .await?;
    let _ = ctx.await_step(handle)?;
    Ok(())
}

async fn invoke_start_steps(ctx: &mut DurableContext) -> Result<(), DurableBodyError> {
    let batch = DurableTaskBatch {
        task_name: "work.echo".to_owned(),
        items: vec![DurableTaskBatchItem {
            plain_input: b"\"x\"".to_vec().into(),
            priority_override: None,
            limit_key_json: None,
            end_hooks: Vec::new(),
            deadline: None,
        }],
        items_after: 0,
        candidates:
            perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
    };
    for handle in ctx.start_tasks(batch).await? {
        let _ = ctx.await_step(handle)?;
    }
    Ok(())
}

async fn invoke_inline_step(
    ctx: &mut DurableContext,
    env: &WorkEnv,
) -> Result<(), DurableBodyError> {
    let runs = Arc::clone(&env.body_runs);
    let _ = ctx
        .inline_step(
            "work.inline",
            b"\"x\"".to_vec(),
            InlineStepConfig::default(),
            &[],
            move |_| {
                let runs = Arc::clone(&runs);
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    Ok(b"\"inline\"".to_vec())
                }
            },
        )
        .await?;
    Ok(())
}

async fn invoke_database_step(
    ctx: &mut DurableContext,
    env: &WorkEnv,
) -> Result<(), DurableBodyError> {
    let target = DatabaseStepTarget {
        pool: Arc::clone(&env.pool),
        app_database: AppDatabaseName::parse("main_db").expect("app db name"),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let runs = Arc::clone(&env.body_runs);
    let _ = ctx
        .database_step(
            &target,
            "work.db",
            b"{\"n\":1}".to_vec(),
            DatabaseStepConfig::default(),
            &[],
            move |_tx| {
                let runs = Arc::clone(&runs);
                Box::pin(async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    Ok(b"\"db\"".to_vec())
                })
            },
        )
        .await?;
    Ok(())
}

async fn invoke_child(ctx: &mut DurableContext) -> Result<(), DurableBodyError> {
    let handle = ctx
        .start_child(DurableChildRequest::new("dur.child", b"{}".to_vec()))
        .await?;
    let _ = ctx.await_step(handle)?;
    Ok(())
}

async fn invoke_send(ctx: &mut DurableContext, env: &WorkEnv) -> Result<(), DurableBodyError> {
    let item = TaskSendItem::new("work.echo", env.task_rc, b"\"sent\"".to_vec());
    let _ = ctx.send(item).await?;
    Ok(())
}

async fn invoke_start(ctx: &mut DurableContext, env: &WorkEnv) -> Result<(), DurableBodyError> {
    let item = WorkflowStartItem::new("dur.child", Some(1), env.wf_rc, b"{}".to_vec());
    let _ = ctx.start(item).await?;
    Ok(())
}

pub(super) async fn invoke_signal(
    ctx: &mut DurableContext,
    env: &WorkEnv,
) -> Result<(), DurableBodyError> {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: env.run,
            retention_class_id: env.wf_rc,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "dur.parent".to_owned(),
        ),
        signal_name: "approval".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("request id"),
    };
    let _ = ctx.signal(request).await?;
    Ok(())
}

async fn invoke_signal_or_start(
    ctx: &mut DurableContext,
    env: &WorkEnv,
) -> Result<(), DurableBodyError> {
    let mut start = WorkflowStartItem::new("dur.child", Some(1), env.wf_rc, b"{}".to_vec());
    start.once = Some(SendOnce::forever("pause-check-key").expect("key"));
    let request = DurableSignalOrStartRequest {
        start,
        signal_name: "approval".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByKey("pause-check-dedup".to_owned()),
    };
    let _ = ctx.signal_or_start(request).await?;
    Ok(())
}

async fn clear_stop_inbox(url: &str, run: Uuid) -> u64 {
    let client = perennial_core_store::test_support::connect(url).await;
    client
        .execute(
            "DELETE FROM perennial.perennial_workflow_run_inbox \
             WHERE workflow_run_id = $1 AND kind = 4 AND command IN (3, 5)",
            &[&run],
        )
        .await
        .expect("clear the stop inbox item")
}

async fn counts(fx: &DurableFixture, run: Uuid) -> (i64, i64, i64) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT \
                 (SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1), \
                 (SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1), \
                 (SELECT count(*) FROM perennial.perennial_workflow_runs)",
            &[&run],
        )
        .await
        .expect("count written work");
    (row.get(0), row.get(1), row.get(2))
}

async fn assert_paused_call_refused(
    fx: &DurableFixture,
    run: Uuid,
    call: WorkCall,
    env: &WorkEnv,
    body_runs: &Arc<AtomicUsize>,
) {
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = Arc::clone(&fx.pool);
    let wf_rc = fx.wf_rc_id;
    let first_env = env.clone();
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                command(&pool, run, wf_rc, WorkflowRunCommandAction::Pause).await;
                match call.invoke(ctx, &first_env).await {
                    Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Paused,
                    }) => Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Paused,
                    }),
                    other => panic!("{call:?} on a paused run gave {other:?}"),
                }
            })
        },
    )
    .await
    .expect("the paused turn yields");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::RunPausedAtCall { steps_recorded: 0 }
        ),
        "{call:?}: {:?}",
        report.outcome
    );
    assert_eq!(counts(fx, run).await, (0, 0, 1), "{call:?} wrote work");
    assert_eq!(body_runs.load(Ordering::SeqCst), 0, "{call:?} ran its body");
    let facts = fx
        .db
        .client()
        .query_one(
            "SELECT state, wake_up_state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("state");
    let state: i16 = facts.get(0);
    let wake_up_state: i16 = facts.get(1);
    assert_eq!(state, WorkflowRunState::Paused.to_db_code());
    assert_eq!(wake_up_state, 1, "the paused turn yields its wake-up");
}

async fn assert_resumed_call_starts(
    fx: &DurableFixture,
    run: Uuid,
    call: WorkCall,
    env: &WorkEnv,
    body_runs: &Arc<AtomicUsize>,
) {
    command(&fx.pool, run, fx.wf_rc_id, WorkflowRunCommandAction::Resume).await;
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let resumed_env = env.clone();
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                call.invoke(ctx, &resumed_env)
                    .await
                    .map(|()| DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        },
    )
    .await
    .expect("the resumed turn runs");
    assert!(
        !matches!(report.outcome, DurableTurnOutcome::RunPausedAtCall { .. }),
        "{call:?}: {:?}",
        report.outcome
    );
    let (steps, _, workflow_runs) = counts(fx, run).await;
    assert_eq!(steps, 1, "{call:?} did not start at the resumed call");
    assert_eq!(
        workflow_runs,
        call.workflow_runs_when_active(),
        "{call:?} run count"
    );
    assert_eq!(
        body_runs.load(Ordering::SeqCst),
        call.body_runs_when_active(),
        "{call:?} body runs"
    );
}

async fn assert_new_work_call_resumes(call: WorkCall) {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body_runs = Arc::new(AtomicUsize::new(0));
    let env = WorkEnv {
        pool: Arc::clone(&fx.pool),
        run,
        wf_rc: fx.wf_rc_id,
        task_rc: fx.task_rc_id,
        body_runs: Arc::clone(&body_runs),
    };
    assert_paused_call_refused(&fx, run, call, &env, &body_runs).await;
    assert_resumed_call_starts(&fx, run, call, &env, &body_runs).await;
}

#[tokio::test]
async fn a_paused_run_refuses_a_new_run_step_call() {
    assert_new_work_call_resumes(WorkCall::RunStep).await;
}

#[tokio::test]
async fn a_paused_run_refuses_a_new_start_step_call() {
    assert_new_work_call_resumes(WorkCall::StartStep).await;
}

#[tokio::test]
async fn a_paused_run_refuses_a_new_start_steps_call() {
    assert_new_work_call_resumes(WorkCall::StartSteps).await;
}

#[tokio::test]
async fn a_paused_run_refuses_a_new_inline_step_call() {
    assert_new_work_call_resumes(WorkCall::Inline).await;
}

#[tokio::test]
async fn a_paused_run_refuses_a_new_database_step_call() {
    assert_new_work_call_resumes(WorkCall::Database).await;
}

#[tokio::test]
async fn a_paused_run_refuses_a_new_child_call() {
    assert_new_work_call_resumes(WorkCall::Child).await;
}

#[tokio::test]
async fn a_paused_run_refuses_a_new_send_call() {
    assert_new_work_call_resumes(WorkCall::Send).await;
}

#[tokio::test]
async fn a_paused_run_refuses_a_new_start_call() {
    assert_new_work_call_resumes(WorkCall::Start).await;
}

#[tokio::test]
async fn a_paused_run_records_a_new_signal_call() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body_runs = Arc::new(AtomicUsize::new(0));
    let env = WorkEnv {
        pool: Arc::clone(&fx.pool),
        run,
        wf_rc: fx.wf_rc_id,
        task_rc: fx.task_rc_id,
        body_runs: Arc::clone(&body_runs),
    };
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = Arc::clone(&fx.pool);
    let wf_rc = fx.wf_rc_id;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                command(&pool, run, wf_rc, WorkflowRunCommandAction::Pause).await;
                invoke_signal(ctx, &env).await?;
                Ok(DurableBodyResult::Yield)
            })
        },
    )
    .await
    .expect("the paused turn yields");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Yield { steps_recorded: 1 }
        ),
        "{:?}",
        report.outcome
    );
    assert_eq!(counts(&fx, run).await, (1, 0, 1));
    let state: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("state")
        .get(0);
    assert_eq!(state, WorkflowRunState::Paused.to_db_code());
}

#[tokio::test]
async fn a_paused_run_refuses_a_new_signal_or_start_call() {
    assert_new_work_call_resumes(WorkCall::SignalOrStart).await;
}

/// A call answered from the recorded history replays while paused: a
/// recorded start step returns its recorded handle and outcome, then the next
/// new call is refused and the wake-up yields.
#[tokio::test]
async fn a_recorded_call_replays_while_paused_and_the_next_new_call_is_refused() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let handle = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"x\"".to_vec()))
                    .await?;
                let _ = ctx.await_step(handle)?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    )
    .await
    .expect("the first turn suspends");
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    let _ = fx.complete_one_queued_task(b"\"x\"").await;

    let pool = Arc::clone(&fx.pool);
    let wf_rc = fx.wf_rc_id;
    let replayed_ok = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ok = Arc::clone(&replayed_ok);
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                command(&pool, run, wf_rc, WorkflowRunCommandAction::Pause).await;
                let handle = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"x\"".to_vec()))
                    .await?;
                assert_eq!(handle.step_seq, 1);
                ok.store(true, Ordering::SeqCst);
                let _ = ctx.await_step(handle)?;
                match ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"y\"".to_vec()))
                    .await
                {
                    Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Paused,
                    }) => Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Paused,
                    }),
                    other => panic!("the new call after a pause gave {other:?}"),
                }
            })
        },
    )
    .await
    .expect("the paused turn yields");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::RunPausedAtCall { .. }),
        "{:?}",
        report.outcome
    );
    assert!(replayed_ok.load(Ordering::SeqCst));
    assert_eq!(counts(&fx, run).await.0, 1, "no new step was written");
}

/// A new-work call on a run in its ending under the held claim drains the
/// ending, without writing the call.
#[tokio::test]
async fn an_ending_run_drains_after_a_new_work_call_refusal() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = Arc::clone(&fx.pool);
    let wf_rc = fx.wf_rc_id;
    let url = fx.db.url().to_owned();
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                command(
                    &pool,
                    run,
                    wf_rc,
                    WorkflowRunCommandAction::Cancel {
                        running_steps: EndingTaskPolicy::IncludeRunning,
                    },
                )
                .await;
                // Drop the accepted-stop inbox item so that the fence sees the
                // run in its ending itself, as a held claim with no stop item does.
                let cleared = clear_stop_inbox(&url, run).await;
                assert_eq!(cleared, 1, "the cancel follow-up inbox item");
                match ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"x\"".to_vec()))
                    .await
                {
                    Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Ending,
                    }) => Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Ending,
                    }),
                    other => panic!("the ending call gave {other:?}"),
                }
            })
        },
    )
    .await
    .expect("the ending turn runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Cancelled { .. }),
        "{:?}",
        report.outcome
    );
    let state: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("state")
        .get(0);
    assert_eq!(state, WorkflowRunState::Cancelled.to_db_code());
    assert_eq!(counts(&fx, run).await.0, 0, "no new step was written");
}

async fn step_kinds(fx: &DurableFixture, run: Uuid) -> Vec<i16> {
    fx.db
        .client()
        .query(
            "SELECT kind FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("step kinds")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

async fn run_state(fx: &DurableFixture, run: Uuid) -> i16 {
    fx.db
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run state")
        .get(0)
}

#[tokio::test]
async fn a_paused_run_does_not_quarantine_an_unregistered_inline_step() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = Arc::clone(&fx.pool);
    let wf_rc = fx.wf_rc_id;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                command(&pool, run, wf_rc, WorkflowRunCommandAction::Pause).await;
                match ctx
                    .inline_step(
                        "missing.task",
                        b"\"x\"".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        |_| async { Ok(b"\"inline\"".to_vec()) },
                    )
                    .await
                {
                    Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Paused,
                    }) => Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Paused,
                    }),
                    other => panic!("an unregistered inline step on a paused run gave {other:?}"),
                }
            })
        },
    )
    .await
    .expect("the paused turn yields");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::RunPausedAtCall { steps_recorded: 0 }
        ),
        "{:?}",
        report.outcome
    );
    assert_eq!(counts(&fx, run).await, (0, 0, 1));
    assert_eq!(
        run_state(&fx, run).await,
        WorkflowRunState::Paused.to_db_code()
    );
}

async fn hook_target_count(fx: &DurableFixture) -> i64 {
    fx.db
        .client()
        .query_one("SELECT count(*) FROM perennial.perennial_hook_targets", &[])
        .await
        .expect("hook target count")
        .get(0)
}

#[tokio::test]
async fn a_paused_run_writes_no_hook_target_rows() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let before = hook_target_count(&fx).await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = Arc::clone(&fx.pool);
    let wf_rc = fx.wf_rc_id;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                command(&pool, run, wf_rc, WorkflowRunCommandAction::Pause).await;
                let mut request = DurableTaskRequest::new("work.echo", b"\"x\"".to_vec());
                request.end_hooks = vec![HookTargetSpec::Task {
                    task_name: "work.echo".to_owned(),
                    deadline: EndHookDeadline::AfterEnd(Duration::from_secs(3_600)),
                }];
                match ctx.start_task(request).await {
                    Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Paused,
                    }) => Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Paused,
                    }),
                    other => {
                        panic!("a start step with a new hook target on a paused run gave {other:?}")
                    }
                }
            })
        },
    )
    .await
    .expect("the paused turn yields");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::RunPausedAtCall { steps_recorded: 0 }
        ),
        "{:?}",
        report.outcome
    );
    assert_eq!(hook_target_count(&fx).await, before);
    assert_eq!(counts(&fx, run).await, (0, 0, 1));
}

async fn paused_run_records_sleep() -> (DurableFixture, Uuid) {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = Arc::clone(&fx.pool);
    let wf_rc = fx.wf_rc_id;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                command(&pool, run, wf_rc, WorkflowRunCommandAction::Pause).await;
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        },
    )
    .await
    .expect("the paused turn suspends on the sleep");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Suspend {
                steps_recorded: 1,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
    assert_eq!(counts(&fx, run).await, (1, 0, 1));
    assert_eq!(
        step_kinds(&fx, run).await,
        vec![DurableStepKind::Sleep.to_db_code()]
    );
    assert_eq!(
        run_state(&fx, run).await,
        WorkflowRunState::Paused.to_db_code()
    );
    (fx, run)
}

async fn resumed_run_passes_sleep_without_new_step(fx: &DurableFixture, run: Uuid) {
    fx.db
        .client()
        .execute(
            "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
            &[],
        )
        .await
        .expect("advance past the sleep");
    command(&fx.pool, run, fx.wf_rc_id, WorkflowRunCommandAction::Resume).await;
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        },
    )
    .await
    .expect("the resumed turn passes the sleep");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(counts(fx, run).await.0, 1, "no new sleep step");
    assert_eq!(
        step_kinds(fx, run).await,
        vec![DurableStepKind::Sleep.to_db_code()]
    );
}

async fn paused_run_records_wait() {
    let wait_fx = DurableFixture::new().await;
    let wait_run = wait_fx.start_parent(b"{}").await;
    let wait_first = wait_fx
        .claim_and_begin(wait_fx.parent_route_id, wait_fx.parent_vid)
        .await;
    let wait_pool = Arc::clone(&wait_fx.pool);
    let wait_rc = wait_fx.wf_rc_id;
    let report = run_durable_wake_up(
        Arc::clone(&wait_fx.pool),
        StatementLog::Off,
        &wait_first,
        &DurableRunOptions::for_test_url(wait_fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                command(
                    &wait_pool,
                    wait_run,
                    wait_rc,
                    WorkflowRunCommandAction::Pause,
                )
                .await;
                let member = WaitMember::Signal(SignalArrival::Declared {
                    name: "approval".to_owned(),
                    match_key: SignalMatchKey::NoKey,
                });
                let until = WaitUntil::Bound(GraphTimerTarget::AfterDuration {
                    duration_micros: 60_000_000,
                });
                ctx.wait_first(&[member], until).await?;
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        },
    )
    .await
    .expect("the paused turn suspends on the wait");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Suspend {
                steps_recorded: 1,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
    assert_eq!(counts(&wait_fx, wait_run).await, (1, 0, 1));
    assert_eq!(
        step_kinds(&wait_fx, wait_run).await,
        vec![DurableStepKind::WaitFirst.to_db_code()]
    );
    assert_eq!(
        run_state(&wait_fx, wait_run).await,
        WorkflowRunState::Paused.to_db_code()
    );
}

#[tokio::test]
async fn a_paused_run_records_a_new_sleep_and_a_new_wait() {
    let (fx, run) = paused_run_records_sleep().await;
    resumed_run_passes_sleep_without_new_step(&fx, run).await;
    paused_run_records_wait().await;
}

/// An input that the stored value limit refuses gives a paused run the answer
/// of every new call, and not the refusal of the input: the call checks the
/// run also when it fails before the transaction of its step.
#[tokio::test]
async fn a_paused_run_answers_a_too_large_step_input_as_every_new_call() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = Arc::clone(&fx.pool);
    let wf_rc = fx.wf_rc_id;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                command(&pool, run, wf_rc, WorkflowRunCommandAction::Pause).await;
                let too_large =
                    usize::try_from(DEFAULT_STORED_VALUE_LIMIT_BYTES).expect("a size") + 1;
                let input = format!("\"{}\"", "x".repeat(too_large)).into_bytes();
                match ctx
                    .start_task(DurableTaskRequest::new("work.echo", input))
                    .await
                {
                    Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Paused,
                    }) => Err(DurableBodyError::RunNotActive {
                        state: HeldRunNotActive::Paused,
                    }),
                    Ok(_) => panic!("a step with a too large input started on a paused run"),
                    Err(other) => panic!("a too large input on a paused run gave {other}"),
                }
            })
        },
    )
    .await
    .expect("the paused turn yields");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::RunPausedAtCall { steps_recorded: 0 }
        ),
        "{:?}",
        report.outcome
    );
    assert_eq!(counts(&fx, run).await, (0, 0, 1));
}
