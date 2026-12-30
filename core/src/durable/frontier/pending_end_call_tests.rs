//! Tests of each thing that a body can do after an end that is not written yet
//! ([`PendingStepEnd`]), on PostgreSQL: each call and each end of the body, each with
//! a crash, a command or a late inbox item in between.
//!
//! Each case runs twice: once with the pending end, and once with phase 1 that
//! commits before the body. Both must leave the same record.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::mem::discriminant;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;
use uuid::Uuid;

use super::*;
use crate::durable::pause_new_work_tests::{command, invoke_signal, WorkCall, WorkEnv};
use crate::durable::recorded_calls::{RecordedReadTarget, RecordedReadWhat};
use crate::durable::tests::DurableFixture;
use crate::durable::waits::{SignalArrival, WaitMember, WaitUntil};
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::caught_future::caught;
use perennial_core_model::core::crash_points::{with_crash_plan, CrashPlan, CrashPoint};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::signals::SignalMatchKey;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// What the body does after it saw the end of its first step.
#[derive(Debug, Clone, Copy)]
enum Next {
    Work(WorkCall),
    Signal,
    Sleep,
    Record,
    Publish,
    Now,
    StopSteps,
    WaitForASignal,
    CommandAnotherRun,
    CancelATaskRun,
    RequestAnEnd,
    ReadAnotherRun,
    Completes,
    Fails,
    Yields,
    NewSegment,
}

const EVERY_NEXT: [Next; 24] = [
    Next::Work(WorkCall::RunStep),
    Next::Work(WorkCall::StartStep),
    Next::Work(WorkCall::StartSteps),
    Next::Work(WorkCall::Inline),
    Next::Work(WorkCall::Database),
    Next::Work(WorkCall::Child),
    Next::Work(WorkCall::Send),
    Next::Work(WorkCall::Start),
    Next::Work(WorkCall::SignalOrStart),
    Next::Signal,
    Next::Sleep,
    Next::Record,
    Next::Publish,
    Next::Now,
    Next::StopSteps,
    Next::WaitForASignal,
    Next::CommandAnotherRun,
    Next::CancelATaskRun,
    Next::RequestAnEnd,
    Next::ReadAnotherRun,
    Next::Completes,
    Next::Fails,
    Next::Yields,
    Next::NewSegment,
];

/// The crash point that follows the commit of a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterItsCommit {
    CrashesAt(CrashPoint),
    /// The call has neither of the two points: it commits nothing by itself,
    /// or its commit has no crash point here.
    HasNoPoint,
}

impl Next {
    const fn after_its_commit(self) -> AfterItsCommit {
        match self {
            Self::Work(
                WorkCall::RunStep | WorkCall::StartStep | WorkCall::StartSteps | WorkCall::Child,
            )
            | Self::StopSteps => AfterItsCommit::CrashesAt(CrashPoint::AfterFrontierCommit),
            Self::Work(WorkCall::Send | WorkCall::Start | WorkCall::SignalOrStart)
            | Self::Signal
            | Self::CommandAnotherRun
            | Self::CancelATaskRun
            | Self::RequestAnEnd
            | Self::ReadAnotherRun => {
                AfterItsCommit::CrashesAt(CrashPoint::AfterRecordedCallCommit)
            }
            Self::Work(WorkCall::Inline | WorkCall::Database)
            | Self::Sleep
            | Self::Record
            | Self::Publish
            | Self::Now
            | Self::WaitForASignal
            | Self::Completes
            | Self::Fails
            | Self::Yields
            | Self::NewSegment => AfterItsCommit::HasNoPoint,
        }
    }

    async fn run(
        self,
        ctx: &mut DurableContext,
        env: &WorkEnv,
    ) -> Result<DurableBodyResult, DurableBodyError> {
        match self {
            Self::Work(call) => call.invoke(ctx, env).await?,
            Self::Signal => invoke_signal(ctx, env).await?,
            Self::Sleep => {
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(3_600)))
                    .await?;
            }
            Self::Record => {
                let _value = ctx.record(|| b"\"r\"".to_vec()).await?;
            }
            Self::Publish => ctx.publish("status", b"\"p\"").await?,
            Self::Now => {
                let _now = ctx.now().await?;
            }
            Self::StopSteps => {
                let request = DurableTaskRequest::new("work.echo", b"2".to_vec());
                let open = ctx.start_task(request).await?;
                ctx.stop_steps(&[open]).await?;
            }
            Self::WaitForASignal => {
                let signal = WaitMember::Signal(SignalArrival::Declared {
                    name: "approval".to_owned(),
                    match_key: SignalMatchKey::NoKey,
                });
                let _answer = ctx.wait_first(&[signal], WaitUntil::NoTimeBound).await?;
            }
            Self::CommandAnotherRun => {
                let pause = WorkflowRunCommandAction::Pause;
                let _answer = ctx.command_workflow_run(no_run(env), pause, "test").await?;
            }
            Self::CancelATaskRun => {
                let target = TaskRunLocation {
                    task_run_id: absent_id(env.run),
                    retention_class_id: env.task_rc,
                };
                let scope = CancelScope::StopIfRunning;
                let _answer = ctx.cancel_task_run(target, scope, "test").await?;
            }
            Self::RequestAnEnd => {
                let window = Duration::from_secs(1);
                let _answer = ctx.request_end(no_run(env), window, "test").await?;
            }
            Self::ReadAnotherRun => {
                let target = RecordedReadTarget::WorkflowRun {
                    run: no_run(env),
                    workflow_name: "dur.child".to_owned(),
                };
                let _read = ctx.read_other_run(target, RecordedReadWhat::State).await?;
            }
            Self::NewSegment => {
                return Ok(DurableBodyResult::NewSegment {
                    carry_bytes: b"{}".to_vec(),
                    target_version: None,
                })
            }
            Self::Completes => return Ok(DurableBodyResult::Completed(b"1".to_vec())),
            Self::Fails => {
                return Ok(DurableBodyResult::Failed {
                    error_code: "USER_ERR".to_owned(),
                    error_message: None,
                    error_data: None,
                })
            }
            Self::Yields => {}
        }
        Ok(DurableBodyResult::Yield)
    }
}

/// An id of the same time as the run `run` that no run has. It is the same in each turn.
fn absent_id(run: Uuid) -> Uuid {
    Uuid::from_u128(run.as_u128() ^ 1)
}

/// A workflow run that does not exist: the call records its absence.
fn no_run(env: &WorkEnv) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: absent_id(env.run),
        retention_class_id: env.wf_rc,
    }
}

/// What comes between the end that the body saw and its next call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Between {
    Nothing,
    /// The process dies before the call. The wake-up runs again.
    CrashBeforeTheCall,
    /// The process dies at this point of the call, which the call must reach.
    CrashAt(CrashPoint),
    Pause,
    Cancel,
    /// An inbox item with a lower number than the end of the step commits.
    LateItemWithALowerNumber,
}

/// Whether the crash of a case came.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlannedCrash {
    /// The case plans no crash point.
    NotPlanned,
    Came,
    /// No call reached the armed point, so the case ran with no crash.
    NotReached(CrashPoint),
}

/// The end of the last turn of a case.
struct Ran {
    outcome: DurableTurnOutcome,
    crash: PlannedCrash,
}

/// When the end of the first step is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndIsWritten {
    BeforeTheBody,
    AfterTheBodySawIt,
}

impl Ran {
    fn with_no_crash_point(outcome: DurableTurnOutcome) -> Self {
        Self {
            outcome,
            crash: PlannedCrash::NotPlanned,
        }
    }
}

struct Case {
    fx: DurableFixture,
    env: WorkEnv,
    begun: BegunWakeUp,
    next: Next,
    between: Between,
    written: EndIsWritten,
}

impl Case {
    /// A run whose first step ended while its wake-up lingers.
    async fn new(next: Next, between: Between, written: EndIsWritten) -> Self {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let env = WorkEnv {
            pool: Arc::clone(&fx.pool),
            run,
            wf_rc: fx.wf_rc_id,
            task_rc: fx.task_rc_id,
            body_runs: Arc::new(AtomicUsize::new(0)),
        };
        let case = Self {
            fx,
            env,
            begun,
            next,
            between,
            written,
        };
        let first = case.turn(Between::Nothing, &Arc::new(Notify::new())).await;
        assert!(
            matches!(first, DurableTurnOutcome::Lingering { .. }),
            "{next:?}: {first:?}"
        );
        let _task = case.fx.complete_one_queued_task(b"1").await;
        case
    }

    /// One turn of the wake-up. `between` runs after the body saw the end of its step.
    async fn turn(&self, between: Between, seen: &Arc<Notify>) -> DurableTurnOutcome {
        let options = DurableRunOptions {
            linger: LingerWindow::open_for(Duration::from_secs(60)),
            steps_recorded_before: match self.written {
                EndIsWritten::BeforeTheBody => 0,
                EndIsWritten::AfterTheBodySawIt => 1,
            },
            ..DurableRunOptions::for_test_url(self.fx.db.url())
        };
        let (env, next, seen) = (self.env.clone(), self.next, Arc::clone(seen));
        let url = self.fx.db.url().to_owned();
        run_durable_wake_up(
            Arc::clone(&self.fx.pool),
            StatementLog::Off,
            &self.begun,
            &options,
            move |ctx| {
                Box::pin(async move {
                    let request = DurableTaskRequest::new("work.echo", b"1".to_vec());
                    let _output = ctx.run_task(request).await?;
                    happens(between, &env, &url, &seen).await;
                    next.run(ctx, &env).await
                })
            },
        )
        .await
        .expect("the turn runs")
        .outcome
    }

    /// The turn that takes the end of the step, and after a crash one more turn.
    async fn run(&self) -> Ran {
        let seen = Arc::new(Notify::new());
        match self.between {
            Between::CrashBeforeTheCall => {
                tokio::select! {
                    ended = self.turn(self.between, &seen) => panic!("the process died: {ended:?}"),
                    () = seen.notified() => {}
                }
                Ran::with_no_crash_point(self.turn(Between::Nothing, &seen).await)
            }
            Between::CrashAt(point) => {
                let plan = CrashPlan::new();
                plan.arm(point);
                let turn = self.turn(Between::Nothing, &seen);
                let outcome = match caught(with_crash_plan(Some(plan.clone()), turn)).await {
                    Ok(outcome) => outcome,
                    Err(_died) => self.turn(Between::Nothing, &seen).await,
                };
                Ran {
                    outcome,
                    crash: match plan.armed() {
                        Some(point) => PlannedCrash::NotReached(point),
                        None => PlannedCrash::Came,
                    },
                }
            }
            Between::Nothing
            | Between::Pause
            | Between::Cancel
            | Between::LateItemWithALowerNumber => {
                Ran::with_no_crash_point(self.turn(self.between, &seen).await)
            }
        }
    }

    /// The record of the run, as text: its steps, its inbox, its counters and its state.
    async fn record(&self) -> String {
        self.fx
            .db
            .client()
            .query_one(
                "SELECT jsonb_pretty(jsonb_build_object( \
                    'steps', (SELECT jsonb_agg(jsonb_build_array(step_seq, kind, state, ended_rank) \
                                               ORDER BY step_seq) \
                              FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = r.id), \
                    'inbox', (SELECT jsonb_agg(jsonb_build_array(kind, command) ORDER BY seq) \
                              FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = r.id), \
                    'counters', jsonb_build_array(r.open_steps, r.failed_steps, r.next_ended_rank), \
                    'state', r.state, 'wake_up', r.wake_up_state, \
                    'task_runs', (SELECT count(*) FROM perennial.perennial_task_runs), \
                    'workflow_runs', (SELECT count(*) FROM perennial.perennial_workflow_runs), \
                    'signals', (SELECT count(*) FROM perennial.perennial_workflow_run_signals))) \
                 FROM perennial.perennial_workflow_runs r WHERE r.id = $1",
                &[&self.env.run],
            )
            .await
            .expect("read the record")
            .get(0)
    }
}

async fn happens(between: Between, env: &WorkEnv, url: &str, seen: &Notify) {
    match between {
        Between::Nothing | Between::CrashAt(_) => {}
        Between::CrashBeforeTheCall => {
            seen.notify_one();
            std::future::pending::<()>().await;
        }
        Between::Pause => {
            command(
                &env.pool,
                env.run,
                env.wf_rc,
                WorkflowRunCommandAction::Pause,
            )
            .await;
        }
        Between::Cancel => {
            let cancel = WorkflowRunCommandAction::Cancel {
                running_steps: EndingTaskPolicy::IncludeRunning,
            };
            command(&env.pool, env.run, env.wf_rc, cancel).await;
        }
        Between::LateItemWithALowerNumber => {
            let client = perennial_core_store::test_support::connect(url).await;
            let added = client
                .execute(
                    "INSERT INTO perennial.perennial_workflow_run_inbox (workflow_run_id, seq, kind, command) \
                     VALUES ($1, 0, 4, 2)",
                    &[&env.run],
                )
                .await
                .expect("the late item");
            assert_eq!(added, 1);
        }
    }
}

/// Runs `next` after `between` with each time of the write, and compares the records.
async fn both_leave_the_same_record(next: Next, between: Between) -> Result<(), String> {
    let mut left = Vec::new();
    for written in [EndIsWritten::BeforeTheBody, EndIsWritten::AfterTheBodySawIt] {
        let case = Case::new(next, between, written).await;
        let bound = Duration::from_secs(20);
        let Ran { outcome, crash } = tokio::time::timeout(bound, case.run())
            .await
            .map_err(|_elapsed| format!("{next:?} after {between:?}, {written:?}: no end"))?;
        match crash {
            PlannedCrash::NotReached(point) => {
                return Err(format!("{next:?}, {written:?}: no call reached {point:?}"));
            }
            PlannedCrash::NotPlanned | PlannedCrash::Came => {}
        }
        left.push((
            discriminant(&outcome),
            format!("{outcome:?}"),
            case.record().await,
        ));
    }
    match left[0].0 == left[1].0 && left[0].2 == left[1].2 {
        true => Ok(()),
        false => Err(format!("{next:?} after {between:?}:\n{left:#?}")),
    }
}

async fn every_next_after(between: Between) {
    each_leaves_the_same_record(EVERY_NEXT.map(|next| (next, between))).await;
}

async fn each_leaves_the_same_record(cases: impl IntoIterator<Item = (Next, Between)>) {
    let mut different = Vec::new();
    for (next, between) in cases {
        if let Err(difference) = both_leave_the_same_record(next, between).await {
            different.push(difference);
        }
    }
    assert!(different.is_empty(), "{}", different.join("\n"));
}

#[tokio::test]
async fn each_call_after_an_unwritten_end_leaves_the_record_of_a_written_one() {
    every_next_after(Between::Nothing).await;
}

#[tokio::test]
async fn a_crash_before_each_call_loses_no_end_and_repeats_none() {
    every_next_after(Between::CrashBeforeTheCall).await;
}

#[tokio::test]
async fn a_crash_after_the_commit_of_each_call_repeats_no_end() {
    let crashes = EVERY_NEXT
        .into_iter()
        .filter_map(|next| match next.after_its_commit() {
            AfterItsCommit::CrashesAt(point) => Some((next, Between::CrashAt(point))),
            AfterItsCommit::HasNoPoint => None,
        });
    each_leaves_the_same_record(crashes).await;
}

#[tokio::test]
async fn a_pause_between_an_end_and_each_call_stops_the_call_and_keeps_the_end() {
    every_next_after(Between::Pause).await;
}

#[tokio::test]
async fn a_cancel_between_an_end_and_each_call_stops_the_call_and_keeps_the_end() {
    every_next_after(Between::Cancel).await;
}

#[tokio::test]
async fn a_late_item_with_a_lower_number_stays_for_the_next_turn() {
    every_next_after(Between::LateItemWithALowerNumber).await;
}
