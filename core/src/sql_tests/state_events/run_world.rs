//! The world of the durable function runs: the production function of each event.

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

use chrono::Utc;
use uuid::Uuid;

use super::attempt_worker::{AttemptWorker, RETRIED_CODE};
use super::graph_turn::{register_graph, GraphOfTheWalk};
use super::run_body::{run_body, BodyOfOneTurn, DATABASE_TASK, STEP_TASK};
use super::run_starts::RunStart;
use super::run_step::RunningStep;
use super::run_table::{Does, ParentCommand, RunAnswer, RunEvent};
use super::standing::{Command, End, EndsAs, NothingChanged, RunningSteps};
use super::task_table::EndOfBody;
use super::task_world::one_place_limit;
use crate::broker::claims::{
    claim_wake_ups, ClaimLimit, ClaimWakeUpsRequest, SkippedTaskNameIds, WakeUpClaimRouteInput,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::error::BrokerError;
use crate::broker::pools::open_pools_with_held_pump_for_test_url;
use crate::broker::registries::{RunLimitBinding, RunLimitScope, WorkflowForm};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::broker::workflow_start::{
    prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
    StartWorkflowItemOutcome, WorkflowStartItem,
};
use crate::catalog::{ChildProcessExitKind, EndingTaskPolicy, SeatEndCode, WorkflowRunState};
use crate::core::history::enqueue::DeclaredRunLimitBinding;
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::worker::recovery::TaskEndDeadWorkerReleaser;
use crate::workflow_engine::child_cascade::{
    deliver_child_cascades, ChildCascades, ChildCommand, ParentRun,
};
use crate::workflow_engine::durable::{run_durable_wake_up, DurableRunOptions, DurableTurnOutcome};
use crate::workflow_engine::engine_clock::READ_ENGINE_CLOCK;
use crate::workflow_engine::engine_failure::{end_failed_wake_up, FailedWakeUp, FailedWakeUpEnd};
use crate::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandError, CommandIssuer, CommandRefusal,
    QuarantineId, WorkflowRunCommand, WorkflowRunCommandAction,
};
use crate::workflow_engine::port_tests::support::{
    retrying_task_options, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::workflow_engine::signals::{
    prepare_signal, request_end, send_signal, EndRequestAnswer, EndRequestCommand, EndRequestError,
    EndRequestIssuer, EndRequestRefusal, SignalDedup, SignalDelivery, SignalMatchKey,
    SignalRefusal, SignalSendAnswer, SignalSendError, SignalSendRequest, SignalSender,
};
use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue};
use crate::workflow_engine::wake_up::{
    begin_wake_up, record_wake_up_crash_or_quarantine, release_unreached_wake_up,
    BeginWakeUpOutcome, BeginWakeUpRequest, BegunWakeUp, StepsRecorded, WakeUpCrashRecordRequest,
    WakeUpExitFacts, WakeUpFailureKind, WakeUpReleaseOutcome,
};

/// The version of each workflow that a run starts with.
pub(super) const WORKFLOW_VERSION: i16 = 1;
/// The second version of the durable function, to which a run can move.
const OTHER_VERSION: i16 = 2;
/// The signal that the body of the walk waits for.
pub(super) const AWAITED_SIGNAL: &str = "go";
/// The time limit of the wait for a signal: no chain of a walk is so long.
pub(super) const SIGNAL_LIMIT: Duration = Duration::from_secs(365 * 24 * 3_600);
/// A signal that no wait of the body names.
const OTHER_SIGNAL: &str = "note";
/// Test tuning: above the signals that one chain of a walk sends.
const SIGNAL_BUFFER: i32 = 100;
/// The delay of a later start and of a retry, and the sleep of the body: below
/// the hour that [`RunEvent::HourPasses`] moves the clock.
pub(super) const A_WHILE: Duration = Duration::from_secs(30 * 60);
/// The end window of a run, and its deadline when it starts now: longer than
/// [`A_WHILE`] and below the hour.
const A_LONGER_WHILE: Duration = Duration::from_secs(45 * 60);
/// The deadline after a start that is [`A_WHILE`] away.
const A_SHORT_WHILE: Duration = Duration::from_secs(15 * 60);
const AN_HOUR_SECONDS: i64 = 3_600;
/// Longer than the largest delay after a wake-up whose engine failed (30 seconds), and so
/// short that the failures of one chain take less than [`A_WHILE`].
const PAST_THE_DELAY_SECONDS: i64 = 31;
/// Test tuning: above the attempts of a step in every chain of a walk.
const STEP_ATTEMPTS: u32 = 20;
/// The lease of a claimed attempt. Its begin follows at once.
const STEP_LEASE: Duration = Duration::from_secs(60);
/// The claim generations come from a sequence that starts at 1, so no claim
/// has this one: a worker that names it lost its claim.
pub(super) const GONE_GENERATION: i64 = 0;
/// The event numbers come from a sequence: no quarantine has this one.
const QUARANTINE_OF_NO_RUN: i64 = i64::MAX;
/// A crash limit that no chain reaches, and the one that the first crash reaches.
const FAR_CRASH_LIMIT: i16 = 100;
const FIRST_CRASH_LIMIT: i16 = 1;
/// The signal of the operating system that killed the process.
const KILLED: i32 = 9;
/// The run limit of a walk that has one.
const RUN_LIMIT: &str = "walk.limit";

/// The wake-up that the worker of the walk holds for the run.
#[derive(Debug, Clone)]
pub(super) enum HeldWakeUp {
    Nothing,
    Claimed { generation: i64 },
    Begun(Box<BegunWakeUp>),
}

impl RunSubject {
    /// A run that no worker took yet.
    pub(super) const fn new(workflow: WalkWorkflow, run: Uuid) -> Self {
        Self {
            workflow,
            run,
            calls: Vec::new(),
            wake_up: HeldWakeUp::Nothing,
            step: RunningStep::Nothing,
        }
    }

    /// The turn of the begun wake-up ran, so the worker holds none any more.
    pub(super) fn gave_its_wake_up_back(&mut self) {
        self.wake_up = HeldWakeUp::Nothing;
    }
}

impl HeldWakeUp {
    fn generation(&self) -> i64 {
        match self {
            Self::Nothing => GONE_GENERATION,
            Self::Claimed { generation } => *generation,
            Self::Begun(begun) => begun.claim_generation,
        }
    }
}

/// A workflow of the walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WalkWorkflow {
    /// The durable function whose code the events choose ([`Does`]).
    Function,
    /// The durable function that starts [`Self::Function`] as its child.
    Parent,
    Graph(GraphOfTheWalk),
}

impl WalkWorkflow {
    /// The workflows of a walk. A walk with a run limit has the durable function
    /// alone: a workflow with a limit names no other one of that limit as a step.
    const fn all(limit: LimitOfTheWalk) -> &'static [Self] {
        match limit {
            LimitOfTheWalk::OnePlace => &[Self::Function],
            LimitOfTheWalk::NoLimit => &[
                Self::Function,
                Self::Parent,
                Self::Graph(GraphOfTheWalk::SignalWait),
                Self::Graph(GraphOfTheWalk::Sleep),
                Self::Graph(GraphOfTheWalk::Task),
            ],
        }
    }

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Function => "walk.function",
            Self::Parent => "walk.parent",
            Self::Graph(GraphOfTheWalk::SignalWait) => "walk.graph_of_a_signal_wait",
            Self::Graph(GraphOfTheWalk::Sleep) => "walk.graph_of_a_sleep",
            Self::Graph(GraphOfTheWalk::Task) => "walk.graph_of_a_task",
        }
    }

    const fn form(self) -> WorkflowForm {
        match self {
            Self::Function | Self::Parent => WorkflowForm::DurableFunction,
            Self::Graph(_) => WorkflowForm::Graph,
        }
    }
}

/// One run of the walk.
pub(super) struct RunSubject {
    workflow: WalkWorkflow,
    pub(super) run: Uuid,
    /// The recorded calls of its body, in order. Each turn replays them.
    calls: Vec<Does>,
    wake_up: HeldWakeUp,
    pub(super) step: RunningStep,
}

/// The run limit of the workflow of the walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LimitOfTheWalk {
    NoLimit,
    /// One run at a time; the others wait in line.
    OnePlace,
}

pub(super) struct RunWorld {
    pub(super) h: GraphTestHarness,
    limit: LimitOfTheWalk,
    /// The worker that runs the steps. It holds the wake-ups under the same id.
    pub(super) worker: AttemptWorker,
    /// What the recovery does with the begun attempts of a lost worker.
    pub(super) releaser: TaskEndDeadWorkerReleaser,
}

impl RunWorld {
    pub(super) async fn new(limit: LimitOfTheWalk) -> Self {
        let retries = retrying_task_options(STEP_ATTEMPTS, &[RETRIED_CODE]);
        let mut config = HarnessConfig::default()
            .with_task_options(STEP_TASK, retries)
            .with_database_step_task(DATABASE_TASK);
        config.error_codes.push(RETRIED_CODE.to_owned());
        let config = match limit {
            LimitOfTheWalk::NoLimit => config,
            LimitOfTheWalk::OnePlace => config.with_run_limit(one_place_limit(RUN_LIMIT)),
        };
        let workflows = WalkWorkflow::all(limit);
        let config = workflows
            .iter()
            .flat_map(|workflow| definitions_of(*workflow, limit))
            .fold(config, HarnessConfig::with_workflow);
        let mut h = GraphTestHarness::new(config).await;
        for workflow in workflows {
            match workflow {
                WalkWorkflow::Function | WalkWorkflow::Parent => {}
                WalkWorkflow::Graph(graph) => register_graph(&mut h, workflow.name(), *graph),
            }
        }
        h.install_test_clock().await;
        let worker = AttemptWorker {
            pool: Arc::clone(&h.pool),
            id: h.ids.worker_id,
            routes: h.all_attempt_routes(),
            lease: STEP_LEASE,
            skipped_tasks: SkippedTaskNameIds::none(),
        };
        let pools = open_pools_with_held_pump_for_test_url(h.db.url());
        Self {
            h,
            limit,
            worker,
            releaser: TaskEndDeadWorkerReleaser::new(pools),
        }
    }

    pub(super) async fn teardown(self) {
        self.h.teardown().await;
    }

    fn location(&self, run: Uuid) -> WorkflowRunLocation {
        WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: self.h.workflow_class_id,
        }
    }

    /// Runs one statement of the test on the connection of the harness.
    pub(super) async fn execute(&self, sql: &str) {
        self.h
            .db
            .client()
            .batch_execute(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    /// Moves the test clock back to the clock of the server. No open run may be
    /// left: its times would lie in the future again.
    pub(super) async fn reset_the_clock(&self) {
        self.execute("UPDATE horsies.horsies_test_clock SET offset_by = interval '0'")
            .await;
    }

    pub(super) async fn start_run(&self, workflow: WalkWorkflow, start: RunStart) -> RunSubject {
        let mut item = WorkflowStartItem::new(
            workflow.name(),
            Some(WORKFLOW_VERSION),
            self.h.workflow_class_id,
            b"{}".to_vec(),
        );
        (item.due, item.deadline) = match start {
            RunStart::Now => (
                WorkflowStartDue::Immediate,
                WorkflowStartDeadline::NoDeadline,
            ),
            RunStart::InAWhile => (
                WorkflowStartDue::AfterDelay(A_WHILE),
                WorkflowStartDeadline::NoDeadline,
            ),
            RunStart::NowWithADeadline => (
                WorkflowStartDue::Immediate,
                WorkflowStartDeadline::AfterDue(A_LONGER_WHILE),
            ),
            RunStart::InAWhileWithADeadline => (
                WorkflowStartDue::AfterDelay(A_WHILE),
                WorkflowStartDeadline::AfterDue(A_SHORT_WHILE),
            ),
        };
        item.declared_run_limit = match self.limit {
            LimitOfTheWalk::NoLimit => None,
            LimitOfTheWalk::OnePlace => Some(DeclaredRunLimitBinding::whole(RUN_LIMIT)),
        };
        let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
            .expect("a valid start");
        let started = start_workflow(
            &self.h.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            StartMode::Fresh,
        )
        .await
        .expect("the start");
        let StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } = started.item
        else {
            panic!("the start gives {:?}", started.item);
        };
        RunSubject::new(workflow, workflow_run_id)
    }

    pub(super) async fn send_event(&self, subject: &mut RunSubject, event: RunEvent) -> RunAnswer {
        match event {
            RunEvent::Command(command) => {
                let command = self.command(subject.run, command).await;
                answer_of_command(
                    run_workflow_run_command(&self.h.pool, StatementLog::Off, None, &command).await,
                )
            }
            RunEvent::EndRequest => self.request_the_end(subject.run).await,
            RunEvent::FromParent(command) => {
                self.deliver_from_a_parent(subject.run, command).await;
                RunAnswer::ParentServed
            }
            RunEvent::Signal => self.signal(subject).await,
            RunEvent::Claim => self.claim(subject).await,
            RunEvent::Begin => {
                let generation = subject.wake_up.generation();
                self.begin(subject, generation).await
            }
            RunEvent::LateBegin => self.begin(subject, GONE_GENERATION).await,
            RunEvent::Turn(does) => {
                let begun = self.begun_of(subject);
                match subject.workflow {
                    WalkWorkflow::Function | WalkWorkflow::Parent => {
                        self.turn(subject, begun, does, None).await
                    }
                    // The node of the graph is the call.
                    WalkWorkflow::Graph(_) => self.graph_turn(subject, &begun).await,
                }
            }
            RunEvent::TurnMeets(command, does) => {
                let begun = self.begun_of(subject);
                let command = self.command(subject.run, command).await;
                self.turn(subject, begun, does, Some(command)).await
            }
            RunEvent::LateTurn => {
                let begun = self.gone_wake_up(subject);
                match subject.workflow {
                    WalkWorkflow::Function | WalkWorkflow::Parent => {
                        self.turn(subject, begun, Does::Return, None).await
                    }
                    WalkWorkflow::Graph(_) => self.graph_turn(subject, &begun).await,
                }
            }
            RunEvent::Crash => self.crash(subject, FAR_CRASH_LIMIT).await,
            RunEvent::CrashAtLimit => self.crash(subject, FIRST_CRASH_LIMIT).await,
            RunEvent::NoChildProcess => self.give_the_wake_up_back(subject).await,
            // One failure is the limit here too, and it stops no run: the cause can clear.
            RunEvent::DatabaseFails => {
                self.stop_the_engine(subject, &BrokerError::ListenerClosed, FIRST_CRASH_LIMIT)
                    .await
            }
            RunEvent::EngineStops => {
                self.stop_the_engine(subject, &a_cause_that_stays(), FAR_CRASH_LIMIT)
                    .await
            }
            RunEvent::EngineStopsAtLimit => {
                self.stop_the_engine(subject, &a_cause_that_stays(), FIRST_CRASH_LIMIT)
                    .await
            }
            RunEvent::WorkerLost => {
                self.lose_the_worker().await;
                subject.wake_up = HeldWakeUp::Nothing;
                subject.step = RunningStep::Nothing;
                RunAnswer::WorkerReaped
            }
            RunEvent::StepBegins => self.step_begins(subject).await,
            RunEvent::StepEnds => self.step_ends(subject, EndOfBody::Completes).await,
            RunEvent::StepFails => self.step_ends(subject, EndOfBody::FailsForNow).await,
            RunEvent::HourPasses => {
                self.h.advance_clock(AN_HOUR_SECONDS).await;
                RunAnswer::HourPassed
            }
        }
    }

    // --- the commands and the signals ---------------------------------------

    async fn command(&self, run: Uuid, command: Command) -> WorkflowRunCommand {
        let action = match command {
            Command::Pause => WorkflowRunCommandAction::Pause,
            Command::Resume => WorkflowRunCommandAction::Resume,
            Command::Cancel(running_steps) => WorkflowRunCommandAction::Cancel {
                running_steps: policy_of(running_steps),
            },
            Command::Fail(running_steps) => WorkflowRunCommandAction::Fail {
                running_steps: policy_of(running_steps),
            },
            Command::Unblock => WorkflowRunCommandAction::Unblock {
                quarantine: self.quarantine_of(run).await,
            },
            Command::UnblockOfAnother => WorkflowRunCommandAction::Unblock {
                quarantine: QuarantineId::from_event_seq(QUARANTINE_OF_NO_RUN),
            },
            Command::MoveToOwnVersion => WorkflowRunCommandAction::MoveToVersion {
                version: self.version_of(run).await,
            },
        };
        self.command_with(run, action)
    }

    fn command_with(&self, run: Uuid, action: WorkflowRunCommandAction) -> WorkflowRunCommand {
        WorkflowRunCommand {
            target: self.location(run),
            command_id: mint_workflow_id().expect("a command id"),
            operator_reason: "the walk".to_owned(),
            issuer: CommandIssuer::Operator,
            action,
        }
    }

    /// The command to move `run` to the version that it does not have.
    pub(super) async fn move_to_the_other_version(&self, run: Uuid) -> RunAnswer {
        let version = match self.version_of(run).await {
            WORKFLOW_VERSION => OTHER_VERSION,
            _ => WORKFLOW_VERSION,
        };
        let command = self.command_with(run, WorkflowRunCommandAction::MoveToVersion { version });
        answer_of_command(
            run_workflow_run_command(&self.h.pool, StatementLog::Off, None, &command).await,
        )
    }

    /// The version that the run has.
    async fn version_of(&self, run: Uuid) -> i16 {
        self.h
            .db
            .client()
            .query_one(
                "SELECT v.version FROM horsies.horsies_workflow_runs r \
                 JOIN horsies.horsies_workflow_versions v \
                   ON v.workflow_version_id = r.workflow_version_id WHERE r.id = $1",
                &[&run],
            )
            .await
            .expect("read the version of the run")
            .get(0)
    }

    /// The current quarantine of the run, or one of no run.
    async fn quarantine_of(&self, run: Uuid) -> QuarantineId {
        let seq: Option<i64> = self
            .h
            .db
            .client()
            .query_one(
                "SELECT quarantine_event_seq FROM horsies.horsies_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("read the quarantine of the run")
            .get(0);
        QuarantineId::from_event_seq(seq.unwrap_or(QUARANTINE_OF_NO_RUN))
    }

    async fn request_the_end(&self, run: Uuid) -> RunAnswer {
        let command = EndRequestCommand {
            target: self.location(run),
            window: A_LONGER_WHILE,
            command_id: mint_workflow_id().expect("a command id"),
            operator_reason: "the walk".to_owned(),
            issuer: EndRequestIssuer::Operator,
        };
        match request_end(&self.h.pool, StatementLog::Off, None, None, &command).await {
            Ok(EndRequestAnswer::Recorded { .. }) => RunAnswer::EndRequestRecorded,
            Ok(EndRequestAnswer::AlreadyRequested { .. }) => RunAnswer::EndRequestedBefore,
            Err(EndRequestError::Refused(EndRequestRefusal::NotAllowedInState { .. })) => {
                RunAnswer::CommandRefused(NothingChanged::NotAllowedInState)
            }
            Err(EndRequestError::Refused(EndRequestRefusal::RunAlreadyEnded { .. })) => {
                RunAnswer::CommandRefused(NothingChanged::RunAlreadyEnded)
            }
            other => panic!("the end request gives {other:?}"),
        }
    }

    /// Delivers `command` to the run as a wake-up of its parent does. The delivery
    /// takes one fact from the parent: the leaf, which holds a whole tree of runs.
    async fn deliver_from_a_parent(&self, run: Uuid, command: ParentCommand) {
        let mut cascades = ChildCascades::default();
        cascades.send(
            run,
            match command {
                ParentCommand::Pause => ChildCommand::Pause,
                ParentCommand::Resume => ChildCommand::Resume,
                ParentCommand::Cancel => ChildCommand::Cancel(EndingTaskPolicy::IncludeRunning),
            },
        );
        let run_leaf: String = self
            .h
            .db
            .client()
            .query_one(
                "SELECT horsies.horsies_workflow_fact_leaf_name('horsies_workflow_runs', $1, $2)",
                &[&self.h.workflow_class_id, &run],
            )
            .await
            .expect("the leaf of the run")
            .get(0);
        let pool = &self.h.pool;
        let deadline = pool.worker_parent_work_deadline();
        let mut connection = checkout_batch(pool, &READ_ENGINE_CLOCK, deadline)
            .await
            .expect("a connection");
        let parent = ParentRun {
            run: self.location(run),
            run_leaf: &run_leaf,
        };
        deliver_child_cascades(pool, &mut connection, StatementLog::Off, parent, &cascades)
            .await
            .expect("the delivery");
    }

    async fn signal(&self, subject: &RunSubject) -> RunAnswer {
        let waits = self.waits_for_the_signal(subject.run).await;
        let name = if waits { AWAITED_SIGNAL } else { OTHER_SIGNAL };
        let request = SignalSendRequest {
            target: self.location(subject.run),
            expected_workflow_name: Some(subject.workflow.name().to_owned()),
            signal_name: name.to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByRequestId,
            request_id: mint_workflow_id().expect("a request id"),
        };
        let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
        match send_signal(&self.h.pool, StatementLog::Off, None, None, &prepared).await {
            Ok(SignalSendAnswer::Accepted { delivery, .. }) => match delivery {
                SignalDelivery::Delivered => RunAnswer::SignalDelivered,
                SignalDelivery::Buffered => RunAnswer::SignalBuffered,
            },
            Err(SignalSendError::Refused(SignalRefusal::RunEnding)) => RunAnswer::SignalRunEnding,
            Err(SignalSendError::Refused(SignalRefusal::RunEnded { .. })) => {
                RunAnswer::SignalRunEnded
            }
            other => panic!("the signal gives {other:?}"),
        }
    }

    // --- the wake-up --------------------------------------------------------

    /// The routes of the wake-ups of `workflow`: a claim for one run of a walk takes no
    /// wake-up of another one.
    fn routes_of(&self, workflow: WalkWorkflow) -> Vec<WakeUpClaimRouteInput> {
        let versions: Vec<i32> = self
            .h
            .ids
            .workflow_versions
            .iter()
            .filter(|((name, _version), _id)| name == workflow.name())
            .map(|(_, id)| *id)
            .collect();
        let mut routes = self.h.all_wake_up_routes();
        routes.retain(|route| versions.contains(&route.workflow_version_id));
        routes
    }

    async fn claim(&self, subject: &mut RunSubject) -> RunAnswer {
        let request = ClaimWakeUpsRequest {
            worker_id: self.h.ids.worker_id,
            routes: self.routes_of(subject.workflow),
            limit: ClaimLimit::from_constant(1),
            runs_held_by_worker: Vec::new(),
        };
        let taken = claim_wake_ups(&self.h.pool, StatementLog::Off, &request)
            .await
            .expect("the claim")
            .claimed;
        let Some(entry) = taken.into_iter().next() else {
            return RunAnswer::NothingDue;
        };
        assert_eq!(
            entry.workflow_run_id, subject.run,
            "the only open run of its workflow"
        );
        subject.wake_up = HeldWakeUp::Claimed {
            generation: entry.claim_generation,
        };
        RunAnswer::Claimed
    }

    async fn begin(&self, subject: &mut RunSubject, generation: i64) -> RunAnswer {
        let request = BeginWakeUpRequest {
            workflow_run_id: subject.run,
            retention_class_id: self.h.workflow_class_id,
            worker_id: self.h.ids.worker_id,
            claim_generation: generation,
            served_version_ids: None,
            crash_limit: None,
        };
        let outcome = begin_wake_up(&self.h.pool, StatementLog::Off, &request)
            .await
            .expect("the begin");
        match outcome {
            BeginWakeUpOutcome::Begun(begun) => {
                subject.wake_up = HeldWakeUp::Begun(Box::new(begun));
                RunAnswer::Begun
            }
            BeginWakeUpOutcome::AlreadyBegun(_) => RunAnswer::AlreadyBegun,
            BeginWakeUpOutcome::LostClaim => RunAnswer::LostClaim,
            BeginWakeUpOutcome::ReleasedToVersionRoute { .. } => {
                subject.wake_up = HeldWakeUp::Nothing;
                RunAnswer::ReleasedToItsVersion
            }
            other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
            | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
            | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
            | BeginWakeUpOutcome::RunAbsent
            | BeginWakeUpOutcome::Defect) => panic!("the begin gives {other:?}"),
        }
    }

    /// The begun wake-up that the worker holds, or one whose claim is gone.
    pub(super) fn begun_of(&self, subject: &RunSubject) -> BegunWakeUp {
        match &subject.wake_up {
            HeldWakeUp::Begun(begun) => (**begun).clone(),
            HeldWakeUp::Nothing | HeldWakeUp::Claimed { .. } => self.gone_wake_up(subject),
        }
    }

    pub(super) fn gone_wake_up(&self, subject: &RunSubject) -> BegunWakeUp {
        BegunWakeUp {
            workflow_run_id: subject.run,
            retention_class_id: self.h.workflow_class_id,
            worker_id: self.h.ids.worker_id,
            claim_generation: GONE_GENERATION,
            began_at: Utc::now(),
            run_state: WorkflowRunState::Active,
            workflow_version_id: self.h.ids.workflow_versions
                [&(subject.workflow.name().to_owned(), WORKFLOW_VERSION)],
            pending_version_id: None,
            form: subject.workflow.form(),
            wake_up_placement: 1,
            wake_up_crash_count: 0,
            wake_up_suspect_count: 0,
            deadline: None,
            end_window_ends_at: None,
            had_older_running_defect: false,
            run_trace_id: Uuid::nil(),
            run_span_id: 0,
            wake_up_span_id: 0,
        }
    }

    async fn turn(
        &self,
        subject: &mut RunSubject,
        begun: BegunWakeUp,
        does: Does,
        meets: Option<WorkflowRunCommand>,
    ) -> RunAnswer {
        let recorded = self.recorded_steps(subject.run).await;
        let body = BodyOfOneTurn {
            calls: subject.calls.clone(),
            does,
            meets,
            pool: Arc::clone(&self.h.pool),
        };
        let report = Box::pin(run_durable_wake_up(
            Arc::clone(&self.h.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(self.h.db.url()),
            move |ctx| Box::pin(run_body(ctx, body)),
        ))
        .await
        .expect("the turn");
        let answer = answer_of_turn(&report.outcome);
        let recorded_a_call = self.recorded_steps(subject.run).await > recorded;
        match (answer, recorded_a_call) {
            // The code of the new segment replays nothing of the segments before.
            (RunAnswer::SegmentBegun, _) => subject.calls.clear(),
            (_, true) => subject.calls.push(does),
            (_, false) => {}
        }
        if begun.claim_generation != GONE_GENERATION {
            subject.gave_its_wake_up_back();
        }
        answer
    }

    /// The turn of the begun wake-up with code whose first call is not the recorded
    /// one. With an empty record the code returns.
    pub(super) async fn turn_of_other_code(&self, subject: &mut RunSubject) -> RunAnswer {
        let begun = self.begun_of(subject);
        let recorded = std::mem::take(&mut subject.calls);
        let does = match recorded.is_empty() {
            true => Does::Return,
            false => Does::Sleep,
        };
        let answer = self.turn(subject, begun, does, None).await;
        subject.calls = recorded;
        answer
    }

    async fn crash(&self, subject: &mut RunSubject, crash_limit: i16) -> RunAnswer {
        let request = WakeUpCrashRecordRequest {
            workflow_run_id: subject.run,
            retention_class_id: self.h.workflow_class_id,
            worker_id: self.h.ids.worker_id,
            claim_generation: subject.wake_up.generation(),
            crash_limit,
            failure: WakeUpFailureKind::BlamedCrash {
                ended_how: SeatEndCode::CrashedAloneInFreshChildProcess,
                exit: Some(
                    WakeUpExitFacts::new(ChildProcessExitKind::OsSignal, Some(KILLED))
                        .expect("a signal has its number"),
                ),
                steps_recorded: StepsRecorded::CountFromJournal,
                next_due_at: None,
                next_route_id: None,
            },
        };
        let outcome = record_wake_up_crash_or_quarantine(&self.h.pool, StatementLog::Off, &request)
            .await
            .expect("the release after a crash");
        answer_of_release(subject, outcome)
    }

    /// The release of a wake-up that no child process took.
    async fn give_the_wake_up_back(&self, subject: &mut RunSubject) -> RunAnswer {
        let outcome = release_unreached_wake_up(
            &self.h.pool,
            StatementLog::Off,
            subject.run,
            self.h.workflow_class_id,
            self.h.ids.worker_id,
            subject.wake_up.generation(),
        )
        .await
        .expect("the release with no record");
        answer_of_release(subject, outcome)
    }

    /// Ends the begun wake-up whose engine stopped with `cause`, as its host does. When the
    /// run is due again, the delay of its next try passes.
    async fn stop_the_engine(
        &self,
        subject: &mut RunSubject,
        cause: &BrokerError,
        crash_limit: i16,
    ) -> RunAnswer {
        let begun = self.begun_of(subject);
        let options = DurableRunOptions::for_test_url(self.h.db.url());
        let failed = FailedWakeUp {
            pool: &self.h.pool,
            log: StatementLog::Off,
            begun: &begun,
            crash_limit,
            notice_pump: &options.notice_pump,
        };
        match Box::pin(end_failed_wake_up(&failed, cause)).await {
            FailedWakeUpEnd::Settled => {
                if begun.claim_generation != GONE_GENERATION {
                    subject.gave_its_wake_up_back();
                }
                RunAnswer::EngineSettled
            }
            FailedWakeUpEnd::DueAgain => self.try_again_later(subject, &begun, crash_limit).await,
        }
    }

    async fn try_again_later(
        &self,
        subject: &mut RunSubject,
        begun: &BegunWakeUp,
        crash_limit: i16,
    ) -> RunAnswer {
        let request = WakeUpCrashRecordRequest {
            workflow_run_id: subject.run,
            retention_class_id: self.h.workflow_class_id,
            worker_id: self.h.ids.worker_id,
            claim_generation: begun.claim_generation,
            crash_limit,
            failure: WakeUpFailureKind::TransientDatabaseError {
                steps_recorded: StepsRecorded::CountFromJournal,
            },
        };
        let outcome = record_wake_up_crash_or_quarantine(&self.h.pool, StatementLog::Off, &request)
            .await
            .expect("the release after a failure of the engine");
        let answer = answer_of_release(subject, outcome);
        if answer == RunAnswer::Released {
            self.h.advance_clock(PAST_THE_DELAY_SECONDS).await;
        }
        answer
    }
}

/// An error that the next wake-up of the run meets again.
fn a_cause_that_stays() -> BrokerError {
    ContractBreach::impossible("the run of the walk", "its engine stops here").into()
}

/// The answer of a release. After one that applied, the worker holds no wake-up.
fn answer_of_release(subject: &mut RunSubject, outcome: WakeUpReleaseOutcome) -> RunAnswer {
    match outcome {
        WakeUpReleaseOutcome::Released => {
            subject.wake_up = HeldWakeUp::Nothing;
            RunAnswer::Released
        }
        WakeUpReleaseOutcome::Quarantined => {
            subject.wake_up = HeldWakeUp::Nothing;
            RunAnswer::ReleaseQuarantined
        }
        WakeUpReleaseOutcome::LostClaim => RunAnswer::LostClaim,
        WakeUpReleaseOutcome::WakeUpAbsent => RunAnswer::NothingToRelease,
        other @ (WakeUpReleaseOutcome::Suspended
        | WakeUpReleaseOutcome::AlreadyEnded
        | WakeUpReleaseOutcome::RunAbsent
        | WakeUpReleaseOutcome::Defect) => panic!("the release gives {other:?}"),
    }
}

/// The registered versions of a workflow of the walk. Only a run of the durable function
/// moves to another version, so the others have one.
fn definitions_of(workflow: WalkWorkflow, limit: LimitOfTheWalk) -> Vec<WorkflowSpecConfig> {
    let versions: &[i16] = match workflow {
        WalkWorkflow::Function => &[WORKFLOW_VERSION, OTHER_VERSION],
        WalkWorkflow::Parent | WalkWorkflow::Graph(_) => &[WORKFLOW_VERSION],
    };
    versions
        .iter()
        .map(|&version| definition_of(workflow, version, limit))
        .collect()
}

fn definition_of(
    workflow: WalkWorkflow,
    version: i16,
    limit: LimitOfTheWalk,
) -> WorkflowSpecConfig {
    let definition = WorkflowSpecConfig {
        form: workflow.form(),
        version,
        ..WorkflowSpecConfig::graph(workflow.name())
    }
    .with_signal(AWAITED_SIGNAL, SIGNAL_BUFFER)
    .with_signal(OTHER_SIGNAL, SIGNAL_BUFFER);
    match limit {
        LimitOfTheWalk::NoLimit => definition,
        LimitOfTheWalk::OnePlace => definition.with_run_limit(RunLimitBinding {
            limit_name: RUN_LIMIT.to_owned(),
            scope: RunLimitScope::WholeLimit,
        }),
    }
}

const fn policy_of(running_steps: RunningSteps) -> EndingTaskPolicy {
    match running_steps {
        RunningSteps::Finish => EndingTaskPolicy::WaitingOrClaimedOnly,
        RunningSteps::Stop => EndingTaskPolicy::IncludeRunning,
    }
}

fn answer_of_command(answer: Result<CommandAnswer, CommandError>) -> RunAnswer {
    let refused = match answer {
        Ok(CommandAnswer::Applied { .. }) => return RunAnswer::CommandApplied,
        Ok(CommandAnswer::VersionMoveRecorded { .. }) => return RunAnswer::MoveRecorded,
        Ok(CommandAnswer::AlreadyInTargetState { .. }) => NothingChanged::AlreadyInTargetState,
        Err(CommandError::Refused(CommandRefusal::NotAllowedInState { .. })) => {
            NothingChanged::NotAllowedInState
        }
        Err(CommandError::Refused(CommandRefusal::RunAlreadyEnded { .. })) => {
            NothingChanged::RunAlreadyEnded
        }
        Err(CommandError::Refused(CommandRefusal::NotQuarantined { .. })) => {
            NothingChanged::NotQuarantined
        }
        Err(CommandError::Refused(CommandRefusal::QuarantineNotCurrent { .. })) => {
            NothingChanged::QuarantineNotCurrent
        }
        other => panic!("the command gives {other:?}"),
    };
    RunAnswer::CommandRefused(refused)
}

pub(super) fn answer_of_turn(outcome: &DurableTurnOutcome) -> RunAnswer {
    match outcome {
        DurableTurnOutcome::Suspend { .. } => RunAnswer::Suspended,
        DurableTurnOutcome::Yield { .. } => RunAnswer::Yielded,
        DurableTurnOutcome::RunPausedAtCall { .. } => RunAnswer::PausedAtCall,
        DurableTurnOutcome::NewSegment { .. } => RunAnswer::SegmentBegun,
        DurableTurnOutcome::RunPausedAtNewSegment { .. } => RunAnswer::PausedAtNewSegment,
        DurableTurnOutcome::Completed { .. } => RunAnswer::ReturnedCompleted,
        DurableTurnOutcome::Failed { .. } => RunAnswer::ReturnedFailed,
        DurableTurnOutcome::Cancelled { .. } => RunAnswer::ReturnedCancelled,
        DurableTurnOutcome::Ending { .. } => RunAnswer::Draining,
        DurableTurnOutcome::Quarantined { .. } => RunAnswer::TurnQuarantined,
        DurableTurnOutcome::VersionMoveRefused { .. } => RunAnswer::MoveRefused,
        DurableTurnOutcome::VersionMoveSuperseded { .. } => RunAnswer::MoveSuperseded,
        DurableTurnOutcome::LostClaim => RunAnswer::LostClaim,
        other @ (DurableTurnOutcome::Lingering { .. }
        | DurableTurnOutcome::WakeUpTimeLimit { .. }
        | DurableTurnOutcome::RunEndedInAnotherState
        | DurableTurnOutcome::WakeUpAbsent
        | DurableTurnOutcome::RunEndedAtRelease
        | DurableTurnOutcome::RunAbsent) => panic!("the turn gives {other:?}"),
    }
}

/// The end of a run by the state code of its row.
pub(super) fn end_of(state: WorkflowRunState) -> Result<End, String> {
    match state {
        WorkflowRunState::Completed => Ok(End::Completed),
        WorkflowRunState::Failed => Ok(End::Failed),
        WorkflowRunState::Cancelled => Ok(End::Cancelled),
        WorkflowRunState::Expired => Ok(End::Expired),
        open @ (WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::QuarantinedWhilePaused
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding) => Err(format!("{open:?} is no end")),
    }
}

/// The end that `intended` names for an ending run.
pub(super) fn ends_as_of(intended: WorkflowRunState) -> Result<EndsAs, String> {
    match end_of(intended)? {
        End::Failed => Ok(EndsAs::Failed),
        End::Cancelled => Ok(EndsAs::Cancelled),
        End::Expired => Ok(EndsAs::Expired),
        End::Completed => Ok(EndsAs::Completed),
    }
}
