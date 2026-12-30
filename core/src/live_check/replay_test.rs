//! The operation `ReplayTest` (v9 `ops.replay_test`): the durable function
//! bodies of this build run over the recorded journals of the live durable
//! runs, with no side effect.
//!
//! - Each live durable run (active or paused) runs the body of its version
//!   once over its recorded steps, in dry replay mode: the first call that
//!   starts work (a call beyond the journal, or the next attempt of an open
//!   inline or database step) ends the replay, no step body runs and nothing
//!   is written. The body is the one that the [`AppCode`] of the client
//!   registers for the version, with the segment step limit of the version's
//!   declaration; its step calls find the step bodies in the same [`AppCode`].
//! - The first difference (a journal mismatch, a changed step input, a body
//!   that raises, a step that has to run and has no body in the build) is the
//!   difference of the run. The report groups the runs that differ by workflow,
//!   version and text.
//! - A run that the replay could not test (no body for its version, a failed
//!   read) is listed in [`ReplayReport::could_not_test`], never counted as
//!   clean.
//! - It reads on the pools of the client. Dry replay writes no row.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use uuid::Uuid;

use crate::client::Connected;
use perennial_core_db::db::{CheckoutClass, CorePool, ParameterType, TypedStatement};
use perennial_core_durable::durable::frontier::dry_replay::{
    dry_replay_hosted, DryReplayEnd, DryReplayFailure, DryReplayInputs, NotReplayableKind,
};
use perennial_core_durable::host::hosted_steps::CodeAccess;
use perennial_core_durable::host::{AppCode, WorkflowCodeKey};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::core::workflow::WorkflowVersionNumber;
use perennial_core_model::refusal::{
    CallField, Failure, RefusalCode, RegisteredName, SubjectTarget,
};
use perennial_core_operations::client_calls::refusal_of::RefusalOf;
use perennial_core_operations::operations::commands::refusal_sets::{
    command_refusals, INFRASTRUCTURE_CODES,
};
use perennial_core_operations::operations::commands::support::{
    invalid_call, open_pools, read_site,
};
use perennial_core_operations::operations::{
    CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use perennial_core_store::broker::core_rows::{column, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;

pub use perennial_core_operations::operations::ops::{REPLAY_RUNS_MAXIMUM, REPLAY_RUNS_MINIMUM};

/// The most run ids that a group lists.
pub const REPLAY_GROUP_SAMPLE: usize = 100;

/// The state codes of the live durable runs that run code: active, paused.
const LIVE_RUN_STATES: [i16; 2] = [1, 2];

static LIVE_DURABLE_RUNS: TypedStatement = TypedStatement::new(
    "replay_test_live_runs",
    "SELECT r.id, r.retention_class_id, w.name AS workflow_name, v.version AS workflow_version \
     FROM perennial.perennial_workflow_runs r \
     JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id \
     WHERE w.form = 2 AND r.state = ANY($1) \
     ORDER BY r.id \
     LIMIT $2",
    &[ParameterType::Int2Array, ParameterType::Int8],
);

static LIVE_DURABLE_RUN_COUNT: TypedStatement = TypedStatement::new(
    "replay_test_live_run_count",
    "SELECT count(*) AS live_runs \
     FROM perennial.perennial_workflow_runs r \
     JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id \
     WHERE w.form = 2 AND r.state = ANY($1)",
    &[ParameterType::Int2Array],
);

/// Live runs of one version that the code would quarantine at the same first
/// difference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayQuarantineGroup {
    pub workflow_name: String,
    pub workflow_version: i16,
    pub first_difference: String,
    /// A sample of the affected runs, at most [`REPLAY_GROUP_SAMPLE`].
    pub runs: Vec<Uuid>,
    /// Every affected run.
    pub total: u32,
}

/// Why a live run could not be replayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReplayCouldNotTestReason {
    /// This build has no code for the run's workflow version.
    NoBodyInThisBuild,
    /// Reading the run's recorded steps failed.
    ReadFailed,
    /// The run ended, or its record was dropped, while the test ran.
    RunEndedDuringTest,
    /// The body called `new_segment` and the call was refused (open steps
    /// remain, or the carried value is too large or does not encode).
    BodyNewSegmentRefused,
    /// The body returned a declared workflow failure.
    BodyWorkflowFailed,
    /// The body called a context method with an argument that the call
    /// refuses.
    BodyCallInvalid,
    /// The body made a recorded call that the next wake-up makes again.
    BodyCallDeferred,
    /// A stored value of the run does not read.
    RecordUnreadable,
}

impl ReplayCouldNotTestReason {
    /// The reason in words, for a log record. Pure.
    const fn text(self) -> &'static str {
        match self {
            Self::NoBodyInThisBuild => "this build has no code for the version of the run",
            Self::ReadFailed => "a read of its record failed",
            Self::RunEndedDuringTest => "the run ended while the test ran",
            Self::BodyNewSegmentRefused => "its body asked for a new segment, which was refused",
            Self::BodyWorkflowFailed => "its body returned a failure",
            Self::BodyCallInvalid => "its body made a call that is not valid",
            Self::BodyCallDeferred => "its body made a call that only a later wake-up can make",
            Self::RecordUnreadable => "a stored value of the run cannot be read",
        }
    }
}

/// Where a replay that could not test a run stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReplayReachedStep {
    /// The replay stopped before its first step: no body, or no record.
    NoStepReached,
    /// The replay stopped at this 1-based step.
    Step(u32),
}

/// Live runs of one version that stopped at the same `step` for the same
/// `reason`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayCouldNotTestGroup {
    pub workflow_name: String,
    pub workflow_version: i16,
    pub step: ReplayReachedStep,
    pub reason: ReplayCouldNotTestReason,
    /// A sample of the affected runs, at most [`REPLAY_GROUP_SAMPLE`].
    pub runs: Vec<Uuid>,
    /// Every affected run.
    pub total: u32,
}

/// `tested` live runs were replayed; `not_tested` were over `max_runs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayReport {
    pub tested: u32,
    pub not_tested: u32,
    pub groups: Vec<ReplayQuarantineGroup>,
    pub could_not_test: Vec<ReplayCouldNotTestGroup>,
}

impl ReplayReport {
    /// The report of a database that holds no run. Pure.
    const fn of_no_run() -> Self {
        Self {
            tested: 0,
            not_tested: 0,
            groups: Vec::new(),
            could_not_test: Vec::new(),
        }
    }

    /// Every live run was tested and none would quarantine.
    pub fn clean(&self) -> bool {
        self.not_tested == 0 && self.groups.is_empty() && self.could_not_test.is_empty()
    }
}

/// One live run to replay.
#[derive(Debug, Clone)]
pub(crate) struct LiveRun {
    pub(crate) run: WorkflowRunLocation,
    pub(crate) name: String,
    pub(crate) version: i16,
}

/// Replays at most `max_runs` live durable runs with the bodies of the app
/// code of the client.
#[derive(Clone)]
pub struct ReplayTest {
    code: Arc<AppCode>,
    /// The checked definitions of the app: the declared segment step limit of
    /// each durable function version.
    definitions: Arc<AppDefinitions>,
    max_runs: u32,
}

impl ReplayTest {
    /// A replay test of at most `max_runs` runs ([`REPLAY_RUNS_MINIMUM`] to
    /// [`REPLAY_RUNS_MAXIMUM`]; a call outside it is refused when it runs).
    pub fn new(code: Arc<AppCode>, definitions: Arc<AppDefinitions>, max_runs: u32) -> ReplayTest {
        ReplayTest {
            code,
            definitions,
            max_runs,
        }
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReplayTest {}

impl CoreOperation for ReplayTest {
    const CALL: CallName = CallName::ReplayTest;
    const REFUSALS: &'static [RefusalCode] = command_refusals!(INFRASTRUCTURE_CODES;);
    type Answer = ReplayReport;

    /// A database that was never installed holds no run: nothing is tested,
    /// nothing would quarantine.
    const ANSWER_ON_NEVER_INSTALLED: Option<fn() -> ReplayReport> = Some(ReplayReport::of_no_run);

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    /// Reads the live runs and the journal of each. Writes nothing.
    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, ReplayReport> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            if !(REPLAY_RUNS_MINIMUM..=REPLAY_RUNS_MAXIMUM).contains(&self.max_runs) {
                return Err(invalid_call(
                    InvalidCallCode::CountOutOfRange,
                    CallField::MaxRuns,
                    &format!(
                        "max_runs {} is outside {REPLAY_RUNS_MINIMUM}..={REPLAY_RUNS_MAXIMUM}",
                        self.max_runs
                    ),
                ));
            }
            let pools = open_pools(on, &site)?;
            let pool = pools.pools().main_shared();
            let (live, total) = read_live_durable_runs(&pool, self.max_runs)
                .await
                .map_err(|error| error.failure(&site))?;
            let mut tally = Tally::default();
            for run in &live {
                let inputs = DryReplayInputs {
                    pool: &pool,
                    log: StatementLog::Off,
                    codec: Arc::clone(on.codec()),
                    notice_pump: Arc::clone(&pools),
                    max_steps_per_segment:
                        perennial_core_model::core::defaults::DEFAULT_MAX_STEPS_PER_SEGMENT as i32,
                    run: run.run,
                    code: CodeAccess::ReplayTest(Arc::clone(&self.code)),
                };
                let finding = replay_one(&self.code, &self.definitions, inputs, run).await;
                log_finding(run, &finding);
                tally.note(run, finding);
            }
            let replayed = u32::try_from(live.len()).unwrap_or(u32::MAX);
            Ok(tally.report(total.saturating_sub(replayed)))
        })
    }
}

/// What the replay of one run found, in the terms of the report.
enum RunFinding {
    Matched,
    Differs {
        text: String,
    },
    CouldNotTest {
        step: ReplayReachedStep,
        reason: ReplayCouldNotTestReason,
    },
}

/// Writes one record for a run that does not fit this build, or that the test
/// could not test. The test changed nothing, and the record says so.
fn log_finding(run: &LiveRun, finding: &RunFinding) {
    let found = match finding {
        RunFinding::Matched => return,
        RunFinding::Differs { text } => format!("does not fit this build: {text}"),
        RunFinding::CouldNotTest { reason, .. } => {
            format!("could not be tested: {}", reason.text())
        }
    };
    tracing::warn!(
        workflow_run_id = %run.run.workflow_run_id,
        workflow = %run.name,
        version = run.version,
        "the replay test changed nothing and found: the run {found}"
    );
}

/// Replays `run` over the body that `code` registers for its version.
async fn replay_one(
    code: &AppCode,
    definitions: &AppDefinitions,
    mut inputs: DryReplayInputs<'_>,
    run: &LiveRun,
) -> RunFinding {
    let Some(key) = code_key_of(run) else {
        return no_body();
    };
    let Some(durable) = code.workflows().durable_code(&key) else {
        return no_body();
    };
    let Some(segment_limit) = definitions.durable_segment_limit(&run.name, run.version) else {
        return no_body();
    };
    inputs.max_steps_per_segment = segment_limit.as_engine_limit();
    match dry_replay_hosted(&inputs, durable.body.as_ref()).await {
        Ok(DryReplayEnd::Matched { .. }) => RunFinding::Matched,
        Ok(DryReplayEnd::Differs { text, .. }) => RunFinding::Differs { text },
        Ok(DryReplayEnd::Failed {
            kind,
            steps_replayed,
            ..
        }) => RunFinding::CouldNotTest {
            step: ReplayReachedStep::Step(step_after(steps_replayed)),
            reason: could_not_test_reason_of(kind),
        },
        Ok(DryReplayEnd::NotReplayable { kind, .. }) => RunFinding::CouldNotTest {
            step: ReplayReachedStep::NoStepReached,
            reason: match kind {
                NotReplayableKind::RunGone => ReplayCouldNotTestReason::RunEndedDuringTest,
                NotReplayableKind::RecordUnreadable => ReplayCouldNotTestReason::RecordUnreadable,
            },
        },
        Err(error) => {
            tracing::warn!(
                workflow_run_id = %run.run.workflow_run_id,
                workflow = %run.name,
                version = run.version,
                %error,
                "the replay test could not read the run: {error}"
            );
            RunFinding::CouldNotTest {
                step: ReplayReachedStep::NoStepReached,
                reason: ReplayCouldNotTestReason::ReadFailed,
            }
        }
    }
}

/// The reason of a report group for the failure of a dry replay. Pure.
fn could_not_test_reason_of(kind: DryReplayFailure) -> ReplayCouldNotTestReason {
    match kind {
        DryReplayFailure::RunGone => ReplayCouldNotTestReason::RunEndedDuringTest,
        DryReplayFailure::BodyNewSegmentRefused => ReplayCouldNotTestReason::BodyNewSegmentRefused,
        DryReplayFailure::BodyWorkflowFailed => ReplayCouldNotTestReason::BodyWorkflowFailed,
        DryReplayFailure::BodyCallInvalid => ReplayCouldNotTestReason::BodyCallInvalid,
        DryReplayFailure::BodyCallDeferred => ReplayCouldNotTestReason::BodyCallDeferred,
        DryReplayFailure::ReadFailed => ReplayCouldNotTestReason::ReadFailed,
    }
}

fn no_body() -> RunFinding {
    RunFinding::CouldNotTest {
        step: ReplayReachedStep::NoStepReached,
        reason: ReplayCouldNotTestReason::NoBodyInThisBuild,
    }
}

/// The 1-based step after `steps_replayed` recorded steps. Pure.
fn step_after(steps_replayed: i32) -> u32 {
    u32::try_from(steps_replayed.max(0))
        .unwrap_or(0)
        .saturating_add(1)
}

/// The key of the live run's version in the code registry, when its name and
/// version are valid. Pure.
fn code_key_of(run: &LiveRun) -> Option<WorkflowCodeKey> {
    Some(WorkflowCodeKey {
        name: RegisteredName::new(run.name.clone()).ok()?,
        version: WorkflowVersionNumber::new(run.version).ok()?,
    })
}

/// The groups of a replay as they grow.
#[derive(Default)]
struct Tally {
    tested: u32,
    differing: BTreeMap<(String, i16, String), ReplayQuarantineGroup>,
    untestable: BTreeMap<
        (String, i16, ReplayReachedStep, ReplayCouldNotTestReason),
        ReplayCouldNotTestGroup,
    >,
}

impl Tally {
    fn note(&mut self, run: &LiveRun, finding: RunFinding) {
        match finding {
            RunFinding::Matched => self.tested += 1,
            RunFinding::Differs { text } => {
                self.tested += 1;
                let group = self
                    .differing
                    .entry((run.name.clone(), run.version, text.clone()))
                    .or_insert_with(|| ReplayQuarantineGroup {
                        workflow_name: run.name.clone(),
                        workflow_version: run.version,
                        first_difference: text,
                        runs: Vec::new(),
                        total: 0,
                    });
                group.total += 1;
                if group.runs.len() < REPLAY_GROUP_SAMPLE {
                    group.runs.push(run.run.workflow_run_id);
                }
            }
            RunFinding::CouldNotTest { step, reason } => {
                let group = self
                    .untestable
                    .entry((run.name.clone(), run.version, step, reason))
                    .or_insert_with(|| ReplayCouldNotTestGroup {
                        workflow_name: run.name.clone(),
                        workflow_version: run.version,
                        step,
                        reason,
                        runs: Vec::new(),
                        total: 0,
                    });
                group.total += 1;
                if group.runs.len() < REPLAY_GROUP_SAMPLE {
                    group.runs.push(run.run.workflow_run_id);
                }
            }
        }
    }

    fn report(self, not_tested: u32) -> ReplayReport {
        ReplayReport {
            tested: self.tested,
            not_tested,
            groups: self.differing.into_values().collect(),
            could_not_test: self.untestable.into_values().collect(),
        }
    }
}

/// The live durable runs to replay (at most `max_runs`) and how many live
/// durable runs there are.
///
/// Errors: [`BrokerError`] when a read failed.
pub(crate) async fn read_live_durable_runs(
    pool: &Arc<CorePool>,
    max_runs: u32,
) -> Result<(Vec<LiveRun>, u32), BrokerError> {
    let states = LIVE_RUN_STATES.to_vec();
    let limit = i64::from(max_runs);
    let rows = pool
        .query(
            CheckoutClass::Reserved,
            &LIVE_DURABLE_RUNS
                .bind()
                .value(&states)
                .value(&limit)
                .finish(),
            pool.worker_parent_work_deadline(),
        )
        .await?;
    let mut live = Vec::with_capacity(rows.len());
    for row in &rows {
        live.push(LiveRun {
            run: WorkflowRunLocation {
                workflow_run_id: column(row, &LIVE_DURABLE_RUNS, "id")?,
                retention_class_id: column(row, &LIVE_DURABLE_RUNS, "retention_class_id")?,
            },
            name: column(row, &LIVE_DURABLE_RUNS, "workflow_name")?,
            version: column(row, &LIVE_DURABLE_RUNS, "workflow_version")?,
        });
    }
    let counted = pool
        .query(
            CheckoutClass::Reserved,
            &LIVE_DURABLE_RUN_COUNT.bind().value(&states).finish(),
            pool.worker_parent_work_deadline(),
        )
        .await?;
    let count: i64 = match counted.first() {
        Some(row) => column(row, &LIVE_DURABLE_RUN_COUNT, "live_runs")?,
        None => 0,
    };
    Ok((live, u32::try_from(count).unwrap_or(u32::MAX)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each failure of a dry replay has its own reason in the report, and no
    /// two failures share one.
    #[test]
    fn each_failure_of_a_dry_replay_is_its_own_reason_of_the_report() {
        let cases = [
            (
                DryReplayFailure::RunGone,
                ReplayCouldNotTestReason::RunEndedDuringTest,
            ),
            (
                DryReplayFailure::BodyNewSegmentRefused,
                ReplayCouldNotTestReason::BodyNewSegmentRefused,
            ),
            (
                DryReplayFailure::BodyWorkflowFailed,
                ReplayCouldNotTestReason::BodyWorkflowFailed,
            ),
            (
                DryReplayFailure::BodyCallInvalid,
                ReplayCouldNotTestReason::BodyCallInvalid,
            ),
            (
                DryReplayFailure::BodyCallDeferred,
                ReplayCouldNotTestReason::BodyCallDeferred,
            ),
            (
                DryReplayFailure::ReadFailed,
                ReplayCouldNotTestReason::ReadFailed,
            ),
        ];
        let mut seen = std::collections::BTreeSet::new();
        for (kind, expected) in cases {
            let reason = could_not_test_reason_of(kind);
            assert_eq!(reason, expected, "{kind:?}");
            assert!(seen.insert(reason), "{reason:?} answers two failures");
        }
    }
}
