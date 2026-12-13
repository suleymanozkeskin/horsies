//! `replay_test`: the code of this build runs over the recorded
//! journals of the live durable runs, with no side effect.
//!
//! - The replay reads through a pool whose sessions are read only
//!   (`default_transaction_read_only = on`): a write that a replayed call
//!   still owes fails at the database. It never claims a run and never
//!   begins a wake-up.
//! - Each live durable run (active or paused) runs the body of its version
//!   once over its recorded steps. The first difference (a journal mismatch,
//!   a changed step input, a body that raises) is the run's difference.
//! - The report groups the runs that differ by workflow, version, position,
//!   reason and text, and counts the runs over `max_runs` as not tested.
//! - A run that the replay could not test (no body for its version, a failed
//!   read) is listed in [`ReplayReport::could_not_test`], never counted as
//!   clean.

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

use super::bodies::{RuntimeEnvironment, StandIns, WorkflowCode};
use super::stepping::segment_limit_of;
use crate::broker::core_rows::{column, StatementLog};
use crate::broker::pools::{CoreHandle, PoolProfile};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::QuarantineReason;
use crate::core::value_codec::NoValueCodec;
use crate::core::PostgresConfig;
use crate::db::{CheckoutClass, LoopWork, ParameterType, TypedStatement};
use crate::worker::from_manifest::AppDefinitions;
use crate::workflow_engine::durable::frontier::dry_replay::{
    dry_replay_run, DryReplayEnd, DryReplayInputs,
};

/// The fewest runs that one `replay_test` call takes.
pub const REPLAY_RUNS_MINIMUM: u32 = 1;

/// The most runs that one `replay_test` call takes.
pub const REPLAY_RUNS_MAXIMUM: u32 = 1_000_000;

/// The most run ids that a group lists.
pub const REPLAY_GROUP_SAMPLE: usize = 100;

/// The URL options that make every session of the replay read only, and
/// let the pool connect to a server that does not allow writes.
const READ_ONLY_OPTION: &str =
    "options=-c%20default_transaction_read_only%3Don&target_session_attrs=any";

/// The state codes of the live durable runs that run code: active, paused.
const LIVE_RUN_STATES: [i16; 2] = [1, 2];

static LIVE_DURABLE_RUNS: TypedStatement = TypedStatement::new(
    "replay_test_live_runs",
    "SELECT r.id, r.retention_class_id, w.name AS workflow_name, v.version AS workflow_version \
     FROM horsies.horsies_workflow_runs r \
     JOIN horsies.horsies_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN horsies.horsies_workflows w ON w.workflow_id = v.workflow_id \
     WHERE w.form = 2 AND r.state = ANY($1) \
     ORDER BY r.id \
     LIMIT $2",
    &[ParameterType::Int2Array, ParameterType::Int8],
);

static LIVE_DURABLE_RUN_COUNT: TypedStatement = TypedStatement::new(
    "replay_test_live_run_count",
    "SELECT count(*) AS live_runs \
     FROM horsies.horsies_workflow_runs r \
     JOIN horsies.horsies_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN horsies.horsies_workflows w ON w.workflow_id = v.workflow_id \
     WHERE w.form = 2 AND r.state = ANY($1)",
    &[ParameterType::Int2Array],
);

/// Live runs of one version that the code would quarantine at the same first
/// difference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayQuarantineGroup {
    pub workflow_name: String,
    pub workflow_version: i16,
    /// The step of the difference, when the reason names one.
    pub step_seq: Option<i32>,
    pub reason: QuarantineReason,
    pub first_difference: String,
    /// A sample of the affected runs, at most [`REPLAY_GROUP_SAMPLE`].
    pub runs: Vec<Uuid>,
    /// Every affected run.
    pub total: u32,
}

/// A run that the replay could not test.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayFailure {
    pub run: Uuid,
    pub workflow_name: String,
    pub workflow_version: i16,
    pub cause: String,
}

/// `tested` live runs were replayed; `not_tested` were over `max_runs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayReport {
    pub tested: u32,
    pub not_tested: u32,
    pub groups: Vec<ReplayQuarantineGroup>,
    pub could_not_test: Vec<ReplayFailure>,
}

impl ReplayReport {
    /// Every live run was tested and none would quarantine.
    pub fn clean(&self) -> bool {
        self.not_tested == 0 && self.groups.is_empty() && self.could_not_test.is_empty()
    }
}

/// Why `replay_test` gave no report. Nothing was written.
#[derive(Debug, thiserror::Error)]
pub enum ReplayTestError {
    #[error("max_runs {max_runs} is outside {REPLAY_RUNS_MINIMUM}..={REPLAY_RUNS_MAXIMUM}")]
    MaxRunsOutOfRange { max_runs: u32 },
    /// The read only pool did not open, or a read failed.
    #[error("the replay test failed at {step}: {cause}")]
    Failed { step: &'static str, cause: String },
}

fn failed(step: &'static str, cause: &impl ToString) -> ReplayTestError {
    ReplayTestError::Failed {
        step,
        cause: cause.to_string(),
    }
}

/// The URL of `url` with the read only session option added. Pure.
pub(super) fn read_only_url(url: &str) -> String {
    match url.contains('?') {
        true => format!("{url}&{READ_ONLY_OPTION}"),
        false => format!("{url}?{READ_ONLY_OPTION}"),
    }
}

/// One live run to replay.
struct LiveRun {
    run: WorkflowRunLocation,
    name: String,
    version: i16,
}

/// Replays at most `max_runs` live durable runs of the database at `url`
/// with `code`, and reports the runs that the code would quarantine.
///
/// Errors: [`ReplayTestError`]; nothing was written.
pub async fn replay_test(
    url: &str,
    code: &WorkflowCode,
    definitions: &AppDefinitions,
    max_runs: u32,
) -> Result<ReplayReport, ReplayTestError> {
    if !(REPLAY_RUNS_MINIMUM..=REPLAY_RUNS_MAXIMUM).contains(&max_runs) {
        return Err(ReplayTestError::MaxRunsOutOfRange { max_runs });
    }
    let handle = CoreHandle::open(
        &PostgresConfig::from_database_url(read_only_url(url)),
        PoolProfile::Producer,
        LoopWork::NoLoops,
    )
    .map_err(|error| failed("open the read only pools", &error))?;
    let pools = handle
        .pools()
        .map_err(|error| failed("open the read only pools", &error))?;
    let pool = pools.pools().main_shared();
    let (live, total) = read_live_runs(&pool, max_runs).await?;
    let environment = RuntimeEnvironment::new(Arc::clone(&pool), StandIns::new());
    let mut groups: BTreeMap<GroupKey, ReplayQuarantineGroup> = BTreeMap::new();
    let mut could_not_test = Vec::new();
    let mut tested = 0_u32;
    for run in &live {
        let inputs = DryReplayInputs {
            pool: &pool,
            log: StatementLog::Off,
            codec: Arc::new(NoValueCodec),
            notice_pump: Arc::clone(&pools),
            max_steps_per_segment: segment_limit_of(definitions, &run.name, run.version),
            run: run.run,
        };
        let end = replay_one(&inputs, run, code, &environment).await;
        match end {
            Ok(DryReplayEnd::Matched { .. }) => tested += 1,
            Ok(DryReplayEnd::Differs {
                reason,
                step_seq,
                text,
            }) => {
                tested += 1;
                note_difference(&mut groups, run, reason, step_seq, text);
            }
            Ok(DryReplayEnd::Failed { cause, .. } | DryReplayEnd::NotReplayable { cause }) => {
                could_not_test.push(failure_of(run, cause));
            }
            Err(cause) => could_not_test.push(failure_of(run, cause)),
        }
    }
    let _closed = handle.close().await;
    let tested_or_failed = u32::try_from(live.len()).unwrap_or(u32::MAX);
    Ok(ReplayReport {
        tested,
        not_tested: total.saturating_sub(tested_or_failed),
        groups: groups.into_values().collect(),
        could_not_test,
    })
}

/// The group of a difference: workflow, version, position, reason, text.
type GroupKey = (String, i16, Option<i32>, i16, String);

fn note_difference(
    groups: &mut BTreeMap<GroupKey, ReplayQuarantineGroup>,
    run: &LiveRun,
    reason: QuarantineReason,
    step_seq: Option<i32>,
    text: String,
) {
    let key = (
        run.name.clone(),
        run.version,
        step_seq,
        reason.to_db_code(),
        text.clone(),
    );
    let group = groups.entry(key).or_insert_with(|| ReplayQuarantineGroup {
        workflow_name: run.name.clone(),
        workflow_version: run.version,
        step_seq,
        reason,
        first_difference: text,
        runs: Vec::new(),
        total: 0,
    });
    group.total += 1;
    if group.runs.len() < REPLAY_GROUP_SAMPLE {
        group.runs.push(run.run.workflow_run_id);
    }
}

fn failure_of(run: &LiveRun, cause: String) -> ReplayFailure {
    ReplayFailure {
        run: run.run.workflow_run_id,
        workflow_name: run.name.clone(),
        workflow_version: run.version,
        cause,
    }
}

async fn replay_one(
    inputs: &DryReplayInputs<'_>,
    run: &LiveRun,
    code: &WorkflowCode,
    environment: &RuntimeEnvironment,
) -> Result<DryReplayEnd, String> {
    let Some(body) = code.durable_body(&run.name, run.version) else {
        return Err(format!(
            "this build has no body for durable function {} version {}",
            run.name, run.version
        ));
    };
    let environment = environment.clone();
    dry_replay_run(inputs, move |ctx| body(ctx, environment))
        .await
        .map_err(|error| error.to_string())
}

/// The live durable runs to replay (at most `max_runs`) and how many live
/// durable runs there are.
async fn read_live_runs(
    pool: &Arc<crate::db::CorePool>,
    max_runs: u32,
) -> Result<(Vec<LiveRun>, u32), ReplayTestError> {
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
        .await
        .map_err(|error| failed("list the live runs", &error))?;
    let mut live = Vec::with_capacity(rows.len());
    for row in &rows {
        let read = |error| failed("read a live run", &error);
        live.push(LiveRun {
            run: WorkflowRunLocation {
                workflow_run_id: column(row, &LIVE_DURABLE_RUNS, "id").map_err(read)?,
                retention_class_id: column(row, &LIVE_DURABLE_RUNS, "retention_class_id")
                    .map_err(read)?,
            },
            name: column(row, &LIVE_DURABLE_RUNS, "workflow_name").map_err(read)?,
            version: column(row, &LIVE_DURABLE_RUNS, "workflow_version").map_err(read)?,
        });
    }
    let counted = pool
        .query(
            CheckoutClass::Reserved,
            &LIVE_DURABLE_RUN_COUNT.bind().value(&states).finish(),
            pool.worker_parent_work_deadline(),
        )
        .await
        .map_err(|error| failed("count the live runs", &error))?;
    let count: i64 = match counted.first() {
        Some(row) => column(row, &LIVE_DURABLE_RUN_COUNT, "live_runs")
            .map_err(|error| failed("read the count", &error))?,
        None => 0,
    };
    Ok((live, u32::try_from(count).unwrap_or(u32::MAX)))
}
