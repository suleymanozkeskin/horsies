//! The health report: the facts of the workers and the checks.
//!
//! Each check is a pure decision over a fact type of this module
//! (`decide_*`); a decision names no clock and reads nothing. The reads that
//! this module owns ([`read_health`]) fill the facts of the schema, the
//! workers and the ending runs. The coverage of the due work is the one of the
//! live check ([`read_class_coverage`]). The facts of the event feed and of the
//! retention ranges come from [`super::health_facts`], which reads them with
//! the modules that own those tables; the decisions and their constants stay
//! here.
//!
//! Every constant that decides a check is named below with the reason of its
//! value.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};

use super::child_exits::{read_child_exits, ChildExitsError, WorkerChildExits};
use super::health_facts::{read_health_inputs, FeedSequencerWatch, HealthInputsError};
use super::refused_calls::{read_refused_calls, RefusedCallsError, RefusedHeldCalls};
use super::value_compression::{read_value_compression, ValueCompression};
use super::worker_facts::{
    read_worker_facts, WorkerFacts, WorkerFactsError, WorkerFactsRead, WorkerStateOfRow,
};
use crate::broker::class_coverage::{StreamCoverage, StreamCoverageState};
use crate::broker::class_coverage_reads::read_class_coverage;
use crate::broker::core_rows::{
    checkout_batch, column, count_column, non_negative_age_seconds, one_row, read_on, ReadUnit,
    StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::migrations::chain::{classify_chain, ChainState, StoredMigration};
use crate::broker::migrations::{expected_schema_version, shipped_chain, CATALOG_ROW_LIMIT};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::defaults::FEED_SEQUENCE_INTERVAL_MS;

/// The sequencer looks at the pending groups at most every
/// `FEED_SEQUENCE_INTERVAL_MS` and at least once per second, and moves up to
/// 1,000 groups per transaction. `FeedSequencerLag` fails when groups are
/// pending and the oldest of them has waited this many of the shortest
/// intervals: 100 of them are 10 seconds, 10 times the longest wait for a
/// healthy sequencer. A shorter limit alarms on one slow look under load; a
/// longer one hides a stopped sequencer for minutes while readers wait.
pub const FEED_SEQUENCER_STALL_INTERVALS: u32 = 100;

/// `FeedReaderLag` fails for a reader that is behind and whose saved
/// position is at least this share of its `max_lag` old. At 80 percent, a
/// reader that stays behind has 20 percent of its window left to catch up
/// before retention may drop its events and its read answers `FeedGap`.
pub const FEED_READER_LAG_FAILING_PERCENT: u32 = 80;

/// `PinnedRanges` fails at this many pinned ranges. Each pinned leaf adds one
/// lock to every execution of a hot statement and `1 + I` to every build of
/// its plan; 64 pinned leaves cost 85 locks per execution (measured; the
/// shared lock table holds 19,200 slots). 64 is also the cap of the other
/// monitoring lists.
pub const PINNED_RANGES_FAILING_COUNT: u32 = 64;

/// `EndingRuns` fails when a workflow run has been ending for this long. An
/// ending run stops its open steps, which ask their bodies to stop and wait
/// for the cancel grace; minutes are normal, ten minutes is a body that does
/// not stop or a wake-up that does not run.
pub const ENDING_RUN_DRAIN_LIMIT: Duration = Duration::from_secs(600);

/// `EndingRuns` fails when a run holds an end window that ended this long
/// ago and has not moved to ending. The timer is a wake-up; one minute
/// covers a busy claim loop and a full queue.
pub const END_WINDOW_OVERDUE_GRACE: Duration = Duration::from_secs(60);

/// The most open workflow runs one health read scans for the ending facts.
/// A scan that reaches it reports [`EndingScan::StoppedAtBound`]: the check
/// states the bound in its detail and decides on the runs it saw. 100,000
/// rows are read in well under a second from the open-run index; a larger
/// table needs the bound more than the exact answer.
pub const OPEN_RUN_SCAN_MAXIMUM: usize = 100_000;

/// The most names one check detail lists (the rest are counted).
pub const DETAIL_NAMES_MAXIMUM: usize = 5;

/// Writes the check names and the list of all of them from one list, so that a
/// new check is in both.
macro_rules! health_check_names {
    ($($name:ident),+ $(,)?) => {
        /// The check names, in the order of the report.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum HealthCheckName {
            $($name),+
        }

        impl HealthCheckName {
            /// Every check, in the order of the report.
            pub const ALL: &'static [Self] = &[$(Self::$name),+];
        }
    };
}

health_check_names! {
    Schema,
    FutureIdRanges,
    FeedReaderLag,
    TaskBodyMissing,
    FeedSequencerLag,
    PinnedRanges,
    EndingRuns,
    UnservedRoutes,
    AppDatabaseRelays,
}

/// The outcome of one check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthStatus {
    Passing,
    Failing,
}

/// One check of the report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthCheck {
    pub name: HealthCheckName,
    pub status: HealthStatus,
    /// What the check saw, in words: the numbers and the names it decided on.
    pub detail: String,
}

/// The health report: the worker facts, how the child processes of the
/// workers ended, the refused held calls, and the checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthReport {
    pub workers: WorkerFactsRead,
    /// The stored child process incidents of the workers, by worker and
    /// exit kind.
    pub child_exits: Vec<WorkerChildExits>,
    /// The held calls that were refused at their apply. A fact, never a check:
    /// a refusal is a result of the call.
    pub refused_held_calls: RefusedHeldCalls,
    /// Every [`HealthCheckName`] once, in its order.
    pub checks: Vec<HealthCheck>,
}

// ---------------------------------------------------------------------------
// Facts
// ---------------------------------------------------------------------------

/// Whether this build's chain admits the stored chain: the one rule of
/// [`classify_chain`](crate::broker::migrations).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaAdmission {
    /// The stored chain is this build's chain.
    Current,
    /// The stored chain holds newer rows, and each admits this build
    /// (`min_compatible_version` at most this build's version).
    CompatibleNewer,
    /// The stored chain is not admitted: older, newer than this build
    /// serves, edited, or not this build's chain.
    NotAdmitted,
}

/// The migrations stored in the database against this build's chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaFacts {
    /// The versions of `perennial_migrations`, ascending.
    pub stored_versions: Vec<i64>,
    /// The version of this build's chain.
    pub expected_version: i64,
    /// What the chain rule says of the stored rows.
    pub admission: SchemaAdmission,
}

/// What the sequencer's pending groups show.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedSequencerFacts {
    NothingPending,
    /// `groups` pending groups. The health reads of this process have seen the
    /// same oldest group for `oldest_waited`: the first read that sees it gives
    /// zero.
    Pending {
        groups: u64,
        oldest_waited: Duration,
    },
}

/// One registered feed reader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedReaderFacts {
    pub name: String,
    /// The positions between the reader's saved position and the feed head;
    /// 0: the reader is caught up (its position then does not move).
    pub positions_behind: u64,
    /// The time since the reader's saved position was last saved.
    pub position_age: Duration,
    pub max_lag: Duration,
}

/// The feed facts of the health read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedHealthFacts {
    pub sequencer: FeedSequencerFacts,
    pub readers: Vec<FeedReaderFacts>,
}

/// The age of the oldest open run that pins a range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OldestOpenRun {
    /// No pinned range holds an open run at the read: the close pass closes
    /// the ranges at its next pass.
    NoneOpen,
    Age(Duration),
}

/// The pinned ranges of the retention classes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PinnedRangeFacts {
    NonePinned,
    /// `ranges` ranges are pinned; the oldest open run that pins one is
    /// `oldest_open_run` old.
    Pinned {
        ranges: u32,
        oldest_open_run: OldestOpenRun,
    },
}

/// The future ranges of one retention class. A class that is kept for ever has
/// one range that never ends, and it is ahead once its partitions exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClassHorizonFacts {
    pub retention_class_id: i16,
    /// The open ranges that start after now.
    pub ranges_ahead: u32,
    /// The ranges that the class must have ahead.
    pub ranges_required: u32,
}

/// The retention facts of the health read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionHealthFacts {
    pub pinned: PinnedRangeFacts,
    pub horizon: Vec<ClassHorizonFacts>,
}

/// The facts that other modules read (the feed and the retention ranges).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthInputs {
    pub feed: FeedHealthFacts,
    pub retention: RetentionHealthFacts,
}

/// Whether the ending scan read every open run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndingScan {
    Complete,
    /// The scan stopped after [`OPEN_RUN_SCAN_MAXIMUM`] open runs.
    StoppedAtBound,
}

/// The ending facts of the open workflow runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndingRunFacts {
    pub scan: EndingScan,
    /// Runs in state ending (4) or quarantined while ending (5).
    pub ending_runs: u64,
    /// The longest time that a run has been ending; `None` with no ending run.
    pub longest_ending: Option<Duration>,
    /// Runs not yet ending whose end window ended more than
    /// [`END_WINDOW_OVERDUE_GRACE`] ago.
    pub overdue_end_windows: u64,
}

// ---------------------------------------------------------------------------
// Decisions
// ---------------------------------------------------------------------------

fn verdict(failing: bool, name: HealthCheckName, detail: String) -> HealthCheck {
    let status = match failing {
        true => HealthStatus::Failing,
        false => HealthStatus::Passing,
    };
    HealthCheck {
        name,
        status,
        detail,
    }
}

/// The names of a list, at most [`DETAIL_NAMES_MAXIMUM`], with the count of
/// the rest.
fn named(names: &[String]) -> String {
    let shown: Vec<&str> = names
        .iter()
        .take(DETAIL_NAMES_MAXIMUM)
        .map(String::as_str)
        .collect();
    match names.len().checked_sub(DETAIL_NAMES_MAXIMUM) {
        Some(rest) if rest > 0 => format!("{} and {rest} more", shown.join(", ")),
        Some(_) | None => shown.join(", "),
    }
}

/// `Schema`: passes when the stored chain is this build's chain, or holds
/// newer rows that admit this build.
pub fn decide_schema(facts: &SchemaFacts, compression: ValueCompression) -> HealthCheck {
    let (failing, versions) = match facts.admission {
        SchemaAdmission::Current => (
            false,
            format!("the schema is at version {}", facts.expected_version),
        ),
        SchemaAdmission::CompatibleNewer => (
            false,
            format!(
                "the schema holds the versions {:?}, newer than this build's version {}, and \
                 they admit this build",
                facts.stored_versions, facts.expected_version
            ),
        ),
        SchemaAdmission::NotAdmitted => (
            true,
            format!(
                "the stored versions are {:?}; this build (version {}) is not admitted",
                facts.stored_versions, facts.expected_version
            ),
        ),
    };
    let detail = format!("{versions}; long stored values are compressed with {compression}");
    verdict(failing, HealthCheckName::Schema, detail)
}

/// `FutureIdRanges`: fails for each class with fewer ranges ahead than it
/// requires.
pub fn decide_future_id_ranges(horizon: &[ClassHorizonFacts]) -> HealthCheck {
    let short: Vec<String> = horizon
        .iter()
        .filter(|class| class.ranges_ahead < class.ranges_required)
        .map(|class| {
            format!(
                "class {} has {} of {} ranges ahead",
                class.retention_class_id, class.ranges_ahead, class.ranges_required
            )
        })
        .collect();
    let detail = match short.is_empty() {
        true => format!("{} classes have their ranges ahead", horizon.len()),
        false => named(&short),
    };
    verdict(!short.is_empty(), HealthCheckName::FutureIdRanges, detail)
}

/// Whether a reader is behind and has used its share of `max_lag`.
fn reader_is_late(reader: &FeedReaderFacts) -> bool {
    let limit = reader.max_lag.as_millis() * u128::from(FEED_READER_LAG_FAILING_PERCENT) / 100;
    reader.positions_behind > 0 && reader.position_age.as_millis() >= limit
}

/// `FeedReaderLag`: fails for each reader that is behind and past
/// [`FEED_READER_LAG_FAILING_PERCENT`] of its `max_lag`.
pub fn decide_feed_reader_lag(readers: &[FeedReaderFacts]) -> HealthCheck {
    let late: Vec<String> = readers
        .iter()
        .filter(|reader| reader_is_late(reader))
        .map(|reader| {
            format!(
                "reader {} is {} positions behind, its position is {} s old of {} s",
                reader.name,
                reader.positions_behind,
                reader.position_age.as_secs(),
                reader.max_lag.as_secs()
            )
        })
        .collect();
    let detail = match late.is_empty() {
        true => format!("{} readers are within their lag", readers.len()),
        false => named(&late),
    };
    verdict(!late.is_empty(), HealthCheckName::FeedReaderLag, detail)
}

/// `TaskBodyMissing`: fails when a live worker released tasks for lack of a
/// body. A worker that never registered a task's body claims its entry and
/// releases it, so the names show a deployment where a queue is served by a
/// worker that lacks a task.
pub fn decide_task_body_missing(workers: &WorkerFactsRead) -> HealthCheck {
    let mut lines: Vec<String> = Vec::new();
    for worker in workers.reported() {
        match worker.state {
            WorkerStateOfRow::DeclaredDead { .. } | WorkerStateOfRow::Stopped { .. } => {}
            WorkerStateOfRow::Live | WorkerStateOfRow::DrainRequested { .. } => {
                if worker.snapshot.tasks_without_body_count > 0 {
                    lines.push(format!(
                        "worker {} released {} tasks for lack of a body ({})",
                        worker.worker_id,
                        worker.snapshot.tasks_without_body_count,
                        named(&worker.snapshot.tasks_without_body)
                    ));
                }
            }
        }
    }
    let detail = match lines.is_empty() {
        true => format!("{} workers released no task", workers.reported().count()),
        false => named(&lines),
    };
    verdict(!lines.is_empty(), HealthCheckName::TaskBodyMissing, detail)
}

/// `AppDatabaseRelays`: fails when the relay of an app database on a live worker
/// should listen and has no LISTEN in the newest snapshot of the worker: it was
/// never set up, or its connection was lost. The relay polls then: every call is
/// still relayed, only later. A worker whose app database does not answer serves
/// all its other work, so this check is what shows the state.
pub fn decide_app_database_relays(workers: &WorkerFactsRead) -> HealthCheck {
    let serving: Vec<&WorkerFacts> = workers
        .reported()
        .filter(|worker| match worker.state {
            WorkerStateOfRow::DeclaredDead { .. } | WorkerStateOfRow::Stopped { .. } => false,
            WorkerStateOfRow::Live | WorkerStateOfRow::DrainRequested { .. } => true,
        })
        .collect();
    let lines: Vec<String> = serving
        .iter()
        .filter(|worker| !worker.snapshot.app_databases_without_listen.is_empty())
        .map(|worker| {
            let databases: Vec<String> = worker
                .snapshot
                .app_databases_without_listen
                .iter()
                .map(|database| {
                    format!("{} since {}", database.name, whole_seconds(database.since))
                })
                .collect();
            format!(
                "worker {} polls these app databases, because its relays have no LISTEN ({})",
                worker.worker_id,
                named(&databases)
            )
        })
        .collect();
    let detail = match lines.is_empty() {
        true => format!(
            "{} live workers have the LISTEN of each relay that listens",
            serving.len()
        ),
        false => named(&lines),
    };
    verdict(
        !lines.is_empty(),
        HealthCheckName::AppDatabaseRelays,
        detail,
    )
}

/// `time` in UTC with whole seconds, for a text that a person reads. Pure.
pub(crate) fn whole_seconds(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// The longest wait of a pending group before `FeedSequencerLag` fails.
pub fn feed_sequencer_stall_limit() -> Duration {
    Duration::from_millis(FEED_SEQUENCE_INTERVAL_MS) * FEED_SEQUENCER_STALL_INTERVALS
}

/// `FeedSequencerLag` by the stall rule: fails when this process has seen the
/// same oldest pending group for [`feed_sequencer_stall_limit`]. It finds a
/// sequencer that stopped. A sequencer that is slow but moves gives another
/// oldest group each time, so the check passes, and the lag of the feed readers
/// shows it.
pub fn decide_feed_sequencer_lag(facts: &FeedSequencerFacts) -> HealthCheck {
    let limit = feed_sequencer_stall_limit();
    match facts {
        FeedSequencerFacts::NothingPending => verdict(
            false,
            HealthCheckName::FeedSequencerLag,
            "no group is pending".to_owned(),
        ),
        FeedSequencerFacts::Pending {
            groups,
            oldest_waited,
        } => verdict(
            *oldest_waited >= limit,
            HealthCheckName::FeedSequencerLag,
            format!(
                "{groups} groups are pending; this process has seen the same oldest group for {} ms \
                 (limit {} ms)",
                oldest_waited.as_millis(),
                limit.as_millis()
            ),
        ),
    }
}

/// `PinnedRanges`: fails at [`PINNED_RANGES_FAILING_COUNT`] pinned ranges.
pub fn decide_pinned_ranges(facts: &PinnedRangeFacts) -> HealthCheck {
    match facts {
        PinnedRangeFacts::NonePinned => verdict(
            false,
            HealthCheckName::PinnedRanges,
            "no range is pinned".to_owned(),
        ),
        PinnedRangeFacts::Pinned {
            ranges,
            oldest_open_run,
        } => {
            let oldest = match oldest_open_run {
                OldestOpenRun::NoneOpen => "no pinned range holds an open run".to_owned(),
                OldestOpenRun::Age(age) => {
                    format!(
                        "the oldest open run that pins one is {} s old",
                        age.as_secs()
                    )
                }
            };
            verdict(
                *ranges >= PINNED_RANGES_FAILING_COUNT,
                HealthCheckName::PinnedRanges,
                format!(
                    "{ranges} ranges are pinned (limit {PINNED_RANGES_FAILING_COUNT}); {oldest}"
                ),
            )
        }
    }
}

/// `EndingRuns`: fails when a run has been ending past
/// [`ENDING_RUN_DRAIN_LIMIT`] or an end window passed
/// [`END_WINDOW_OVERDUE_GRACE`] ago without the run moving to ending.
pub fn decide_ending_runs(facts: &EndingRunFacts) -> HealthCheck {
    let stuck = facts
        .longest_ending
        .is_some_and(|longest| longest >= ENDING_RUN_DRAIN_LIMIT);
    let failing = stuck || facts.overdue_end_windows > 0;
    let scanned = match facts.scan {
        EndingScan::Complete => String::new(),
        EndingScan::StoppedAtBound => {
            format!("; the scan read the first {OPEN_RUN_SCAN_MAXIMUM} open runs only")
        }
    };
    let longest_secs = facts.longest_ending.map_or(0, |longest| longest.as_secs());
    verdict(
        failing,
        HealthCheckName::EndingRuns,
        format!(
            "{} runs are ending (the longest {longest_secs} s, limit {} s); {} end windows are \
             overdue{scanned}",
            facts.ending_runs,
            ENDING_RUN_DRAIN_LIMIT.as_secs(),
            facts.overdue_end_windows
        ),
    )
}

/// `UnservedRoutes`: fails when due work waits on a route (a queue and an
/// execution mode) that no live worker serves, or whose serving live workers have
/// no seat in service. `streams` are the routes with due work.
pub fn decide_unserved_routes(streams: &[StreamCoverage]) -> HealthCheck {
    let unserved: Vec<String> = streams
        .iter()
        .filter_map(|stream| {
            let route = format!(
                "{} work of queue {}",
                stream.execution.as_str(),
                stream.queue
            );
            match stream.coverage {
                StreamCoverageState::Served { .. } => None,
                StreamCoverageState::Unserved => Some(format!("{route} (no live worker)")),
                StreamCoverageState::NoCapacity { workers } => Some(format!(
                    "{route} (no seat in service on its {workers} live workers)"
                )),
            }
        })
        .collect();
    let detail = match unserved.is_empty() {
        true => format!(
            "live workers serve the {} routes with due work",
            streams.len()
        ),
        false => format!("due work waits for a worker: {}", named(&unserved)),
    };
    verdict(
        !unserved.is_empty(),
        HealthCheckName::UnservedRoutes,
        detail,
    )
}

/// All the facts of one health report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthFacts {
    pub schema: SchemaFacts,
    /// How the schema compresses its long stored values.
    pub value_compression: ValueCompression,
    pub workers: WorkerFactsRead,
    pub child_exits: Vec<WorkerChildExits>,
    pub refused_held_calls: RefusedHeldCalls,
    pub ending: EndingRunFacts,
    /// The coverage of each route with due work.
    pub routes: Vec<StreamCoverage>,
    pub inputs: HealthInputs,
}

/// The report of `facts`: every check once, in the order of
/// [`HealthCheckName`]. Pure.
pub fn build_health_report(facts: HealthFacts) -> HealthReport {
    let checks = vec![
        decide_schema(&facts.schema, facts.value_compression),
        decide_future_id_ranges(&facts.inputs.retention.horizon),
        decide_feed_reader_lag(&facts.inputs.feed.readers),
        decide_task_body_missing(&facts.workers),
        decide_feed_sequencer_lag(&facts.inputs.feed.sequencer),
        decide_pinned_ranges(&facts.inputs.retention.pinned),
        decide_ending_runs(&facts.ending),
        decide_unserved_routes(&facts.routes),
        decide_app_database_relays(&facts.workers),
    ];
    HealthReport {
        workers: facts.workers,
        child_exits: facts.child_exits,
        refused_held_calls: facts.refused_held_calls,
        checks,
    }
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

static READ_MIGRATION_VERSIONS: TypedStatement = TypedStatement::new(
    "ops_health_read_migration_versions",
    "SELECT version, checksum, min_compatible_version FROM perennial.perennial_migrations \
     ORDER BY version ASC LIMIT $1",
    &[ParameterType::Int8],
);

static READ_ENDING_FACTS: TypedStatement = TypedStatement::new(
    "ops_health_read_ending_facts",
    "WITH open_runs AS ( \
         SELECT state, ending_started_at, end_window_ends_at \
         FROM perennial.perennial_workflow_runs \
         WHERE ended_at IS NULL \
         LIMIT $1 \
     ) \
     SELECT \
         count(*) AS scanned, \
         count(*) FILTER (WHERE state IN (4, 5)) AS ending_runs, \
         (max(extract(epoch FROM perennial.perennial_now() - ending_started_at)) \
             FILTER (WHERE state IN (4, 5)))::float8 AS longest_ending_secs, \
         count(*) FILTER ( \
             WHERE state IN (1, 2, 3, 6) \
               AND end_window_ends_at < perennial.perennial_now() - ($2::bigint * interval '1 second') \
         ) AS overdue_end_windows \
     FROM open_runs",
    &[ParameterType::Int8, ParameterType::Int8],
);

/// Why a health read failed.
#[derive(Debug, thiserror::Error)]
pub enum HealthReadError {
    #[error(transparent)]
    Workers(#[from] WorkerFactsError),
    #[error(transparent)]
    ChildExits(#[from] ChildExitsError),
    #[error(transparent)]
    RefusedCalls(#[from] RefusedCallsError),
    #[error(transparent)]
    Inputs(#[from] HealthInputsError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// What a health read needs beyond the database.
#[derive(Debug, Clone, Copy)]
pub struct HealthReadSettings<'watch> {
    /// The memory of the sequencer's first-seen times. The caller keeps one
    /// for as long as it reads health: the check compares a pending group
    /// with the read that saw it first.
    pub sequencer_watch: &'watch FeedSequencerWatch,
    /// The ranges that each period class must have ahead (the lead of the
    /// coverage pass).
    pub ranges_required: u32,
}

/// Reads the facts of the schema, the workers, the child process exits, the
/// refused held calls, the ending runs, the due work, the event feed and the retention ranges, and decides the
/// checks. Writes nothing.
///
/// A first read of a `sequencer_watch` sees a pending group for the first
/// time, so its waiting time is 0: the sequencer check fails only after a
/// group stays pending across reads for the stall limit.
///
/// Errors: [`HealthReadError`]; no partial report is returned.
pub async fn read_health(
    pool: &CorePool,
    log: StatementLog,
    settings: HealthReadSettings<'_>,
) -> Result<HealthReport, HealthReadError> {
    let schema = read_schema_facts(pool, log).await?;
    let value_compression = read_value_compression(pool, log).await?;
    let workers = read_worker_facts(pool, log).await?;
    let child_exits = read_child_exits(pool, log).await?;
    let refused_held_calls = read_refused_calls(pool, log).await?;
    let ending = read_ending_facts(pool, log).await?;
    let coverage = read_class_coverage(pool, log, ReadUnit::Caller).await?;
    let inputs = read_health_inputs(pool, log, &settings).await?;
    Ok(build_health_report(HealthFacts {
        schema,
        value_compression,
        workers,
        child_exits,
        refused_held_calls,
        ending,
        routes: coverage.streams,
        inputs,
    }))
}

async fn read_schema_facts(pool: &CorePool, log: StatementLog) -> Result<SchemaFacts, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_MIGRATION_VERSIONS, deadline).await?;
    let limit = CATALOG_ROW_LIMIT;
    let rows = read_on(
        &mut conn,
        log,
        &READ_MIGRATION_VERSIONS.bind().value(&limit).finish(),
        deadline,
    )
    .await?;
    let mut stored = Vec::with_capacity(rows.len());
    for row in &rows {
        stored.push(StoredMigration {
            version: column(row, &READ_MIGRATION_VERSIONS, "version")?,
            checksum: column(row, &READ_MIGRATION_VERSIONS, "checksum")?,
            min_compatible_version: column(
                row,
                &READ_MIGRATION_VERSIONS,
                "min_compatible_version",
            )?,
        });
    }
    Ok(SchemaFacts {
        stored_versions: stored.iter().map(|row| row.version).collect(),
        expected_version: expected_schema_version(),
        admission: admission_of(&stored),
    })
}

/// What the chain rule says of `stored` for this build. Pure.
pub(super) fn admission_of(stored: &[StoredMigration]) -> SchemaAdmission {
    match classify_chain(stored, &shipped_chain()) {
        ChainState::Current => SchemaAdmission::Current,
        ChainState::CompatibleNewer { .. } => SchemaAdmission::CompatibleNewer,
        ChainState::Refused(_) => SchemaAdmission::NotAdmitted,
    }
}

pub(super) fn longest_ending_of(seconds: f64) -> Result<Duration, RowDecodeError> {
    non_negative_age_seconds(seconds).map_err(|cause| RowDecodeError::Shape {
        statement: READ_ENDING_FACTS.name(),
        reason: format!(
            "column `longest_ending_secs` holds {seconds}, which is no duration: {cause}"
        ),
    })
}

async fn read_ending_facts(
    pool: &CorePool,
    log: StatementLog,
) -> Result<EndingRunFacts, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_ENDING_FACTS, deadline).await?;
    let bound = i64::try_from(OPEN_RUN_SCAN_MAXIMUM)
        .unwrap_or_else(|_| panic!("the scan bound {OPEN_RUN_SCAN_MAXIMUM} passes i64"));
    let grace = i64::try_from(END_WINDOW_OVERDUE_GRACE.as_secs())
        .unwrap_or_else(|_| panic!("the end window grace passes i64"));
    let read = READ_ENDING_FACTS
        .bind()
        .value(&bound)
        .value(&grace)
        .finish();
    let rows = read_on(&mut conn, log, &read, deadline).await?;
    let row = one_row(rows, &READ_ENDING_FACTS)?;
    let scanned: i64 = column(&row, &READ_ENDING_FACTS, "scanned")?;
    let ending_runs: i64 = column(&row, &READ_ENDING_FACTS, "ending_runs")?;
    let longest: Option<f64> = column(&row, &READ_ENDING_FACTS, "longest_ending_secs")?;
    let overdue: i64 = column(&row, &READ_ENDING_FACTS, "overdue_end_windows")?;
    let scan = match usize::try_from(scanned).is_ok_and(|rows| rows >= OPEN_RUN_SCAN_MAXIMUM) {
        true => EndingScan::StoppedAtBound,
        false => EndingScan::Complete,
    };
    Ok(EndingRunFacts {
        scan,
        ending_runs: count_column(READ_ENDING_FACTS.name(), "ending_runs", ending_runs)?,
        longest_ending: longest.map(longest_ending_of).transpose()?,
        overdue_end_windows: count_column(
            READ_ENDING_FACTS.name(),
            "overdue_end_windows",
            overdue,
        )?,
    })
}
