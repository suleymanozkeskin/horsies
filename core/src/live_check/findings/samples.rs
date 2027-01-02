//! The samples of the live check: the newest stored rows of each owner that
//! the code of this build judges.
//!
//! No index finds the stored values of one task, of one workflow version or of
//! one step. So one scan serves every sample of a table: it reads the table
//! from its newest row on, one page for each statement, and keeps the keys of
//! the rows that a sample still takes. [`ScanEnd`] says how it ended. At its
//! time bound the check goes on with the rows that the scan found, and
//! [`short_samples`] names the owners that have fewer.
//!
//! The values are read by their keys after the scan ([`batches`],
//! [`read_batch`]), so a slow type check takes no time of a scan. Reads only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::{DecodeSample, ShortSample};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, ParameterType, PooledConnection, Row, StatementFailure, TypedStatement, WorkDeadline,
};
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, count_column, read_on, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;

/// The rows that one statement of a scan reads at most.
///
/// Engine tuning: a larger page needs fewer round trips and more memory in the
/// server (50,000 keys take about 3 MiB, less than the default `work_mem`). The
/// samples do not depend on it.
const SCAN_PAGE_ROWS: NonZeroU32 = match NonZeroU32::new(50_000) {
    Some(rows) => rows,
    None => panic!("50,000 is not zero"),
};

/// The bytes of the values that one statement reads, when it reads more than
/// one value.
///
/// Engine tuning: a larger batch needs fewer round trips and more memory in the
/// checking process. The samples do not depend on it.
const VALUE_BATCH_BYTES: i64 = 16 * 1024 * 1024;

/// The owners that one log line names at most, so that the line stays below
/// the record bound of the clients (16 KiB) with names of the longest size.
const OWNERS_PER_LINE: usize = 20;

/// The parameters of a page statement: the key of the last row that was read
/// (`$1` run, `$2` step number, `$3` class), `$4` the most rows of the page, and
/// for each sample its two ids (`$5`, `$6`) and the rows that it still takes
/// (`$7`).
const PAGE_PARAMETERS: &[ParameterType] = &[
    ParameterType::Uuid,
    ParameterType::Int4,
    ParameterType::Int2,
    ParameterType::Int8,
    ParameterType::Int4Array,
    ParameterType::Int4Array,
    ParameterType::Int8Array,
];

/// The parameters of a statement that reads rows by their keys: the runs, the
/// step numbers and the classes, in one order.
const KEY_PARAMETERS: &[ParameterType] = &[
    ParameterType::UuidArray,
    ParameterType::Int4Array,
    ParameterType::Int2Array,
];

/// The statement that reads one page of a scan. `$rows` gives the rows below
/// the last read key, the newest first. `$valued` gives those of them that a
/// sample can take, with the two ids that say which one. The answer has one row
/// for each chosen row, or one row when no sample takes one; each has the count
/// of the read rows and the key of the last one.
macro_rules! scan_page {
    ([$($rows:literal),+], $valued:literal) => {
        concat!(
            "WITH page_rows AS MATERIALIZED (", $($rows,)+ " LIMIT $4::bigint), ",
            "valued AS MATERIALIZED (", $valued, "), ",
            "chosen AS ( \
               SELECT r.sample, r.run_id, r.step_seq, r.class, r.value_bytes \
               FROM ( \
                 SELECT w.sample, w.missing, v.run_id, v.step_seq, v.class, v.value_bytes, \
                        row_number() OVER (PARTITION BY w.sample \
                          ORDER BY v.run_id DESC, v.step_seq DESC, v.class DESC) AS nth \
                 FROM unnest($5::integer[], $6::integer[], $7::bigint[]) WITH ORDINALITY \
                      AS w(first_id, second_id, missing, sample) \
                 JOIN valued v ON v.first_id = w.first_id AND v.second_id = w.second_id \
               ) r \
               WHERE r.nth <= r.missing \
             ) \
             SELECT page.row_count, last.run_id AS last_run_id, last.step_seq AS last_step_seq, \
                    last.class AS last_class, \
                    c.sample, c.run_id, c.step_seq, c.class, c.value_bytes \
             FROM (SELECT count(*) AS row_count FROM page_rows) page \
             LEFT JOIN (SELECT run_id, step_seq, class FROM page_rows \
                        ORDER BY run_id, step_seq, class LIMIT 1) last ON true \
             LEFT JOIN chosen c ON true \
             ORDER BY c.sample, c.run_id DESC, c.step_seq DESC, c.class DESC"
        )
    };
}

/// The page of the ended task runs. The first id of a row is `$first_id`. The
/// result of the work of a step (origin 4) has no size here, so no sample takes
/// it: an open run reads such a result again, and [`STEP_OUTCOMES_PAGE`] has it.
macro_rules! task_results_page {
    ($first_id:literal) => {
        scan_page!(
            [
                "SELECT e.task_run_id AS run_id, 0 AS step_seq, e.retention_class_id AS class, ",
                $first_id,
                " AS first_id, 0 AS second_id, \
                 CASE WHEN e.origin <> 4 THEN octet_length(e.result) END AS value_bytes \
                 FROM perennial.perennial_task_run_ends e \
                 WHERE (e.task_run_id, 0, e.retention_class_id) \
                       < ($1::uuid, $2::integer, $3::smallint) \
                 ORDER BY e.task_run_id DESC, e.retention_class_id DESC"
            ],
            "SELECT * FROM page_rows WHERE value_bytes IS NOT NULL"
        )
    };
}

static EVERY_TASK_RESULT_PAGE: TypedStatement = TypedStatement::new(
    "check_live_every_task_result_page",
    task_results_page!("0"),
    PAGE_PARAMETERS,
);

static TASK_RESULTS_PAGE: TypedStatement = TypedStatement::new(
    "check_live_task_results_page",
    task_results_page!("e.task_name_id"),
    PAGE_PARAMETERS,
);

static WORKFLOW_RESULTS_PAGE: TypedStatement = TypedStatement::new(
    "check_live_workflow_results_page",
    scan_page!(
        [
            "SELECT r.id AS run_id, 0 AS step_seq, r.retention_class_id AS class, \
                    r.workflow_version_id AS first_id, 0 AS second_id, \
                    CASE WHEN r.state = 7 THEN octet_length(r.result_or_error) END AS value_bytes \
             FROM perennial.perennial_workflow_runs r \
             WHERE (r.id, 0, r.retention_class_id) < ($1::uuid, $2::integer, $3::smallint) \
             ORDER BY r.id DESC, r.retention_class_id DESC"
        ],
        "SELECT * FROM page_rows WHERE value_bytes IS NOT NULL"
    ),
    PAGE_PARAMETERS,
);

/// The results of the steps whose work is a task run: each is on the end row of
/// that task run, which is the key of the row here.
///
/// Each lookup of a page row is a `LATERAL` with a limit of its own: the
/// server can then only read it by the primary key. A plain join takes the
/// parameter `$4` for a share of the table and reads the whole table of the runs.
static STEP_OUTCOMES_PAGE: TypedStatement = TypedStatement::new(
    "check_live_step_outcomes_page",
    scan_page!(
        [
            "SELECT e.task_run_id AS run_id, 0 AS step_seq, e.retention_class_id AS class, \
                    e.task_name_id AS second_id, \
                    CASE WHEN e.origin = 4 THEN octet_length(e.result) END AS value_bytes \
             FROM perennial.perennial_task_run_ends e \
             WHERE (e.task_run_id, 0, e.retention_class_id) \
                   < ($1::uuid, $2::integer, $3::smallint) \
             ORDER BY e.task_run_id DESC, e.retention_class_id DESC"
        ],
        "SELECT p.*, r.workflow_version_id AS first_id \
         FROM page_rows p \
         CROSS JOIN LATERAL ( \
           SELECT t.workflow_run_id FROM perennial.perennial_task_runs t \
           WHERE t.id = p.run_id AND t.retention_class_id = p.class LIMIT 1) t \
         CROSS JOIN LATERAL ( \
           SELECT r.workflow_version_id FROM perennial.perennial_workflow_runs r \
           WHERE r.id = t.workflow_run_id AND r.retention_class_id = p.class LIMIT 1) r \
         WHERE p.value_bytes IS NOT NULL AND r.workflow_version_id = ANY ($5::integer[])"
    ),
    PAGE_PARAMETERS,
);

/// The open runs of the workflow version of the one sample of the scan, by the
/// index of the open runs. The value of a run with a pending child is its input.
static PENDING_CHILD_RUNS_PAGE: TypedStatement = TypedStatement::new(
    "check_live_pending_child_runs_page",
    scan_page!(
        [
            "SELECT r.id AS run_id, 0 AS step_seq, r.retention_class_id AS class, \
                    r.workflow_version_id AS first_id, 0 AS second_id, \
                    CASE WHEN r.origin <> 6 AND r.shape_id IS NOT NULL AND EXISTS ( \
                           SELECT 1 FROM perennial.perennial_workflow_run_steps s \
                           WHERE s.workflow_run_id = r.id \
                             AND s.retention_class_id = r.retention_class_id \
                             AND s.kind = 4 AND s.ended_at IS NULL) \
                         THEN octet_length(r.input) END AS value_bytes \
             FROM perennial.perennial_workflow_runs r \
             WHERE r.workflow_version_id = ($5::integer[])[1] AND r.ended_at IS NULL \
               AND (r.id, 0, r.retention_class_id) < ($1::uuid, $2::integer, $3::smallint) \
             ORDER BY r.id DESC, r.retention_class_id DESC"
        ],
        "SELECT * FROM page_rows WHERE value_bytes IS NOT NULL"
    ),
    PAGE_PARAMETERS,
);

/// The results of ended task runs, with the facts of
/// [`perennial_core_model::core::value_codec::value_tree_root`], the one rule of the codec
/// root: the statement reads the facts, and Rust applies the rule.
/// `open_run_reads_it` says whether a run that has not ended can read the value
/// again: no run reads the result of a task run that is not the work of a step.
static TASK_RESULTS: TypedStatement = TypedStatement::new(
    "check_live_task_results",
    "SELECT k.place, e.task_run_id AS run_id, e.result AS stored, \
            w.root_workflow_run_id AS owner_root_workflow_run_id, t.rerun_root_task_run_id, \
            false AS open_run_reads_it \
     FROM unnest($1::uuid[], $2::integer[], $3::smallint[]) WITH ORDINALITY \
          AS k(run_id, step_seq, class, place) \
     JOIN perennial.perennial_task_run_ends e \
       ON e.task_run_id = k.run_id AND e.retention_class_id = k.class \
     JOIN perennial.perennial_task_runs t \
       ON t.id = e.task_run_id AND t.retention_class_id = e.retention_class_id \
     LEFT JOIN perennial.perennial_workflow_runs w ON w.id = t.workflow_run_id \
     WHERE e.result IS NOT NULL AND e.origin <> 4 \
     ORDER BY k.place",
    KEY_PARAMETERS,
);

/// The results of ended workflow runs, in the columns of [`TASK_RESULTS`]. An
/// open parent run reads the result of its child.
static WORKFLOW_RESULTS: TypedStatement = TypedStatement::new(
    "check_live_workflow_results",
    "SELECT k.place, r.id AS run_id, r.result_or_error AS stored, \
            r.root_workflow_run_id AS owner_root_workflow_run_id, \
            NULL::uuid AS rerun_root_task_run_id, \
            EXISTS (SELECT 1 FROM perennial.perennial_workflow_runs p \
                    WHERE p.id = r.parent_workflow_run_id AND p.ended_at IS NULL) \
              AS open_run_reads_it \
     FROM unnest($1::uuid[], $2::integer[], $3::smallint[]) WITH ORDINALITY \
          AS k(run_id, step_seq, class, place) \
     JOIN perennial.perennial_workflow_runs r \
       ON r.id = k.run_id AND r.retention_class_id = k.class \
     WHERE r.result_or_error IS NOT NULL \
     ORDER BY k.place",
    KEY_PARAMETERS,
);

/// The results of steps, in the columns of [`TASK_RESULTS`], by the task run that
/// is the work of the step. The run is the workflow run of the step: while it is
/// open, it reads the result again.
static STEP_OUTCOMES: TypedStatement = TypedStatement::new(
    "check_live_step_outcomes",
    "SELECT k.place, r.id AS run_id, e.result AS stored, \
            r.root_workflow_run_id AS owner_root_workflow_run_id, \
            NULL::uuid AS rerun_root_task_run_id, \
            r.ended_at IS NULL AS open_run_reads_it \
     FROM unnest($1::uuid[], $2::integer[], $3::smallint[]) WITH ORDINALITY \
          AS k(run_id, step_seq, class, place) \
     JOIN perennial.perennial_task_run_ends e \
       ON e.task_run_id = k.run_id AND e.retention_class_id = k.class \
     JOIN perennial.perennial_task_runs t \
       ON t.id = e.task_run_id AND t.retention_class_id = e.retention_class_id \
     JOIN perennial.perennial_workflow_runs r \
       ON r.id = t.workflow_run_id AND r.retention_class_id = k.class \
     WHERE e.result IS NOT NULL AND e.origin = 4 \
     ORDER BY k.place",
    KEY_PARAMETERS,
);

/// The facts of open graph runs that a graph builder needs, and their stored
/// graph shape. A run that ended since the scan is left out.
pub(super) static PENDING_CHILD_RUNS: TypedStatement = TypedStatement::new(
    "check_live_pending_child_runs",
    "SELECT k.place, r.id, r.root_workflow_run_id, r.parent_workflow_run_id, r.origin, r.depth, \
            r.parent_step_seq, r.started_by_workflow_run_id, r.started_by_step_seq, \
            r.rerun_of_workflow_run_id, r.hook_of_workflow_run_id, r.hook_of_step_seq, \
            r.input, sn.name AS schedule_name, \
            rr.origin AS root_origin, rr.parent_workflow_run_id AS root_parent_workflow_run_id, \
            rr.parent_step_seq AS root_parent_step_seq, \
            rr.started_by_workflow_run_id AS root_started_by_workflow_run_id, \
            rr.started_by_step_seq AS root_started_by_step_seq, \
            rr.rerun_of_workflow_run_id AS root_rerun_of_workflow_run_id, \
            rr.hook_of_workflow_run_id AS root_hook_of_workflow_run_id, \
            rr.hook_of_step_seq AS root_hook_of_step_seq, \
            rsn.name AS root_schedule_name, \
            s.nodes, s.edges, s.policy \
     FROM unnest($1::uuid[], $2::integer[], $3::smallint[]) WITH ORDINALITY \
          AS k(run_id, step_seq, class, place) \
     JOIN perennial.perennial_workflow_runs r \
       ON r.id = k.run_id AND r.retention_class_id = k.class \
     JOIN perennial.perennial_graph_shapes s ON s.shape_id = r.shape_id \
     LEFT JOIN perennial.perennial_schedule_names sn ON sn.schedule_name_id = r.schedule_name_id \
     LEFT JOIN perennial.perennial_workflow_runs rr \
       ON rr.id = r.root_workflow_run_id AND rr.retention_class_id = r.retention_class_id \
     LEFT JOIN perennial.perennial_schedule_names rsn ON rsn.schedule_name_id = rr.schedule_name_id \
     WHERE r.ended_at IS NULL \
     ORDER BY k.place",
    KEY_PARAMETERS,
);

/// What a scan reads, and which rows a sample of it takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SampledTable {
    /// The ended task runs. The one sample takes each stored result
    /// ([`SampleIds::EVERY_ROW`]).
    EveryTaskResult,
    /// The ended task runs. A sample takes the results of one task
    /// ([`SampleIds::of_task`]).
    TaskResults,
    /// The workflow runs. A sample takes the results of one workflow version
    /// ([`SampleIds::of_version`]).
    WorkflowResults,
    /// The ended task runs that are the work of a step. A sample takes the results
    /// of one step of one workflow version ([`SampleIds::of_step`]).
    StepOutcomes,
    /// The open runs of one workflow version. The one sample takes the runs that
    /// have a pending child ([`SampleIds::of_version`]).
    PendingChildRuns,
}

impl SampledTable {
    /// The statement that reads one page of the scan.
    pub(super) fn page(self) -> &'static TypedStatement {
        match self {
            Self::EveryTaskResult => &EVERY_TASK_RESULT_PAGE,
            Self::TaskResults => &TASK_RESULTS_PAGE,
            Self::WorkflowResults => &WORKFLOW_RESULTS_PAGE,
            Self::StepOutcomes => &STEP_OUTCOMES_PAGE,
            Self::PendingChildRuns => &PENDING_CHILD_RUNS_PAGE,
        }
    }

    /// The statement that reads the values of chosen rows by their keys.
    pub(super) fn values(self) -> &'static TypedStatement {
        match self {
            Self::EveryTaskResult | Self::TaskResults => &TASK_RESULTS,
            Self::WorkflowResults => &WORKFLOW_RESULTS,
            Self::StepOutcomes => &STEP_OUTCOMES,
            Self::PendingChildRuns => &PENDING_CHILD_RUNS,
        }
    }

    /// What the rows are, as a log line names them.
    fn rows_text(self) -> &'static str {
        match self {
            Self::EveryTaskResult | Self::TaskResults => "ended task runs",
            Self::WorkflowResults => "workflow runs",
            Self::StepOutcomes => "step outcomes",
            Self::PendingChildRuns => "open runs of a graph version",
        }
    }
}

/// The two registry ids that say which rows a sample takes. The second id is
/// 0 in a table whose rows have one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SampleIds {
    first: i32,
    second: i32,
}

impl SampleIds {
    /// The one sample of [`SampledTable::EveryTaskResult`].
    pub(super) const EVERY_ROW: Self = Self {
        first: 0,
        second: 0,
    };

    /// The sample of the task `task_name_id`.
    pub(super) const fn of_task(task_name_id: i32) -> Self {
        Self {
            first: task_name_id,
            second: 0,
        }
    }

    /// The sample of the workflow version `workflow_version_id`.
    pub(super) const fn of_version(workflow_version_id: i32) -> Self {
        Self {
            first: workflow_version_id,
            second: 0,
        }
    }

    /// The sample of the step `task_name_id` of `workflow_version_id`.
    pub(super) const fn of_step(workflow_version_id: i32, task_name_id: i32) -> Self {
        Self {
            first: workflow_version_id,
            second: task_name_id,
        }
    }
}

/// The bounds of a scan.
#[derive(Debug, Clone, Copy)]
pub(super) struct ScanBounds {
    /// The rows that one statement reads at most.
    pub(super) page_rows: NonZeroU32,
    /// The scan starts no further page after this time. It reads at least one.
    pub(super) time: Duration,
}

impl ScanBounds {
    /// The bounds of a live check on `pool`. A scan starts pages for half of the
    /// time that a caller gives one unit of work, so
    /// that the last page has the other half to end.
    pub(super) fn of_check(pool: &CorePool) -> Self {
        Self {
            page_rows: SCAN_PAGE_ROWS,
            time: pool.caller_work_bound() / 2,
        }
    }
}

/// How a scan ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ScanEnd {
    /// Each sample has as many rows as it takes.
    SamplesFull,
    /// The scan read the oldest row. A sample with fewer rows holds every row
    /// that it can take.
    EndOfTable,
    /// The time bound ended the scan, or the server did not answer a page in
    /// time. Older rows were not read.
    TimeBound,
}

/// The key of a stored row: its run, its step number (0 in a table with one
/// row for each run) and its retention class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RowKey {
    run_id: Uuid,
    step_seq: i32,
    class: i16,
}

impl RowKey {
    /// The key above every row, where a scan starts.
    const ABOVE_EVERY_ROW: Self = Self {
        run_id: Uuid::from_u128(u128::MAX),
        step_seq: i32::MAX,
        class: i16::MAX,
    };
}

/// A row that a sample takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ChosenRow {
    /// The place of the sample in the list that the scan got.
    pub(super) sample: usize,
    key: RowKey,
    value_bytes: i64,
}

impl ChosenRow {
    /// The run of the row.
    #[cfg(test)]
    pub(super) fn run_id(&self) -> Uuid {
        self.key.run_id
    }
}

/// What a scan found.
#[derive(Debug)]
pub(super) struct Scan {
    /// The chosen rows in the order of the samples, the newest row of a sample
    /// first.
    pub(super) chosen: Vec<ChosenRow>,
    /// The rows that the scan read.
    pub(super) rows_read: u64,
    pub(super) end: ScanEnd,
}

impl Scan {
    /// The rows that the scan found for the sample at `sample`. Pure.
    fn rows_of(&self, sample: usize) -> usize {
        self.chosen
            .iter()
            .filter(|row| row.sample == sample)
            .count()
    }
}

/// The rows that the samples of a scan still take, as the parameters of a page
/// statement.
struct WantedRows {
    first_ids: Vec<i32>,
    second_ids: Vec<i32>,
    missing: Vec<i64>,
}

impl WantedRows {
    fn of(samples: &[SampleIds], size: DecodeSample) -> Self {
        Self {
            first_ids: samples.iter().map(|sample| sample.first).collect(),
            second_ids: samples.iter().map(|sample| sample.second).collect(),
            missing: vec![super::bound(size.values()); samples.len()],
        }
    }

    fn all_found(&self) -> bool {
        self.missing.iter().all(|rows| *rows == 0)
    }
}

/// Where a page ended.
enum PageEnd {
    /// The page is full: the next page starts below this key.
    LastRow(RowKey),
    /// The page has fewer rows than it can have: there is no older row.
    EndOfTable,
}

/// One page of a scan.
struct Page {
    chosen: Vec<ChosenRow>,
    rows_read: u64,
    end: PageEnd,
}

impl Page {
    /// The page that the statement of `table` answered with `rows`, for
    /// `samples` samples.
    ///
    /// Errors: [`RowDecodeError`] for an answer with no row, a column of
    /// another type, or a sample that the statement did not get.
    fn of_rows(
        rows: &[Row],
        table: SampledTable,
        samples: usize,
        page_rows: NonZeroU32,
    ) -> Result<Self, RowDecodeError> {
        let statement = table.page();
        let first = rows.first().ok_or_else(|| RowDecodeError::NoRow {
            statement: statement.name(),
        })?;
        let row_count: i64 = column(first, statement, "row_count")?;
        let rows_read: u64 = count_column(statement.name(), "row_count", row_count)?;
        let end = match rows_read < u64::from(page_rows.get()) {
            true => PageEnd::EndOfTable,
            false => PageEnd::LastRow(RowKey {
                run_id: column(first, statement, "last_run_id")?,
                step_seq: column(first, statement, "last_step_seq")?,
                class: column(first, statement, "last_class")?,
            }),
        };
        let mut chosen = Vec::with_capacity(rows.len());
        for row in rows {
            let Some(sample) = column::<Option<i64>>(row, statement, "sample")? else {
                continue;
            };
            chosen.push(ChosenRow {
                sample: place_in(sample, samples, statement)?,
                key: RowKey {
                    run_id: column(row, statement, "run_id")?,
                    step_seq: column(row, statement, "step_seq")?,
                    class: column(row, statement, "class")?,
                },
                value_bytes: i64::from(column::<i32>(row, statement, "value_bytes")?),
            });
        }
        Ok(Self {
            chosen,
            rows_read,
            end,
        })
    }
}

/// The place in a list of `length` items of the ordinality `ordinal`, which
/// counts from 1.
///
/// Errors: [`RowDecodeError::Shape`] for an ordinality outside the list.
fn place_in(
    ordinal: i64,
    length: usize,
    statement: &TypedStatement,
) -> Result<usize, RowDecodeError> {
    usize::try_from(ordinal)
        .ok()
        .filter(|ordinal| (1..=length).contains(ordinal))
        .map(|ordinal| ordinal - 1)
        .ok_or_else(|| RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("it names the item {ordinal} of a list of {length}"),
        })
}

/// Reads the page of `table` below the key `below`.
async fn read_page(
    conn: &mut PooledConnection,
    log: StatementLog,
    table: SampledTable,
    below: RowKey,
    wanted: &WantedRows,
    page_rows: NonZeroU32,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, StatementFailure> {
    let rows = i64::from(page_rows.get());
    let read = table
        .page()
        .bind()
        .value(&below.run_id)
        .value(&below.step_seq)
        .value(&below.class)
        .value(&rows)
        .value(&wanted.first_ids)
        .value(&wanted.second_ids)
        .value(&wanted.missing)
        .finish();
    read_on(conn, log, &read, deadline).await
}

/// Scans `table` from its newest row on until each sample of `samples` has
/// `size` rows, until the end of the table, or until the time of `bounds` since
/// `started` is used. A page that the server does not end in time ends the scan
/// at its time bound; the rows of the pages before it stay.
///
/// Errors: a failed checkout, another failure of a page, and an answer that
/// does not decode.
pub(super) async fn scan(
    pool: &CorePool,
    log: StatementLog,
    table: SampledTable,
    samples: &[SampleIds],
    size: DecodeSample,
    bounds: ScanBounds,
    started: Instant,
) -> Result<Scan, BrokerError> {
    let mut wanted = WantedRows::of(samples, size);
    let mut found = Scan {
        chosen: Vec::new(),
        rows_read: 0,
        end: ScanEnd::SamplesFull,
    };
    if wanted.all_found() {
        return Ok(found);
    }
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, table.page(), deadline).await?;
    let mut below = RowKey::ABOVE_EVERY_ROW;
    found.end = loop {
        let read = read_page(
            &mut conn,
            log,
            table,
            below,
            &wanted,
            bounds.page_rows,
            deadline,
        );
        let rows = match read.await {
            Ok(rows) => rows,
            Err(failure) if failure.waited_in_the_server() => break ScanEnd::TimeBound,
            Err(failure) => return Err(failure.into()),
        };
        let page = Page::of_rows(&rows, table, samples.len(), bounds.page_rows)?;
        found.rows_read = found.rows_read.saturating_add(page.rows_read);
        for row in page.chosen {
            wanted.missing[row.sample] -= 1;
            found.chosen.push(row);
        }
        if wanted.all_found() {
            break ScanEnd::SamplesFull;
        }
        below = match page.end {
            PageEnd::EndOfTable => break ScanEnd::EndOfTable,
            PageEnd::LastRow(key) => key,
        };
        if started.elapsed() >= bounds.time {
            break ScanEnd::TimeBound;
        }
    };
    // Stable: the rows of a sample stay in the order of the pages, the newest
    // first.
    found.chosen.sort_by_key(|row| row.sample);
    Ok(found)
}

/// The parts of `chosen` that one statement each reads: values of at most
/// [`VALUE_BATCH_BYTES`] together, or one larger value. Pure.
pub(super) fn batches(chosen: &[ChosenRow]) -> Vec<&[ChosenRow]> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut bytes = 0_i64;
    for (place, row) in chosen.iter().enumerate() {
        if place > start && bytes.saturating_add(row.value_bytes) > VALUE_BATCH_BYTES {
            parts.push(&chosen[start..place]);
            start = place;
            bytes = 0;
        }
        bytes = bytes.saturating_add(row.value_bytes);
    }
    if start < chosen.len() {
        parts.push(&chosen[start..]);
    }
    parts
}

/// A row that the values statement of a table answered.
pub(super) struct SampledRow {
    /// The place of its sample in the list that the scan got.
    pub(super) sample: usize,
    pub(super) row: Row,
}

/// Reads the values of `batch`, a part of the chosen rows of a scan of `table`,
/// within a deadline of its own. A row that was removed since the scan is not in
/// the answer.
///
/// Errors: a failed checkout or statement, and an answer that names no row of
/// the batch.
pub(super) async fn read_batch(
    pool: &CorePool,
    log: StatementLog,
    table: SampledTable,
    batch: &[ChosenRow],
) -> Result<Vec<SampledRow>, BrokerError> {
    let statement = table.values();
    let run_ids: Vec<Uuid> = batch.iter().map(|row| row.key.run_id).collect();
    let step_seqs: Vec<i32> = batch.iter().map(|row| row.key.step_seq).collect();
    let classes: Vec<i16> = batch.iter().map(|row| row.key.class).collect();
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let read = statement
        .bind()
        .value(&run_ids)
        .value(&step_seqs)
        .value(&classes)
        .finish();
    let mut answered = Vec::with_capacity(batch.len());
    for row in read_on(&mut conn, log, &read, deadline).await? {
        let place = place_in(column(&row, statement, "place")?, batch.len(), statement)?;
        answered.push(SampledRow {
            sample: batch[place].sample,
            row,
        });
    }
    Ok(answered)
}

/// The samples of `scan` that have fewer rows than `size` because the time
/// bound ended the scan. `owners` names the samples of the scan, in their
/// order. Empty for another end: no sample can then have more rows. Logs the
/// short samples with the rows that the scan read and its bound.
pub(super) fn short_samples(
    table: SampledTable,
    scan: &Scan,
    size: DecodeSample,
    bounds: ScanBounds,
    owners: &[String],
) -> Vec<ShortSample> {
    match scan.end {
        ScanEnd::SamplesFull | ScanEnd::EndOfTable => return Vec::new(),
        ScanEnd::TimeBound => {}
    }
    let wanted = size.values();
    let short: Vec<ShortSample> = owners
        .iter()
        .enumerate()
        .map(|(sample, owner)| ShortSample {
            values_of: owner.clone(),
            judged: scan.rows_of(sample),
            wanted,
            rows_read: scan.rows_read,
        })
        .filter(|sample| sample.judged < wanted)
        .collect();
    let (rows_read, rows, bound) = (scan.rows_read, table.rows_text(), bounds.time);
    for part in short.chunks(OWNERS_PER_LINE) {
        let named = part
            .iter()
            .map(|sample| format!("{} ({})", sample.values_of, sample.judged))
            .collect::<Vec<String>>()
            .join(", ");
        tracing::warn!(
            "the live check read the newest {rows_read} {rows} and stopped at its time bound of \
             {bound:?}; it judges fewer than {wanted} stored values of: {named}"
        );
    }
    short
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The sizes of the values of each batch of rows with the sizes `sizes`.
    fn batched(sizes: &[i64]) -> Vec<Vec<i64>> {
        let chosen: Vec<ChosenRow> = sizes
            .iter()
            .map(|value_bytes| ChosenRow {
                sample: 0,
                key: RowKey::ABOVE_EVERY_ROW,
                value_bytes: *value_bytes,
            })
            .collect();
        batches(&chosen)
            .into_iter()
            .map(|batch| batch.iter().map(|row| row.value_bytes).collect())
            .collect()
    }

    #[test]
    fn a_batch_has_values_up_to_its_bytes_or_one_larger_value() {
        let full = VALUE_BATCH_BYTES;

        assert_eq!(batched(&[]), Vec::<Vec<i64>>::new());
        assert_eq!(batched(&[full - 1, 1, 1]), [vec![full - 1, 1], vec![1]]);
        assert_eq!(
            batched(&[1, full + 1, 1]),
            [vec![1], vec![full + 1], vec![1]]
        );
    }
}
