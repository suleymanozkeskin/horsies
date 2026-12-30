//! The samples of the live check: the three ends of a scan, what the check
//! says at the time bound, the time that a slow type check takes, and the
//! plans of the page statements.

use std::num::NonZeroU32;
use std::time::Instant;

use tracing::Level;

use super::*;
use crate::live_check::findings::host_values::{codec_findings, host_findings};
use crate::live_check::findings::samples::{
    scan, SampleIds, SampledTable, Scan, ScanBounds, ScanEnd,
};
use crate::live_check::findings::ShortSample;
use perennial_core_db::db::{
    parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionAge, ConnectionEnvironment,
    IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve, StatementProtocol,
};
use perennial_core_store::test_support::task_send_fixture::RETRYING_TASK;
use perennial_core_store::test_support::LogCapture;

/// A time that no scan of these tests uses up.
const AMPLE: Duration = Duration::from_secs(30);

/// The start of each line about samples that the time bound cut.
const CUT_LINE: &str = "the live check read the newest";

fn bounds(page_rows: u32, time: Duration) -> ScanBounds {
    ScanBounds {
        page_rows: NonZeroU32::new(page_rows).expect("a page has rows"),
        time,
    }
}

/// `runs` ended runs of `task`, each with a stored result: their ids, the
/// newest first.
async fn ended_runs(fx: &TaskSendFixture, task: &str, runs: usize) -> Vec<uuid::Uuid> {
    let mut ids = Vec::new();
    for _ in 0..runs {
        let task_run_id = send_run_of(fx, task).await;
        let _ended_at = fx
            .end_task_run_completed(task_run_id, fx.period_14d_class)
            .await;
        ids.push(task_run_id);
    }
    ids.sort_unstable_by(|one, other| other.cmp(one));
    ids
}

fn sample_of(fx: &TaskSendFixture, task: &str) -> SampleIds {
    SampleIds::of_task(fx.ids.task_names[task])
}

/// Scans the ended task runs for `samples`, each of `size` rows.
async fn scan_results(
    fx: &TaskSendFixture,
    samples: &[SampleIds],
    size: usize,
    bounds: ScanBounds,
) -> Scan {
    scan(
        &fx.core,
        StatementLog::Off,
        SampledTable::TaskResults,
        samples,
        DecodeSample::new(size).expect("a sample"),
        bounds,
        Instant::now(),
    )
    .await
    .expect("the scan runs")
}

/// The place of the sample and the run of each chosen row, in order.
fn chosen_runs(found: &Scan) -> Vec<(usize, uuid::Uuid)> {
    found
        .chosen
        .iter()
        .map(|row| (row.sample, row.run_id()))
        .collect()
}

/// The scan reads no page after the one that fills the last sample.
#[tokio::test]
async fn a_scan_ends_when_each_sample_is_full() {
    let fx = TaskSendFixture::new().await;
    let runs = ended_runs(&fx, "plain_task", 3).await;
    let samples = [sample_of(&fx, "plain_task")];

    let found = scan_results(&fx, &samples, 2, bounds(1, AMPLE)).await;

    assert_eq!(found.end, ScanEnd::SamplesFull);
    assert_eq!(chosen_runs(&found), [(0, runs[0]), (0, runs[1])]);
    assert_eq!(found.rows_read, 2, "the oldest run is not read");
}

/// A scan reads every row for a sample that stays short, whether the last page
/// is full or not.
#[tokio::test]
async fn a_scan_ends_at_the_end_of_the_table() {
    let fx = TaskSendFixture::new().await;
    let runs = ended_runs(&fx, "plain_task", 3).await;
    let samples = [sample_of(&fx, "plain_task")];

    for page_rows in [2, 3, 50] {
        let found = scan_results(&fx, &samples, 10, bounds(page_rows, AMPLE)).await;

        assert_eq!(found.end, ScanEnd::EndOfTable, "pages of {page_rows}");
        assert_eq!(
            chosen_runs(&found),
            [(0, runs[0]), (0, runs[1]), (0, runs[2])],
            "pages of {page_rows}"
        );
        assert_eq!(found.rows_read, 3, "pages of {page_rows}");
    }
}

/// The time bound ends a scan after the page that runs. The scan reads one page
/// in any case.
#[tokio::test]
async fn a_scan_ends_at_its_time_bound() {
    let fx = TaskSendFixture::new().await;
    let runs = ended_runs(&fx, "plain_task", 3).await;
    let samples = [sample_of(&fx, "plain_task")];

    let found = scan_results(&fx, &samples, 10, bounds(1, Duration::ZERO)).await;

    assert_eq!(found.end, ScanEnd::TimeBound);
    assert_eq!(chosen_runs(&found), [(0, runs[0])]);
    assert_eq!(found.rows_read, 1);
}

/// One scan fills each sample with its own newest rows: a full sample takes no
/// row of a later page, and a rare owner is found behind the rows of another.
#[tokio::test]
async fn one_scan_fills_the_samples_of_a_busy_and_of_a_rare_task() {
    let fx = TaskSendFixture::new().await;
    let rare = ended_runs(&fx, RETRYING_TASK, 1).await;
    let busy = ended_runs(&fx, "plain_task", 4).await;
    let samples = [sample_of(&fx, RETRYING_TASK), sample_of(&fx, "plain_task")];

    let found = scan_results(&fx, &samples, 2, bounds(1, AMPLE)).await;

    assert_eq!(
        chosen_runs(&found),
        [(0, rare[0]), (1, busy[0]), (1, busy[1])]
    );
    assert_eq!(found.end, ScanEnd::EndOfTable);
    assert_eq!(found.rows_read, 5);
}

/// The code of an app whose type of each owner of `owners` judges with `check`.
fn host_that_judges(owners: &[StoredValueOwner], check: Arc<dyn StoredValueTypeCheck>) -> AppCode {
    AppCode::new(AppCodeParts {
        tasks: perennial_core_model::core::TaskRegistry::new(),
        database_steps: BTreeMap::new(),
        workflows: WorkflowCode::new(),
        value_types: owners
            .iter()
            .map(move |owner| (owner.clone(), Arc::clone(&check)))
            .collect(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    })
}

/// The runs whose stored outcome the type of this build does not accept.
fn changed_runs(findings: &[LiveFinding]) -> Vec<uuid::Uuid> {
    let mut runs = Vec::new();
    for finding in findings {
        if let LiveFinding::StoredOutcomeTypeChanged { run_id, .. } = finding {
            runs.push(*run_id);
        }
    }
    runs
}

fn cut_lines(log: &LogCapture) -> Vec<String> {
    log.lines_starting(Level::WARN, CUT_LINE)
        .into_iter()
        .map(|line| line.message)
        .collect()
}

/// At the time bound the check judges the values that it found and writes one
/// line: the rows that it read, the bound, and each owner with fewer values. A
/// check that reads the whole table writes none, also for a short sample.
#[tokio::test]
async fn a_check_cut_by_its_time_bound_names_each_owner_with_fewer_values() {
    let fx = TaskSendFixture::new().await;
    let runs = ended_runs(&fx, "plain_task", 2).await;
    let owners =
        ["plain_task", RETRYING_TASK].map(|task| StoredValueOwner::TaskOutcome(name(task)));
    let host = host_that_judges(&owners, Arc::new(RejectsEvery));
    let config = config_of(fx.pool.url());
    let request = declared(&["plain_task", RETRYING_TASK], &[]);
    let inputs = inputs_with(&request, &config, &host);

    for (given, judged, lines) in [
        (
            bounds(1, Duration::ZERO),
            &runs[..1],
            vec![
                "the live check read the newest 1 ended task runs and stopped at its time bound \
                 of 0ns; it judges fewer than 10 stored values of: task plain_task (1), \
                 task retrying_task (0)"
                    .to_owned(),
            ],
        ),
        (bounds(1, AMPLE), &runs[..], Vec::new()),
    ] {
        let log = LogCapture::new();
        let _default = log.set_default();

        let findings = host_findings(&fx.core, StatementLog::Off, &inputs, given)
            .await
            .expect("the checks run")
            .findings;

        assert_eq!(changed_runs(&findings), judged);
        assert_eq!(cut_lines(&log), lines);
    }
}

/// The codec sample has the same end: at the time bound it decodes the values
/// that it found and says how many.
#[tokio::test]
async fn a_codec_check_cut_by_its_time_bound_says_how_many_values_it_decoded() {
    let fx = TaskSendFixture::new().await;
    let _runs = ended_runs(&fx, "plain_task", 2).await;
    let config = config_of(fx.pool.url());
    let request = declared(&["plain_task"], &[]);
    let host = empty_host();
    let panicking = TestCodec(CodecMode::Panics);
    let inputs = LiveCheckInputs {
        codec: Some(&panicking),
        ..inputs_with(&request, &config, &host)
    };
    let stored = perennial_core_store::test_support::connect(fx.pool.url())
        .await
        .execute(
            "UPDATE perennial.perennial_task_run_ends SET result = E'\\\\x01aa'::bytea \
             WHERE result IS NOT NULL",
            &[],
        )
        .await
        .expect("store custom-encoded results");
    assert_eq!(stored, 2, "two task results are stored");
    let log = LogCapture::new();
    let _default = log.set_default();

    let given = bounds(1, Duration::ZERO);
    let findings = codec_findings(&fx.core, StatementLog::Off, &inputs, given)
        .await
        .expect("the codec check runs")
        .findings;

    assert_eq!(findings.len(), 1, "{findings:?}");
    assert_eq!(
        cut_lines(&log),
        [
            "the live check read the newest 1 ended task runs and stopped at its time bound of \
             0ns; it judges fewer than 10 stored values of: the value codec (results of any \
             task) (1)"
        ]
    );
}

/// A pool on `url` that gives a caller `time` for one unit of work.
fn pool_with_unit_time(url: &str, time: Duration) -> CorePool {
    let environment = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &environment)
        .expect("the test URL parses")
        .with_connect_timeout(Duration::from_secs(5));
    let connect = ConnectPlan::load(
        &settings,
        &environment,
        &perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("a connection plan");
    let plan = PoolPlan {
        role: PoolRole::Main,
        sizing: PoolSizing::new(2, Reserve::NoReserve).expect("two connections"),
        checkout_wait: time,
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
        protocol: StatementProtocol::PreparedPerConnection,
    };
    CorePool::on_checkout_runtime(plan, Arc::new(connect))
}

/// A type check that rejects each value after this time.
struct SlowlyRejectsEvery(Duration);

impl StoredValueTypeCheck for SlowlyRejectsEvery {
    fn check(&self, stored: &[u8]) -> Result<(), TypeMismatch> {
        std::thread::sleep(self.0);
        RejectsEvery.check(stored)
    }
}

/// The type checks of the values take longer than one unit of work has. The
/// later statements of the check have their own time, so the check ends with its
/// findings.
#[tokio::test]
async fn a_check_with_slow_type_checks_ends_with_its_findings() {
    let fx = TaskSendFixture::new().await;
    let runs = ended_runs(&fx, "plain_task", 3).await;
    let unit = Duration::from_secs(1);
    let pool = pool_with_unit_time(fx.pool.url(), unit);
    let config = config_of(fx.pool.url());
    let request = declared(&["plain_task"], &[]);
    let host = host_that_judges(
        &[StoredValueOwner::TaskOutcome(name("plain_task"))],
        Arc::new(SlowlyRejectsEvery(unit / 2)),
    );

    let answer = check_live(
        &pool,
        StatementLog::Off,
        &inputs_with(&request, &config, &host),
    )
    .await;

    pool.close();
    let findings = match answer {
        Ok(LiveCheckAnswer::Problems { findings, .. }) => findings,
        other => panic!("the check ends with its findings, not with {other:?}"),
    };
    assert_eq!(changed_runs(&findings), runs);
}

/// A table that does not answer within the time of a unit ends its own scan. The
/// check goes on, and its line says that it read no row.
#[tokio::test]
async fn a_table_that_does_not_answer_ends_its_scan_and_not_the_check() {
    let harness = completed_durable_step_runs(1).await;
    let step = StoredValueOwner::DurableStepOutcome {
        function: name("dur.step"),
        version: perennial_core_model::core::workflow::WorkflowVersionNumber::new(1)
            .expect("a version"),
        step: name("t.a"),
    };
    let host = host_that_judges(&[step], Arc::new(RejectsEvery));
    let config = config_of(harness.db.url());
    let request = durable_step_registration_request();
    let pool = pool_with_unit_time(harness.db.url(), Duration::from_secs(1));
    let mut blocker = perennial_core_store::test_support::connect(harness.db.url()).await;
    let lock = blocker.transaction().await.expect("open a transaction");
    lock.batch_execute(
        "LOCK TABLE perennial.perennial_workflow_run_step_outcomes IN ACCESS EXCLUSIVE MODE",
    )
    .await
    .expect("lock the step outcomes");
    let log = LogCapture::new();
    let _default = log.set_default();

    let answer = check_live(
        &pool,
        StatementLog::Off,
        &inputs_with(&request, &config, &host),
    )
    .await;

    lock.rollback().await.expect("release the lock");
    pool.close();
    let short = match answer.expect("the check does not fail") {
        LiveCheckAnswer::Passed { short_samples, .. }
        | LiveCheckAnswer::Problems { short_samples, .. } => short_samples,
    };
    assert_eq!(
        short,
        [ShortSample {
            values_of: "workflow dur.step version 1 step t.a".to_owned(),
            judged: 0,
            wanted: 10,
            rows_read: 0,
        }]
    );
    assert_eq!(
        cut_lines(&log),
        [
            "the live check read the newest 0 step outcomes and stopped at its time bound of \
             500ms; it judges fewer than 10 stored values of: workflow dur.step version 1 \
             step t.a (0)"
        ]
    );
    harness.teardown().await;
}

/// Each page reads its rows from the newest on through an index, for any values
/// of its parameters and with no statistics: no statement reads a whole table.
#[tokio::test]
async fn a_page_reads_its_rows_through_an_index() {
    let harness = GraphTestHarness::default_harness().await;
    let client = perennial_core_store::test_support::connect(harness.db.url()).await;
    client
        .batch_execute("SET plan_cache_mode = force_generic_plan")
        .await
        .expect("plan for any values");
    for (table, rows) in [
        (SampledTable::EveryTaskResult, "perennial_task_run_ends"),
        (SampledTable::TaskResults, "perennial_task_run_ends"),
        (SampledTable::WorkflowResults, "perennial_workflow_runs"),
        (
            SampledTable::StepOutcomes,
            "perennial_workflow_run_step_outcomes",
        ),
        (SampledTable::PendingChildRuns, "perennial_workflow_runs"),
    ] {
        let statement = table.page();
        let types: Vec<&str> = statement
            .parameter_types()
            .iter()
            .map(|parameter| parameter.sql_name())
            .collect();
        let (prepared, types) = (statement.name(), types.join(", "));
        client
            .batch_execute(&format!(
                "PREPARE {prepared} ({types}) AS {}",
                statement.sql()
            ))
            .await
            .expect("prepare the page");
        let nulls = vec!["NULL"; statement.parameter_types().len()].join(", ");
        let plan: Vec<String> = client
            .query(
                &format!("EXPLAIN (COSTS OFF) EXECUTE {prepared} ({nulls})"),
                &[],
            )
            .await
            .expect("explain the page")
            .iter()
            .map(|line| line.get(0))
            .collect();

        let newest_first = format!("Index Scan Backward using {rows}");
        assert!(
            plan.iter().any(|line| line.contains(&newest_first)),
            "{table:?}: {plan:#?}"
        );
        assert!(
            !plan.iter().any(|line| line.contains("Seq Scan")),
            "{table:?}: {plan:#?}"
        );
    }
    harness.teardown().await;
}
