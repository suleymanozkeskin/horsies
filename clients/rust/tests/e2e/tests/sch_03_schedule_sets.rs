//! Scenario SCH-03 (schedules): two services with two schedule sets on one database, and the scheduler of a worker whose
//! config has no `.scheduler(..)`.

use horsies::{Client, FireRefusalCode, Reason, ReasonCode};
use horsies_e2e::harness::{
    Scenario, WorkerExit, WorkerRef, WorkerStart, live_worker_id, producer, wait_until,
    worker_start,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::schedule_sets::{
    self as program, BILLING_SET, EVERY, INVOICES, REPORTS_SET, SetBuild, WEEKLY,
};
use horsies_e2e::sch_helpers::{fires_of, history_of, pass_database_time, wait_fires};
use horsies_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const DEPLOYMENT_PROBLEM_EXIT_CODE: i32 = 3;

/// A fire time that the scheduler meets before the worker opens the id range of a new database is refused so.
const ALLOWED_REFUSALS: [FireRefusalCode; 1] = [FireRefusalCode::IdRangeClosed];

const BILLING_ROW: (&str, &str) = (BILLING_SET, INVOICES);
const REPORTS_ROW: (&str, &str) = (REPORTS_SET, WEEKLY);

/// The set and the name of each stored code schedule.
async fn stored_schedules(url: &str) -> Vec<(String, String)> {
    let client = ledger::connect(url)
        .await
        .expect("connect for the schedules");
    let rows = client
        .query(
            "SELECT d.schedule_set, n.name FROM horsies.horsies_schedule_definitions d \
             JOIN horsies.horsies_schedule_names n USING (schedule_name_id) ORDER BY 1, 2",
            &[],
        )
        .await
        .expect("read the stored schedules");
    rows.iter().map(|row| (row.get(0), row.get(1))).collect()
}

fn owned(schedules: &[(&str, &str)]) -> Vec<(String, String)> {
    schedules
        .iter()
        .map(|(set, name)| ((*set).to_owned(), (*name).to_owned()))
        .collect()
}

/// The stored code schedules are exactly `expected`, each with its set.
async fn assert_stored(url: &str, expected: &[(&str, &str)]) {
    assert_eq!(stored_schedules(url).await, owned(expected));
}

/// Waits until the stored code schedules are exactly `expected`.
async fn wait_stored(url: &str, expected: &[(&str, &str)]) {
    let wanted = owned(expected);
    wait_until(
        async || (stored_schedules(url).await == wanted).then_some(()),
        STEP_BOUND,
        &format!("the stored schedules {expected:?}"),
    )
    .await;
}

fn start(scenario: &mut Scenario, build: SetBuild) -> WorkerRef {
    let selection = Selection {
        program: Program::ScheduleSets(build),
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    scenario
        .workers
        .start(selection, build.program_name(), &[])
        .expect("the worker starts")
}

/// Starts the worker of `build` and waits until it is live, which is after its registration.
async fn start_live(scenario: &mut Scenario, app: &Client, build: SetBuild) -> WorkerRef {
    let worker = start(scenario, build);
    let _id = live_worker_id(app, scenario.workers.pid(worker)).await;
    worker
}

fn stop_clean(scenario: &mut Scenario, worker: WorkerRef) {
    let process = scenario.workers.get(worker);
    let exit = process.terminate().expect("the worker stops");
    assert_eq!(exit, WorkerExit::Code(0), "{}", process.log_tail());
}

/// Waits for one more fire of `name` than it has now.
async fn wait_next_fire(app: &Client, name: &str) {
    let fired = fires_of(app, name, &ALLOWED_REFUSALS).await.len();
    let _fires = wait_fires(app, name, fired + 1, &ALLOWED_REFUSALS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sch_03_a_service_changes_only_the_schedules_of_its_own_set() {
    let mut scenario = Scenario::start(WORKER, "sch03_sets")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(SetBuild::NoSet), &url).expect("the producer");

    // Two services start one after the other. The second one keeps the schedule of the first one.
    let billing = start_live(&mut scenario, &app, SetBuild::Billing).await;
    assert_stored(&url, &[BILLING_ROW]).await;
    let _reports = start_live(&mut scenario, &app, SetBuild::Reports).await;
    assert_stored(&url, &[BILLING_ROW, REPORTS_ROW]).await;
    let _fires = wait_fires(&app, WEEKLY, 1, &ALLOWED_REFUSALS).await;

    // An old build of the first service starts late, writes its own list and stops. The list of the live worker of the
    // set comes back with no restart, although the worker of the other service is newer.
    let old_billing = start_live(&mut scenario, &app, SetBuild::BillingEmpty).await;
    assert_stored(&url, &[REPORTS_ROW]).await;
    stop_clean(&mut scenario, old_billing);
    wait_stored(&url, &[BILLING_ROW, REPORTS_ROW]).await;
    wait_next_fire(&app, INVOICES).await;

    // The schedule of the first service still fires when only the worker of the second one runs.
    stop_clean(&mut scenario, billing);
    wait_next_fire(&app, INVOICES).await;

    // A set that lists a name of the other set: the worker does not start, and writes nothing.
    let refused = start(&mut scenario, SetBuild::ReportsTakesInvoices);
    let refused = scenario.workers.get(refused);
    let ended = worker_start(refused).await;
    let log = refused.log_tail();
    assert_eq!(
        ended,
        WorkerStart::Exited(WorkerExit::Code(DEPLOYMENT_PROBLEM_EXIT_CODE)),
        "{log}"
    );
    assert!(
        log.lines()
            .any(|line| line.starts_with("worker refused (SCHEDULE_NAME_OWNED_BY_OTHER_SET)")),
        "{log}"
    );
    assert_stored(&url, &[BILLING_ROW, REPORTS_ROW]).await;

    // Definitions with no set delete nothing.
    let without_set = start_live(&mut scenario, &app, SetBuild::NoSet).await;
    assert_stored(&url, &[BILLING_ROW, REPORTS_ROW]).await;
    stop_clean(&mut scenario, without_set);

    // The empty set removes the schedules of its own name only.
    let _emptied = start_live(&mut scenario, &app, SetBuild::BillingEmpty).await;
    assert_stored(&url, &[REPORTS_ROW]).await;
    let removed = app
        .schedules()
        .state(INVOICES)
        .await
        .expect_err("the schedule was removed");
    assert_eq!(removed.code(), ReasonCode::ScheduleWasRemoved);
    wait_next_fire(&app, WEEKLY).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sch_03_a_worker_with_no_scheduler_option_fires_only_when_its_definitions_have_a_schedule()
{
    let mut scenario = Scenario::start(WORKER, "sch03_default")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(SetBuild::NoSet), &url).expect("the producer");

    let with_schedule = start_live(&mut scenario, &app, SetBuild::Billing).await;
    let _fires = wait_fires(&app, INVOICES, 1, &ALLOWED_REFUSALS).await;
    stop_clean(&mut scenario, with_schedule);
    let before = history_of(&app, INVOICES).await;

    // The stored schedule is due each second, and this worker can run its task: only a scheduler is missing.
    let _without_schedule = start_live(&mut scenario, &app, SetBuild::NoSet).await;
    // Five fire times and one more second: a scheduler with the default interval of 1 s fires in this time.
    let quiet =
        chrono::Duration::from_std(5 * EVERY).expect("a short span") + chrono::Duration::seconds(1);
    let _now = pass_database_time(&app, quiet, "the time of five fires passes").await;
    assert_stored(&url, &[BILLING_ROW]).await;
    let after = history_of(&app, INVOICES).await;
    assert_eq!(format!("{after:?}"), format!("{before:?}"));

    let _again = start_live(&mut scenario, &app, SetBuild::Billing).await;
    wait_next_fire(&app, INVOICES).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
