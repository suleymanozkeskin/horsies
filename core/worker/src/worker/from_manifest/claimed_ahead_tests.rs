//! The claim-ahead attempts of a worker on PostgreSQL 18.2 with scripted
//! children (real processes): an attempt claimed beyond the free seats stays
//! claimed (its task run is not running) until a seat takes it, the
//! claim renewal keeps its lease meanwhile, its dispatch phase (claim to
//! begin) covers the wait, and a worker that stops while it holds such
//! attempts releases them unbegun, so a worker claims them again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::exit_tests::{count_of, send_tasks, until_count};
use super::fresh_child_tests::{
    claim_of_the_retry_when_claimed, wait_past_the_lease_end, SHORT_CLAIM_LEASE_MICROS,
};
use super::serve_tests::RunningWorker;
use super::tests::{
    definitions, ended_run, one_isolated_child, registered_class, worker_document_on, TASK_NAME,
};
use super::*;
use crate::worker::executor::slots::scripted::{
    child_answering_every_run_after, child_holding_its_first_run, process_ended,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{RunEndKind, TaskRunStateCode};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::history_reads::read_task_run_detail;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::reads::detail::{TaskReadOutcome, TaskRunLifecycleState};
use perennial_core_store::test_support::TestDatabase;

/// How long the child of the timing test holds each run, in seconds.
const HOLD_SECONDS: u32 = 2;

/// The attempts of `$1` begun, claimed and waiting in the attempt queue.
const COUNT_BEGUN: &str = "SELECT count(*) FROM perennial.perennial_attempt_queue \
     WHERE task_run_id = ANY($1) AND state = 3";
const COUNT_CLAIMED: &str = "SELECT count(*) FROM perennial.perennial_attempt_queue \
     WHERE task_run_id = ANY($1) AND state = 2";
const COUNT_WAITING: &str = "SELECT count(*) FROM perennial.perennial_attempt_queue \
     WHERE task_run_id = ANY($1) AND state = 1";

/// The attempt rows that a run left behind it (its superseded attempts).
const COUNT_SUPERSEDED: &str =
    "SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts \
     WHERE task_run_id = ANY($1)";

/// The profile of one isolated child whose claim takes 3 tasks a pass.
fn one_isolated_child_claiming_three() -> serde_json::Value {
    let mut profile = one_isolated_child();
    profile["claim"]["per_queue_per_pass"] = json!({"kind": "TASKS", "tasks": 3});
    profile
}

/// The claim lease of the worker of a test.
#[derive(Clone, Copy)]
pub(super) enum ClaimLease {
    /// The default of the manifest.
    Default,
    /// This many microseconds.
    Microseconds(u64),
}

/// The manifest of a worker of one isolated child on `url`, with the
/// claim-ahead option 2 and the claim lease `claim_lease`.
pub(super) fn manifest_of(
    url: &str,
    command: &ChildCommand,
    claim_lease: ClaimLease,
) -> WorkerManifest {
    let mut document = worker_document_on(url, command);
    let Some(profiles) = document["profiles"].as_object_mut() else {
        panic!("the manifest has its profiles");
    };
    for named in profiles.values_mut() {
        *named = one_isolated_child_claiming_three();
    }
    document["claim"]["prefetch_buffer"] = json!(2);
    match claim_lease {
        ClaimLease::Default => {}
        ClaimLease::Microseconds(micros) => {
            document["claim"]["claim_lease"] = json!({"kind": "MICROSECONDS", "micros": micros});
        }
    }
    parsed(&document)
}

/// The task runs of `ids` that are claimed, not begun.
async fn claimed_of(database: &TestDatabase, ids: &[Uuid]) -> Vec<Uuid> {
    database
        .client()
        .query(
            "SELECT task_run_id FROM perennial.perennial_attempt_queue \
             WHERE task_run_id = ANY($1) AND state = 2 ORDER BY task_run_id",
            &[&ids],
        )
        .await
        .expect("read the claimed attempts")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The state of the task run `id`, as the core reads it.
async fn state_of(pool: &CorePool, id: Uuid) -> TaskRunStateCode {
    match read_task_run_detail(pool, StatementLog::Off, id, None, None, None)
        .await
        .expect("read the task run")
    {
        TaskReadOutcome::Found(detail) => match detail.state {
            TaskRunLifecycleState::Live(live) => live.state_code,
            TaskRunLifecycleState::Ended(_) => TaskRunStateCode::Ended,
        },
        TaskReadOutcome::Absent { .. } => panic!("the task run {id} exists"),
    }
}

/// Runs a worker of one isolated child, with the claim-ahead option 2, on
/// a database that it makes, and sends 3 tasks: one takes the seat, two
/// are claimed ahead. Gives what the test reads and stops.
struct AheadFixture {
    database: TestDatabase,
    worker: RunningWorker,
    pool: CorePool,
    ids: Vec<Uuid>,
    pid_file: String,
    _dir: TestDir,
}

impl AheadFixture {
    async fn start(
        command_of: impl FnOnce(&Path) -> ChildCommand,
        claim_lease: ClaimLease,
    ) -> Self {
        let database = TestDatabase::create_empty().await;
        let dir = TestDir::new();
        let pid_file = dir.file("child.pid");
        let command = command_of(Path::new(&pid_file));
        let manifest = manifest_of(database.url(), &command, claim_lease);
        let worker = RunningWorker::start(manifest, definitions());
        let class = registered_class(&database).await;
        let pool = session_core_pool_for_test_url(database.url(), 2);
        let ids = send_tasks(&pool, class, 3, 1).await;
        Self {
            database,
            worker,
            pool,
            ids,
            pid_file,
            _dir: dir,
        }
    }

    /// Waits until one attempt is begun and the other two are claimed. The
    /// tasks are sent one after the other while the worker runs, so the
    /// claim passes take them one by one: the second claim comes after the
    /// begin of the first attempt, by as long as the sends take. Each state
    /// is waited for, up to `STATE_WAIT`.
    async fn until_one_runs_and_two_wait(&self) {
        until_count(
            &self.database,
            "one attempt is begun",
            COUNT_BEGUN,
            &self.ids,
            1,
        )
        .await;
        until_count(
            &self.database,
            "the other two attempts are claimed ahead",
            COUNT_CLAIMED,
            &self.ids,
            2,
        )
        .await;
    }
}

/// An attempt claimed beyond the free seat stays claimed while a seat is
/// taken (its task run reads `claimed`), begins when the seat frees, and its
/// dispatch phase (claim to begin) covers the wait: the attempt that begins
/// last waited at least one run of the child, the first none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_ahead_attempt_waits_claimed_and_its_dispatch_phase_covers_the_wait() {
    let fixture = AheadFixture::start(
        |pid_file| child_answering_every_run_after(pid_file, 7, HOLD_SECONDS),
        ClaimLease::Default,
    )
    .await;
    fixture.until_one_runs_and_two_wait().await;
    for waiting in claimed_of(&fixture.database, &fixture.ids).await {
        assert_eq!(
            state_of(&fixture.pool, waiting).await,
            TaskRunStateCode::Claimed
        );
    }

    let mut phases = Vec::new();
    for id in &fixture.ids {
        let record = ended_run(&fixture.pool, *id).await;
        assert_eq!(record.outcome, RunEndKind::Completed);
        let (claimed_at, began_at) = (
            record.claimed_at.expect("the end records its claim"),
            record.began_at.expect("the end records its begin"),
        );
        phases.push(
            (began_at - claimed_at)
                .to_std()
                .expect("the begin follows the claim"),
        );
    }
    phases.sort();
    let hold = Duration::from_secs(u64::from(HOLD_SECONDS));
    assert!(
        phases[0] < hold,
        "the first attempt took the free seat: {phases:?}"
    );
    assert!(
        phases[2] >= hold,
        "the last attempt waited for a seat while claimed: {phases:?}"
    );

    let AheadFixture {
        database,
        worker,
        pool,
        pid_file,
        ..
    } = fixture;
    pool.close();
    let _stopped = worker.stop().await;
    assert!(process_ended(super::tests::recorded_pid(Path::new(
        &pid_file
    ))));
    database.drop().await;
}

/// The claim renewal keeps the claim of an attempt that waits for a seat:
/// its lease end moves past the first lease end while the worker lives, and
/// the claim stays the same claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_claim_renewal_keeps_the_claim_of_an_attempt_that_waits_for_a_seat() {
    let fixture = AheadFixture::start(
        child_holding_its_first_run,
        ClaimLease::Microseconds(SHORT_CLAIM_LEASE_MICROS),
    )
    .await;
    fixture.until_one_runs_and_two_wait().await;
    let waiting = claimed_of(&fixture.database, &fixture.ids).await[0];
    let (generation, first_lease_end) =
        claim_of_the_retry_when_claimed(&fixture.database, waiting).await;
    let past =
        wait_past_the_lease_end(&fixture.database, waiting, generation, first_lease_end).await;
    assert!(
        past > first_lease_end,
        "the renewal moved the lease end: {past:?} after {first_lease_end:?}"
    );
    assert_eq!(
        count_of(&fixture.database, COUNT_CLAIMED, &fixture.ids).await,
        2
    );

    let AheadFixture {
        database,
        worker,
        pool,
        pid_file,
        ..
    } = fixture;
    pool.close();
    let _stopped = worker.stop().await;
    assert!(process_ended(super::tests::recorded_pid(Path::new(
        &pid_file
    ))));
    database.drop().await;
}

/// A worker that stops while it holds claim-ahead attempts releases them
/// unbegun: they wait again with no attempt used and no attempt row, and
/// a worker that starts later claims and runs them at attempt 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_that_stops_while_it_holds_claim_ahead_attempts_releases_them_unbegun() {
    let fixture = AheadFixture::start(child_holding_its_first_run, ClaimLease::Default).await;
    fixture.until_one_runs_and_two_wait().await;
    let held = claimed_of(&fixture.database, &fixture.ids).await;
    assert_eq!(held.len(), 2);

    let AheadFixture {
        database,
        worker,
        pool,
        pid_file,
        ..
    } = fixture;
    let _stopped = worker.stop().await;
    assert!(process_ended(super::tests::recorded_pid(Path::new(
        &pid_file
    ))));
    assert_eq!(count_of(&database, COUNT_WAITING, &held).await, 2);
    assert_eq!(count_of(&database, COUNT_SUPERSEDED, &held).await, 0);

    let answering_dir = TestDir::new();
    let answering_pid = answering_dir.file("child.pid");
    let command = child_answering_every_run_after(Path::new(&answering_pid), 7, 0);
    let later = RunningWorker::start(
        manifest_of(database.url(), &command, ClaimLease::Default),
        definitions(),
    );
    for id in &held {
        let record = ended_run(&pool, *id).await;
        assert_eq!(record.outcome, RunEndKind::Completed);
        assert_eq!(record.final_attempt, Some(1), "the release used no attempt");
    }
    pool.close();
    let _stopped = later.stop().await;
    database.drop().await;
}
