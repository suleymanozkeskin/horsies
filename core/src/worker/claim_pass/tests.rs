//! The claim pass with classes on scripted database steps (Python
//! `clients/python/tests/unit/test_claim_plan.py`: `TestRowClass`,
//! `TestClaimPassWithClasses`; `clients/python/tests/unit/test_worker_helpers.py`:
//! `TestClaimPass`). The statements themselves are tested on the test
//! database in `broker::lifecycle_tests::claim_start_release`.

use crate::worker::executor::protocol::TaskOrigin;
use std::num::NonZeroU32;
use std::sync::Mutex;

use chrono::{Duration, TimeZone};

use super::*;
use crate::broker::claims::ClaimClasses;

const ISOLATED: Execution = Execution::Isolated;
const SHARED_ASYNC: Execution = Execution::SharedAsync;
const SHARED_THREAD: Execution = Execution::SharedThread;

fn task(name: &str) -> Uuid {
    Uuid::new_v5(&Uuid::NAMESPACE_OID, name.as_bytes())
}

/// The claim generation of the row named `t<n>`: one per task.
fn claim_time(name: &str) -> DateTime<Utc> {
    let minutes: i64 = name
        .trim_start_matches(|character: char| !character.is_ascii_digit())
        .parse()
        .expect("a test row name ends with its number");
    Utc.with_ymd_and_hms(2026, 11, 10, 9, 0, 0)
        .single()
        .expect("a valid test instant")
        + Duration::minutes(minutes)
}

fn row(name: &str, task_name: &str, execution: Execution) -> ClaimedRow {
    ClaimedRow {
        id: task(name),
        task_name: task_name.to_owned(),
        queue_name: "q".to_owned(),
        input: "{}".to_owned(),
        task_options: None,
        execution,
        task_origin: TaskOrigin::Plain,
        claimed_at: claim_time(name),
        retry_count: 0,
        max_retries: 0,
        trace: crate::events::TaskTrace::NoCarrier,
        trace_id: crate::telemetry::trace_carrier::StoredTraceId::NoTraceId,
        priority: crate::events::Priority::try_from(100).unwrap(),
        enqueued_at: claim_time(name),
        read: crate::broker::claims::ClaimRead::now(),
    }
}

fn workflow_row(name: &str) -> ClaimedRow {
    ClaimedRow {
        task_origin: TaskOrigin::GraphNode,
        ..row(name, "node_task", ISOLATED)
    }
}

fn registered(classes: &[(&str, Execution)]) -> RegisteredClasses {
    RegisteredClasses::new(
        classes
            .iter()
            .map(|(name, class)| ((*name).to_owned(), *class))
            .collect(),
    )
}

fn classes(budgets: &[(Execution, u32)], routes: &[(Execution, Execution)]) -> ClaimClasses {
    ClaimClasses::new(
        budgets.iter().copied().collect(),
        routes.iter().copied().collect(),
    )
    .expect("every test route names a held budget")
}

/// The classes of a worker of one isolated child (Python
/// `isolated_children_plan` with one slot).
fn one_isolated_child() -> ClaimClasses {
    classes(
        &[(ISOLATED, 1)],
        &[
            (ISOLATED, ISOLATED),
            (SHARED_ASYNC, ISOLATED),
            (SHARED_THREAD, ISOLATED),
        ],
    )
}

fn request(classes: ClaimClasses) -> ClaimPassRequest {
    ClaimPassRequest {
        worker_id: "worker-1".to_owned(),
        queues: vec!["q".to_owned()],
        queue_priority: HashMap::new(),
        queue_max_concurrency: HashMap::new(),
        hard_cap_mode: true,
        classes,
        prefetch_buffer: 0,
        max_claim_per_worker: 0,
        max_claim_batch: 0,
        cluster_wide_cap: None,
        claim_lease_ms: NonZeroU32::new(60_000).expect("a lease above 0"),
        lock_keys: Vec::new(),
        skipped_task_names: crate::broker::claims::SkippedTaskNames::none(),
        local_taken: crate::broker::claims::LocalTaken::none(),
    }
}

fn short_by(rows: u32) -> ClaimTake {
    ClaimTake::Short {
        short_by: NonZeroU32::new(rows).expect("a short take is short by 1 or more"),
    }
}

/// Database steps from a script: the claim answers `pass`; the workflow
/// filter drops `non_runnable`; the release answers `released` for the ids
/// it holds and `NotHeld` for the others; the return of unregistered claims
/// answers `unregistered` for the ids it holds and `NoCapableWorker` for the
/// others (no other worker can run them, as before the return existed).
/// Each call is recorded.
struct ScriptedSteps {
    pass: ClaimPass,
    non_runnable: Vec<Uuid>,
    released: Vec<Uuid>,
    unregistered: HashMap<Uuid, UnregisteredReturn>,
    requests: Mutex<Vec<ClaimClasses>>,
    filtered: Mutex<Vec<Vec<Uuid>>>,
    returned: Mutex<Vec<ReturnedRows>>,
    returned_unregistered: Mutex<Vec<ReturnedRows>>,
}

/// The rows of one return call: task id and claim generation.
type ReturnedRows = Vec<(Uuid, DateTime<Utc>)>;

impl ScriptedSteps {
    fn new(claimed: Vec<ClaimedRow>, take: ClaimTake) -> ScriptedSteps {
        ScriptedSteps {
            pass: ClaimPass { claimed, take },
            non_runnable: Vec::new(),
            released: Vec::new(),
            unregistered: HashMap::new(),
            requests: Mutex::new(Vec::new()),
            filtered: Mutex::new(Vec::new()),
            returned: Mutex::new(Vec::new()),
            returned_unregistered: Mutex::new(Vec::new()),
        }
    }

    fn returned(&self) -> Vec<Vec<(Uuid, DateTime<Utc>)>> {
        self.returned.lock().expect("record lock").clone()
    }

    fn returned_unregistered(&self) -> Vec<Vec<(Uuid, DateTime<Utc>)>> {
        self.returned_unregistered
            .lock()
            .expect("record lock")
            .clone()
    }

    fn filtered(&self) -> Vec<Vec<Uuid>> {
        self.filtered.lock().expect("record lock").clone()
    }
}

impl ClaimPassSteps for ScriptedSteps {
    async fn claim(&self, request: &ClaimPassRequest) -> Result<ClaimPass, BrokerError> {
        self.requests
            .lock()
            .expect("record lock")
            .push(request.classes.clone());
        Ok(self.pass.clone())
    }

    async fn non_runnable_workflow_tasks(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<Uuid>, BrokerError> {
        self.filtered
            .lock()
            .expect("record lock")
            .push(claims.iter().map(|(task_id, _)| *task_id).collect());
        Ok(self.non_runnable.clone())
    }

    async fn return_as_isolated(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<(Uuid, ReleaseOutcome)>, BrokerError> {
        self.returned
            .lock()
            .expect("record lock")
            .push(claims.to_vec());
        Ok(claims
            .iter()
            .map(|(task_id, _)| {
                let outcome = match self.released.contains(task_id) {
                    true => ReleaseOutcome::Released,
                    false => ReleaseOutcome::NotHeld,
                };
                (*task_id, outcome)
            })
            .collect())
    }

    async fn return_unregistered(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<(Uuid, UnregisteredReturn)>, BrokerError> {
        self.returned_unregistered
            .lock()
            .expect("record lock")
            .push(claims.to_vec());
        Ok(claims
            .iter()
            .map(|(task_id, _)| {
                let outcome = self
                    .unregistered
                    .get(task_id)
                    .copied()
                    .unwrap_or(UnregisteredReturn::NoCapableWorker);
                (*task_id, outcome)
            })
            .collect())
    }
}

/// A pass with no stop asked: every step runs, and the pass gives its rows
/// to dispatch.
async fn claim_for_dispatch<S: ClaimPassSteps>(
    steps: &S,
    request: &ClaimPassRequest,
    registered: &RegisteredClasses,
    telemetry: &WorkerTelemetry,
) -> Result<ClaimedForDispatch, BrokerError> {
    let stop = CancellationToken::new();
    match super::claim_for_dispatch(steps, request, registered, telemetry, &stop, &NoProbe).await? {
        ClaimPassEnd::Ran(claimed) => Ok(claimed),
        ClaimPassEnd::CutAtStop { claimed } => {
            panic!("a pass with no stop asked was cut after claiming {claimed} rows")
        }
        ClaimPassEnd::ReturnFailed { error, .. } => {
            panic!("a scripted return of unregistered claims failed: {error}")
        }
    }
}

fn ids(rows: &[ClaimedRow]) -> Vec<Uuid> {
    rows.iter().map(|row| row.id).collect()
}

fn counts(claimed: usize, dropped: usize, take: ClaimTake) -> ClaimPassCounts {
    ClaimPassCounts {
        claimed,
        dropped,
        returned_unregistered: 0,
        take,
    }
}

// ---------------------------------------------------------------------------
// TestRowClass
// ---------------------------------------------------------------------------

fn three_classes() -> RegisteredClasses {
    registered(&[
        ("iso", ISOLATED),
        ("async_task", SHARED_ASYNC),
        ("thread_task", SHARED_THREAD),
    ])
}

#[test]
fn an_isolated_row_fits_any_function() {
    for task_name in ["iso", "async_task", "thread_task"] {
        assert_eq!(
            check_row_class(ISOLATED, task_name, &three_classes()),
            RowClassCheck::Fits,
            "{task_name}"
        );
    }
}

#[test]
fn a_shared_row_fits_a_function_of_its_class() {
    for (row_class, task_name) in [(SHARED_ASYNC, "async_task"), (SHARED_THREAD, "thread_task")] {
        assert_eq!(
            check_row_class(row_class, task_name, &three_classes()),
            RowClassCheck::Fits,
            "{task_name}"
        );
    }
}

#[test]
fn a_shared_row_of_another_class_is_a_mismatch() {
    for (row_class, task_name, registered_class) in [
        (SHARED_ASYNC, "iso", ISOLATED),
        (SHARED_ASYNC, "thread_task", SHARED_THREAD),
        (SHARED_THREAD, "iso", ISOLATED),
        (SHARED_THREAD, "async_task", SHARED_ASYNC),
    ] {
        assert_eq!(
            check_row_class(row_class, task_name, &three_classes()),
            RowClassCheck::Mismatch {
                row_class,
                registered_class
            },
            "{task_name}"
        );
    }
}

#[test]
fn an_unknown_task_is_not_registered() {
    for row_class in [ISOLATED, SHARED_ASYNC, SHARED_THREAD] {
        assert_eq!(
            check_row_class(row_class, "other", &three_classes()),
            RowClassCheck::TaskNotRegistered,
            "{row_class:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// TestClaimPassWithClasses
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_pass_sends_the_budgets_and_the_routes() {
    let steps = ScriptedSteps::new(Vec::new(), ClaimTake::Full);

    let _claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &RegisteredClasses::default(),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(
        *steps.requests.lock().expect("record lock"),
        vec![one_isolated_child()]
    );
}

#[tokio::test]
async fn a_mismatched_row_goes_back_as_isolated() {
    let mut steps = ScriptedSteps::new(
        vec![
            row("t1", "now_def", SHARED_ASYNC),
            row("t2", "iso", ISOLATED),
        ],
        ClaimTake::Full,
    );
    steps.released = vec![task("t1")];

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("now_def", ISOLATED), ("iso", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(claimed.counts, counts(2, 1, ClaimTake::Full));
    assert_eq!(ids(&claimed.rows), vec![task("t2")]);
    assert_eq!(steps.returned(), vec![vec![(task("t1"), claim_time("t1"))]]);
}

#[tokio::test]
async fn a_lost_claim_is_neither_returned_nor_dispatched() {
    let steps = ScriptedSteps::new(vec![row("t1", "now_def", SHARED_THREAD)], ClaimTake::Full);

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("now_def", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(claimed.counts, counts(1, 1, ClaimTake::Full));
    assert!(claimed.rows.is_empty());
    // The release found the row not held: it wrote nothing and sent no
    // class wake (the wake is per queue of a released row).
    assert_eq!(steps.returned(), vec![vec![(task("t1"), claim_time("t1"))]]);
}

#[tokio::test]
async fn rows_that_fit_or_are_unknown_are_dispatched() {
    let steps = ScriptedSteps::new(
        vec![
            row("t1", "awaited", SHARED_ASYNC),
            row("t2", "awaited", ISOLATED),
            row("t3", "not_here", SHARED_THREAD),
        ],
        ClaimTake::Full,
    );

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("awaited", SHARED_ASYNC)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(claimed.counts, counts(3, 0, ClaimTake::Full));
    assert!(steps.returned().is_empty());
    assert_eq!(
        steps.returned_unregistered(),
        vec![vec![(task("t3"), claim_time("t3"))]]
    );
    assert_eq!(ids(&claimed.rows), vec![task("t1"), task("t2"), task("t3")]);
}

// ---------------------------------------------------------------------------
// The return of unregistered claims
// ---------------------------------------------------------------------------

/// A row of a task name that this worker does not register, which another
/// live worker can run, goes back to the queue: it is not dispatched, it
/// counts as returned (not dropped), and it asks for no pass at once. The
/// rows around it keep their order.
#[tokio::test]
async fn an_unregistered_row_that_another_worker_can_run_goes_back_and_asks_for_no_repass() {
    let mut steps = ScriptedSteps::new(
        vec![
            row("t1", "here", ISOLATED),
            row("t2", "elsewhere", ISOLATED),
            row("t3", "here", ISOLATED),
        ],
        ClaimTake::Full,
    );
    steps.unregistered = HashMap::from([(task("t2"), UnregisteredReturn::Released)]);

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("here", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(
        steps.returned_unregistered(),
        vec![vec![(task("t2"), claim_time("t2"))]]
    );
    assert_eq!(ids(&claimed.rows), vec![task("t1"), task("t3")]);
    assert_eq!(
        claimed.counts,
        ClaimPassCounts {
            claimed: 3,
            dropped: 0,
            returned_unregistered: 1,
            take: ClaimTake::Full,
        }
    );
    assert!(!claimed
        .counts
        .left_unannounced_work(ClaimBatchLimit::NoCap, 0));
}

/// A row of a task name that no live worker can run stays claimed and is
/// dispatched in its place: the child fails it as before.
#[tokio::test]
async fn an_unregistered_row_that_no_worker_can_run_is_dispatched_in_its_place() {
    let mut steps = ScriptedSteps::new(
        vec![
            row("t1", "nowhere", ISOLATED),
            row("t2", "here", ISOLATED),
            row("t3", "elsewhere", ISOLATED),
            row("t4", "nowhere_either", SHARED_ASYNC),
        ],
        ClaimTake::Full,
    );
    steps.unregistered = HashMap::from([(task("t3"), UnregisteredReturn::Released)]);

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("here", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(
        steps.returned_unregistered(),
        vec![vec![
            (task("t1"), claim_time("t1")),
            (task("t3"), claim_time("t3")),
            (task("t4"), claim_time("t4")),
        ]]
    );
    assert_eq!(ids(&claimed.rows), vec![task("t1"), task("t2"), task("t4")]);
    assert_eq!(claimed.counts.returned_unregistered, 1);
    assert_eq!(claimed.counts.dropped, 0);
}

/// An unregistered row whose claim was lost before the return is neither
/// returned nor dispatched; it counts as dropped.
#[tokio::test]
async fn an_unregistered_row_whose_claim_was_lost_is_not_dispatched() {
    let mut steps = ScriptedSteps::new(
        vec![
            row("t1", "elsewhere", ISOLATED),
            row("t2", "here", ISOLATED),
        ],
        ClaimTake::Full,
    );
    steps.unregistered = HashMap::from([(task("t1"), UnregisteredReturn::NotHeld)]);

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("here", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(ids(&claimed.rows), vec![task("t2")]);
    assert_eq!(claimed.counts, counts(2, 1, ClaimTake::Full));
}

/// A pass whose rows are all registered runs no return statement.
#[tokio::test]
async fn a_pass_of_registered_rows_runs_no_unregistered_return() {
    let steps = ScriptedSteps::new(vec![row("t1", "here", ISOLATED)], ClaimTake::Full);

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("here", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert!(steps.returned_unregistered().is_empty());
    assert_eq!(ids(&claimed.rows), vec![task("t1")]);
}

/// A returned unregistered row is released once with the reason
/// `RegisteredElsewhere`, and counts in the release metric under
/// `registered_elsewhere`; a kept one gets no release.
#[tokio::test]
async fn a_returned_unregistered_row_is_released_once_as_registered_elsewhere() {
    use crate::telemetry::catalog::MetricId;
    use crate::telemetry::registry::SampleValue;

    let mut steps = ScriptedSteps::new(
        vec![
            row("t1", "elsewhere", ISOLATED),
            row("t2", "nowhere", ISOLATED),
        ],
        ClaimTake::Full,
    );
    steps.unregistered = HashMap::from([(task("t1"), UnregisteredReturn::Released)]);
    let mut watched = crate::test_support::telemetry::WatchedTelemetry::new();

    let _claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &RegisteredClasses::default(),
        &watched.telemetry,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(
        claim_events(&watched.events()),
        vec![
            ("claimed".to_owned(), task("t1")),
            ("claimed".to_owned(), task("t2")),
            ("released RegisteredElsewhere".to_owned(), task("t1")),
        ]
    );
    assert_eq!(
        watched.series(MetricId::TaskClaimsReleased),
        vec![(
            vec!["registered_elsewhere".to_owned()],
            SampleValue::Counter(1)
        )]
    );
}

/// The pass gives one answer per task name that the return answered: a
/// name with a returned row runs elsewhere (also when another row of it
/// stayed), a name whose rows all stayed runs nowhere, and a name whose
/// claims were all lost gets no answer.
#[tokio::test]
async fn the_pass_answers_each_returned_task_name_once() {
    let mut steps = ScriptedSteps::new(
        vec![
            row("t1", "elsewhere", ISOLATED),
            row("t2", "elsewhere", SHARED_ASYNC),
            row("t3", "nowhere", ISOLATED),
            row("t4", "nowhere", ISOLATED),
            row("t5", "lost", ISOLATED),
            row("t6", "here", ISOLATED),
        ],
        ClaimTake::Full,
    );
    steps.unregistered = HashMap::from([
        (task("t1"), UnregisteredReturn::Released),
        (task("t5"), UnregisteredReturn::NotHeld),
    ]);

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("here", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    let mut learned = claimed.learned.clone();
    learned.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        learned,
        vec![
            ("elsewhere".to_owned(), NameAnswer::RunsElsewhere),
            ("nowhere".to_owned(), NameAnswer::RunsNowhere),
        ]
    );
}

fn awaiting_since() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 3, 9, 0, 0)
        .single()
        .expect("a valid test instant")
}

/// The answer of a name whose row of queue `q` waits since
/// [`awaiting_since`] + `seconds`.
fn waits_since(seconds: i64) -> NameAnswer {
    NameAnswer::AwaitingCapableWorker(NameWait {
        queue: "q".to_owned(),
        since: awaiting_since() + Duration::seconds(seconds),
    })
}

/// A row that waits for a capable worker is not dispatched, counts as
/// returned, is released once with the reason `AwaitingCapableWorker`
/// (metric label `awaiting_capable_worker`), and its name is learned as
/// awaiting, with the row's queue and mark.
#[tokio::test]
async fn an_awaiting_row_is_returned_released_once_and_learned() {
    use crate::telemetry::catalog::MetricId;
    use crate::telemetry::registry::SampleValue;

    let mut steps = ScriptedSteps::new(
        vec![row("t1", "new_name", ISOLATED), row("t2", "here", ISOLATED)],
        ClaimTake::Full,
    );
    steps.unregistered = HashMap::from([(
        task("t1"),
        UnregisteredReturn::AwaitingCapableWorker {
            since: awaiting_since(),
        },
    )]);
    let mut watched = crate::test_support::telemetry::WatchedTelemetry::new();

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("here", ISOLATED)]),
        &watched.telemetry,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(ids(&claimed.rows), vec![task("t2")]);
    assert_eq!(claimed.counts.returned_unregistered, 1);
    assert_eq!(claimed.counts.dropped, 0);
    assert_eq!(
        claimed.learned,
        vec![("new_name".to_owned(), waits_since(0))]
    );
    assert_eq!(
        claim_events(&watched.events()),
        vec![
            ("claimed".to_owned(), task("t1")),
            ("claimed".to_owned(), task("t2")),
            ("released AwaitingCapableWorker".to_owned(), task("t1")),
        ]
    );
    assert_eq!(
        watched.series(MetricId::TaskClaimsReleased),
        vec![(
            vec!["awaiting_capable_worker".to_owned()],
            SampleValue::Counter(1)
        )]
    );
}

/// The answers of the rows of one name merge: a row that runs elsewhere
/// decides the name, then a row that waits, then a row that runs nowhere;
/// the order of the rows does not change the answer. Two rows that wait
/// merge to the wait with the earlier mark.
#[tokio::test]
async fn the_answers_of_one_name_merge_by_their_rank() {
    let waiting = UnregisteredReturn::AwaitingCapableWorker {
        since: awaiting_since(),
    };
    let waiting_later = UnregisteredReturn::AwaitingCapableWorker {
        since: awaiting_since() + Duration::seconds(5),
    };
    let mut steps = ScriptedSteps::new(
        vec![
            row("t1", "waits_then_elsewhere", ISOLATED),
            row("t2", "waits_then_elsewhere", ISOLATED),
            row("t3", "nowhere_then_waits", ISOLATED),
            row("t4", "nowhere_then_waits", ISOLATED),
            row("t5", "waits_then_nowhere", ISOLATED),
            row("t6", "waits_then_nowhere", ISOLATED),
            row("t7", "waits_later_then_earlier", ISOLATED),
            row("t8", "waits_later_then_earlier", ISOLATED),
        ],
        ClaimTake::Full,
    );
    steps.unregistered = HashMap::from([
        (task("t1"), waiting),
        (task("t2"), UnregisteredReturn::Released),
        (task("t3"), UnregisteredReturn::NoCapableWorker),
        (task("t4"), waiting),
        (task("t5"), waiting),
        (task("t6"), UnregisteredReturn::NoCapableWorker),
        (task("t7"), waiting_later),
        (task("t8"), waiting),
    ]);

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &RegisteredClasses::default(),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    let mut learned = claimed.learned.clone();
    learned.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        learned,
        vec![
            ("nowhere_then_waits".to_owned(), waits_since(0)),
            ("waits_later_then_earlier".to_owned(), waits_since(0)),
            ("waits_then_elsewhere".to_owned(), NameAnswer::RunsElsewhere),
            ("waits_then_nowhere".to_owned(), waits_since(0)),
        ]
    );
    assert_eq!(ids(&claimed.rows), vec![task("t3"), task("t6")]);
    assert_eq!(claimed.counts.returned_unregistered, 6);
}

/// The merge of two answers is the answer of higher rank, in both orders;
/// two waits merge to the one with the earlier mark.
#[test]
fn the_merge_of_two_answers_takes_the_higher_rank() {
    use crate::worker::claim_pass::NameAnswer::{RunsElsewhere, RunsNowhere};
    let cases = [
        (RunsElsewhere, RunsElsewhere, RunsElsewhere),
        (RunsElsewhere, waits_since(0), RunsElsewhere),
        (RunsElsewhere, RunsNowhere, RunsElsewhere),
        (waits_since(0), waits_since(0), waits_since(0)),
        (waits_since(5), waits_since(0), waits_since(0)),
        (waits_since(0), RunsNowhere, waits_since(0)),
        (RunsNowhere, RunsNowhere, RunsNowhere),
    ];
    for (left, right, merged) in cases {
        assert_eq!(
            left.clone().merged(right.clone()),
            merged,
            "{left:?} with {right:?}"
        );
        assert_eq!(
            right.clone().merged(left.clone()),
            merged,
            "{right:?} with {left:?}"
        );
    }
}

/// A pass of registered rows only learns nothing.
#[tokio::test]
async fn a_pass_of_registered_rows_learns_no_name() {
    let steps = ScriptedSteps::new(vec![row("t1", "here", ISOLATED)], ClaimTake::Full);

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("here", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert!(claimed.learned.is_empty());
}

/// A capped pass counts only the rows that it kept: when every claimed row
/// went back as unregistered it asks for no pass at once; when one row
/// stayed it asks for one, as a capped pass that took rows does.
#[test]
fn a_capped_pass_whose_rows_all_went_back_asks_for_no_repass() {
    let all_returned = ClaimPassCounts {
        claimed: 2,
        dropped: 0,
        returned_unregistered: 2,
        take: ClaimTake::Full,
    };
    let one_kept = ClaimPassCounts {
        claimed: 3,
        ..all_returned
    };

    assert!(!all_returned.left_unannounced_work(ClaimBatchLimit::CapsThePass, 0));
    assert!(one_kept.left_unannounced_work(ClaimBatchLimit::CapsThePass, 0));
}

/// The same rule on a scripted capped pass: two rows of a name that another
/// worker runs, both returned, and no pass at once.
#[tokio::test]
async fn a_capped_scripted_pass_of_returned_rows_asks_for_no_repass() {
    let mut steps = ScriptedSteps::new(
        vec![
            row("t1", "elsewhere", ISOLATED),
            row("t2", "elsewhere", ISOLATED),
        ],
        ClaimTake::Full,
    );
    steps.unregistered = HashMap::from([
        (task("t1"), UnregisteredReturn::Released),
        (task("t2"), UnregisteredReturn::Released),
    ]);

    let claimed = claim_for_dispatch(
        &steps,
        &ClaimPassRequest {
            max_claim_batch: 2,
            ..request(one_isolated_child())
        },
        &registered(&[("here", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert!(claimed.rows.is_empty());
    assert_eq!(claimed.counts.returned_unregistered, 2);
    assert!(!claimed
        .counts
        .left_unannounced_work(ClaimBatchLimit::CapsThePass, 0));
}

/// Steps whose return of unregistered claims fails.
struct FailingReturn {
    steps: ScriptedSteps,
}

impl ClaimPassSteps for FailingReturn {
    async fn claim(&self, request: &ClaimPassRequest) -> Result<ClaimPass, BrokerError> {
        self.steps.claim(request).await
    }

    async fn non_runnable_workflow_tasks(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<Uuid>, BrokerError> {
        self.steps.non_runnable_workflow_tasks(claims).await
    }

    async fn return_as_isolated(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<(Uuid, ReleaseOutcome)>, BrokerError> {
        self.steps.return_as_isolated(claims).await
    }

    async fn return_unregistered(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<(Uuid, UnregisteredReturn)>, BrokerError> {
        let _recorded = self.steps.return_unregistered(claims).await;
        Err(BrokerError::ClaimContract(
            "a scripted failure of the return".to_owned(),
        ))
    }
}

/// A failed return of unregistered claims does not strand the registered
/// rows of the pass: they are for dispatch in claim order; the unregistered
/// claims are not dispatched, count as dropped, and the pass learns no
/// name. The pass ends `ReturnFailed` with the error.
#[tokio::test]
async fn a_failed_unregistered_return_still_dispatches_the_registered_rows() {
    let steps = FailingReturn {
        steps: ScriptedSteps::new(
            vec![
                row("t1", "here", ISOLATED),
                row("t2", "elsewhere", ISOLATED),
                row("t3", "here", ISOLATED),
            ],
            ClaimTake::Full,
        ),
    };

    let end = super::claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("here", ISOLATED)]),
        &WorkerTelemetry::Off,
        &CancellationToken::new(),
        &NoProbe,
    )
    .await
    .expect("a failed return is not an error of the pass");

    match end {
        ClaimPassEnd::ReturnFailed { dispatch, error } => {
            assert_eq!(ids(&dispatch.rows), vec![task("t1"), task("t3")]);
            assert_eq!(dispatch.counts, counts(3, 1, ClaimTake::Full));
            assert!(dispatch.learned.is_empty());
            assert!(matches!(error, BrokerError::ClaimContract(_)), "{error:?}");
        }
        other => panic!("the pass did not end ReturnFailed: {other:?}"),
    }
    assert_eq!(
        steps.steps.returned_unregistered(),
        vec![vec![(task("t2"), claim_time("t2"))]]
    );
}

// ---------------------------------------------------------------------------
// The claim and release points
// ---------------------------------------------------------------------------

/// The type of each claim event and its task, in order.
fn claim_events(events: &[crate::events::AnyEvent]) -> Vec<(String, Uuid)> {
    use crate::events::AnyEvent;
    events
        .iter()
        .map(|event| match event {
            AnyEvent::TaskClaimed(claimed) => ("claimed".to_owned(), claimed.task_id),
            AnyEvent::ClaimReleased(released) => {
                (format!("released {:?}", released.reason), released.task_id)
            }
            other => panic!("the claim pass emits no {other:?}"),
        })
        .collect()
}

/// The count of each series of a histogram, by its label texts.
fn histogram_counts(
    series: Vec<(Vec<String>, crate::telemetry::registry::SampleValue)>,
) -> Vec<(Vec<String>, u64)> {
    use crate::telemetry::registry::SampleValue;
    series
        .into_iter()
        .map(|(labels, value)| match value {
            SampleValue::Histogram { buckets, .. } => (labels, buckets.iter().sum()),
            other => panic!("a histogram series holds no {other:?}"),
        })
        .collect()
}

/// Each row that the claim statement returned is claimed once, in claim
/// order; then each row that the pass returned to the queue is released
/// once with its reason. A row whose claim was lost before its return is
/// claimed and not released.
#[tokio::test]
async fn each_claimed_row_is_claimed_once_and_each_returned_row_released_once() {
    use crate::telemetry::catalog::MetricId;
    use crate::telemetry::registry::SampleValue;

    let mut steps = ScriptedSteps::new(
        vec![
            row("t1", "now_def", SHARED_ASYNC),
            row("t2", "iso", ISOLATED),
            workflow_row("t3"),
            row("t4", "now_def", SHARED_THREAD),
        ],
        ClaimTake::Full,
    );
    steps.non_runnable = vec![task("t3")];
    steps.released = vec![task("t1")];
    let mut watched = crate::test_support::telemetry::WatchedTelemetry::new();

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("now_def", ISOLATED), ("iso", ISOLATED)]),
        &watched.telemetry,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(ids(&claimed.rows), vec![task("t2")]);
    let events = watched.events();
    assert_eq!(
        claim_events(&events),
        vec![
            ("claimed".to_owned(), task("t1")),
            ("claimed".to_owned(), task("t2")),
            ("claimed".to_owned(), task("t3")),
            ("claimed".to_owned(), task("t4")),
            ("released WorkflowNotRunnable".to_owned(), task("t3")),
            ("released ReturnedAsIsolated".to_owned(), task("t1")),
        ]
    );
    match &events[1] {
        crate::events::AnyEvent::TaskClaimed(claimed) => {
            assert_eq!(claimed.attempt.get(), 1);
            assert_eq!(claimed.priority.get(), 100);
            assert_eq!(claimed.queue_wait, std::time::Duration::ZERO);
            assert_eq!(claimed.execution, ISOLATED);
            assert_eq!(claimed.task_name.as_str(), "iso");
        }
        other => panic!("the second event claims t2, not {other:?}"),
    }
    assert_eq!(
        watched.series(MetricId::TaskClaimsReleased),
        vec![
            (
                vec!["returned_as_isolated".to_owned()],
                SampleValue::Counter(1)
            ),
            (
                vec!["workflow_not_runnable".to_owned()],
                SampleValue::Counter(1)
            ),
        ]
    );
    assert_eq!(
        histogram_counts(watched.series(MetricId::TaskQueueDuration)),
        vec![
            (vec!["(unknown)".to_owned(), "ISOLATED".to_owned()], 2),
            (vec!["(unknown)".to_owned(), "SHARED_ASYNC".to_owned()], 1),
            (vec!["(unknown)".to_owned(), "SHARED_THREAD".to_owned()], 1),
        ]
    );
}

/// With telemetry off, a claim pass with claims and releases records no
/// metric and queues no event.
#[tokio::test]
async fn with_telemetry_off_a_claim_pass_emits_nothing() {
    use crate::telemetry::catalog::MetricId;

    let mut steps = ScriptedSteps::new(
        vec![row("t1", "now_def", SHARED_ASYNC), workflow_row("t3")],
        ClaimTake::Full,
    );
    steps.non_runnable = vec![task("t3")];
    steps.released = vec![task("t1")];
    let mut watched = crate::test_support::telemetry::WatchedTelemetry::new();

    let _claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("now_def", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert!(watched.events().is_empty());
    assert!(watched.series(MetricId::TaskClaimsReleased).is_empty());
    assert!(watched.series(MetricId::TaskQueueDuration).is_empty());
}

// ---------------------------------------------------------------------------
// TestClaimPass
// ---------------------------------------------------------------------------

#[test]
fn it_states_when_work_can_remain_unannounced() {
    use ClaimBatchLimit::{CapsThePass, NoCap};
    for (pass, limit, expected) in [
        (counts(0, 0, ClaimTake::Full), NoCap, false),
        (counts(0, 0, ClaimTake::Full), CapsThePass, false),
        (counts(3, 0, ClaimTake::Full), NoCap, false),
        (counts(3, 0, ClaimTake::Full), CapsThePass, true),
        (counts(3, 1, ClaimTake::Full), NoCap, true),
        (counts(3, 3, ClaimTake::Full), NoCap, true),
        (counts(3, 3, ClaimTake::Full), CapsThePass, true),
        (counts(0, 0, short_by(2)), NoCap, true),
        (counts(1, 0, short_by(1)), NoCap, true),
    ] {
        assert_eq!(
            pass.left_unannounced_work(limit, 0),
            expected,
            "{pass:?} {limit:?}"
        );
    }
}

#[test]
fn a_short_take_asks_for_a_bounded_run_of_passes() {
    let pass = counts(0, 0, short_by(1));
    for (short_passes_before, expected) in [
        (0, true),
        (SHORT_PASS_REPASS_LIMIT - 1, true),
        (SHORT_PASS_REPASS_LIMIT, false),
    ] {
        assert_eq!(
            pass.left_unannounced_work(ClaimBatchLimit::NoCap, short_passes_before),
            expected,
            "{short_passes_before}"
        );
    }
}

#[test]
fn short_passes_count_the_run_that_ends_with_this_pass() {
    assert_eq!(counts(0, 0, short_by(1)).short_passes_after(2), 3);
    assert_eq!(counts(2, 0, ClaimTake::Full).short_passes_after(2), 0);
}

#[tokio::test]
async fn the_pass_counts_what_it_claimed_and_dropped() {
    for (kept, dropped) in [(3, 0), (1, 2), (0, 3)] {
        let rows = vec![workflow_row("t1"), workflow_row("t2"), workflow_row("t3")];
        let mut steps = ScriptedSteps::new(rows.clone(), ClaimTake::Full);
        steps.non_runnable = ids(&rows[kept..]);

        let claimed = claim_for_dispatch(
            &steps,
            &request(one_isolated_child()),
            &RegisteredClasses::default(),
            &WorkerTelemetry::Off,
        )
        .await
        .expect("the scripted pass");

        assert_eq!(
            claimed.counts,
            counts(3, dropped, ClaimTake::Full),
            "{kept} kept"
        );
        assert_eq!(ids(&claimed.rows), ids(&rows[..kept]), "{kept} kept");
        assert_eq!(steps.filtered(), vec![ids(&rows)]);
    }
}

#[tokio::test]
async fn a_short_take_is_reported_with_the_rows_it_took() {
    let steps = ScriptedSteps::new(vec![row("t1", "plain", ISOLATED)], short_by(2));

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &RegisteredClasses::default(),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(claimed.counts, counts(1, 0, short_by(2)));
    assert_eq!(ids(&claimed.rows), vec![task("t1")]);
}

#[tokio::test]
async fn a_pass_that_took_nothing_still_reports_its_short_take() {
    let steps = ScriptedSteps::new(Vec::new(), short_by(2));

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &RegisteredClasses::default(),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(claimed.counts, counts(0, 0, short_by(2)));
}

#[tokio::test]
async fn an_empty_pass_reports_nothing() {
    let steps = ScriptedSteps::new(Vec::new(), ClaimTake::Full);

    let claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &RegisteredClasses::default(),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(claimed.counts, counts(0, 0, ClaimTake::Full));
    assert!(claimed.rows.is_empty());
    assert!(steps.filtered().is_empty());
    assert!(steps.returned().is_empty());
}

/// A pass of plain tasks runs no workflow filter statement.
#[tokio::test]
async fn a_pass_with_no_workflow_task_runs_no_workflow_filter() {
    let steps = ScriptedSteps::new(vec![row("t1", "plain", ISOLATED)], ClaimTake::Full);

    let _claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &RegisteredClasses::default(),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert!(steps.filtered().is_empty());
}

/// Steps that ask the stop while the claim statement runs, as a SIGTERM
/// during the claim does.
struct StopDuringClaim {
    steps: ScriptedSteps,
    stop: CancellationToken,
}

impl ClaimPassSteps for StopDuringClaim {
    async fn claim(&self, request: &ClaimPassRequest) -> Result<ClaimPass, BrokerError> {
        self.stop.cancel();
        self.steps.claim(request).await
    }

    async fn non_runnable_workflow_tasks(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<Uuid>, BrokerError> {
        self.steps.non_runnable_workflow_tasks(claims).await
    }

    async fn return_as_isolated(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<(Uuid, ReleaseOutcome)>, BrokerError> {
        self.steps.return_as_isolated(claims).await
    }

    async fn return_unregistered(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<(Uuid, UnregisteredReturn)>, BrokerError> {
        self.steps.return_unregistered(claims).await
    }
}

/// A stop asked during the claim statement cuts the pass after it: the
/// workflow filter and the class return do not run, and no row is given to
/// dispatch, though the pass took a workflow task and a row of another
/// class.
#[tokio::test]
async fn a_stop_during_the_claim_skips_the_later_steps_of_the_pass() {
    let steps = StopDuringClaim {
        steps: ScriptedSteps::new(
            vec![workflow_row("t1"), row("t2", "now_def", SHARED_ASYNC)],
            ClaimTake::Full,
        ),
        stop: CancellationToken::new(),
    };

    let end = super::claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("node_task", ISOLATED), ("now_def", ISOLATED)]),
        &WorkerTelemetry::Off,
        &steps.stop,
        &NoProbe,
    )
    .await
    .expect("the scripted pass");

    assert!(
        matches!(end, ClaimPassEnd::CutAtStop { claimed: 2 }),
        "{end:?}"
    );
    assert!(steps.steps.filtered().is_empty());
    assert!(steps.steps.returned().is_empty());
}

/// The same pass with no stop runs both later steps.
#[tokio::test]
async fn a_pass_with_no_stop_runs_the_workflow_filter_and_the_class_return() {
    let steps = ScriptedSteps::new(
        vec![workflow_row("t1"), row("t2", "now_def", SHARED_ASYNC)],
        ClaimTake::Full,
    );

    let _claimed = claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("node_task", ISOLATED), ("now_def", ISOLATED)]),
        &WorkerTelemetry::Off,
    )
    .await
    .expect("the scripted pass");

    assert_eq!(steps.filtered().len(), 1);
    assert_eq!(steps.returned().len(), 1);
}

// ---------------------------------------------------------------------------
// The /livez turn of the claim loop
// ---------------------------------------------------------------------------

/// A step turn that no probe reads.
struct NoProbe;

impl StepTurn for NoProbe {
    fn step_starts(&self) {}
}

/// The events of one pass in order: `turn`, or the name of a database step.
type PassLog = Mutex<Vec<&'static str>>;

fn log_event(log: &PassLog, event: &'static str) {
    log.lock().expect("log lock").push(event);
}

/// A step turn that writes `turn` into the log of the pass.
struct LoggedTurn<'a> {
    log: &'a PassLog,
}

impl StepTurn for LoggedTurn<'_> {
    fn step_starts(&self) {
        log_event(self.log, "turn");
    }
}

/// Scripted steps that write the name of each step into the log of the
/// pass when it runs.
struct LoggedSteps<'a> {
    steps: ScriptedSteps,
    log: &'a PassLog,
}

impl ClaimPassSteps for LoggedSteps<'_> {
    async fn claim(&self, request: &ClaimPassRequest) -> Result<ClaimPass, BrokerError> {
        log_event(self.log, "claim");
        self.steps.claim(request).await
    }

    async fn non_runnable_workflow_tasks(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<Uuid>, BrokerError> {
        log_event(self.log, "workflow filter");
        self.steps.non_runnable_workflow_tasks(claims).await
    }

    async fn return_as_isolated(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<(Uuid, ReleaseOutcome)>, BrokerError> {
        log_event(self.log, "class return");
        self.steps.return_as_isolated(claims).await
    }

    async fn return_unregistered(
        &self,
        claims: &[(Uuid, DateTime<Utc>)],
    ) -> Result<Vec<(Uuid, UnregisteredReturn)>, BrokerError> {
        log_event(self.log, "unregistered return");
        self.steps.return_unregistered(claims).await
    }
}

/// The events of a pass over `rows`, with `node_task` and `now_def`
/// registered as isolated functions.
async fn pass_log(rows: Vec<ClaimedRow>) -> Vec<&'static str> {
    let log = PassLog::default();
    let steps = LoggedSteps {
        steps: ScriptedSteps::new(rows, ClaimTake::Full),
        log: &log,
    };
    let end = super::claim_for_dispatch(
        &steps,
        &request(one_isolated_child()),
        &registered(&[("node_task", ISOLATED), ("now_def", ISOLATED)]),
        &WorkerTelemetry::Off,
        &CancellationToken::new(),
        &LoggedTurn { log: &log },
    )
    .await
    .expect("the scripted pass");
    assert!(matches!(end, ClaimPassEnd::Ran(_)), "{end:?}");
    drop(steps);
    log.into_inner().expect("log lock")
}

/// Each database step of a pass moves the `/livez` turn just before it
/// runs: the claim, the workflow filter, the return of the rows of another
/// class and the return of unregistered claims. So no step runs on the
/// deadline that the loop or an earlier step set.
#[tokio::test]
async fn each_database_step_of_a_pass_moves_the_turn_first() {
    let events = pass_log(vec![
        workflow_row("t1"),
        row("t2", "now_def", SHARED_ASYNC),
        row("t3", "elsewhere", ISOLATED),
    ])
    .await;

    assert_eq!(
        events,
        vec![
            "turn",
            "claim",
            "turn",
            "workflow filter",
            "turn",
            "class return",
            "turn",
            "unregistered return",
        ]
    );
}

/// A pass whose rows need no statement after the claim moves the turn once,
/// before the claim.
#[tokio::test]
async fn a_pass_with_no_statement_after_the_claim_moves_the_turn_once() {
    let events = pass_log(vec![row("t1", "now_def", ISOLATED)]).await;

    assert_eq!(events, vec!["turn", "claim"]);
}

/// The `/livez` answer that the claim loop of a worker endpoint gives during
/// a claim pass.
#[cfg(feature = "metrics-endpoint")]
mod livez {
    use std::num::NonZeroUsize;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::core::config::recovery::RecoveryConfig;
    use crate::telemetry::listen::ListenAddress;
    use crate::test_support::telemetry::worker_registry;
    use crate::worker::executor::slots::{ChildLayout, PoolBoard};
    use crate::worker::liveness::LockHoldView;
    use crate::worker::metrics_endpoint::{ListenEndpoint, WorkerEndpoint};
    use crate::worker::probes::{LiveAnswer, ServingFacts, WorkerProbes, LIVEZ_TURN_ALLOWANCE};
    use crate::worker::stop_bounds::ClaimPassBound;

    /// Steps whose claim reads the `/livez` answer of `probes` at its own
    /// start plus each time of `reads`, and takes no row.
    struct ProbedClaim<'a> {
        probes: &'a WorkerProbes,
        reads: [Duration; 2],
        answers: Mutex<Vec<LiveAnswer>>,
    }

    impl ClaimPassSteps for ProbedClaim<'_> {
        async fn claim(&self, _request: &ClaimPassRequest) -> Result<ClaimPass, BrokerError> {
            let started = Instant::now();
            let answers = self
                .reads
                .iter()
                .map(|after| self.probes.live_at(started + *after))
                .collect();
            *self.answers.lock().expect("answers lock") = answers;
            Ok(ClaimPass {
                claimed: Vec::new(),
                take: ClaimTake::Full,
            })
        }

        async fn non_runnable_workflow_tasks(
            &self,
            _claims: &[(Uuid, DateTime<Utc>)],
        ) -> Result<Vec<Uuid>, BrokerError> {
            Ok(Vec::new())
        }

        async fn return_as_isolated(
            &self,
            _claims: &[(Uuid, DateTime<Utc>)],
        ) -> Result<Vec<(Uuid, ReleaseOutcome)>, BrokerError> {
            Ok(Vec::new())
        }

        async fn return_unregistered(
            &self,
            _claims: &[(Uuid, DateTime<Utc>)],
        ) -> Result<Vec<(Uuid, UnregisteredReturn)>, BrokerError> {
            Ok(Vec::new())
        }
    }

    /// A worker at the default runner heartbeat interval: one statement of a
    /// pass ends by its 30 s deadline plus the 10 s cancel grace, longer than
    /// the probe allowance alone. A claim that runs to that bound on a slow
    /// database keeps `/livez` live, because the pass moved the turn before
    /// it; a claim that has not ended by its bound plus the allowance turns
    /// `/livez` late, so a stuck loop still fails the probe.
    #[tokio::test]
    async fn a_step_that_runs_to_its_bound_keeps_livez_live_and_a_stuck_step_turns_it_late() {
        let address = ListenAddress::parse("127.0.0.1:9464").expect("a valid address");
        let listen = Arc::new(ListenEndpoint::new(address, worker_registry()));
        listen.probes().claiming(ServingFacts {
            board: Arc::new(PoolBoard::new(ChildLayout {
                isolated: 1,
                shared_async: 0,
                shared_thread: 0,
            })),
            lock: LockHoldView::held_for_test(),
        });
        let endpoint = WorkerEndpoint::Listen(Arc::clone(&listen));
        let step_bound = ClaimPassBound::of_worker(
            NonZeroUsize::MIN,
            Duration::from_millis(RecoveryConfig::default().runner_heartbeat_interval_ms),
        );
        assert!(step_bound.get() > LIVEZ_TURN_ALLOWANCE, "{step_bound:?}");
        let stuck = step_bound
            .get()
            .saturating_add(LIVEZ_TURN_ALLOWANCE)
            .saturating_add(Duration::from_secs(1));
        let steps = ProbedClaim {
            probes: listen.probes(),
            reads: [step_bound.get(), stuck],
            answers: Mutex::new(Vec::new()),
        };
        // The turn that the claim loop sets before the pass.
        endpoint.claim_turn_within(Duration::ZERO);

        let end = crate::worker::claim_pass::claim_for_dispatch(
            &steps,
            &request(one_isolated_child()),
            &RegisteredClasses::default(),
            &WorkerTelemetry::Off,
            &CancellationToken::new(),
            &EndpointStepTurn::new(&endpoint, step_bound),
        )
        .await
        .expect("the scripted pass");

        assert!(matches!(end, ClaimPassEnd::Ran(_)), "{end:?}");
        let answers = steps.answers.lock().expect("answers lock").clone();
        assert_eq!(answers.len(), 2, "{answers:?}");
        assert_eq!(answers[0], LiveAnswer::ClaimLoopTurning);
        assert!(
            matches!(answers[1], LiveAnswer::ClaimLoopLate { .. }),
            "{:?}",
            answers[1]
        );
    }
}
