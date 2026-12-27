//! Scenario LIM-03: Once keys on a task, a graph and a durable function: replay, conflict, the end inside and after
//! the keep window, forever, concurrent callers and run_for_key.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    Client, DefinitionRef, KeyedRun, KeyedSendOutcome, KeyedStartOutcome, Once, RunEndKind,
    RunForKeyAnswer, RunRef, RunSummary, TaskRunFacts, TaskRunId, TaskRunState, WorkflowRunEvent,
    WorkflowRunFacts, WorkflowRunState,
};
use perennial_core::text_forms::{TaskRunIdText, WorkflowRunIdText};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::invariants::{self, StepAddress, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix_helpers::wait_step_run_id;
use perennial_e2e::mod_helpers::{check_fresh_completed, fresh_producer};
use perennial_e2e::obs_ver_helpers::check_fresh_app_reads;
use perennial_e2e::programs::checkout::{
    self as program, ChargeRef, Charged, CheckoutRef, FulfilRef, OrderIn, effect_key, hold_gate,
};
use perennial_e2e::sch_helpers::{database_time, pass_database_time};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const KEEP: Duration = Duration::from_secs(12);
const CONCURRENT_CALLERS: usize = 10;

enum Answer<R> {
    Made { run: R, already: bool },
    Conflict { run: R },
}

trait EndedCompleted {
    fn ended_completed(&self) -> bool;
    /// When the run was made (database time).
    fn created_at(&self) -> DateTime<Utc>;
}

impl EndedCompleted for TaskRunFacts {
    fn created_at(&self) -> DateTime<Utc> {
        self.sent_at
    }

    fn ended_completed(&self) -> bool {
        match &self.state {
            TaskRunState::Ended(ended) => ended.end == RunEndKind::Completed,
            TaskRunState::Open(_) => false,
        }
    }
}

impl EndedCompleted for WorkflowRunFacts {
    fn created_at(&self) -> DateTime<Utc> {
        self.started_at
    }

    fn ended_completed(&self) -> bool {
        match &self.state {
            WorkflowRunState::Ended(ended) => ended.end == RunEndKind::Completed,
            other => {
                let _ = other;
                false
            }
        }
    }
}

fn made<R>(answer: Answer<R>) -> (R, bool) {
    match answer {
        Answer::Made { run, already } => (run, already),
        Answer::Conflict { .. } => panic!("a keyed call gave a conflict"),
    }
}

fn conflict<R>(answer: Answer<R>) -> R {
    match answer {
        Answer::Conflict { run } => run,
        Answer::Made { .. } => panic!("a keyed call gave a run, expected a conflict"),
    }
}

async fn check_run_end<R: RunRef>(app: &Client, run: &R, subject: &str)
where
    R::Facts: EndedCompleted,
{
    let state = app.state(run).await.expect("the state read");
    // guarantee: S4
    assert!(
        state.ended_completed(),
        "{subject}: the run did not end COMPLETED"
    );
}

async fn check_run_for_key_ended<R: RunRef>(
    app: &Client,
    definition: DefinitionRef<R>,
    key: &str,
    run: &R,
    subject: &str,
) {
    let found = app.run_for_key(definition, key).await.expect("run_for_key");
    match found {
        RunForKeyAnswer::Found(KeyedRun::Ended(ended)) => {
            // guarantee: S5
            assert_eq!(ended.end, RunEndKind::Completed, "{subject}: end");
            // guarantee: S6
            assert_eq!(
                ended.run.id().to_string(),
                run.id().to_string(),
                "{subject}: run"
            );
        }
        RunForKeyAnswer::Found(KeyedRun::Open(_)) | RunForKeyAnswer::NoRunForKey => {
            panic!("{subject}: not Found KeyedRunEnded")
        }
    }
}

async fn check_run_for_key_run<R: RunRef>(
    app: &Client,
    definition: DefinitionRef<R>,
    key: &str,
    run: &R,
    subject: &str,
) {
    let found = app.run_for_key(definition, key).await.expect("run_for_key");
    match found {
        RunForKeyAnswer::Found(keyed) => {
            // guarantee: R03p
            assert_eq!(
                keyed.run().id().to_string(),
                run.id().to_string(),
                "{subject}: the newest run of the key"
            );
        }
        RunForKeyAnswer::NoRunForKey => panic!("{subject}: NoRunForKey"),
    }
}

fn run_uuid(run_id: &str) -> uuid::Uuid {
    match TaskRunIdText::parse(run_id) {
        Ok(parsed) => parsed.0,
        Err(_) => {
            WorkflowRunIdText::parse(run_id)
                .unwrap_or_else(|cause| panic!("run id text {run_id:?}: {cause}"))
                .0
        }
    }
}

/// The database time at which the key of `run_id` stops to name it.
async fn keep_end(url: &str, run_id: &str) -> DateTime<Utc> {
    let connection = ledger::connect(url).await.expect("a test connection");
    let row = connection
        .query_one(
            "SELECT expires_at FROM perennial.perennial_idempotency_keys \
             WHERE subject_id = $1",
            &[&run_uuid(run_id)],
        )
        .await
        .expect("the key row");
    row.get(0)
}

async fn exercise<R>(
    app: &Client,
    url: &str,
    effect: &str,
    name: &str,
    definition: DefinitionRef<R>,
    call: impl AsyncFn(OrderIn, Once) -> Answer<R>,
    mut task_runs: impl AsyncFnMut(&R) -> Vec<TaskRunId>,
) -> (BTreeSet<String>, Vec<(String, R)>)
where
    R: RunRef + Clone + Debug,
    R::Facts: EndedCompleted,
{
    let timed = |suffix: &str| Once::keep(format!("{name}-{suffix}"), KEEP);
    let order = |suffix: &str| OrderIn {
        r#ref: format!("{name}-{suffix}"),
        hold: false,
    };
    let held = || OrderIn {
        r#ref: format!("{name}-main"),
        hold: true,
    };
    let mut runs: Vec<(String, R)> = Vec::new();

    // A key that was never used names no run.
    let unused = app
        .run_for_key(definition, &format!("{name}-never-used"))
        .await
        .expect("run_for_key");
    // guarantee: R05p
    assert!(
        matches!(unused, RunForKeyAnswer::NoRunForKey),
        "{name}: a key that was never used names a run"
    );

    // key_where replay and conflict: the same request gives the first run; another input names the first run.
    let (first, already) = made(call(held(), timed("main")).await);
    // guarantee: R05p
    assert!(!already, "the first main call was already sent");
    let at_gate = async || {
        let starts = ledger::body_starts(url, Some(effect))
            .await
            .expect("body starts");
        starts
            .iter()
            .any(|start| start.key.starts_with(&format!("{name}-main:")))
            .then_some(())
    };
    wait_until(
        at_gate,
        STEP_BOUND,
        &format!("{name}: the first main run at its gate"),
    )
    .await;
    // While the run is open, its key names it as open.
    match app
        .run_for_key(definition, &format!("{name}-main"))
        .await
        .expect("run_for_key")
    {
        RunForKeyAnswer::Found(KeyedRun::Open(open)) => {
            // guarantee: R05p
            assert_eq!(open.run.id().to_string(), first.id().to_string());
        }
        RunForKeyAnswer::Found(KeyedRun::Ended(_)) | RunForKeyAnswer::NoRunForKey => {
            panic!("{name}: run_for_key did not name the open run")
        }
    }
    let (again, already) = made(call(held(), timed("main")).await);
    // guarantee: P8-9
    assert!(already, "the replay was not already sent");
    // guarantee: S8
    assert_eq!(again.id().to_string(), first.id().to_string());
    let conflicting = conflict(call(order("other"), timed("main")).await);
    // guarantee: S20
    assert_eq!(conflicting.id().to_string(), first.id().to_string());
    ledger::open_gate(url, &hold_gate(&format!("{name}-main")))
        .await
        .expect("open the gate");
    runs.push(("main".to_owned(), first.clone()));

    // key_where concurrent: ten callers of one key make one run.
    let (a1, a2, a3, a4, a5, a6, a7, a8, a9, a10) = tokio::join!(
        call(order("conc"), timed("conc")),
        call(order("conc"), timed("conc")),
        call(order("conc"), timed("conc")),
        call(order("conc"), timed("conc")),
        call(order("conc"), timed("conc")),
        call(order("conc"), timed("conc")),
        call(order("conc"), timed("conc")),
        call(order("conc"), timed("conc")),
        call(order("conc"), timed("conc")),
        call(order("conc"), timed("conc")),
    );
    let answers = [a1, a2, a3, a4, a5, a6, a7, a8, a9, a10];
    // guarantee: S22
    assert_eq!(answers.len(), CONCURRENT_CALLERS);
    let mut concurrent_runs: Vec<R> = Vec::new();
    let mut newly = 0usize;
    for answer in answers {
        let (run, already) = made(answer);
        if !already {
            newly += 1;
        }
        concurrent_runs.push(run);
    }
    // guarantee: H8
    assert_eq!(newly, 1, "the concurrent callers made {newly} new runs");
    let first_concurrent = concurrent_runs[0].clone();
    for run in &concurrent_runs {
        // guarantee: R04p
        assert_eq!(
            run.id().to_string(),
            first_concurrent.id().to_string(),
            "the concurrent callers named two runs"
        );
    }
    runs.push(("conc".to_owned(), first_concurrent.clone()));

    // key_where forever: after the end, the key still names the first run.
    let (forever, already) =
        made(call(order("forever"), Once::forever(format!("{name}-forever"))).await);
    // guarantee: R06p
    assert!(!already);
    runs.push(("forever".to_owned(), forever.clone()));
    assert!(
        matches!(
            app.wait(&forever, STEP_BOUND).await,
            Ok(perennial::WaitAnswer::Completed(_))
        ),
        "{name}: the forever run did not complete"
    );
    let (after, already) =
        made(call(order("forever"), Once::forever(format!("{name}-forever"))).await);
    assert!(already, "the forever replay made a new run");
    assert_eq!(after.id().to_string(), forever.id().to_string());
    check_run_for_key_ended(
        app,
        definition,
        &format!("{name}-forever"),
        &forever,
        &format!("{name} forever"),
    )
    .await;

    // key_where after_end: inside the keep window the key names the ended run; after it, a new run.
    assert!(
        matches!(
            app.wait(&first, STEP_BOUND).await,
            Ok(perennial::WaitAnswer::Completed(_))
        ),
        "{name}: the main run did not complete"
    );
    // The key holds for the whole keep window: a replay 2 s before its end gives the first run, and the first new run
    // is made at the end or later.
    let end = keep_end(url, &first.id().to_string()).await;
    let remaining = end - chrono::Duration::seconds(2) - database_time(app).await;
    if remaining > chrono::Duration::zero() {
        let _now =
            pass_database_time(app, remaining, &format!("{name}: inside the last 2 s")).await;
    }
    let (inside, already) = made(call(held(), timed("main")).await);
    // guarantee: P8-9
    assert!(already, "the call inside the keep window made a new run");
    assert_eq!(inside.id().to_string(), first.id().to_string());
    check_run_for_key_ended(
        app,
        definition,
        &format!("{name}-main"),
        &first,
        &format!("{name} main"),
    )
    .await;

    let read = async || match call(held(), timed("main")).await {
        Answer::Made {
            run,
            already: false,
        } => Some(run),
        Answer::Made {
            run: _,
            already: true,
        } => None,
        Answer::Conflict { .. } => panic!("{name}: a call after the keep window conflicted"),
    };
    let second = wait_until(
        read,
        KEEP + STEP_BOUND,
        &format!("{name}: a new run after the keep window"),
    )
    .await;
    assert_ne!(second.id().to_string(), first.id().to_string());
    let state = app.state(&second).await.expect("the second run state");
    // guarantee: P8-9
    assert!(
        state.created_at() >= end,
        "{name}: the second run was made at {}, before the keep end {end}",
        state.created_at()
    );
    runs.push(("main".to_owned(), second.clone()));
    check_run_for_key_run(
        app,
        definition,
        &format!("{name}-main"),
        &second,
        &format!("{name} newest"),
    )
    .await;
    for run in [&first_concurrent, &second] {
        assert!(
            matches!(
                app.wait(run, STEP_BOUND).await,
                Ok(perennial::WaitAnswer::Completed(_))
            ),
            "{name}: a run did not complete"
        );
    }

    let mut keys: BTreeSet<String> = BTreeSet::new();
    for (suffix, run) in &runs {
        check_run_end(app, run, &format!("{name}-{suffix}")).await;
        for task_run in task_runs(run).await {
            let _inserted = keys.insert(effect_key(&format!("{name}-{suffix}"), &task_run));
        }
    }
    (keys, runs)
}

async fn scenario() {
    let mut scenario = Scenario::start(WORKER, "lim03")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let selection = Selection::standard(Program::Checkout, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;

    let call_task = async |value: OrderIn, key: Once| -> Answer<ChargeRef> {
        let outcome = app.send_keyed(program::charge_call(value), key).await;
        match outcome {
            KeyedSendOutcome::Sent(sent) => Answer::Made {
                run: sent.run,
                already: false,
            },
            KeyedSendOutcome::AlreadySent(existing) => Answer::Made {
                run: existing.run,
                already: true,
            },
            KeyedSendOutcome::KeyConflict(conflict) => Answer::Conflict { run: conflict.run },
            KeyedSendOutcome::NotSent(_) => panic!("a keyed send was refused"),
            KeyedSendOutcome::MaybeKeyedSent(_) => panic!("a keyed send may have committed"),
        }
    };
    let call_graph = async |value: OrderIn, key: Once| -> Answer<FulfilRef> {
        let outcome = app.start_keyed(program::fulfil_call(value), key).await;
        match outcome {
            KeyedStartOutcome::Started(started) => Answer::Made {
                run: started.run,
                already: false,
            },
            KeyedStartOutcome::AlreadyStarted(existing) => Answer::Made {
                run: existing.run,
                already: true,
            },
            KeyedStartOutcome::KeyConflict(conflict) => Answer::Conflict { run: conflict.run },
            KeyedStartOutcome::NotStarted(_) => panic!("a keyed graph start was refused"),
            KeyedStartOutcome::MaybeKeyedStarted(_) => {
                panic!("a keyed graph start may have committed")
            }
        }
    };
    let call_durable = async |value: OrderIn, key: Once| -> Answer<CheckoutRef> {
        let outcome = app.start_keyed(program::checkout_call(value), key).await;
        match outcome {
            KeyedStartOutcome::Started(started) => Answer::Made {
                run: started.run,
                already: false,
            },
            KeyedStartOutcome::AlreadyStarted(existing) => Answer::Made {
                run: existing.run,
                already: true,
            },
            KeyedStartOutcome::KeyConflict(conflict) => Answer::Conflict { run: conflict.run },
            KeyedStartOutcome::NotStarted(_) => panic!("a keyed durable start was refused"),
            KeyedStartOutcome::MaybeKeyedStarted(_) => {
                panic!("a keyed durable start may have committed")
            }
        }
    };

    let task_runs_task = async |run: &ChargeRef| -> Vec<TaskRunId> { vec![run.id().clone()] };
    let task_runs_graph = async |run: &FulfilRef| -> Vec<TaskRunId> {
        let made = wait_step_run_id(&app, run, StepAddress::Node("pay"), "node pay").await;
        vec![invariants::task_id(made, "node pay")]
    };
    let task_runs_durable = async |run: &CheckoutRef| -> Vec<TaskRunId> {
        let made = wait_step_run_id(&app, run, StepAddress::Number(1), "step 1").await;
        vec![invariants::task_id(made, "step 1")]
    };

    let mut expected: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    let (keys, made_runs) = exercise(
        &app,
        &url,
        "charge",
        "task",
        program::charge_definition(),
        call_task,
        task_runs_task,
    )
    .await;
    assert_eq!(keys.len(), 4, "task: {keys:?}");
    let _previous = expected.insert("charge".to_owned(), keys);
    let fresh = fresh_producer(program::definitions(mode), &url);
    for (suffix, run) in &made_runs {
        check_fresh_completed(
            &fresh,
            run,
            &Charged {
                r#ref: format!("task-{suffix}"),
            },
            &format!("task-{suffix}"),
        )
        .await;
    }
    fresh.close().await;

    let (keys, made_runs) = exercise(
        &app,
        &url,
        "fulfil",
        "graph",
        program::fulfil_definition(),
        call_graph,
        task_runs_graph,
    )
    .await;
    assert_eq!(keys.len(), 4, "graph: {keys:?}");
    let _previous = expected.insert("fulfil".to_owned(), keys);
    let fresh_reads: Vec<(FulfilRef, String)> = made_runs
        .iter()
        .map(|(suffix, run)| {
            (
                run.clone(),
                completed_text(&Charged {
                    r#ref: format!("graph-{suffix}"),
                }),
            )
        })
        .collect();
    check_fresh_app_reads(program::definitions(mode), &url, &fresh_reads).await;
    for (_suffix, run) in &made_runs {
        let events = invariants::history(&app, run).await;
        let started = events
            .iter()
            .filter(|row| matches!(row.event, WorkflowRunEvent::Started { .. }))
            .count();
        assert_eq!(started, 1, "graph {}: started events", run.id());
    }
    let listed = invariants::every_workflow_run(&app, program::fulfil_definition()).await;
    let listed_ids: BTreeSet<String> = listed
        .iter()
        .map(|item| RunSummary::run_id(item).to_string())
        .collect();
    let expected_ids: BTreeSet<String> = made_runs
        .iter()
        .map(|(_, run)| run.id().to_string())
        .collect();
    assert_eq!(listed_ids, expected_ids, "graph runs listed");

    let (keys, made_runs) = exercise(
        &app,
        &url,
        "checkout",
        "durable",
        program::checkout_definition(),
        call_durable,
        task_runs_durable,
    )
    .await;
    assert_eq!(keys.len(), 4, "durable: {keys:?}");
    let _previous = expected.insert("checkout".to_owned(), keys);
    let fresh_reads: Vec<(CheckoutRef, String)> = made_runs
        .iter()
        .map(|(suffix, run)| {
            (
                run.clone(),
                completed_text(&Charged {
                    r#ref: format!("durable-{suffix}"),
                }),
            )
        })
        .collect();
    check_fresh_app_reads(program::definitions(mode), &url, &fresh_reads).await;
    for (_suffix, run) in &made_runs {
        let events = invariants::history(&app, run).await;
        let started = events
            .iter()
            .filter(|row| matches!(row.event, WorkflowRunEvent::Started { .. }))
            .count();
        assert_eq!(started, 1, "durable {}: started events", run.id());
    }
    let listed = invariants::every_workflow_run(&app, program::checkout_definition()).await;
    let listed_ids: BTreeSet<String> = listed
        .iter()
        .map(|item| RunSummary::run_id(item).to_string())
        .collect();
    let expected_ids: BTreeSet<String> = made_runs
        .iter()
        .map(|(_, run)| run.id().to_string())
        .collect();
    assert_eq!(listed_ids, expected_ids, "durable runs listed");

    // Every run that was made applied one effect of its own; a replayed or conflicting call made none.
    for (effect, keys) in &expected {
        assert_eq!(keys.len(), 4, "{effect}: {keys:?}");
    }
    let expected_set = effect_set(&[
        (
            "charge",
            &expected["charge"]
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
        ),
        (
            "fulfil",
            &expected["fulfil"]
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
        ),
        (
            "checkout",
            &expected["checkout"]
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
        ),
    ]);
    invariants::check_effects_once(&url, &expected_set).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lim_03_once_keys_replay_conflict_expire_and_name_the_newest_run_on_a_task_a_graph_and_a_durable()
 {
    scenario().await;
}
