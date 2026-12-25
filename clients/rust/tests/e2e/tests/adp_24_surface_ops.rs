//! Scenario ADP-24: the feature surface on live workers.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::time::Duration;

use horsies::{
    BatchStartOutcome, ChangeWaitAnswer, Client, CommandOutcome, DurableRunEndReason, FeedPosition,
    KeyedBatchItemSent, KeyedBatchItemStarted, KeyedBatchSendOutcome, KeyedBatchSendReason,
    KeyedBatchStartOutcome, KeyedBatchStartReason, KeyedRerunOutcome, Once, Origin,
    PublishedWaitAnswer, RunEndKind, RunFilter, RunId, RunSummary, RunningSteps, SendOutcome,
    StartOutcome, StepKind, TaskRunEndReason, Timestamp, WaitAnswer, WaitError, WorkflowRunId,
    WorkflowRunState,
};
use horsies_e2e::flt_helpers::start_run;
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{self, check_task_origin};
use horsies_e2e::ledger;
use horsies_e2e::obs_ver_helpers::{quarantine_of, wait_quarantined, wait_suspended_in};
use horsies_e2e::programs::fault_on_signal;
use horsies_e2e::programs::surface_ops::{
    self as program, AdminInput, AdminOut, CommandIn, CommandReport, Done, FlowInput, FlowOut,
    GoPayload, Label, OriginOut, PUB, Versioned,
};
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const BOUND: Duration = Duration::from_secs(90);
const APPEARS: Duration = Duration::from_millis(250);

/// The run of one item of a keyed batch, whoever made it.
fn sent_run<R>(item: &KeyedBatchItemSent<R>) -> &R {
    match item {
        KeyedBatchItemSent::Sent(sent) => &sent.run,
        KeyedBatchItemSent::AlreadySent(already) => &already.run,
    }
}

/// The run of one item of a keyed start batch, whoever made it.
fn started_run<R>(item: &KeyedBatchItemStarted<R>) -> &R {
    match item {
        KeyedBatchItemStarted::Started(started) => &started.run,
        KeyedBatchItemStarted::AlreadyStarted(already) => &already.run,
    }
}

async fn task_done<E>(
    app: &Client,
    run: &horsies::TaskRunRef<Label, Done, E>,
) -> Result<Done, WaitError<E, TaskRunEndReason>>
where
    E: horsies::HorsiesError + serde::de::DeserializeOwned + 'static,
{
    match app.wait(run, BOUND).await {
        Ok(WaitAnswer::Completed(done)) => Ok(done),
        Ok(WaitAnswer::StillOpen(open)) => {
            panic!("task {} still open in {:?}", run.id(), open.state)
        }
        Err(failure) => Err(failure),
    }
}

async fn expect_done<E>(app: &Client, run: &horsies::TaskRunRef<Label, Done, E>, label: &str)
where
    E: horsies::HorsiesError + serde::de::DeserializeOwned + std::fmt::Debug + 'static,
{
    match task_done(app, run).await {
        Ok(Done { label: got }) => assert_eq!(got, label),
        Err(failure) => panic!("{}: task ended {failure}", run.id()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adp_24_batches_keyed_reruns_feed_position_and_registered_workflow() {
    let mut scenario = Scenario::start(WORKER, "adp24_batches")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceOps, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    let keyed_a = Once::forever("surface-batch-key-a");
    let keyed_b = Once::forever("surface-batch-key-b");
    let batch_outcome = when_range_open(async || {
        app.send_batch_keyed(vec![
            (program::echo_call("batch-a"), keyed_a.clone()),
            (program::echo_call("batch-b"), keyed_b.clone()),
        ])
        .await
    })
    .await;
    // guarantee: S1
    assert!(
        matches!(batch_outcome, KeyedBatchSendOutcome::KeyedBatchSent(_)),
        "send batch keyed: {batch_outcome:?}"
    );
    let batch = match batch_outcome {
        KeyedBatchSendOutcome::KeyedBatchSent(batch) => batch,
        other => panic!("send batch keyed: {other:?}"),
    };
    // guarantee: S4
    assert!(
        batch.answers.len() == 2
            && batch
                .answers
                .iter()
                .all(|answer| matches!(answer, KeyedBatchItemSent::Sent(_))),
        "{batch:?}"
    );
    let batch_runs: Vec<_> = batch
        .answers
        .iter()
        .map(|answer| sent_run(answer).clone())
        .collect();
    assert_ne!(batch_runs[0].id(), batch_runs[1].id(), "{batch_runs:?}");
    let replay = app
        .send_batch_keyed(vec![
            (program::echo_call("batch-a"), keyed_a),
            (program::echo_call("batch-b"), keyed_b),
        ])
        .await;
    // guarantee: S4
    assert!(
        matches!(&replay, KeyedBatchSendOutcome::KeyedBatchSent(batch) if batch.answers.iter().all(|answer| matches!(answer, KeyedBatchItemSent::AlreadySent(_)))),
        "replay: {replay:?}"
    );
    let replay = match replay {
        KeyedBatchSendOutcome::KeyedBatchSent(batch) => batch,
        other => panic!("replay: {other:?}"),
    };
    assert_eq!(
        replay
            .answers
            .iter()
            .map(|answer| sent_run(answer).id().clone())
            .collect::<Vec<_>>(),
        batch_runs
            .iter()
            .map(|run| run.id().clone())
            .collect::<Vec<_>>(),
        "{replay:?}"
    );
    let listed = app
        .ops()
        .list_runs(
            RunFilter::open_task_runs(),
            horsies::PageRequest::first(100),
        )
        .await
        .unwrap_or_else(|reason| panic!("list task runs: {reason}"));
    let listed_ids: BTreeSet<String> = listed
        .items
        .iter()
        .map(|item| RunSummary::run(item).to_string())
        .collect();
    let wanted_ids: BTreeSet<String> = batch_runs
        .iter()
        .map(|run| RunId::Task(run.id().clone()).to_string())
        .collect();
    assert_eq!(listed_ids, wanted_ids, "{:?}", listed.items);
    for label in ["batch-a", "batch-b"] {
        ledger::open_gate(&url, &format!("surface_echo:{label}"))
            .await
            .expect("open echo gate");
    }
    for (run, expected) in batch_runs.iter().zip(["batch-a", "batch-b"]) {
        expect_done(&app, run, expected).await;
    }

    let starts = when_range_open(async || {
        app.start_batch(vec![
            program::quick_call("start-d1"),
            program::quick_call("start-d2"),
        ])
        .await
    })
    .await;
    let starts = match starts {
        BatchStartOutcome::BatchStarted(starts) => starts,
        other => panic!("start batch quick: {other:?}"),
    };
    assert!(
        starts.answers.len() == 2,
        "start batch quick answers: {starts:?}"
    );
    let starts_graph =
        when_range_open(async || app.start_batch(vec![program::graph_call("start-g1")]).await)
            .await;
    let starts_graph = match starts_graph {
        BatchStartOutcome::BatchStarted(starts) => starts,
        other => panic!("start batch graph: {other:?}"),
    };
    assert_eq!(starts_graph.answers.len(), 1, "{starts_graph:?}");
    let quick_one = starts.answers[0].run.clone();
    let quick_two = starts.answers[1].run.clone();
    let graph_run = starts_graph.answers[0].run.clone();
    match wait_for_end(&app, &quick_one, BOUND).await {
        Ok(done) => assert_eq!(
            done,
            Done {
                label: "start-d1".to_owned()
            }
        ),
        Err(failure) => panic!("quick one: {failure}"),
    }
    match wait_for_end(&app, &quick_two, BOUND).await {
        Ok(done) => assert_eq!(
            done,
            Done {
                label: "start-d2".to_owned()
            }
        ),
        Err(failure) => panic!("quick two: {failure}"),
    }
    match wait_for_end(&app, &graph_run, BOUND).await {
        Ok(OriginOut { label, .. }) => assert_eq!(label, "start-g1"),
        Err(failure) => panic!("graph: {failure}"),
    }

    let keyed_start_one = Once::forever("surface-start-key-1");
    let keyed_start_two = Once::forever("surface-start-key-2");
    let start_keyed = when_range_open(async || {
        app.start_batch_keyed(vec![
            (program::quick_call("start-k1"), keyed_start_one.clone()),
            (program::quick_call("start-k2"), keyed_start_two.clone()),
        ])
        .await
    })
    .await;
    let start_keyed = match start_keyed {
        KeyedBatchStartOutcome::KeyedBatchStarted(starts) => starts,
        other => panic!("start batch keyed: {other:?}"),
    };
    assert!(
        start_keyed.answers.len() == 2
            && start_keyed
                .answers
                .iter()
                .all(|answer| matches!(answer, KeyedBatchItemStarted::Started(_))),
        "{start_keyed:?}"
    );
    let keyed_runs: Vec<_> = start_keyed
        .answers
        .iter()
        .map(|answer| started_run(answer).clone())
        .collect();
    let start_replay = app
        .start_batch_keyed(vec![
            (program::quick_call("start-k1"), keyed_start_one),
            (program::quick_call("start-k2"), keyed_start_two),
        ])
        .await;
    let start_replay = match start_replay {
        KeyedBatchStartOutcome::KeyedBatchStarted(starts) => starts,
        other => panic!("start replay: {other:?}"),
    };
    assert!(
        start_replay
            .answers
            .iter()
            .all(|answer| matches!(answer, KeyedBatchItemStarted::AlreadyStarted(_))),
        "{start_replay:?}"
    );
    assert_eq!(
        start_replay
            .answers
            .iter()
            .map(|answer| started_run(answer).id().clone())
            .collect::<Vec<_>>(),
        keyed_runs
            .iter()
            .map(|run| run.id().clone())
            .collect::<Vec<_>>(),
        "{start_replay:?}"
    );
    match wait_for_end(&app, &keyed_runs[0], BOUND).await {
        Ok(done) => assert_eq!(
            done,
            Done {
                label: "start-k1".to_owned()
            }
        ),
        Err(failure) => panic!("keyed one: {failure}"),
    }
    match wait_for_end(&app, &keyed_runs[1], BOUND).await {
        Ok(done) => assert_eq!(
            done,
            Done {
                label: "start-k2".to_owned()
            }
        ),
        Err(failure) => panic!("keyed two: {failure}"),
    }

    let sent =
        match when_range_open(async || app.send(program::decline_call("decline")).await).await {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("send decline: {other:?}"),
        };
    match task_done(&app, &sent).await {
        Err(WaitError::Failed(program::SurfaceDeclined::Declined { label })) => {
            assert_eq!(label, "decline")
        }
        other => panic!("decline end: {other:?}"),
    }
    let rerun_key = Once::forever("surface-rerun-key");
    let rerun = match app
        .rerun_keyed(&sent, rerun_key.clone(), "surface: rerun")
        .await
    {
        KeyedRerunOutcome::Rerun(rerun) => rerun,
        other => panic!("rerun keyed: {other:?}"),
    };
    // guarantee: E11
    assert_ne!(rerun.run.id(), sent.id(), "{rerun:?}");
    let again = match app.rerun_keyed(&sent, rerun_key, "surface: rerun").await {
        KeyedRerunOutcome::AlreadyRerun(again) => again,
        other => panic!("rerun keyed again: {other:?}"),
    };
    assert!(again.run.id() == rerun.run.id(), "{again:?}");
    let other = match app
        .rerun_keyed(
            &sent,
            Once::forever("surface-rerun-key-2"),
            "surface: rerun again",
        )
        .await
    {
        KeyedRerunOutcome::Rerun(rerun) => rerun,
        other => panic!("other rerun keyed: {other:?}"),
    };
    assert!(other.run.id() != rerun.run.id(), "{other:?}");
    check_task_origin(
        &app,
        &rerun.run,
        &Origin::RerunOf {
            source: RunId::Task(sent.id().clone()),
        },
    )
    .await;
    match task_done(&app, &rerun.run).await {
        Err(WaitError::Failed(program::SurfaceDeclined::Declined { label })) => {
            assert_eq!(label, "decline")
        }
        other => panic!("rerun end: {other:?}"),
    }
    match task_done(&app, &other.run).await {
        Err(WaitError::Failed(program::SurfaceDeclined::Declined { label })) => {
            assert_eq!(label, "decline")
        }
        other => panic!("other rerun end: {other:?}"),
    }

    let before = app
        .feed()
        .current_position()
        .await
        .unwrap_or_else(|reason| panic!("current position: {reason}"));
    let parsed_before: FeedPosition = before
        .to_string()
        .parse()
        .unwrap_or_else(|error| panic!("parse feed position: {error:?}"));
    assert_eq!(parsed_before.to_string(), before.to_string());
    let after_send =
        match when_range_open(async || app.send(program::echo_call("feed-marker")).await).await {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("send feed marker: {other:?}"),
        };
    expect_done(&app, &after_send, "feed-marker").await;
    let before_text = before.to_string();
    let after = wait_until(
        async || match app.feed().current_position().await {
            Ok(position) if position.to_string() != before_text => Some(position),
            Ok(_) | Err(_) => None,
        },
        Duration::from_secs(15),
        "the feed position moves after new events",
    )
    .await;
    assert_ne!(after.to_string(), before.to_string());
    let quick = app
        .ops()
        .registered_workflow("surface_quick", None)
        .await
        .unwrap_or_else(|reason| panic!("registered surface_quick: {reason}"));
    assert_eq!(quick.name, "surface_quick");
    assert_eq!(
        quick
            .versions
            .iter()
            .map(|version| version.version)
            .collect::<Vec<_>>(),
        vec![1],
        "{quick:?}"
    );
    let versioned = app
        .ops()
        .registered_workflow("surface_versioned", None)
        .await
        .unwrap_or_else(|reason| panic!("registered surface_versioned: {reason}"));
    let mut versions: Vec<u16> = versioned
        .versions
        .iter()
        .map(|version| version.version)
        .collect();
    versions.sort_unstable();
    assert_eq!(versions, vec![1, 2], "{versioned:?}");
    let versioned_two = app
        .ops()
        .registered_workflow("surface_versioned", Some(2))
        .await
        .unwrap_or_else(|reason| panic!("registered surface_versioned 2: {reason}"));
    assert_eq!(
        versioned_two
            .versions
            .iter()
            .map(|version| version.version)
            .collect::<Vec<_>>(),
        vec![2],
        "{versioned_two:?}"
    );

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adp_24_a_key_conflict_in_a_keyed_batch_answers_batch_item_key_conflict() {
    let mut scenario = Scenario::start(WORKER, "adp24_conflict")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceOps, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    let key = Once::forever("surface-conflict-key");
    let first = match when_range_open(async || {
        app.send_batch_keyed(vec![(program::echo_call("first"), key.clone())])
            .await
    })
    .await
    {
        KeyedBatchSendOutcome::KeyedBatchSent(batch) => batch,
        other => panic!("send batch keyed: {other:?}"),
    };
    let conflict = app
        .send_batch_keyed(vec![(program::echo_call("second"), key)])
        .await;
    // guarantee: S1
    assert!(
        matches!(conflict, KeyedBatchSendOutcome::NotSent(_)),
        "conflict: {conflict:?}"
    );
    let conflict = match conflict {
        KeyedBatchSendOutcome::NotSent(KeyedBatchSendReason::BatchItemKeyConflict(conflict)) => {
            conflict
        }
        other => panic!("conflict reason: {other:?}"),
    };
    assert_eq!(conflict.item, 0, "{conflict:?}");
    // guarantee: S5
    assert_eq!(
        conflict.existing,
        RunId::Task(sent_run(&first.answers[0]).id().clone()),
        "{conflict:?}"
    );

    let start_key = Once::forever("surface-conflict-start-key");
    let first_start = match when_range_open(async || {
        app.start_batch_keyed(vec![(program::quick_call("first"), start_key.clone())])
            .await
    })
    .await
    {
        KeyedBatchStartOutcome::KeyedBatchStarted(batch) => batch,
        other => panic!("start batch keyed: {other:?}"),
    };
    let start_conflict = app
        .start_batch_keyed(vec![(program::quick_call("second"), start_key)])
        .await;
    // guarantee: S1
    assert!(
        matches!(start_conflict, BatchStartOutcome::NotStarted(_)),
        "start conflict: {start_conflict:?}"
    );
    let start_conflict = match start_conflict {
        BatchStartOutcome::NotStarted(KeyedBatchStartReason::BatchItemKeyConflict(conflict)) => {
            conflict
        }
        other => panic!("start conflict reason: {other:?}"),
    };
    assert_eq!(start_conflict.item, 0, "{start_conflict:?}");
    // guarantee: S5
    assert_eq!(
        start_conflict.existing,
        RunId::Workflow(started_run(&first_start.answers[0]).id().clone()),
        "{start_conflict:?}"
    );

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adp_24_caller_change_and_published_waits() {
    let mut scenario = Scenario::start(WORKER, "adp24_waits")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceOps, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    let publisher =
        match when_range_open(async || app.start(program::publisher_call("watch")).await).await {
            StartOutcome::Started(started) => started.run,
            other => panic!("start publisher: {other:?}"),
        };
    let watched = &publisher;
    let first = match app.wait_change(watched, BOUND).await {
        Ok(ChangeWaitAnswer::Seen(seen)) => seen,
        other => panic!("wait_change: {other:?}"),
    };
    assert!(
        matches!(first.value.state, WorkflowRunState::Open(_)),
        "{:?}",
        first.value.state
    );
    let mut token = first.token;
    match app.wait_change_after(watched, &token, APPEARS).await {
        Ok(ChangeWaitAnswer::NoChangeYet { .. }) => {}
        other => panic!("wait_change_after quiet: {other:?}"),
    }
    match app.pause(watched, "surface: pause the watch").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("pause: {other:?}"),
    }
    let seen_paused = match app.wait_change_after(watched, &token, BOUND).await {
        Ok(ChangeWaitAnswer::Seen(seen)) => seen,
        other => panic!("wait_change_after paused: {other:?}"),
    };
    // guarantee: P8-5
    assert!(
        matches!(seen_paused.value.state, WorkflowRunState::Paused(_)),
        "{:?}",
        seen_paused.value.state
    );
    token = seen_paused.token;
    match app.resume(watched, "surface: resume the watch").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("resume: {other:?}"),
    }
    let seen_open = match app.wait_change_after(watched, &token, BOUND).await {
        Ok(ChangeWaitAnswer::Seen(seen)) => seen,
        other => panic!("wait_change_after open: {other:?}"),
    };
    assert!(
        matches!(seen_open.value.state, WorkflowRunState::Open(_)),
        "{:?}",
        seen_open.value.state
    );
    let watched_token = seen_open.token;

    let bad = match when_range_open(async || app.start(program::quarantine_call("bad")).await).await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start quarantine: {other:?}"),
    };
    let (mut quarantined_state, mut change_token) = match app.wait_change(&bad, BOUND).await {
        Ok(ChangeWaitAnswer::Seen(seen)) => (
            matches!(seen.value.state, WorkflowRunState::Quarantined(_)),
            seen.token,
        ),
        other => panic!("wait_change quarantine: {other:?}"),
    };
    for _ in 0..3 {
        if quarantined_state {
            break;
        }
        match app.wait_change_after(&bad, &change_token, BOUND).await {
            Ok(ChangeWaitAnswer::Seen(seen)) => {
                quarantined_state = matches!(seen.value.state, WorkflowRunState::Quarantined(_));
                change_token = seen.token;
            }
            other => panic!("wait_change quarantine loop: {other:?}"),
        }
    }
    // guarantee: R47p
    assert!(quarantined_state, "the bad run did not show QUARANTINED");
    let still_open = matches!(
        app.wait(&bad, Duration::from_millis(300)).await,
        Ok(WaitAnswer::StillOpen(_))
    );
    // guarantee: R47p
    assert!(
        still_open,
        "the bad run returned from wait while quarantined"
    );
    match app.wait_change_after(&bad, &watched_token, BOUND).await {
        Err(horsies::TokenChangeWaitReason::TokenOfAnotherRun(_)) => {}
        other => panic!("wait_change_after token of another run: {other:?}"),
    }
    let published_one = match app.wait_published(watched, PUB, BOUND).await {
        Ok(PublishedWaitAnswer::Seen(seen)) => seen,
        other => panic!("wait_published one: {other:?}"),
    };
    // guarantee: R17p
    assert_eq!(published_one.value, "one", "{published_one:?}");
    let token_pub = published_one.token;
    match app
        .wait_published_after(watched, PUB, &token_pub, APPEARS)
        .await
    {
        Ok(PublishedWaitAnswer::NoNewValueYet { .. }) => {}
        other => panic!("wait_published_after none yet: {other:?}"),
    }
    match app
        .signal(
            watched,
            program::GO.with_match_key(
                GoPayload {
                    note: "publish two".to_owned(),
                },
                "watch",
            ),
        )
        .await
    {
        horsies::SignalOutcome::Signaled(_) => {}
        other => panic!("signal watch: {other:?}"),
    }
    let published_two = match app
        .wait_published_after(watched, PUB, &token_pub, BOUND)
        .await
    {
        Ok(PublishedWaitAnswer::Seen(seen)) => seen,
        other => panic!("wait_published two: {other:?}"),
    };
    // guarantee: R17p
    assert_eq!(published_two.value, "two", "{published_two:?}");
    match wait_for_end(&app, watched, BOUND).await {
        Ok(done) => assert_eq!(
            done,
            Done {
                label: "watch".to_owned()
            }
        ),
        Err(failure) => panic!("watched end: {failure}"),
    }
    match app
        .wait_published_after(watched, PUB, &published_two.token, BOUND)
        .await
    {
        Ok(PublishedWaitAnswer::NoMoreValues {
            end: RunEndKind::Completed,
        }) => {}
        other => panic!("wait_published after the end: {other:?}"),
    }

    let task_run =
        match when_range_open(async || app.send(program::pub_task_call("pub-task")).await).await {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("send pub task: {other:?}"),
        };
    match app.wait_published(&task_run, PUB, APPEARS).await {
        Ok(PublishedWaitAnswer::NoNewValueYet { .. }) => {}
        other => panic!("wait_published task none: {other:?}"),
    }
    ledger::open_gate(&url, &program::pub_gate("pub-task"))
        .await
        .expect("open pub gate");
    let task_seen = match app.wait_published(&task_run, PUB, BOUND).await {
        Ok(PublishedWaitAnswer::Seen(seen)) => seen,
        other => panic!("wait_published task: {other:?}"),
    };
    // guarantee: R17p
    assert_eq!(task_seen.value, "pub-task", "{task_seen:?}");
    // The body ends after its publish, and the end answers the wait.
    match app
        .wait_published_after(&task_run, PUB, &task_seen.token, BOUND)
        .await
    {
        Ok(PublishedWaitAnswer::NoMoreValues {
            end: RunEndKind::Completed,
        }) => {}
        other => panic!("wait_published task after: {other:?}"),
    }
    match app
        .wait_published_after(&task_run, PUB, &published_two.token, BOUND)
        .await
    {
        Err(horsies::TokenPublishedWaitReason::TokenOfAnotherRun(_)) => {}
        other => panic!("wait_published cross token: {other:?}"),
    }
    expect_done(&app, &task_run, "pub-task").await;
    match app
        .cancel(&bad, RunningSteps::LetRunningStepsFinish, "surface: end")
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("cancel bad: {other:?}"),
    }

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adp_24_durable_context_calls_and_task_body_commands() {
    let mut scenario = Scenario::start(WORKER, "adp24_commands")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceOps, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    let graph_run = match when_range_open(async || {
        app.start(program::graph_call("graph-origin")).await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start graph origin: {other:?}"),
    };
    let graph_end = match wait_for_end(&app, &graph_run, BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("graph origin end: {failure}"),
    };
    // guarantee: T08p
    assert_eq!(graph_end.origin, "SentByCaller()", "{graph_end:?}");
    // guarantee: T08p
    assert_eq!(graph_end.root_origin, "SentByCaller()", "{graph_end:?}");

    let flow_graph =
        match when_range_open(async || app.start(program::graph_call("flow:graph")).await).await {
            StartOutcome::Started(started) => started.run,
            other => panic!("start flow graph: {other:?}"),
        };
    match wait_for_end(&app, &flow_graph, BOUND).await {
        Ok(end) => assert_eq!(end.label, "flow:graph"),
        Err(failure) => panic!("flow graph end: {failure}"),
    }
    let fail_ref = match when_range_open(async || {
        app.start(program::versioned1_call("flow:fail")).await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start fail target: {other:?}"),
    };
    wait_suspended_in(
        &app,
        &fail_ref,
        StepKind::WaitForFirst,
        "the fail target waiting for Go",
    )
    .await;
    let flow_start = match when_range_open(async || {
        app.start(program::flow_call(FlowInput {
            label: "flow".to_owned(),
            fail_run_id: fail_ref.id().to_string(),
            graph_run_id: flow_graph.id().to_string(),
        }))
        .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start flow: {other:?}"),
    };
    let flow: FlowOut = match wait_for_end(&app, &flow_start, BOUND).await {
        Ok(flow) => flow,
        Err(failure) => panic!("flow end: {failure}"),
    };
    // guarantee: T08p
    assert_eq!(flow.origin, "SentByCaller()", "{flow:?}");
    // guarantee: T08p
    assert_eq!(flow.root_origin, "SentByCaller()", "{flow:?}");
    // guarantee: S4
    assert_eq!(
        flow.first_send,
        format!("Sent:{}", flow.first_run_id),
        "{flow:?}"
    );
    assert_eq!(
        flow.second_send,
        format!("Sent:{}", flow.second_run_id),
        "{flow:?}"
    );
    // guarantee: S4
    assert_eq!(flow.first_run_id, flow.second_run_id, "{flow:?}");
    // guarantee: S5
    assert_eq!(
        flow.conflict_send,
        format!("KeyConflict:{}", flow.conflict_run_id),
        "{flow:?}"
    );
    // guarantee: S5
    assert_eq!(flow.conflict_run_id, flow.first_run_id, "{flow:?}");
    assert!(flow.task_state.starts_with("surface_echo:"), "{flow:?}");
    assert_eq!(flow.task_end, "Completed:flow:a", "{flow:?}");
    assert_eq!(flow.graph_end, "Completed:flow:graph", "{flow:?}");
    // guarantee: C15
    assert_eq!(flow.cancel_result, "Applied", "{flow:?}");
    // guarantee: C15
    assert_eq!(flow.cancelled_end, "Cancelled:CANCELLED_BY_RUN", "{flow:?}");
    // guarantee: X01p
    assert_eq!(flow.fail_result, "Applied", "{flow:?}");
    assert_eq!(flow.fail_run_id, fail_ref.id().to_string(), "{flow:?}");
    let failed_end = wait_for_end(&app, &fail_ref, BOUND).await;
    // guarantee: R42p
    assert!(
        matches!(&failed_end, Err(WaitError::NotCompleted(_))),
        "{failed_end:?}"
    );
    let failed_reason = match failed_end {
        Err(WaitError::NotCompleted(not_completed)) => not_completed.reason,
        other => panic!("fail target end: {other:?}"),
    };
    // guarantee: R42p
    assert!(
        matches!(&failed_reason, DurableRunEndReason::BuiltInFailure(_)),
        "{failed_reason:?}"
    );
    match failed_reason {
        DurableRunEndReason::BuiltInFailure(failure) => {
            // guarantee: R42p
            assert_eq!(
                failure.code,
                horsies::WorkflowRunEndFailure::FailedByRun,
                "{failure:?}"
            );
        }
        other => panic!("fail target end: {other:?}"),
    }

    let admin_quarantine_run = match when_range_open(async || {
        app.start(program::quarantine_call("admin:q")).await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start admin quarantine: {other:?}"),
    };
    let admin_quarantine = wait_quarantined(
        &app,
        &admin_quarantine_run,
        "the admin quarantine target quarantined",
    )
    .await;
    let admin_move_ref =
        match when_range_open(async || app.start(program::versioned1_call("admin:move")).await)
            .await
        {
            StartOutcome::Started(started) => started.run,
            other => panic!("start admin move: {other:?}"),
        };
    wait_suspended_in(
        &app,
        &admin_move_ref,
        StepKind::WaitForFirst,
        "the move target waiting for Go",
    )
    .await;
    let admin_start = match when_range_open(async || {
        app.start(program::admin_flow_call(AdminInput {
            label: "admin".to_owned(),
            quarantine_run_id: admin_quarantine_run.id().to_string(),
            quarantine_id: admin_quarantine.id.to_string(),
            move_run_id: admin_move_ref.id().to_string(),
        }))
        .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start admin flow: {other:?}"),
    };
    let admin: AdminOut = match wait_for_end(&app, &admin_start, BOUND).await {
        Ok(admin) => admin,
        Err(failure) => panic!("admin flow end: {failure}"),
    };
    // guarantee: R41p
    assert_eq!(admin.unblock_result, "Applied", "{admin:?}");
    assert!(
        admin.cancel_after_unblock == "Applied"
            || admin.cancel_after_unblock == "AlreadyInTargetState",
        "{admin:?}"
    );
    match wait_for_end(&app, &admin_quarantine_run, BOUND).await {
        Ok(value) => panic!("admin child ended completed: {value:?}"),
        Err(WaitError::NotCompleted(not_completed)) => match not_completed.reason {
            DurableRunEndReason::Cancelled(_) => {}
            other => panic!("admin child end: {other:?}"),
        },
        Err(other) => panic!("admin child end: {other:?}"),
    }
    // guarantee: P8-10
    assert_eq!(admin.move_result, "VersionMoveRecorded", "{admin:?}");
    assert_eq!(
        admin.move_run_id,
        admin_move_ref.id().to_string(),
        "{admin:?}"
    );
    match app
        .signal(
            &admin_move_ref,
            program::GO.with_match_key(
                GoPayload {
                    note: "moved".to_owned(),
                },
                "admin:move",
            ),
        )
        .await
    {
        horsies::SignalOutcome::Signaled(_) => {}
        other => panic!("signal admin move: {other:?}"),
    }
    match wait_for_end(&app, &admin_move_ref, BOUND).await {
        Ok(Versioned { label, version }) => {
            // guarantee: P8-10
            assert_eq!((label.as_str(), version), ("admin:move", 2))
        }
        Err(failure) => panic!("admin move end: {failure}"),
    }

    let quarantine_run = match when_range_open(async || {
        app.start(program::quarantine_call("command-quarantine"))
            .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start command quarantine: {other:?}"),
    };
    let quarantine =
        wait_quarantined(&app, &quarantine_run, "the command target quarantined").await;
    let command_in = CommandIn {
        quarantine_run_id: quarantine_run.id().to_string(),
        quarantine_id: quarantine.id.to_string(),
    };
    let command_run =
        match when_range_open(async || app.send(program::commands_call(command_in.clone())).await)
            .await
        {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("send commands: {other:?}"),
        };
    let report: CommandReport = match app.wait(&command_run, BOUND).await {
        Ok(WaitAnswer::Completed(report)) => report,
        Ok(WaitAnswer::StillOpen(open)) => {
            panic!("commands task still open in {:?}", open.state)
        }
        Err(failure) => panic!("commands wait: {failure}"),
    };
    // guarantee: C16
    assert_eq!(
        (report.cancel_task.as_str(), report.cancel_workflow.as_str()),
        ("Applied", "Applied"),
        "{report:?}"
    );
    // guarantee: G7
    assert_eq!(
        (report.pause.as_str(), report.resume.as_str()),
        ("Applied", "Applied"),
        "{report:?}"
    );
    // guarantee: R41p
    assert_eq!(report.unblock, "Applied", "{report:?}");
    // guarantee: X01p
    assert_eq!(report.fail, "Applied", "{report:?}");
    assert_eq!(report.request_end, "EndRequestRecorded", "{report:?}");
    // guarantee: P8-10
    assert_eq!(report.move_to_version, "VersionMoveRecorded", "{report:?}");
    let moved_parsed: WorkflowRunId = report
        .moved_run_id
        .parse()
        .unwrap_or_else(|error| panic!("moved run id did not parse: {error:?}"));
    let moved_ref = program::versioned1_ref(moved_parsed);
    let moved_label = format!("{}:move", command_in.quarantine_run_id);
    wait_suspended_in(
        &app,
        &moved_ref,
        StepKind::WaitForFirst,
        "the moved run waiting for Go",
    )
    .await;
    match app
        .signal(
            &moved_ref,
            program::GO.with_match_key(
                GoPayload {
                    note: "moved".to_owned(),
                },
                &moved_label,
            ),
        )
        .await
    {
        horsies::SignalOutcome::Signaled(_) => {}
        other => panic!("signal moved run: {other:?}"),
    }
    match wait_for_end(&app, &moved_ref, BOUND).await {
        Ok(Versioned { label, version }) => {
            // guarantee: P8-10
            assert_eq!((label.as_str(), version), (moved_label.as_str(), 2))
        }
        Err(failure) => panic!("moved run end: {failure}"),
    }
    // The task body unblocked this run and its body faults again: the fail goes in only when the run
    // reads a second quarantine.
    wait_until(
        async || {
            quarantine_of(&app, &quarantine_run)
                .await
                .is_some_and(|current| current.id.to_string() != quarantine.id.to_string())
                .then_some(())
        },
        BOUND,
        "the unblocked command target quarantined again",
    )
    .await;
    let failed_quarantined = app
        .fail(
            &quarantine_run,
            RunningSteps::StopRunningSteps,
            "surface: fail quarantined",
        )
        .await;
    // guarantee: R42p
    assert!(
        matches!(failed_quarantined, CommandOutcome::Applied { .. }),
        "fail quarantined run: {failed_quarantined:?}"
    );
    let _ = wait_for_end(&app, &quarantine_run, BOUND).await;
    horsies_e2e::invariants::check_workflow_not_completed(
        &app,
        &quarantine_run,
        horsies::RunEndKind::Failed,
        horsies::ReasonCode::FailedByOperator,
    )
    .await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// The time between two reads of a `wait_change_after` that hears no notice (`DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE` of
/// core/src/broker/workflow_waits.rs). It reads the run when it begins, and then at each notice or slice.
const REPOLL_SLICE: Duration = Duration::from_secs(1);

/// Engine tuning: the pause between the call of `wait_change_after` and the signal, so that the wait has read the run at
/// its begin. A shorter pause makes more rounds in which that read finds the quarantine: such a round shows nothing and
/// passes. It never makes a round of a product with the notice fail.
const WAIT_BEGINS: Duration = Duration::from_millis(100);

/// The least time that the notice of a quarantine has before the next read of a wait that hears nothing (half of
/// `REPOLL_SLICE`). A round whose quarantine came later (a loaded machine) does not show which of the two ended the wait.
/// Measured with the Python client, three test processes at once on 16 cores at a load of 40, five rounds: the quarantine
/// came 136 to 149 ms after the call (100 ms of it is `WAIT_BEGINS`), and the wait returned 8 to 14 ms after the
/// quarantine.
const NOTICE_ROOM: Duration = Duration::from_millis(500);

/// Engine tuning: one round that shows the return is enough; more rounds make a run with none of them less likely.
const QUARANTINE_ROUNDS: usize = 5;

/// The database times of one round: before the call of `wait_change_after`, of the quarantine, and after its return.
#[derive(Debug)]
struct QuarantineRound {
    called_at: Timestamp,
    quarantined_at: Timestamp,
    returned_at: Timestamp,
}

async fn database_time(app: &Client) -> Timestamp {
    app.ops().database_time().await.expect("the database time")
}

/// Wait for the next change of an open run, then let its code fail: the wait returns the quarantined state.
async fn quarantine_round(app: &Client, label: &str) -> QuarantineRound {
    let run = start_run(app, || fault_on_signal::fault_on_signal_call(label)).await;
    let what = format!("{label} waits for its signal");
    wait_suspended_in(app, &run, StepKind::WaitForFirst, &what).await;
    let seen = match app.wait_change(&run, BOUND).await {
        Ok(ChangeWaitAnswer::Seen(seen)) => seen,
        other => panic!("{label}: {other:?}"),
    };
    assert!(
        matches!(seen.value.state, WorkflowRunState::Open(_)),
        "{label}: {seen:?}"
    );

    let called_at = database_time(app).await;
    let returned = Cell::new(false);
    let waiting = async {
        let change = app.wait_change_after(&run, &seen.token, BOUND).await;
        returned.set(true);
        (change, database_time(app).await)
    };
    let failing = async {
        tokio::time::sleep(WAIT_BEGINS).await;
        assert!(
            !returned.get(),
            "{label}: wait_change returned before any change"
        );
        let fail = fault_on_signal::FAIL.with(fault_on_signal::FailPayload {
            note: "fail".to_owned(),
        });
        app.signal(&run, fail).await
    };
    let ((change, returned_at), signaled) = tokio::join!(waiting, failing);
    assert!(
        matches!(&signaled, horsies::SignalOutcome::Signaled(_)),
        "{label}: {signaled:?}"
    );
    // guarantee: R47p
    assert!(
        matches!(
            &change,
            Ok(ChangeWaitAnswer::Seen(seen))
                if matches!(seen.value.state, WorkflowRunState::Quarantined(_))
        ),
        "{label}: {change:?}"
    );
    let quarantined_at = invariants::history(app, &run)
        .await
        .iter()
        .find(|row| matches!(row.event, horsies::WorkflowRunEvent::Quarantined { .. }))
        .unwrap_or_else(|| panic!("{label}: no quarantine event"))
        .at;
    let still_open = app.wait(&run, APPEARS).await;
    assert!(
        matches!(&still_open, Ok(WaitAnswer::StillOpen(_))),
        "{label}: {still_open:?}"
    );
    match app
        .cancel(&run, RunningSteps::StopRunningSteps, "surface: end")
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("{label}: {other:?}"),
    }
    QuarantineRound {
        called_at,
        quarantined_at,
        returned_at,
    }
}

/// A caller waits for the next change of a run that has not failed yet; the run is then quarantined by a fault in its
/// code. The wait returns the quarantined state at the notice of the change, before a wait that heard nothing would read
/// the run again, and `wait` on the same run goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adp_24_wait_change_returns_at_once_when_the_run_is_quarantined() {
    let mut scenario = Scenario::start(WORKER, "surface_at_once")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::FaultOnSignal, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(fault_on_signal::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let mut rounds = Vec::new();
    for number in 0..QUARANTINE_ROUNDS {
        rounds.push(quarantine_round(&app, &format!("round-{number}")).await);
    }
    let shown: Vec<&QuarantineRound> = rounds
        .iter()
        .filter(|done| done.quarantined_at < done.called_at + NOTICE_ROOM)
        .collect();
    assert!(
        !shown.is_empty(),
        "no round quarantined its run within {NOTICE_ROOM:?} of the call of wait_change: {rounds:?}"
    );
    // guarantee: R47p
    assert!(
        shown
            .iter()
            .all(|done| done.returned_at < done.called_at + REPOLL_SLICE),
        "wait_change returned at the next read of a wait that hears no notice: {shown:?}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
