//! Scenario FLT-08: lost replies of write calls on the test runtime.

use std::collections::BTreeSet;
use std::time::Duration;

use perennial::{
    CallName, Client, CrashPoint, DurableFunction, DurableRunRef, Graph, GraphRunRef,
    KeyedSendOutcome, KeyedSignalOutcome, KeyedStartOutcome, NoError, Once, PageRequest, Reason,
    RetryCondition, RunFilter, RunId, Schedule, ScheduleCreateOutcome, SchedulePattern,
    SendOutcome, SignalDelivery, SignalOutcome, StartOutcome, Task, TestRuntime, TestSettings,
    WaitAnswer, WorkflowRunEvent, WorkflowRunId, sets::TestRuntimeReason,
};
use perennial_e2e::harness::Scenario;
use perennial_e2e::invariants::{self, body_key, effect_set};
use perennial_e2e::programs::lost_replies::{self as program, Done, Label, NUDGE};

const IDLE_STEPS: u32 = 2_000;
const DRIVE_ROUNDS: usize = 6;
const CLOCK_ADVANCE: Duration = Duration::from_secs(60);
const LIST_PAGE: u32 = 1_000;

#[derive(Debug, Clone)]
enum AnyWorkflow {
    Durable(DurableRunRef<Label, Done, NoError>),
    Graph(GraphRunRef<Label, Done>),
}

impl AnyWorkflow {
    fn run_id(&self) -> WorkflowRunId {
        match self {
            AnyWorkflow::Durable(run) => run.id().clone(),
            AnyWorkflow::Graph(run) => run.id().clone(),
        }
    }

    async fn still_open(&self, app: &Client) -> bool {
        match self {
            AnyWorkflow::Durable(run) => {
                matches!(
                    app.wait(run, Duration::ZERO).await,
                    Ok(WaitAnswer::StillOpen(_))
                )
            }
            AnyWorkflow::Graph(run) => {
                matches!(
                    app.wait(run, Duration::ZERO).await,
                    Ok(WaitAnswer::StillOpen(_))
                )
            }
        }
    }

    async fn check_completed(&self, app: &Client, expected: &str) {
        match self {
            AnyWorkflow::Durable(run) => {
                invariants::check_workflow_end(app, run, perennial::RunEndKind::Completed, expected)
                    .await
            }
            AnyWorkflow::Graph(run) => {
                invariants::check_workflow_end(app, run, perennial::RunEndKind::Completed, expected)
                    .await
            }
        }
    }

    async fn wait_text(&self, app: &Client) -> String {
        match self {
            AnyWorkflow::Durable(run) => invariants::read_text(app, run).await,
            AnyWorkflow::Graph(run) => invariants::read_text(app, run).await,
        }
    }
}

fn set_database_url(url: &str) {
    // SAFETY: the scenario holds the serial guard, so no other test sets or reads this variable now.
    unsafe { std::env::set_var("DATABASE_URL", url) };
}

fn label(text: &str) -> Label {
    Label {
        label: text.to_owned(),
    }
}

async fn drive_until_ended(rt: &TestRuntime, runs: &[AnyWorkflow]) {
    for _ in 0..DRIVE_ROUNDS {
        rt.run_until_idle(IDLE_STEPS).await.expect("run_until_idle");
        let mut open = Vec::new();
        for run in runs {
            if run.still_open(rt.app()).await {
                open.push(run.clone());
            }
        }
        if open.is_empty() {
            return;
        }
        rt.clock()
            .advance(CLOCK_ADVANCE)
            .await
            .expect("clock advance");
    }
    panic!("runs not ended after {DRIVE_ROUNDS} rounds");
}

async fn listed_task_runs(app: &Client) -> BTreeSet<String> {
    let found = app
        .ops()
        .list_runs(RunFilter::open_task_runs(), PageRequest::first(LIST_PAGE))
        .await
        .expect("list task runs");
    found
        .items
        .iter()
        .map(|row| format!("{:?}", row.run_id()))
        .collect()
}

async fn listed_workflow_runs(app: &Client) -> BTreeSet<String> {
    let mut runs = BTreeSet::new();
    for filter in [
        RunFilter::from(RunFilter::open_workflow_runs()),
        RunFilter::ended_workflow_runs(perennial::ChildRuns::Included).into(),
    ] {
        let found = app
            .ops()
            .list_runs(filter, PageRequest::first(LIST_PAGE))
            .await
            .expect("list workflow runs");
        runs.extend(found.items.iter().map(|row| format!("{:?}", row.run_id())));
    }
    runs
}

fn task_key(id: &perennial::TaskRunId) -> String {
    format!("{:?}", RunId::Task(id.clone()))
}

fn workflow_key(id: &WorkflowRunId) -> String {
    format!("{:?}", RunId::Workflow(id.clone()))
}

fn started_event_count(events: &[perennial::HistoryRow]) -> usize {
    events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::Started { .. }))
        .count()
}

fn events_of<F: Fn(&WorkflowRunEvent) -> bool>(events: &[perennial::HistoryRow], test: F) -> usize {
    events.iter().filter(|row| test(&row.event)).count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_08_a_reply_lost_once_is_repaired_in_the_call_and_each_call_makes_one_run() {
    let scenario = Scenario::start("unused", "flt08")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let width = url.clone();
    set_database_url(&url);
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        program::definitions(),
        TestSettings::new(width),
        async |rt| -> Result<(), TestRuntimeReason> {
            let app = rt.app();
            let mut task_ids: Vec<perennial::TaskRunId> = Vec::new();
            let mut workflow_runs: Vec<AnyWorkflow> = Vec::new();

            let collector = match app.start(program::collector_call(label("collector"))).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("start of collector: {other:?}"),
            };
            workflow_runs.push(AnyWorkflow::Durable(collector.clone()));

            rt.lose_next_reply(CallName::Send);
            let sent = match app.send(program::echo_call(label("send"))).await {
                SendOutcome::Sent(sent) => sent,
                other => panic!("send: {other:?}"),
            };
            task_ids.push(sent.run.id().clone());
            rt.lose_next_reply(CallName::Send);
            let keyed = match app
                .send_keyed(
                    program::echo_call(label("keyed")),
                    Once::forever("flt08-send-keyed"),
                )
                .await
            {
                KeyedSendOutcome::Sent(sent) => sent,
                other => panic!("keyed send: {other:?}"),
            };
            task_ids.push(keyed.run.id().clone());
            rt.lose_next_reply(CallName::SendBatch);
            let batch = match app
                .send_batch(vec![
                    program::echo_call(label("b1")),
                    program::echo_call(label("b2")),
                ])
                .await
            {
                perennial::BatchSendOutcome::BatchSent(batch) => batch,
                other => panic!("send batch: {other:?}"),
            };
            // guarantee: P8-11
            assert_eq!(batch.answers.len(), 2, "{batch:?}");
            for answer in &batch.answers {
                task_ids.push(answer.run.id().clone());
            }

            rt.lose_next_reply(CallName::Start);
            // A repaired start answers that this call started the run, not that a run of an earlier start exists.
            // guarantee: D19p
            let quick = match app.start(program::quick_call(label("quick"))).await {
                StartOutcome::Started(started) => started,
                other => panic!("start quick: {other:?}"),
            };
            workflow_runs.push(AnyWorkflow::Durable(quick.run));
            rt.lose_next_reply(CallName::Start);
            // guarantee: D19p
            let graph = match app.start(program::one_node_call(label("graph"))).await {
                StartOutcome::Started(started) => started,
                other => panic!("start graph: {other:?}"),
            };
            let graph = graph.run;
            workflow_runs.push(AnyWorkflow::Graph(graph.clone()));
            rt.lose_next_reply(CallName::Start);
            let start_keyed = async || {
                let call = program::quick_call(label("quick-keyed"));
                app.start_keyed(call, Once::forever("flt08-start-keyed"))
                    .await
            };
            // guarantee: D19p
            let started_keyed = match start_keyed().await {
                KeyedStartOutcome::Started(started) => started,
                other => panic!("a repaired keyed start: {other:?}"),
            };
            // The same keyed start made later is another call: it names the run of the earlier one.
            // Every call of a name has an arm of its own, so a call that lost no reply leaves an arm, and the end of
            // the runtime reports it.
            rt.lose_next_reply(CallName::Start);
            match start_keyed().await {
                KeyedStartOutcome::AlreadyStarted(later) => {
                    assert_eq!(later.run, started_keyed.run)
                }
                other => panic!("the same keyed start made later: {other:?}"),
            }
            workflow_runs.push(AnyWorkflow::Durable(started_keyed.run));
            rt.lose_next_reply(CallName::StartBatch);
            // guarantee: D19p
            let started_batch = match app
                .start_batch(vec![
                    program::quick_call(label("q1")),
                    program::quick_call(label("q2")),
                ])
                .await
            {
                perennial::BatchStartOutcome::BatchStarted(batch) => batch,
                other => panic!("start batch: {other:?}"),
            };
            // guarantee: S4
            assert_eq!(started_batch.answers.len(), 2, "{started_batch:?}");
            for answer in &started_batch.answers {
                workflow_runs.push(AnyWorkflow::Durable(answer.run.clone()));
            }

            rt.lose_next_reply(CallName::Signal);
            let first_signal = match app
                .signal(
                    &collector,
                    NUDGE.with(program::Nudge {
                        note: "first".to_owned(),
                    }),
                )
                .await
            {
                SignalOutcome::Signaled(signaled) => signaled,
                other => panic!("first signal: {other:?}"),
            };
            // guarantee: P8-8
            assert_eq!(&first_signal.run_id, collector.id());
            rt.lose_next_reply(CallName::Signal);
            let second_signal = match app
                .signal(
                    &collector,
                    NUDGE
                        .with(program::Nudge {
                            note: "second".to_owned(),
                        })
                        .dedup_key("flt08-second"),
                )
                .await
            {
                KeyedSignalOutcome::Signaled(signaled) => signaled,
                other => panic!("second signal: {other:?}"),
            };
            assert_eq!(&second_signal.run_id, collector.id());
            rt.lose_next_reply(CallName::Signal);
            let repeated = match app
                .signal(
                    &collector,
                    NUDGE
                        .with(program::Nudge {
                            note: "second".to_owned(),
                        })
                        .dedup_key("flt08-second"),
                )
                .await
            {
                KeyedSignalOutcome::Signaled(signaled) => signaled,
                other => panic!("repeated signal: {other:?}"),
            };
            assert_eq!(repeated.delivery, SignalDelivery::Duplicate, "{repeated:?}");

            let unique: BTreeSet<String> = task_ids.iter().map(task_key).collect();
            assert_eq!(unique.len(), 4, "task ids: {task_ids:?}");
            assert_eq!(task_ids.len(), 4, "task ids: {task_ids:?}");
            let expected_tasks: BTreeSet<String> = task_ids.iter().map(task_key).collect();
            assert_eq!(
                listed_task_runs(app).await,
                expected_tasks,
                "a call made a run that its answer does not name, or none"
            );
            let expected_workflows: BTreeSet<String> = workflow_runs
                .iter()
                .map(|run| workflow_key(&run.run_id()))
                .collect();
            assert_eq!(
                listed_workflow_runs(app).await,
                expected_workflows,
                "a start made another run than its answer names"
            );

            drive_until_ended(rt, &workflow_runs).await;
            for run in &workflow_runs {
                let waited = run.wait_text(app).await;
                run.check_completed(app, &waited).await;
                let events = match run {
                    AnyWorkflow::Durable(run) => invariants::history(app, run).await,
                    AnyWorkflow::Graph(run) => invariants::history(app, run).await,
                };
                assert_eq!(
                    started_event_count(&events),
                    1,
                    "start events of {:?}",
                    run.run_id()
                );
            }
            for (run, expected) in [
                (AnyWorkflow::Durable(collector.clone()), "collector"),
                (AnyWorkflow::Graph(graph.clone()), "graph"),
            ] {
                let text = run.wait_text(app).await;
                assert_eq!(
                    text,
                    invariants::completed_text(&Done {
                        label: expected.to_owned()
                    }),
                    "the value of {expected}"
                );
            }
            let labels = ["send", "keyed", "b1", "b2", "graph"];
            invariants::check_effects_once(&url, &effect_set(&[("echo", &labels)])).await;
            let expected_starts: std::collections::BTreeMap<invariants::BodyKey, usize> = labels
                .iter()
                .map(|key| (body_key("echo", key), 1))
                .collect();
            invariants::check_body_starts(&url, &expected_starts).await;
            let collector_events = invariants::history(app, &collector).await;
            let accepted = events_of(&collector_events, |event| {
                matches!(event, WorkflowRunEvent::SignalAccepted { .. })
            });
            assert_eq!(accepted, 2, "accepted signals: {accepted}");
            let consumed = events_of(&collector_events, |event| {
                matches!(event, WorkflowRunEvent::SignalConsumed { .. })
            });
            assert_eq!(consumed, 2);
            invariants::check_no_stuck_run(app).await;
            let _ = collector_events;
            Ok(())
        },
    )
    .await;
    if let Err(error) = scope {
        panic!("the test runtime: {error:?}");
    }
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_08_a_lost_reply_after_the_commit_gives_the_maybe_outcome_and_the_repair_keeps_the_run()
{
    let scenario = Scenario::start("unused", "flt08")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    set_database_url(&url);
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        program::definitions(),
        TestSettings::new(url.clone()),
        async |rt| -> Result<(), TestRuntimeReason> {
            let app = rt.app();
            let point = CrashPoint::AfterSendCommit;

            rt.crash_at(point);
            let lost_send = match app.send(program::echo_call(label("m-send"))).await {
                SendOutcome::MaybeSent(lost) => lost,
                other => panic!("lost send: {other:?}"),
            };
            assert_eq!(
                Reason::retry(&lost_send.reason),
                RetryCondition::OnlyAsRepeat
            );
            let repaired = match app.repeat(lost_send.clone()).await {
                SendOutcome::Sent(sent) => sent,
                other => panic!("repeat send: {other:?}"),
            };
            assert_eq!(repaired.run.id(), lost_send.run.id());
            let again = match app.repeat(lost_send.clone()).await {
                SendOutcome::Sent(sent) => sent,
                other => panic!("repeat send again: {other:?}"),
            };
            assert_eq!(again.run.id(), lost_send.run.id());

            rt.crash_at(point);
            let lost_keyed = match app
                .send_keyed(
                    program::echo_call(label("m-keyed")),
                    Once::forever("flt08-m-keyed"),
                )
                .await
            {
                KeyedSendOutcome::MaybeKeyedSent(lost) => lost,
                other => panic!("lost keyed send: {other:?}"),
            };
            assert_eq!(
                Reason::retry(&lost_keyed.reason),
                RetryCondition::SameCallAgain
            );
            let keyed_again = match app
                .send_keyed(
                    program::echo_call(label("m-keyed")),
                    Once::forever("flt08-m-keyed"),
                )
                .await
            {
                // A reply lost before the commit made no run, one lost after it did.
                KeyedSendOutcome::Sent(sent) => sent.run,
                KeyedSendOutcome::AlreadySent(already) => already.run,
                other => panic!("keyed send again: {other:?}"),
            };
            assert_eq!(keyed_again.id(), lost_keyed.run.id());
            let keyed_repeated = match app.repeat(lost_keyed.clone()).await {
                KeyedSendOutcome::Sent(sent) => sent.run,
                KeyedSendOutcome::AlreadySent(already) => already.run,
                other => panic!("repeat keyed send: {other:?}"),
            };
            assert_eq!(keyed_repeated.id(), lost_keyed.run.id());

            rt.crash_at(point);
            let lost_start = match app.start(program::quick_call(label("m-quick"))).await {
                StartOutcome::MaybeStarted(lost) => lost,
                other => panic!("lost start: {other:?}"),
            };
            assert_eq!(
                Reason::retry(&lost_start.reason),
                RetryCondition::OnlyAsRepeat
            );
            let started = match app.repeat(lost_start.clone()).await {
                StartOutcome::Started(started) => started,
                other => panic!("repeat start: {other:?}"),
            };
            assert_eq!(started.run.id(), lost_start.run.id());
            let started_again = match app.repeat(lost_start.clone()).await {
                StartOutcome::Started(started) => started,
                other => panic!("repeat start again: {other:?}"),
            };
            assert_eq!(started_again.run.id(), lost_start.run.id());
            rt.crash_at(point);
            let lost_graph = match app.start(program::one_node_call(label("m-graph"))).await {
                StartOutcome::MaybeStarted(lost) => lost,
                other => panic!("lost graph start: {other:?}"),
            };
            let graph_started = match app.repeat(lost_graph.clone()).await {
                StartOutcome::Started(started) => started,
                other => panic!("repeat graph start: {other:?}"),
            };
            assert_eq!(graph_started.run.id(), lost_graph.run.id());
            let graph_again = match app.repeat(lost_graph.clone()).await {
                StartOutcome::Started(started) => started,
                other => panic!("repeat graph start again: {other:?}"),
            };
            assert_eq!(graph_again.run.id(), lost_graph.run.id());

            rt.crash_at(point);
            let lost_keyed_start = match app
                .start_keyed(
                    program::quick_call(label("m-quick-keyed")),
                    Once::forever("flt08-m-start-keyed"),
                )
                .await
            {
                KeyedStartOutcome::MaybeKeyedStarted(lost) => lost,
                other => panic!("lost keyed start: {other:?}"),
            };
            let keyed_start_again = match app
                .start_keyed(
                    program::quick_call(label("m-quick-keyed")),
                    Once::forever("flt08-m-start-keyed"),
                )
                .await
            {
                KeyedStartOutcome::Started(started) => started.run,
                KeyedStartOutcome::AlreadyStarted(already) => already.run,
                other => panic!("keyed start again: {other:?}"),
            };
            assert_eq!(keyed_start_again.id(), lost_keyed_start.run.id());
            let keyed_start_repeated = match app.repeat(lost_keyed_start.clone()).await {
                KeyedStartOutcome::Started(started) => started.run,
                KeyedStartOutcome::AlreadyStarted(already) => already.run,
                other => panic!("repeat keyed start: {other:?}"),
            };
            assert_eq!(keyed_start_repeated.id(), lost_keyed_start.run.id());

            let workflow_runs = [
                AnyWorkflow::Durable(lost_start.run.clone()),
                AnyWorkflow::Graph(lost_graph.run.clone()),
                AnyWorkflow::Durable(lost_keyed_start.run.clone()),
            ];
            let expected_tasks: BTreeSet<String> =
                [task_key(lost_send.run.id()), task_key(lost_keyed.run.id())]
                    .into_iter()
                    .collect();
            assert_eq!(listed_task_runs(app).await, expected_tasks);
            let expected_workflows: BTreeSet<String> = workflow_runs
                .iter()
                .map(|run| workflow_key(&run.run_id()))
                .collect();
            assert_eq!(listed_workflow_runs(app).await, expected_workflows);

            drive_until_ended(rt, &workflow_runs).await;
            for run in &workflow_runs {
                let waited = run.wait_text(app).await;
                run.check_completed(app, &waited).await;
                let events = match run {
                    AnyWorkflow::Durable(run) => invariants::history(app, run).await,
                    AnyWorkflow::Graph(run) => invariants::history(app, run).await,
                };
                assert_eq!(
                    started_event_count(&events),
                    1,
                    "start events of {:?}",
                    run.run_id()
                );
            }
            let labels = ["m-send", "m-keyed", "m-graph"];
            invariants::check_effects_once(&url, &effect_set(&[("echo", &labels)])).await;
            let expected_starts: std::collections::BTreeMap<invariants::BodyKey, usize> = labels
                .iter()
                .map(|key| (body_key("echo", key), 1))
                .collect();
            invariants::check_body_starts(&url, &expected_starts).await;
            invariants::check_no_stuck_run(app).await;
            Ok(())
        },
    )
    .await;
    if let Err(error) = scope {
        panic!("the test runtime: {error:?}");
    }
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_08_repro_a_reply_lost_until_give_up_gives_the_maybe_outcome() {
    let scenario = Scenario::start("unused", "flt08")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    set_database_url(&url);
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        program::definitions(),
        TestSettings::new(url.clone()).give_up_after(Duration::from_secs(2)),
        async |rt| -> Result<(), TestRuntimeReason> {
            rt.lose_reply_until_give_up(CallName::Send);
            match rt
                .app()
                .send(program::echo_call(label("until-give-up")))
                .await
            {
                SendOutcome::MaybeSent(lost) => {
                    assert_eq!(Reason::retry(&lost.reason), RetryCondition::OnlyAsRepeat)
                }
                other => panic!("expected a maybe sent, got {other:?}"),
            }
            Ok(())
        },
    )
    .await;
    if let Err(error) = scope {
        panic!("the test runtime: {error:?}");
    }
    scenario.finish().expect("the scenario finishes clean");
}

enum ParseCase {
    Send,
    StartDurable,
    StartGraph,
}

async fn repro_stored_text(case: ParseCase) {
    let scenario = Scenario::start("unused", "flt08")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    set_database_url(&url);
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        program::definitions(),
        TestSettings::new(url.clone()),
        async |rt| -> Result<(), TestRuntimeReason> {
            let app = rt.app();
            rt.crash_at(CrashPoint::AfterSendCommit);
            match case {
                ParseCase::Send => {
                    let lost = match app.send(program::echo_call(label("parse-send"))).await {
                        SendOutcome::MaybeSent(lost) => lost,
                        other => panic!("expected a maybe send, got {other:?}"),
                    };
                    let parsed = program::Echo::parse_lost_send(&lost.to_text())
                        .expect("the stored text reads back");
                    let repeated = match app.repeat(parsed).await {
                        SendOutcome::Sent(sent) => sent,
                        other => panic!("repeat of the parsed send: {other:?}"),
                    };
                    assert_eq!(repeated.run.id(), lost.run.id());
                }
                ParseCase::StartDurable => {
                    let lost = match app.start(program::quick_call(label("parse-durable"))).await {
                        StartOutcome::MaybeStarted(lost) => lost,
                        other => panic!("expected a maybe start, got {other:?}"),
                    };
                    let parsed = program::Quick::parse_lost_start(&lost.to_text())
                        .expect("the stored text reads back");
                    let repeated = match app.repeat(parsed).await {
                        StartOutcome::Started(started) => started,
                        other => panic!("repeat of the parsed start: {other:?}"),
                    };
                    assert_eq!(repeated.run.id(), lost.run.id());
                }
                ParseCase::StartGraph => {
                    let lost = match app
                        .start(program::one_node_call(label("parse-graph")))
                        .await
                    {
                        StartOutcome::MaybeStarted(lost) => lost,
                        other => panic!("expected a maybe start, got {other:?}"),
                    };
                    let parsed = program::OneNode::parse_lost_start(&lost.to_text())
                        .expect("the stored text reads back");
                    let repeated = match app.repeat(parsed).await {
                        StartOutcome::Started(started) => started,
                        other => panic!("repeat of the parsed start: {other:?}"),
                    };
                    assert_eq!(repeated.run.id(), lost.run.id());
                }
            }
            Ok(())
        },
    )
    .await;
    if let Err(error) = scope {
        panic!("the test runtime: {error:?}");
    }
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_08_repro_the_stored_text_of_a_lost_send_reads_back_and_repeats() {
    repro_stored_text(ParseCase::Send).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_08_repro_the_stored_text_of_a_lost_durable_start_reads_back_and_repeats() {
    repro_stored_text(ParseCase::StartDurable).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_08_repro_the_stored_text_of_a_lost_graph_start_reads_back_and_repeats() {
    repro_stored_text(ParseCase::StartGraph).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_08_the_same_schedule_create_after_a_lost_reply_finds_the_schedule_of_the_first() {
    let scenario = Scenario::start("unused", "flt08sched")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    set_database_url(&url);
    let hourly = || {
        Schedule::new(
            "lost_create",
            program::echo_call(label("lost-create")),
            SchedulePattern::hourly(0, 0),
            chrono_tz::Tz::UTC,
            1,
        )
    };
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        program::definitions(),
        TestSettings::new(url).give_up_after(Duration::from_secs(2)),
        async |rt| -> Result<(), TestRuntimeReason> {
            let schedules = rt.app().schedules();
            rt.lose_reply_until_give_up(CallName::CreateSchedule);
            let lost = schedules.create(hourly(), "a lost create").await;
            let ScheduleCreateOutcome::MaybeScheduleCreated(maybe) = lost else {
                panic!("expected a maybe create, got {lost:?}");
            };
            assert_eq!(maybe.reason.retry(), RetryCondition::SameCallReadsTheState);

            let again = schedules.create(hourly(), "a lost create").await;

            let ScheduleCreateOutcome::ScheduleAlreadyCreated { name, next_fire_at } = again else {
                panic!("expected the schedule of the first create, got {again:?}");
            };
            assert_eq!(name, "lost_create");
            assert!(next_fire_at.is_some());
            Ok(())
        },
    )
    .await;
    if let Err(error) = scope {
        panic!("the test runtime: {error:?}");
    }
    scenario.finish().expect("the scenario finishes clean");
}
