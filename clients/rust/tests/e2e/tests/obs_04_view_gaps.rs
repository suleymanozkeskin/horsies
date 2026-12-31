//! Scenario OBS-04: the web UI run views over HTTP on live workers: the segment fill warning, the run key, the
//! wake-up turns and mismatch diff, and the wait line of a parent and of a quarantined run that holds a limit place.

use std::time::Duration;

use perennial::{
    CommandOutcome, KeyedStartOutcome, Once, QuarantineReason, RunningSteps, SignalOutcome,
    StartOutcome, StepKind, WebUi, WebUiRequest, WorkflowRunId,
};
use perennial_core::text_forms::WorkflowRunIdText;
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{wait_body_keys, wait_for_end};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::obs_ver_helpers::{wait_quarantined, wait_suspended_in};
use perennial_e2e::programs::claim_flow::{self, Claim, DECISION, Decision};
use perennial_e2e::programs::web_ui::{self, Go, LIMIT_NAME, WorkIn, WorkOut};
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

fn uuid_of(run: &WorkflowRunId) -> String {
    let text = run.to_string();
    let parsed = WorkflowRunIdText::parse(&text)
        .unwrap_or_else(|error| panic!("the run id text {text:?} does not parse: {error:?}"));
    parsed.0.to_string()
}

async fn get_json(web: &WebUi, path: &str) -> serde_json::Value {
    let answer = web.handle(WebUiRequest::get(path)).await;
    let body = String::from_utf8_lossy(&answer.body);
    assert_eq!(answer.status, 200, "{path}: {body}");
    serde_json::from_str(&body).unwrap_or_else(|error| panic!("{path}: {error}: {body}"))
}

async fn worker_id_of(url: &str, pid: u32) -> i32 {
    let client = ledger::connect(url)
        .await
        .unwrap_or_else(|error| panic!("connect the scenario database: {error}"));
    let pid = i32::try_from(pid).unwrap_or_else(|_| panic!("worker pid {pid} fits i32"));
    let row = client
        .query_one(
            "SELECT worker_id FROM perennial.perennial_workers WHERE pid = $1",
            &[&pid],
        )
        .await
        .unwrap_or_else(|error| panic!("worker row of pid {pid}: {error}"));
    row.get::<_, i32>(0)
}

fn started_durable(outcome: perennial::StartOutcome<web_ui::ChildRef>) -> web_ui::ChildRef {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other @ (StartOutcome::NotStarted(_) | StartOutcome::MaybeStarted(_)) => {
            panic!("start workflow run: {other:?}")
        }
    }
}

fn started_graph(outcome: perennial::StartOutcome<web_ui::GraphRef>) -> web_ui::GraphRef {
    match outcome {
        StartOutcome::Started(started) => started.run,
        other @ (StartOutcome::NotStarted(_) | StartOutcome::MaybeStarted(_)) => {
            panic!("start graph run: {other:?}")
        }
    }
}

fn keyed_child(outcome: KeyedStartOutcome<web_ui::ChildRef>) -> web_ui::ChildRef {
    match outcome {
        KeyedStartOutcome::Started(started) => started.run,
        KeyedStartOutcome::AlreadyStarted(_)
        | KeyedStartOutcome::KeyConflict(_)
        | KeyedStartOutcome::NotStarted(_)
        | KeyedStartOutcome::MaybeKeyedStarted(_) => panic!("start keyed durable run: {outcome:?}"),
    }
}

fn keyed_graph(outcome: KeyedStartOutcome<web_ui::GraphRef>) -> web_ui::GraphRef {
    match outcome {
        KeyedStartOutcome::Started(started) => started.run,
        KeyedStartOutcome::AlreadyStarted(_)
        | KeyedStartOutcome::KeyConflict(_)
        | KeyedStartOutcome::NotStarted(_)
        | KeyedStartOutcome::MaybeKeyedStarted(_) => panic!("start keyed graph run: {outcome:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_04_durable_detail_warns_near_the_segment_fill_level() {
    let mut scenario = Scenario::start(WORKER, "obs04_segfill")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(web_ui::definitions(), &url).expect("the producer");
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::WebUi, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let started = when_range_open(async || {
        app.start(web_ui::segment_call(WorkIn {
            label: "segment".to_owned(),
        }))
        .await
    })
    .await;
    let run = started_durable(started);
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    assert_eq!(
        end,
        Ok(WorkOut {
            label: "segment".to_owned()
        }),
        "the segment run did not complete"
    );
    let web = app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );
    let detail = get_json(&web, &format!("/api/workflows/{}", uuid_of(run.id()))).await;
    let warning = &detail["run"]["segment_fill_warning"];
    assert!(
        warning.is_object(),
        "the durable run view carries no segment fill warning: {detail}"
    );
    // guarantee: D52p
    assert!(
        warning["segment"].as_i64() == Some(1)
            && warning["steps_used"].as_i64() == Some(4)
            && warning["step_limit"].as_i64() == Some(4),
        "{warning}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_04_workflow_detail_shows_the_run_key() {
    let mut scenario = Scenario::start(WORKER, "obs04_runkey")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(web_ui::definitions(), &url).expect("the producer");
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::WebUi, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let web = app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );
    let key = Once::keep("obs04-run-key", Duration::from_secs(60 * 60));
    let started = app
        .start_keyed(
            web_ui::child_call(WorkIn {
                label: "keyed".to_owned(),
            }),
            key,
        )
        .await;
    let run = keyed_child(started);
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    assert_eq!(
        end,
        Ok(WorkOut {
            label: "keyed".to_owned()
        }),
        "the keyed durable run did not complete"
    );
    let detail = get_json(&web, &format!("/api/workflows/{}", uuid_of(run.id()))).await;
    let view = &detail["run"];
    // guarantee: E02p
    assert!(
        view["idempotency_key"].as_str() == Some("obs04-run-key")
            && view["idempotency_key_erased"].as_bool() == Some(false),
        "{view}"
    );

    let graph_key = Once::keep("obs04-graph-key", Duration::from_secs(60 * 60));
    let graph_started = app
        .start_keyed(web_ui::graph_call("keyed-graph"), graph_key)
        .await;
    let graph = keyed_graph(graph_started);
    let graph_uuid = uuid_of(graph.id());
    let graph_waiting = async || {
        let detail_now = get_json(&web, &format!("/api/workflows/{graph_uuid}")).await;
        let steps = detail_now["steps"].as_array()?;
        steps
            .iter()
            .any(|step| step["node_id"].as_str() == Some("approval"))
            .then_some(())
    };
    wait_until(
        graph_waiting,
        STEP_BOUND,
        "the keyed graph run waiting at approval",
    )
    .await;
    let active = get_json(&web, &format!("/api/workflows/{graph_uuid}")).await;
    let active_run = &active["run"];
    // guarantee: E02p
    assert!(
        active_run["idempotency_key"].as_str() == Some("obs04-graph-key")
            && active_run["state"].as_str() == Some("ACTIVE"),
        "{active_run}"
    );
    let sent = app
        .signal(
            &graph,
            web_ui::GO.with_match_key(
                Go {
                    label: "keyed-graph".to_owned(),
                },
                "keyed-graph",
            ),
        )
        .await;
    assert!(
        matches!(sent, SignalOutcome::Signaled(_)),
        "signal to the keyed graph: {sent:?}"
    );
    let graph_end = wait_for_end(&app, &graph, STEP_BOUND + Duration::from_secs(10)).await;
    assert_eq!(
        graph_end,
        Ok(WorkOut {
            label: "keyed-graph".to_owned()
        }),
        "the keyed graph run did not complete"
    );
    let finished = get_json(&web, &format!("/api/workflows/{graph_uuid}")).await;
    let finished_run = &finished["run"];
    // guarantee: E02p
    assert!(
        finished_run["idempotency_key"].as_str() == Some("obs04-graph-key")
            && finished_run["end_kind"].as_str() == Some("COMPLETED"),
        "{finished_run}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_04_durable_detail_shows_recorded_steps_wake_up_turns_and_mismatch_diff() {
    let mut scenario = Scenario::start(WORKER, "obs04_claimview")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(
        claim_flow::definitions(Mode::SharedAsync, Build::ClaimFirst),
        &url,
    )
    .expect("the producer");
    let worker = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode: Mode::SharedAsync,
                build: Build::ClaimFirst,
            },
            "build1",
            &[],
        )
        .expect("the build1 worker starts");
    let w1_pid = scenario.workers.pid(worker);
    let _w1_id = live_worker_id(&app, w1_pid).await;
    let started = when_range_open(async || {
        app.start(claim_flow::claim_flow_call(
            Mode::SharedAsync,
            Build::ClaimFirst,
            Claim {
                claim_id: "R7".to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other @ (StartOutcome::NotStarted(_) | StartOutcome::MaybeStarted(_)) => {
            panic!("start claim R7: {other:?}")
        }
    };
    wait_suspended_in(
        &app,
        &run,
        StepKind::WaitForFirst,
        "R7 waiting for its decision",
    )
    .await;
    wait_body_keys(&url, "review", &["R7"], 1).await;
    let _exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("build 1 stops");
    let second = scenario
        .workers
        .start(
            Selection {
                program: Program::ClaimFlow,
                mode: Mode::SharedAsync,
                build: Build::ClaimReordered,
            },
            "build2",
            &[],
        )
        .expect("the build2 worker starts");
    let w2_pid = scenario.workers.pid(second);
    let _w2_id = live_worker_id(&app, w2_pid).await;
    let sent = app
        .signal(
            &run,
            DECISION.with_match_key(
                Decision {
                    adjuster: "e04p".to_owned(),
                },
                "R7",
            ),
        )
        .await;
    assert!(
        matches!(sent, SignalOutcome::Signaled(_)),
        "signal to R7: {sent:?}"
    );
    let held = wait_quarantined(&app, &run, "R7 quarantined by the reordered build").await;
    assert_eq!(held.reason, QuarantineReason::JournalMismatch, "{held:?}");
    let web = app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );
    let detail = get_json(&web, &format!("/api/workflows/{}", uuid_of(run.id()))).await;
    let steps = detail["steps"].as_array().expect("steps list");
    let seqs: Vec<i64> = steps
        .iter()
        .map(|step| step["step_seq"].as_i64().expect("step seq"))
        .collect();
    let kinds: Vec<&str> = steps
        .iter()
        .map(|step| step["kind"].as_str().expect("step kind"))
        .collect();
    // guarantee: E04p
    assert!(
        seqs.windows(2).all(|pair| pair[0] <= pair[1])
            && kinds.first() == Some(&"QUEUED_TASK")
            && kinds.get(1) == Some(&"QUEUED_TASK")
            && kinds.get(2) == Some(&"QUEUED_TASK"),
        "{detail}"
    );
    // guarantee: E04p
    assert!(kinds.contains(&"WAIT_FOR_FIRST"), "{detail}");
    let detail_text = detail["run"]["quarantine_detail"].as_str();
    // guarantee: E04p
    assert!(
        detail["run"]["quarantine_reason"].as_str() == Some("JOURNAL_MISMATCH")
            && detail_text.is_some(),
        "{detail}"
    );
    let detail_text = detail_text.expect("quarantine detail");
    // guarantee: E04p
    // guarantee: D31p
    assert!(
        detail_text.contains("step 2")
            && detail_text.contains("ver02_assess")
            && detail_text.contains("ver02_review"),
        "{detail_text}"
    );
    let wake_ups = detail["wake_ups"].as_array().expect("wake_ups list");
    // guarantee: E04p
    assert!(
        !wake_ups.is_empty()
            && wake_ups.iter().all(|turn| turn.get("worker_id").is_some()
                && turn.get("ended_how").is_some()
                && turn.get("exit_kind").is_some()
                && turn.get("exit_value").is_some()),
        "{detail}"
    );
    let first_id = worker_id_of(&url, w1_pid).await;
    let second_id = worker_id_of(&url, w2_pid).await;
    let last = wake_ups.last().expect("last wake-up");
    // guarantee: E04p
    assert!(
        last["ended_how"].as_str() == Some("QUARANTINED_WORKFLOW_RUN")
            && last["worker_id"].as_i64() == Some(i64::from(second_id)),
        "{wake_ups:?}"
    );
    // guarantee: E04p
    assert!(
        wake_ups.iter().any(|turn| {
            matches!(turn["ended_how"].as_str(), Some("SUSPENDED" | "RE_ARMED"))
                && turn["worker_id"].as_i64() == Some(i64::from(first_id))
        }),
        "{wake_ups:?}"
    );
    let cancelled = app
        .cancel(&run, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_04_a_parent_waiting_on_a_quarantined_child_names_that_wait() {
    let mut scenario = Scenario::start(WORKER, "obs04_waitbad")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(web_ui::definitions(), &url).expect("the producer");
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::WebUi, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let web = app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );
    let started = when_range_open(async || {
        app.start(web_ui::wait_bad_call(WorkIn {
            label: "wait-bad".to_owned(),
        }))
        .await
    })
    .await;
    let run = started_graph(started);
    let child_id = wait_until(
        async || {
            let detail = get_json(&web, &format!("/api/workflows/{}", uuid_of(run.id()))).await;
            let steps = detail["steps"].as_array()?;
            for step in steps {
                if step["node_id"].as_str() != Some("bad") {
                    continue;
                }
                let candidate = step["child_workflow_run_id"].as_str()?;
                let child = get_json(&web, &format!("/api/workflows/{candidate}")).await;
                if child["run"]["state"].as_str() == Some("QUARANTINED") {
                    return Some(candidate.to_owned());
                }
            }
            None
        },
        STEP_BOUND,
        "the child quarantined",
    )
    .await;
    let detail = get_json(&web, &format!("/api/workflows/{}", uuid_of(run.id()))).await;
    let parent = &detail["run"];
    assert!(parent["state"].as_str() == Some("ACTIVE"), "{parent}");
    let wait = parent["wait_summary"].as_str();
    // guarantee: E05p
    assert!(
        wait.is_some_and(|text| text.contains("quarantined child")),
        "the parent run view has no wait-in-words on its quarantined child: {parent}"
    );
    let child = get_json(&web, &format!("/api/workflows/{child_id}")).await;
    let child_run = &child["run"];
    // guarantee: E05p
    assert_eq!(
        child_run["limit_place_warning"].as_str(),
        Some("limit place held by a quarantined run"),
        "{child_run}"
    );
    let holders = get_json(
        &web,
        &format!("/api/run-limits/{LIMIT_NAME}/runs?role=HOLDS_PLACE&key=EVERY_KEY"),
    )
    .await;
    let entries = holders["entries"].as_array().expect("entries list");
    let matching: Vec<_> = entries
        .iter()
        .filter(|entry| entry["run"]["run_id"].as_str() == Some(child_id.as_str()))
        .collect();
    // guarantee: E05p
    assert!(
        matching.len() == 1
            && matching[0]["line"].as_str() == Some("limit place held by a quarantined run"),
        "{holders}"
    );
    let cancelled = app
        .cancel(&run, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_04_durable_detail_warns_at_the_fill_level_and_not_below_it() {
    let mut scenario = Scenario::start(WORKER, "obs04_fill_level")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(web_ui::definitions(), &url).expect("the producer");
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::WebUi, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let web = app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );
    let mut warnings = Vec::new();
    for (name, call) in [
        ("below", web_ui::segment_below_call as fn(WorkIn) -> _),
        ("at", web_ui::segment_at_call as fn(WorkIn) -> _),
    ] {
        let run = started_durable(
            when_range_open(async || {
                app.start(call(WorkIn {
                    label: name.to_owned(),
                }))
                .await
            })
            .await,
        );
        let end = wait_for_end(&app, &run, STEP_BOUND).await;
        assert!(end.is_ok(), "{name}: {end:?}");
        let detail = get_json(&web, &format!("/api/workflows/{}", uuid_of(run.id()))).await;
        warnings.push(detail["run"]["segment_fill_warning"].clone());
    }
    // guarantee: D52p
    assert!(
        warnings[0].is_null(),
        "segment fill warning at the level: {warnings:?}"
    );
    let warning = &warnings[1];
    // guarantee: D52p
    assert!(
        warning["segment"].as_i64() == Some(1)
            && warning["steps_used"].as_i64() == Some(4)
            && warning["step_limit"].as_i64() == Some(5),
        "segment fill warning at the level: {warnings:?}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// The time from which a worker may claim the wake-up.
fn due_of(wake_up: &serde_json::Value) -> Option<chrono::DateTime<chrono::Utc>> {
    wake_up["due_at"]
        .as_str()
        .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
        .map(|time| time.to_utc())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_04_durable_view_names_the_wake_up_state() {
    let mut scenario = Scenario::start(WORKER, "obs04_wake_up_state")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(web_ui::definitions(), &url).expect("the producer");
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::WebUi, Mode::SharedAsync),
            "w1",
            &[(web_ui::ONE_SEAT_VARIABLE, "1")],
        )
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, pid).await;
    let web = app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );
    let wake_up_of = async |run: &web_ui::ChildRef| -> serde_json::Value {
        get_json(&web, &format!("/api/workflows/{}", uuid_of(run.id()))).await["run"]["wake_up"]
            .clone()
    };
    let start = async |call: fn(WorkIn) -> _, label: &str| -> web_ui::ChildRef {
        started_durable(
            when_range_open(async || {
                app.start(call(WorkIn {
                    label: label.to_owned(),
                }))
                .await
            })
            .await,
        )
    };

    let sleeper = start(web_ui::sleeper_call, "c").await;
    wait_until(
        async || {
            let wake_up = wake_up_of(&sleeper).await;
            let half_the_sleep = chrono::Utc::now() + web_ui::SLEEPER_SLEEP / 2;
            let parked = wake_up["queue_state"] == "WAITING"
                && due_of(&wake_up).is_some_and(|due| due > half_the_sleep);
            parked.then_some(())
        },
        STEP_BOUND,
        "the sleeper waiting for its due time",
    )
    .await;
    let held = start(web_ui::held_call, "a").await;
    wait_body_keys(&url, "obs04_held", &["a"], 1).await;
    let queued = start(web_ui::child_call, "b").await;

    let running = wake_up_of(&held).await;
    // guarantee: E05p
    assert_eq!(
        running["queue_state"], "CLAIMED",
        "wake-up of the held run: {running}"
    );
    let worker_id = i64::from(worker_id_of(&url, pid).await);
    // guarantee: E05p
    assert_eq!(
        running["worker_id"].as_i64(),
        Some(worker_id),
        "wake-up of the held run: {running}"
    );
    let waiting = wake_up_of(&queued).await;
    // guarantee: E05p
    assert_eq!(waiting["queue_state"], "WAITING", "{waiting}");
    // The queued run is due: it waits for the seat only.
    // guarantee: E05p
    assert!(
        due_of(&waiting).is_some_and(|due| due <= chrono::Utc::now()),
        "due time of the queued run: {waiting}"
    );
    let parked = wake_up_of(&sleeper).await;
    // The sleeping run waits as well, and its due time is the end of its sleep.
    // guarantee: E05p
    assert_eq!(parked["queue_state"], "WAITING", "{parked}");
    let due_at: chrono::DateTime<chrono::Utc> = ledger::connect(&url)
        .await
        .expect("a connection to the scenario database")
        .query_one(
            "SELECT due_at FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1::text::uuid AND step_seq = 1",
            &[&uuid_of(sleeper.id())],
        )
        .await
        .expect("the sleep step of the sleeper")
        .get(0);
    // guarantee: E05p
    assert_eq!(
        due_of(&parked),
        Some(due_at),
        "due time of the sleeping run: {parked}"
    );

    ledger::open_gate(&url, web_ui::HELD_GATE)
        .await
        .expect("the held gate opens");
    for run in [&held, &queued] {
        let end = wait_for_end(&app, run, STEP_BOUND).await;
        assert!(end.is_ok(), "{end:?}");
    }
    let cancelled = app
        .cancel(&sleeper, RunningSteps::StopRunningSteps, "obs04 end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let _ = wait_for_end(&app, &sleeper, STEP_BOUND).await;
    perennial_e2e::invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
