//! Scenario OBS-04: the web UI routes read against live workers, and published values with no worker running.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    CommandOutcome, PublishedReadAnswer, RunEndKind, RunId, RunningSteps, SignalOutcome,
    StartOutcome, StepFacts, StepKind, StepRun, TaskRunId, WaitAnswer, WaitError, WebUi,
    WebUiRequest, WorkerEntry, WorkflowCommand, WorkflowRef, WorkflowRunId,
    WorkflowRunQuarantinedCode, WorkflowRunState,
};
use perennial_core::text_forms::{TaskRunIdText, WorkflowRunIdText};
use perennial_e2e::harness::{
    Scenario, WorkerExit, live_worker_id, producer, wait_until, when_range_open,
};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants;
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::price_watch::{
    self as watch, PERSIST_GATE, QUOTE, QUOTE_COUNT, QuotesDone, WATCH, WatchIn, quote_gate,
};
use perennial_e2e::programs::web_ui::{self as obs, Go, WorkOut};
use perennial_e2e::selection::{Build, Mode, Program, Selection};
use serde_json::{Value, json};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const SKU: &str = "obs04watch";

async fn try_get_json(web: &WebUi, path: &str) -> Option<Value> {
    let answer = web.handle(WebUiRequest::get(path)).await;
    if answer.status != 200 {
        return None;
    }
    let value: Value = serde_json::from_slice(&answer.body).ok()?;
    value.is_object().then_some(value)
}

async fn get_json(web: &WebUi, path: &str) -> Value {
    let answer = web.handle(WebUiRequest::get(path)).await;
    assert_eq!(answer.status, 200, "{path}: {answer:?}");
    let value: Value =
        serde_json::from_slice(&answer.body).unwrap_or_else(|cause| panic!("{path}: {cause}"));
    assert!(value.is_object(), "{path}: {value}");
    value
}

/// The published values that the run detail at `path` shows, with no time.
async fn shown_values(web: &WebUi, path: &str) -> Vec<Value> {
    let detail = get_json(web, path).await;
    detail["published_values"]
        .as_array()
        .unwrap_or_else(|| panic!("{path}: no list of published values: {detail}"))
        .iter()
        .map(|value| {
            json!({
                "name": value["name"],
                "publish_count": value["publish_count"],
                "value": value["value"],
            })
        })
        .collect()
}

/// The load of the worker process `pid` over the last hour holds its snapshots: each has the seats of its facts.
async fn assert_worker_load(app: &perennial::Client, web: &WebUi, pid: u32) {
    let health = app.ops().health().await.expect("the health report");
    let seats: Vec<u32> = health
        .workers
        .iter()
        .filter_map(|entry| match entry {
            WorkerEntry::Reported(facts) if facts.pid == pid => Some(facts.seats_total),
            WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
        })
        .collect();
    let listed = get_json(web, "/api/workers").await;
    let number = listed["workers"]
        .as_array()
        .unwrap_or_else(|| panic!("no list of workers: {listed}"))
        .iter()
        .find(|worker| worker["snapshot"]["pid"] == json!(pid))
        .and_then(|worker| worker["worker_id"].as_i64())
        .unwrap_or_else(|| panic!("no worker of pid {pid}: {listed}"));
    let load = get_json(web, &format!("/api/workers/{number}/history?window=HOUR")).await;
    let loaded: BTreeSet<u64> = load["points"]
        .as_array()
        .unwrap_or_else(|| panic!("no list of points: {load}"))
        .iter()
        .filter_map(|point| point["seats"].as_u64())
        .collect();
    // guarantee: O17
    assert_eq!(
        loaded,
        seats.iter().copied().map(u64::from).collect(),
        "{load}"
    );
    assert_eq!(seats.len(), 1, "{seats:?}");
}

fn workflow_uuid(id: &WorkflowRunId) -> uuid::Uuid {
    let text = id.to_string();
    WorkflowRunIdText::parse(&text)
        .unwrap_or_else(|cause| panic!("workflow run text {text:?}: {cause}"))
        .0
}

fn task_uuid(id: &TaskRunId) -> uuid::Uuid {
    let text = id.to_string();
    TaskRunIdText::parse(&text)
        .unwrap_or_else(|cause| panic!("task run text {text:?}: {cause}"))
        .0
}

fn workflow_id_of_json(text: &str) -> WorkflowRunId {
    text.parse::<WorkflowRunId>()
        .unwrap_or_else(|cause| panic!("workflow run id {text:?}: {cause}"))
}

fn web_state_name(state: &WorkflowRunState) -> &'static str {
    match state {
        WorkflowRunState::Open(open) => match open.code {
            perennial::WorkflowRunOpenCode::Active => "ACTIVE",
            perennial::WorkflowRunOpenCode::Ending => "ENDING",
        },
        WorkflowRunState::Paused(_) => "PAUSED",
        WorkflowRunState::Quarantined(quarantined) => match quarantined.code {
            WorkflowRunQuarantinedCode::Quarantined => "QUARANTINED",
            WorkflowRunQuarantinedCode::QuarantinedWhileEnding => "QUARANTINED_WHILE_ENDING",
        },
        WorkflowRunState::QuarantinedWhilePaused(_) => "QUARANTINED_WHILE_PAUSED",
        WorkflowRunState::Ended(ended) => match ended.end {
            RunEndKind::Completed => "COMPLETED",
            RunEndKind::Failed => "FAILED",
            RunEndKind::Cancelled => "CANCELLED",
            RunEndKind::DeadlinePassed => "DEADLINE_PASSED",
        },
    }
}

fn command_text(command: WorkflowCommand) -> &'static str {
    match command {
        WorkflowCommand::Pause => "PAUSE",
        WorkflowCommand::Resume => "RESUME",
        WorkflowCommand::Unblock => "UNBLOCK",
        WorkflowCommand::Fail => "FAIL",
        WorkflowCommand::Cancel => "CANCEL",
        WorkflowCommand::RequestEnd => "REQUEST_END",
        WorkflowCommand::MoveToVersion => "MOVE_TO_VERSION",
    }
}

async fn ended_steps_of_kind<W: WorkflowRef>(
    app: &perennial::Client,
    run: &W,
    kind: StepKind,
) -> usize {
    invariants::steps(app, run)
        .await
        .iter()
        .filter(|step| matches!(step, StepFacts::Ended(ended) if ended.kind == kind))
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_04_published_values_read_with_no_worker_through_app_sql_and_the_task_route() {
    let mut scenario = Scenario::start(WORKER, "obs04_pub")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::PriceWatch,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(watch::definitions(Mode::SharedAsync), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;
    let started = when_range_open(async || {
        app.start(watch::price_watch_call(
            Mode::SharedAsync,
            WatchIn {
                sku: SKU.to_owned(),
                oversize: false,
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start price_watch: {other:?}"),
    };
    wait_until(
        async || (ended_steps_of_kind(&app, &run, StepKind::WaitForFirst).await >= 1).then_some(()),
        STEP_BOUND,
        "the wait for quote 1 ended",
    )
    .await;
    for number in 2..=QUOTE_COUNT {
        ledger::open_gate(&url, &quote_gate(number))
            .await
            .expect("the quote gate opens");
        wait_until(
            async || {
                (ended_steps_of_kind(&app, &run, StepKind::WaitForFirst).await
                    >= usize::try_from(number).expect("the quote number fits"))
                .then_some(())
            },
            STEP_BOUND,
            &format!("the wait for quote {number} ended"),
        )
        .await;
    }
    ledger::open_gate(&url, PERSIST_GATE)
        .await
        .expect("the persist gate opens");
    let end = wait_for_end(&app, &run, STEP_BOUND + Duration::from_secs(10)).await;
    assert!(end.is_ok(), "{end:?}");

    let steps = invariants::steps(&app, &run).await;
    let send_steps: Vec<_> = steps
        .iter()
        .filter(|step| step.kind() == StepKind::Send)
        .collect();
    assert_eq!(send_steps.len(), 1, "{send_steps:?}");
    let task_id: TaskRunId = match send_steps[0] {
        StepFacts::Ended(ended) => match &ended.run {
            StepRun::StepHasRun(made) => match &made.run_id {
                RunId::Task(id) => id.clone(),
                RunId::Workflow(id) => panic!("the send step made the workflow run {id}"),
            },
            StepRun::StepHasNoRun => panic!("the send step made no run"),
        },
        other => panic!("send step facts: {other:?}"),
    };
    let feed = watch::quote_feed_ref(task_id.clone());
    let feed_end = match app.wait(&feed, Duration::from_secs(10)).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the quote feed did not complete: {other:?}"),
    };
    assert_eq!(
        feed_end,
        QuotesDone {
            sku: SKU.to_owned()
        },
        "quote_feed end"
    );

    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the worker stops");
    assert!(
        matches!(exit, WorkerExit::Code(0)),
        "{exit:?}: {}",
        scenario.workers.get(worker).log_tail()
    );
    assert_eq!(
        scenario
            .workers
            .get(worker)
            .leaked_children()
            .expect("check leaked children"),
        Vec::<u32>::new(),
        "w1 left child processes"
    );

    let watched = app.published(&run, WATCH).await;
    // guarantee: E07p
    assert_eq!(
        watched,
        Ok(PublishedReadAnswer::Published(2)),
        "published watch"
    );
    let quoted = app.published(&feed, QUOTE).await;
    // guarantee: E07p
    assert_eq!(
        quoted,
        Ok(PublishedReadAnswer::Published(QUOTE_COUNT)),
        "published quote"
    );

    let run_uuid = workflow_uuid(run.id());
    let feed_uuid = task_uuid(feed.id());
    let client = ledger::connect(&url)
        .await
        .expect("connect for published rows");
    let workflow_rows = client
        .query(
            "SELECT vn.name, pv.publish_count::bigint, pv.step_seq::bigint \
             FROM perennial.perennial_workflow_run_published_values pv \
             JOIN perennial.perennial_value_names vn USING (value_name_id) \
             WHERE pv.workflow_run_id = $1",
            &[&run_uuid],
        )
        .await
        .expect("the workflow published rows");
    let task_rows = client
        .query(
            "SELECT vn.name, pv.publish_count::bigint, octet_length(pv.value)::bigint \
             FROM perennial.perennial_task_run_published_values pv \
             JOIN perennial.perennial_value_names vn USING (value_name_id) \
             WHERE pv.task_run_id = $1",
            &[&feed_uuid],
        )
        .await
        .expect("the task published rows");
    assert_eq!(workflow_rows.len(), 1, "{workflow_rows:?}");
    assert_eq!(workflow_rows[0].get::<_, String>(0), "dur04_watch");
    assert_eq!(workflow_rows[0].get::<_, i64>(1), 2);
    assert!(workflow_rows[0].get::<_, i64>(2) > 0);
    assert_eq!(task_rows.len(), 1, "{task_rows:?}");
    assert_eq!(task_rows[0].get::<_, String>(0), "dur04_quote");
    assert_eq!(task_rows[0].get::<_, i64>(1), QUOTE_COUNT);
    // guarantee: E07p
    assert!(task_rows[0].get::<_, i64>(2) > 0, "{task_rows:?}");

    let web = app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );
    // guarantee: E07p
    assert_eq!(
        shown_values(&web, &format!("/api/tasks/{feed_uuid}")).await,
        [json!({
            "name": "dur04_quote",
            "publish_count": QUOTE_COUNT,
            "value": {"kind": "shown", "json": QUOTE_COUNT.to_string()},
        })]
    );
    // guarantee: E07p
    assert_eq!(
        shown_values(&web, &format!("/api/workflows/{run_uuid}")).await,
        [json!({
            "name": "dur04_watch",
            "publish_count": 2,
            "value": {"kind": "shown", "json": "2"},
        })]
    );

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_04_web_routes_read_live_graph_durable_task_and_quarantine_records() {
    let mut scenario = Scenario::start(WORKER, "obs04_web")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::WebUi,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(obs::definitions(), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;
    let web = app.ops().web_ui(
        perennial::WebAccess::checked_by(|_| async {
            Ok(perennial::WebAccessLevel::ViewAndCommand)
        }),
        false,
    );
    assert_worker_load(&app, &web, worker_pid).await;
    let label = "obs04-order-1";
    let started = when_range_open(async || app.start(obs::graph_call(label)).await).await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start obs04_graph: {other:?}"),
    };
    let run_uuid = workflow_uuid(run.id()).to_string();
    let run_text = run.id().to_string();

    let active = wait_until(
        async || {
            let detail = try_get_json(&web, &format!("/api/workflows/{run_uuid}")).await?;
            let _graph = detail.get("graph")?.as_array()?;
            let steps = detail.get("steps")?.as_array()?;
            let has_approval = steps
                .iter()
                .any(|step| step.get("node_id").and_then(Value::as_str) == Some("approval"));
            has_approval.then_some(detail)
        },
        STEP_BOUND,
        "the graph detail while approval waits",
    )
    .await;
    let graph_nodes = active["graph"].as_array().expect("the graph nodes");
    let mut by_node: BTreeMap<String, &Value> = BTreeMap::new();
    for node in graph_nodes {
        let node_id = node["node_id"].as_str().expect("a node id").to_owned();
        let _previous = by_node.insert(node_id, node);
    }
    let expected_nodes: BTreeSet<String> = ["approval", "nap", "child", "finish"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let found_nodes: BTreeSet<String> = by_node.keys().cloned().collect();
    assert_eq!(found_nodes, expected_nodes, "{by_node:?}");
    let kinds: Vec<&str> = ["approval", "nap", "child", "finish"]
        .iter()
        .map(|name| by_node[*name]["kind"].as_str().expect("a node kind"))
        .collect();
    assert_eq!(
        kinds,
        vec!["SIGNAL_WAIT", "SLEEP", "CHILD_WORKFLOW", "TASK"],
        "{by_node:?}"
    );
    assert_eq!(
        by_node["nap"]["depends_on"],
        json!([{"from_step_seq": by_node["approval"]["step_seq"], "allow_failure": false}])
    );
    assert_eq!(
        by_node["child"]["depends_on"],
        json!([{"from_step_seq": by_node["nap"]["step_seq"], "allow_failure": false}])
    );
    assert_eq!(
        by_node["finish"]["depends_on"],
        json!([{"from_step_seq": by_node["child"]["step_seq"], "allow_failure": false}])
    );
    // guarantee: E03p
    assert_eq!(graph_nodes.len(), 4, "{graph_nodes:?}");

    let state = app.state(&run).await.expect("state of obs04_graph");
    let active_run = &active["run"];
    // guarantee: O17
    assert_eq!(
        active_run["state"].as_str(),
        Some(web_state_name(&state.state)),
        "{active_run:?}"
    );
    assert_eq!(
        active_run["version"].as_i64(),
        Some(i64::from(state.workflow_version))
    );
    assert_eq!(
        active_run["workflow_name"].as_str(),
        Some(state.workflow_name.as_str())
    );
    assert!(!active_run["deadline"].is_null(), "{active_run:?}");
    let times = ledger::connect(&url)
        .await
        .expect("a connection to the scenario database")
        .query_one(
            "SELECT deadline, due_at FROM perennial.perennial_workflow_runs WHERE id = $1::text::uuid",
            &[&workflow_uuid(run.id()).to_string()],
        )
        .await
        .expect("the run row");
    let deadline: chrono::DateTime<chrono::Utc> = times.get(0);
    let due_at: chrono::DateTime<chrono::Utc> = times.get(1);
    let shown = active_run["deadline"]
        .as_str()
        .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok());
    // guarantee: E02p
    assert_eq!(
        shown.map(|time| time.to_utc()),
        Some(deadline),
        "shown run deadline: {active_run:?}"
    );
    // The deadline counts from the time at which the first wake-up may run.
    // guarantee: E02p
    assert_eq!(
        (deadline - due_at).to_std().ok(),
        Some(perennial_e2e::programs::common::WORKFLOW_DEADLINE),
    );
    let active_commands: BTreeSet<String> = active_run["allowed_commands"]
        .as_array()
        .expect("allowed commands")
        .iter()
        .map(|command| command.as_str().expect("a command").to_owned())
        .collect();
    let expected_commands: BTreeSet<String> = state
        .allowed_commands
        .iter()
        .map(|command| command_text(*command).to_owned())
        .collect();
    assert_eq!(active_commands, expected_commands);

    let sent = app
        .signal(
            &run,
            obs::GO.with_match_key(
                Go {
                    label: label.to_owned(),
                },
                label,
            ),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");

    let both = wait_until(
        async || {
            let detail = try_get_json(&web, &format!("/api/workflows/{run_uuid}")).await?;
            let steps = detail.get("steps")?.as_array()?;
            let child_step = steps
                .iter()
                .find(|step| step.get("node_id").and_then(Value::as_str) == Some("child"))?;
            let child_id = child_step
                .get("child_workflow_run_id")?
                .as_str()?
                .to_owned();
            let child = try_get_json(&web, &format!("/api/workflows/{child_id}")).await?;
            Some(json!({"parent": detail, "child": child, "child_id": child_id}))
        },
        STEP_BOUND,
        "the child durable run linked from its graph node",
    )
    .await;
    let child_detail = &both["child"];
    let child_id = both["child_id"].as_str().expect("the child id").to_owned();
    let child_run_json = &child_detail["run"];
    // guarantee: E03p
    assert_eq!(
        child_run_json["workflow_name"].as_str(),
        Some("obs04_child"),
        "{child_run_json}"
    );
    // guarantee: E03p
    assert_eq!(
        child_run_json["workflow_run_id"].as_str(),
        Some(child_id.as_str()),
        "{child_run_json}"
    );

    let end = wait_for_end(&app, &run, STEP_BOUND + Duration::from_secs(10)).await;
    assert_eq!(
        end,
        Ok(WorkOut {
            label: label.to_owned()
        }),
        "obs04_graph end"
    );
    // The child ended before its parent: its state is the same in two reads one after the other.
    let ended_child = get_json(&web, &format!("/api/workflows/{child_id}")).await;
    let child_ref = obs::child_ref(workflow_id_of_json(&child_id));
    let child_state = app.state(&child_ref).await.expect("state of obs04_child");
    // guarantee: O17
    assert_eq!(
        ended_child["run"]["state"].as_str(),
        Some(web_state_name(&child_state.state)),
        "{ended_child:?}"
    );
    let final_detail = get_json(&web, &format!("/api/workflows/{run_uuid}")).await;
    let final_run = &final_detail["run"];
    let final_state = app.state(&run).await.expect("final state of obs04_graph");
    // guarantee: O17
    assert_eq!(
        final_run["state"].as_str(),
        Some(web_state_name(&final_state.state)),
        "{final_run:?}"
    );
    // guarantee: O17
    assert_eq!(
        final_run["end_kind"].as_str(),
        Some("COMPLETED"),
        "{final_run:?}"
    );
    let final_steps = final_detail["steps"].as_array().expect("the final steps");
    let node_order: Vec<&str> = final_steps
        .iter()
        .map(|step| step["node_id"].as_str().expect("a node id"))
        .collect();
    assert_eq!(
        node_order,
        vec!["approval", "nap", "child", "finish"],
        "{final_steps:?}"
    );
    let app_steps = invariants::steps(&app, &run).await;
    // guarantee: O17
    assert_eq!(
        final_steps.len(),
        app_steps.len(),
        "{final_steps:?} / {app_steps:?}"
    );
    let mut final_by_node: BTreeMap<String, &Value> = BTreeMap::new();
    for step in final_steps {
        let node_id = step["node_id"].as_str().expect("a node id").to_owned();
        let _previous = final_by_node.insert(node_id, step);
    }
    let wait_seqs: Vec<i32> = ["approval", "nap"]
        .iter()
        .map(|node| {
            i32::try_from(
                final_by_node[*node]["step_seq"]
                    .as_i64()
                    .expect("a step seq"),
            )
            .expect("the step seq fits i32")
        })
        .collect();
    let run_raw = workflow_uuid(run.id());
    let client = ledger::connect(&url).await.expect("connect for due times");
    let due_rows = client
        .query(
            "SELECT step_seq, due_at FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = ANY($2::int[])",
            &[&run_raw, &wait_seqs],
        )
        .await
        .expect("the wait due rows");
    let due_by_seq: BTreeMap<i32, chrono::DateTime<chrono::Utc>> = due_rows
        .iter()
        .map(|row| {
            (
                row.get::<_, i32>(0),
                row.get::<_, chrono::DateTime<chrono::Utc>>(1),
            )
        })
        .collect();
    assert_eq!(due_by_seq.len(), wait_seqs.len(), "{due_by_seq:?}");
    for node in ["approval", "nap"] {
        let due_text = final_by_node[node]["due_at"]
            .as_str()
            .expect("a due_at text");
        let seq = i32::try_from(
            final_by_node[node]["step_seq"]
                .as_i64()
                .expect("a step seq"),
        )
        .expect("the step seq fits i32");
        let parsed = chrono::DateTime::parse_from_rfc3339(due_text)
            .unwrap_or_else(|cause| panic!("{node} due_at {due_text:?}: {cause}"))
            .with_timezone(&chrono::Utc);
        // guarantee: E03p
        assert_eq!(parsed, due_by_seq[&seq], "{node}: {due_text}");
    }

    let finish_step = final_steps.last().expect("the finish step");
    let task_id = finish_step["task_run_id"]
        .as_str()
        .expect("the task run id");
    let task_detail = get_json(&web, &format!("/api/tasks/{task_id}")).await;
    let task_run = &task_detail["run"];
    // guarantee: O17
    assert_eq!(
        task_run["task_run_id"].as_str(),
        Some(task_id),
        "{task_run:?}"
    );
    // guarantee: O17
    assert_eq!(
        task_run["task_name"].as_str(),
        Some("obs04_step"),
        "{task_run:?}"
    );
    let attempts = task_detail["attempts"].as_array().expect("the attempts");
    // guarantee: O17
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    // guarantee: O17
    assert_eq!(
        attempts[0]["status"],
        json!({"kind": "final", "outcome": "COMPLETED"}),
        "{attempts:?}"
    );
    let listed_tasks = get_json(&web, "/api/tasks?task_name=obs04_step").await;
    let listed_task_ids: Vec<&str> = listed_tasks["entries"]
        .as_array()
        .expect("the task entries")
        .iter()
        .map(|entry| entry["task_run_id"].as_str().expect("a task run id"))
        .collect();
    // guarantee: O17
    assert!(listed_task_ids.contains(&task_id), "{listed_task_ids:?}");
    let listed_flows = get_json(&web, "/api/workflows?workflow_name=obs04_graph").await;
    let listed_flow_ids: Vec<&str> = listed_flows["entries"]
        .as_array()
        .expect("the workflow entries")
        .iter()
        .map(|entry| {
            entry["workflow_run_id"]
                .as_str()
                .expect("a workflow run id")
        })
        .collect();
    // guarantee: O17
    assert!(
        listed_flow_ids.contains(&run_text.as_str()),
        "{listed_flow_ids:?}"
    );

    let bad_started = when_range_open(async || app.start(obs::bad_call("obs04-bad")).await).await;
    let bad_run = match bad_started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start obs04_bad: {other:?}"),
    };
    let bad_text = bad_run.id().to_string();
    let held = wait_until(
        async || {
            let page = try_get_json(&web, "/api/quarantines").await?;
            page["entries"]
                .as_array()?
                .iter()
                .find(|entry| entry["workflow_run_id"].as_str() == Some(bad_text.as_str()))
                .cloned()
        },
        STEP_BOUND,
        "the quarantined run on /api/quarantines",
    )
    .await;
    let bad_state = app.state(&bad_run).await.expect("state of obs04_bad");
    let bad_quarantine = match &bad_state.state {
        WorkflowRunState::Quarantined(quarantined)
            if quarantined.code == WorkflowRunQuarantinedCode::Quarantined =>
        {
            &quarantined.quarantine
        }
        other => panic!("obs04_bad state: {other:?}"),
    };
    assert_eq!(
        bad_quarantine.reason,
        perennial::QuarantineReason::WorkflowCodeRaised
    );
    // guarantee: O17
    assert_eq!(
        held["reason"].as_str(),
        Some("WORKFLOW_CODE_RAISED"),
        "{held}"
    );
    let cancelled = app
        .cancel(&bad_run, RunningSteps::StopRunningSteps, "obs04 end")
        .await;
    assert!(
        matches!(&cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let bad_end = wait_for_end(&app, &bad_run, STEP_BOUND).await;
    assert!(
        matches!(bad_end, Err(WaitError::NotCompleted(_))),
        "{bad_end:?}"
    );
    let after = get_json(&web, "/api/quarantines").await;
    let after_ids: Vec<&str> = after["entries"]
        .as_array()
        .expect("the quarantine entries")
        .iter()
        .map(|entry| {
            entry["workflow_run_id"]
                .as_str()
                .expect("a workflow run id")
        })
        .collect();
    // guarantee: O17
    assert!(!after_ids.contains(&bad_text.as_str()), "{after_ids:?}");

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
