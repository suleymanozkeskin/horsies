//! Scenario OBS-01 JSON logs: JSON log lines of a live worker name the task run, its step, the wake-up and the worker.

use perennial::{
    CommandOutcome, RunId, StartOutcome, StepFacts, StepKind, StepRun, TaskRunId, WakeUpEndCode,
    WorkflowRunEvent,
};
use perennial_core::text_forms::TaskRunIdText;
use perennial_e2e::flt_helpers::start_run;
use perennial_e2e::harness::{
    Scenario, WORKER_STOP_BOUND, WorkerExit, live_worker_id, producer, try_wait_until,
    when_range_open,
};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::obs_ver_helpers::wait_quarantined;
use perennial_e2e::programs::observed_logs::{self as program, LogIn, LogOut};
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const LABEL: &str = "e13p";
const CLEAN_EXIT: i32 = 0;
const WORKER_LOGGER: &str = "perennial.worker";
const BOOT_LINE_START: &str = "worker boot: ";
/// The boot line that is no step: it names the stop grace that the process supervisor has to give.
const STOP_GRACE_LINE_START: &str = "worker boot: a graceful stop takes at most ";
/// The steps of a worker boot, in their order. The worker logs one line for each step.
const BOOT_STEPS: [&str; 10] = [
    "memory_fit",
    "database_start",
    "connection_fit",
    "registration",
    "beat_runtime",
    "partition_coverage",
    "app_outbox_relays",
    "notices",
    "children",
    "serving",
];

fn json_lines(text: &str) -> Vec<serde_json::Map<String, serde_json::Value>> {
    text.lines()
        .filter(|line| line.starts_with('{'))
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(line)
                .unwrap_or_else(|cause| panic!("log line {line:?}: {cause}"))
                .as_object()
                .unwrap_or_else(|| panic!("the JSON log line is not an object: {line:?}"))
                .clone()
        })
        .collect()
}

fn lines_with<'a>(
    lines: &'a [serde_json::Map<String, serde_json::Value>],
    field: &str,
    value: &str,
) -> Vec<&'a serde_json::Map<String, serde_json::Value>> {
    lines
        .iter()
        .filter(|line| line.get(field).and_then(|item| item.as_str()) == Some(value))
        .collect()
}

fn message_of(line: &serde_json::Map<String, serde_json::Value>) -> String {
    line.get("message")
        .and_then(|item| item.as_str())
        .unwrap_or("")
        .to_owned()
}

fn text_of(line: &serde_json::Map<String, serde_json::Value>, field: &str) -> Option<String> {
    line.get(field)
        .and_then(|item| item.as_str())
        .map(str::to_owned)
}

fn number_of(line: &serde_json::Map<String, serde_json::Value>, field: &str) -> Option<u64> {
    line.get(field).and_then(|item| item.as_u64())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_01_json_log_lines_name_the_task_run_and_the_worker_in_the_api_text_form() {
    let mut scenario = Scenario::start(WORKER, "obs01_logs")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::ObservedLogs,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let log_path = scenario.workers.get(worker).log_path().to_path_buf();
    let app = producer(program::definitions(), &url).expect("the app");
    let worker_id = live_worker_id(&app, worker_pid).await;
    let started = when_range_open(async || {
        app.start(program::duty_call(LogIn {
            label: LABEL.to_owned(),
        }))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("start duty: {other:?}"),
    };
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    // guarantee: E13p
    assert_eq!(
        end,
        Ok(LogOut {
            label: LABEL.to_owned(),
            timed_out: true
        }),
        "duty end"
    );

    let steps = invariants::steps(&app, &run).await;
    let task_steps: Vec<_> = steps
        .iter()
        .filter(|step| step.kind() == StepKind::Task)
        .collect();
    assert_eq!(task_steps.len(), 1, "{steps:?}");
    let task_id: TaskRunId = match task_steps[0] {
        StepFacts::Ended(ended) => match &ended.run {
            StepRun::StepHasRun(made) => match &made.run_id {
                RunId::Task(id) => id.clone(),
                RunId::Workflow(id) => panic!("the task step made the workflow run {id}"),
            },
            StepRun::StepHasNoRun => panic!("the task step made no run"),
        },
        other => panic!("task step facts: {other:?}"),
    };
    let task_text = task_id.to_string();
    let worker_text = worker_id.to_string();
    let raw_task = TaskRunIdText::parse(&task_text)
        .unwrap_or_else(|cause| panic!("task run text {task_text:?}: {cause}"))
        .0;

    let drained = app.ops().drain_worker(&worker_id, "log fields").await;
    assert!(
        matches!(&drained, CommandOutcome::Applied { .. }),
        "{drained:?}"
    );
    let stopped = try_wait_until(
        async || {
            let alive = scenario
                .workers
                .get(worker)
                .alive()
                .expect("poll the worker");
            (!alive).then_some(())
        },
        WORKER_STOP_BOUND,
    )
    .await;
    assert!(
        stopped.is_some(),
        "the drained worker did not stop: {}",
        scenario.workers.get(worker).log_tail()
    );
    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the worker exits");
    assert!(
        matches!(exit, WorkerExit::Code(CLEAN_EXIT)),
        "{exit:?}: {}",
        scenario.workers.get(worker).log_tail()
    );

    let text = std::fs::read_to_string(&log_path)
        .unwrap_or_else(|cause| panic!("read the log {}: {cause}", log_path.display()));
    let lines = json_lines(&text);
    let task_lines = lines_with(&lines, "task_run_id", &task_text);
    let worker_lines = lines_with(&lines, "worker_id", &worker_text);
    // guarantee: E13p
    assert!(
        task_text.starts_with("tr_") && task_text != raw_task.to_string(),
        "{task_text}"
    );
    // guarantee: E13p
    assert!(worker_text.starts_with("wk_"), "{worker_text}");
    // guarantee: E13p
    assert!(
        !task_lines.is_empty(),
        "{:?}",
        lines
            .iter()
            .filter_map(|line| line.get("task_run_id").map(|value| value.to_string()))
            .collect::<Vec<_>>()
    );
    let timeout_lines: Vec<_> = task_lines
        .iter()
        .copied()
        .filter(|line| message_of(line).to_lowercase().contains("timeout"))
        .collect();
    assert!(!timeout_lines.is_empty(), "{task_lines:?}");
    // guarantee: E13p
    assert!(
        timeout_lines[0]
            .get("task_run_id")
            .and_then(|item| item.as_str())
            == Some(task_text.as_str())
            && timeout_lines[0]
                .get("attempt")
                .and_then(|item| item.as_i64())
                == Some(1),
        "{:?}",
        timeout_lines[0]
    );
    // guarantee: E13p
    assert_eq!(
        text_of(timeout_lines[0], "workflow_run_id"),
        Some(run.id().to_string()),
        "{:?}",
        timeout_lines[0]
    );
    // guarantee: E13p
    assert_eq!(
        number_of(timeout_lines[0], "step_seq"),
        Some(u64::from(task_steps[0].number())),
        "{:?}",
        timeout_lines[0]
    );
    // guarantee: E13p
    assert!(
        !worker_lines.is_empty(),
        "{:?}",
        lines
            .iter()
            .filter_map(|line| line.get("worker_id").map(|value| value.to_string()))
            .collect::<Vec<_>>()
    );
    let drain_lines: Vec<_> = worker_lines
        .iter()
        .copied()
        .filter(|line| message_of(line).to_lowercase().contains("drain"))
        .collect();
    assert!(!drain_lines.is_empty(), "{worker_lines:?}");
    // guarantee: E13p
    assert!(
        drain_lines[0]
            .get("worker_id")
            .and_then(|item| item.as_str())
            == Some(worker_text.as_str()),
        "{:?}",
        drain_lines[0]
    );
    let boot_lines: Vec<_> = lines
        .iter()
        .filter(|line| message_of(line).starts_with(BOOT_LINE_START))
        .collect();
    let (grace_lines, step_lines): (Vec<_>, Vec<_>) = boot_lines
        .iter()
        .map(|line| message_of(line))
        .partition(|message| message.starts_with(STOP_GRACE_LINE_START));
    assert_eq!(grace_lines.len(), 1, "{boot_lines:?}");
    assert_eq!(
        step_lines,
        BOOT_STEPS.map(|step| format!("{BOOT_LINE_START}{step}")),
        "{boot_lines:?}"
    );
    assert!(
        boot_lines
            .iter()
            .all(|line| line.get("logger").and_then(|item| item.as_str()) == Some(WORKER_LOGGER)),
        "{boot_lines:?}"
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
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_01_the_log_line_of_a_wake_up_names_its_run_and_its_generation() {
    let mut scenario = Scenario::start(WORKER, "obs01_wake_up_log")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::ObservedLogs,
        mode: Mode::Isolated,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let log_path = scenario.workers.get(worker).log_path().to_path_buf();
    let app = producer(program::held_definitions(), &url).expect("the app");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let run = start_run(&app, || {
        program::held_call(LogIn {
            label: LABEL.to_owned(),
        })
    })
    .await;
    let quarantine = wait_quarantined(
        &app,
        &run,
        "the run whose wake-up did not stop to be quarantined",
    )
    .await;

    let wake_ups: Vec<(u64, WakeUpEndCode)> = invariants::history(&app, &run)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded {
                generation,
                ended_how,
                ..
            } => Some((generation, ended_how)),
            _ => None,
        })
        .collect();
    assert_eq!(wake_ups.len(), 1, "{quarantine:?}: {wake_ups:?}");
    let (generation, ended_how) = wake_ups[0];
    assert_eq!(ended_how, WakeUpEndCode::StuckChildKilled);

    let text = std::fs::read_to_string(&log_path)
        .unwrap_or_else(|cause| panic!("read the log {}: {cause}", log_path.display()));
    let lines = json_lines(&text);
    let run_lines = lines_with(&lines, "workflow_run_id", &run.id().to_string());
    let stuck_lines: Vec<_> = run_lines
        .iter()
        .copied()
        .filter(|line| {
            // The child reports the body that does not stop. A body that blocks the one thread of its child keeps the
            // child from reporting: then the worker's own bound ends the wake-up.
            let message = message_of(line);
            message.contains("did not stop within its cancel grace")
                || message.contains("the wake-up is stuck")
        })
        .collect();
    // guarantee: E13p
    assert_eq!(stuck_lines.len(), 1, "{run_lines:?}");
    // guarantee: E13p
    assert_eq!(
        number_of(stuck_lines[0], "wake_up_generation"),
        Some(generation),
        "{:?}",
        stuck_lines[0]
    );
    assert_eq!(number_of(stuck_lines[0], "step_seq"), None);
    assert_eq!(text_of(stuck_lines[0], "task_run_id"), None);
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
