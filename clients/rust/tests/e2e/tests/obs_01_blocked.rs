//! Scenario OBS-01: the metric series of a quarantined run and of a refused fire.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::time::Duration;

use perennial::{
    CommandOutcome, DurableFunction, FeedEvent, Fire, FireRefusalCode, QuarantineReason,
    RunningSteps, StartOutcome, WorkflowRunEvent,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::obs_ver_helpers::{feed_since, wait_quarantined, watch_feed};
use perennial_e2e::programs::observed_blocked::{self as program, HELD_GATE, Label, SCHEDULE};
use perennial_e2e::programs::observed_metrics::METRICS_PORT_VARIABLE;
use perennial_e2e::sch_helpers::history_of;
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

type Labels = BTreeMap<String, String>;
type Series = BTreeMap<String, Vec<(Labels, f64)>>;

fn free_port() -> u16 {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .expect("bind a local port for the metrics endpoint");
    listener
        .local_addr()
        .expect("the local address of the metrics endpoint")
        .port()
}

fn http_get(port: u16, path: &str) -> Option<(u16, Vec<u8>)> {
    let address = SocketAddr::from((Ipv6Addr::LOCALHOST, port));
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_millis(500)).ok()?;
    let _timeouts = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let request = format!("GET {path} HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).ok()?;
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")?;
    let head = String::from_utf8_lossy(&response[..split]);
    let status = head
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)?
        .parse::<u16>()
        .ok()?;
    Some((status, response[split + 4..].to_vec()))
}

fn parse_labels(text: &str) -> Labels {
    let mut labels = BTreeMap::new();
    let mut chars = text.chars().peekable();
    while let Some(first) = chars.next() {
        if first == ' ' || first == ',' {
            continue;
        }
        let mut key = String::new();
        key.push(first);
        while let Some(&next) = chars.peek() {
            let _ = chars.next();
            if next == '=' {
                break;
            }
            key.push(next);
        }
        if chars.peek() != Some(&'"') {
            continue;
        }
        let _ = chars.next();
        let mut value = String::new();
        let mut escaped = false;
        for next in chars.by_ref() {
            if escaped {
                value.push(next);
                escaped = false;
            } else if next == '\\' {
                escaped = true;
            } else if next == '"' {
                break;
            } else {
                value.push(next);
            }
        }
        let _ = labels.insert(key, value);
    }
    labels
}

fn parse_metrics(text: &str) -> Series {
    let mut series: Series = BTreeMap::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name_part, value_text)) = line.rsplit_once(' ') else {
            continue;
        };
        let Ok(value) = value_text.parse::<f64>() else {
            continue;
        };
        let (name, labels) = match name_part.split_once('{') {
            Some((name, rest)) => (name.to_owned(), parse_labels(rest.trim_end_matches('}'))),
            None => (name_part.to_owned(), Labels::new()),
        };
        series.entry(name).or_default().push((labels, value));
    }
    series
}

fn metric_total(series: &Series, name: &str, wanted: &[(&str, &str)]) -> f64 {
    series
        .get(name)
        .map(|samples| {
            samples
                .iter()
                .filter(|(labels, _)| {
                    wanted.iter().all(|(key, expected)| {
                        labels.get(*key).map(String::as_str) == Some(*expected)
                    })
                })
                .map(|(_, value)| *value)
                .sum()
        })
        .unwrap_or(0.0)
}

fn scrape(port: u16) -> Option<Series> {
    let (status, body) = http_get(port, "/metrics")?;
    if status != 200 {
        return None;
    }
    let parsed = parse_metrics(&String::from_utf8_lossy(&body));
    parsed
        .contains_key("perennial_worker_info")
        .then_some(parsed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_01_a_quarantine_and_a_refused_fire_are_counted_with_their_reason() {
    let mut scenario = Scenario::start(WORKER, "obs01_blocked")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let port = free_port();
    let port_text = port.to_string();
    let selection = Selection {
        program: Program::ObservedBlocked,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[(METRICS_PORT_VARIABLE, &port_text)])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;
    let feed_start = watch_feed(&app, "obs01blocked").await;

    let run = match when_range_open(async || {
        app.start(program::Broken::call(Label {
            label: "obs01".to_owned(),
        }))
        .await
    })
    .await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start obs01_broken: {other:?}"),
    };
    let quarantine = wait_quarantined(&app, &run, "the panicking run quarantined").await;
    assert_eq!(quarantine.reason, QuarantineReason::WorkflowCodeRaised);

    let refused_fires = async || {
        history_of(&app, SCHEDULE)
            .await
            .iter()
            .filter(|entry| {
                matches!(entry, Fire::Refused(refused) if refused.code == FireRefusalCode::RunLimitFull)
            })
            .count()
    };
    // The first fire takes the one place and stands at its gate; the later fires are refused.
    wait_until(
        async || (refused_fires().await >= 2).then_some(()),
        STEP_BOUND,
        "two fires refused at the full limit",
    )
    .await;
    let paused = app
        .schedules()
        .pause(SCHEDULE, "obs01: stop the fires")
        .await;
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );
    ledger::open_gate(&url, HELD_GATE)
        .await
        .expect("the held gate opens");
    let refused_count = refused_fires().await;
    let refused = refused_count as f64;
    let quarantines = |series: &Series| {
        metric_total(
            series,
            "perennial_workflow_quarantines_total",
            &[("reason", "WORKFLOW_CODE_RAISED")],
        )
    };
    let refusals = |series: &Series| {
        metric_total(
            series,
            "perennial_schedule_fires_refused_total",
            &[("schedule", SCHEDULE), ("cause", "RUN_LIMIT_FULL")],
        )
    };
    let metrics = wait_until(
        async || {
            let parsed = scrape(port)?;
            // The wait counts each reason, so a quarantine under another reason reaches the
            // assertion below.
            let every_quarantine =
                metric_total(&parsed, "perennial_workflow_quarantines_total", &[]);
            (every_quarantine >= 1.0 && refusals(&parsed) >= refused).then_some(parsed)
        },
        STEP_BOUND,
        "the quarantine and the refusals counted",
    )
    .await;
    // guarantee: E10p
    assert_eq!(quarantines(&metrics), 1.0, "counted quarantine reason");
    // guarantee: E10p
    assert_eq!(refusals(&metrics), refused, "counted refused fires");
    let fed = feed_since(&app, "obs01blocked", &feed_start).await;
    let refused_in_feed: Vec<&str> = fed
        .iter()
        .filter_map(|event| match event {
            FeedEvent::ScheduleFireRefused { schedule, fire }
                if fire.code == FireRefusalCode::RunLimitFull =>
            {
                Some(schedule.as_str())
            }
            _ => None,
        })
        .collect();
    // guarantee: E11p
    assert_eq!(
        refused_in_feed,
        vec![SCHEDULE; refused_count],
        "feed refused schedule fires"
    );
    let held_back: Vec<(String, QuarantineReason)> = fed
        .iter()
        .filter_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::Quarantined {
                run_id: run,
                reason,
                ..
            }) => Some((run.to_string(), *reason)),
            _ => None,
        })
        .collect();
    // guarantee: E11p
    assert_eq!(
        held_back,
        vec![(run.id().to_string(), QuarantineReason::WorkflowCodeRaised)],
        "feed quarantines",
    );
    let cancelled = app
        .cancel(&run, RunningSteps::StopRunningSteps, "obs01 end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
