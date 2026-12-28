//! Scenario VER-04: report graphs across deploys. A built graph does not change when a build with another builder
//! deploys; a run that is not built yet waits while only a build without the report is up, and builds when a build
//! with the report is back.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use perennial::{
    CheckProblemCode, Client, CommandOutcome, LiveCheckAnswer, QuarantineReason, Reason,
    ReasonCode, RunEndKind, RunningSteps, SendOutcome, SignalDelivery, SignalOutcome, StartOutcome,
    WaitAnswer, WorkflowRunEvent, WorkflowRunState,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::invariants::{self, body_key, completed_text, effect_set};
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::obs_ver_helpers::{
    check_fresh_app_reads, program_problem_rows, wait_quarantined,
};
use perennial_e2e::programs::monthly_report::{
    self, APPROVE, Approve, Month, MonthlyReportRef, Ping, Pong, Report,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const END_BOUND: Duration = Duration::from_secs(60);
const M1: &str = "2026-11";
const M2: &str = "2026-12";
const M3: &str = "2027-01";

async fn nodes_of(app: &Client, run: &MonthlyReportRef) -> Vec<String> {
    invariants::steps(app, run)
        .await
        .iter()
        .filter_map(|step| step.node().map(str::to_owned))
        .collect()
}

async fn start_report(app: &Client, mode: Mode, build: Build, month: &str) -> MonthlyReportRef {
    let call = monthly_report::monthly_report_call(
        mode,
        build,
        Month {
            month: month.to_owned(),
        },
    );
    match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start report {month}: {other:?}"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver04")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(
        monthly_report::definitions(mode, Build::ReportThreeSections),
        &url,
    )
    .expect("the report producer");
    let app_no_report = producer(
        monthly_report::definitions(mode, Build::ReportNoReport),
        &url,
    )
    .expect("the no-report producer");
    let w1 = scenario
        .workers
        .start(
            Selection {
                program: Program::MonthlyReport,
                mode,
                build: Build::ReportThreeSections,
            },
            "build1",
            &[],
        )
        .expect("build1 starts");
    let w1_pid = scenario.workers.pid(w1);
    let build1_id = live_worker_id(&app, w1_pid).await;
    let m1 = start_report(&app, mode, Build::ReportThreeSections, M1).await;
    let first_nodes = wait_until(
        async || {
            let nodes = nodes_of(&app, &m1).await;
            (!nodes.is_empty()).then_some(nodes)
        },
        STEP_BOUND,
        "M1 built by build 1",
    )
    .await;
    // guarantee: G16p
    assert_eq!(
        first_nodes,
        vec![
            "approval".to_owned(),
            "section_1".to_owned(),
            "section_2".to_owned(),
            "section_3".to_owned(),
            "assemble".to_owned()
        ]
    );

    // build 2 builds four sections from the same input. M1 was built by build 1: it keeps its three sections, and
    // it completes on build 2. A run started on build 2 is built with four sections (the control).
    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let w2 = scenario
        .workers
        .start(
            Selection {
                program: Program::MonthlyReport,
                mode,
                build: Build::ReportFourSections,
            },
            "build2",
            &[],
        )
        .expect("build2 starts");
    let w2_pid = scenario.workers.pid(w2);
    let build2_id = live_worker_id(&app, w2_pid).await;
    let m3 = start_report(&app, mode, Build::ReportFourSections, M3).await;
    let m3_nodes = wait_until(
        async || {
            let nodes = nodes_of(&app, &m3).await;
            (!nodes.is_empty()).then_some(nodes)
        },
        STEP_BOUND,
        "M3 built by build 2",
    )
    .await;
    // guarantee: G24
    assert_eq!(
        m3_nodes,
        vec![
            "approval".to_owned(),
            "section_1".to_owned(),
            "section_2".to_owned(),
            "section_3".to_owned(),
            "section_4".to_owned(),
            "assemble".to_owned()
        ]
    );
    // guarantee: C22p
    assert_eq!(nodes_of(&app, &m1).await, first_nodes);
    for (month, run) in [(M1, &m1), (M3, &m3)] {
        let sent = app
            .signal(
                run,
                APPROVE.with_match_key(
                    Approve {
                        by: "controller".to_owned(),
                    },
                    month,
                ),
            )
            .await;
        match sent {
            SignalOutcome::Signaled(_) => {}
            other => panic!("signal to {month}: {other:?}"),
        }
    }
    let m1_end = match app.wait(&m1, END_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("M1 ended with {other:?}"),
    };
    let m3_end = match app.wait(&m3, END_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("M3 ended with {other:?}"),
    };
    assert_eq!(
        m1_end,
        Report {
            month: M1.to_owned(),
            sections: 3
        }
    );
    assert_eq!(
        m3_end,
        Report {
            month: M3.to_owned(),
            sections: 4
        }
    );
    assert_eq!(nodes_of(&app, &m1).await, first_nodes);

    // A run that nobody has built yet, and only a build without the report: the run waits unbuilt, and the build
    // that is up proves that it serves by running a task that was sent after the run.
    let _exit = scenario.workers.get(w2).terminate().expect("build 2 stops");
    let m2 = start_report(&app, mode, Build::ReportThreeSections, M2).await;
    let sent_ping = app_no_report
        .send(monthly_report::ping_call(
            mode,
            Ping {
                label: "alive".to_owned(),
            },
        ))
        .await;
    let ping_run = match sent_ping {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send ping: {other:?}"),
    };
    let w3 = scenario
        .workers
        .start(
            Selection {
                program: Program::MonthlyReport,
                mode,
                build: Build::ReportNoReport,
            },
            "build3",
            &[],
        )
        .expect("build3 starts");
    let w3_pid = scenario.workers.pid(w3);
    let _ = live_worker_id(&app, w3_pid).await;
    match app_no_report.wait(&ping_run, END_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(
            value,
            Pong {
                label: "alive".to_owned()
            }
        ),
        other => panic!("ping ended with {other:?}"),
    }
    assert_eq!(
        nodes_of(&app, &m2).await,
        Vec::<String>::new(),
        "a worker that has no report built it"
    );
    let m2_state = app.state(&m2).await.expect("state of M2");
    assert!(
        matches!(&m2_state.state, WorkflowRunState::Open(_)),
        "{m2_state:?}"
    );
    let m2_history = invariants::history(&app, &m2).await;
    assert_eq!(m2_history.len(), 1, "{m2_history:?}");
    assert!(
        matches!(&m2_history[0].event, WorkflowRunEvent::Started { .. }),
        "{m2_history:?}"
    );

    // The live check of the build without the report names the run that waits to be built.
    let checked = app_no_report
        .ops()
        .check_live()
        .await
        .expect("check_live of the no-report build");
    assert!(
        matches!(&checked, LiveCheckAnswer::LiveCheckReport { .. }),
        "{checked:?}"
    );
    let unbuilt = program_problem_rows(&checked);
    let workflow_version = "workflow ver04_monthly_report version 1".to_owned();
    assert!(
        unbuilt.contains(&(
            CheckProblemCode::GraphBuilderRemovedWithUnbuiltRuns,
            "PROBLEM",
            workflow_version.clone(),
            "1 runs wait to be built; this build has no builder".to_owned(),
        )),
        "{unbuilt:?}"
    );
    assert!(
        unbuilt.contains(&(
            CheckProblemCode::VersionWithOpenRunsRemoved,
            "PROBLEM",
            workflow_version,
            "1 open runs; this build does not declare the version".to_owned(),
        )),
        "{unbuilt:?}"
    );

    // The build with the report is back: the run is built (three sections) and completes.
    let _exit = scenario.workers.get(w3).terminate().expect("build 3 stops");
    let w4 = scenario
        .workers
        .start(
            Selection {
                program: Program::MonthlyReport,
                mode,
                build: Build::ReportThreeSections,
            },
            "build1-again",
            &[],
        )
        .expect("build 1 again starts");
    let w4_pid = scenario.workers.pid(w4);
    let build1_again_id = live_worker_id(&app, w4_pid).await;
    let m2_nodes = wait_until(
        async || {
            let nodes = nodes_of(&app, &m2).await;
            (!nodes.is_empty()).then_some(nodes)
        },
        STEP_BOUND,
        "M2 built by build 1 again",
    )
    .await;
    assert_eq!(m2_nodes, first_nodes);
    let sent = app
        .signal(
            &m2,
            APPROVE.with_match_key(
                Approve {
                    by: "controller".to_owned(),
                },
                M2,
            ),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let m2_end = match app.wait(&m2, END_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("M2 ended with {other:?}"),
    };
    assert_eq!(
        m2_end,
        Report {
            month: M2.to_owned(),
            sections: 3
        }
    );

    // outcome_everywhere.
    let mut ends: Vec<(MonthlyReportRef, String)> = Vec::new();
    for (run, value) in [(&m1, &m1_end), (&m3, &m3_end), (&m2, &m2_end)] {
        let text = completed_text(value);
        invariants::check_workflow_end(&app, run, RunEndKind::Completed, &text).await;
        ends.push((run.clone(), text));
    }
    check_fresh_app_reads(
        monthly_report::definitions(mode, Build::ReportThreeSections),
        &url,
        &ends,
    )
    .await;

    // history: no run was quarantined; the first wake-up of M2 ran on the returning build; M1's first wake-ups ran on
    // build 1 and its last on build 2; M3 only on build 2.
    for run in [&m1, &m2, &m3] {
        let rows = invariants::history(&app, run).await;
        assert!(
            !rows
                .iter()
                .any(|row| matches!(&row.event, WorkflowRunEvent::Quarantined { .. })),
            "{} is quarantined",
            run.id()
        );
        invariants::check_signals_once(
            &app,
            run,
            &[(
                SignalDelivery::Delivered,
                invariants::SignalResolution::Consumed,
            )],
        )
        .await;
        invariants::check_origin(&app, run, &perennial::Origin::SentByCaller).await;
    }
    let m2_workers: HashSet<perennial::WorkerId> = invariants::history(&app, &m2)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker),
            _ => None,
        })
        .collect();
    assert_eq!(m2_workers, HashSet::from([build1_again_id]));
    let m1_workers: Vec<perennial::WorkerId> = invariants::history(&app, &m1)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker),
            _ => None,
        })
        .collect();
    assert_eq!(m1_workers.first(), Some(&build1_id), "{m1_workers:?}");
    assert_eq!(m1_workers.last(), Some(&build2_id), "{m1_workers:?}");
    let m3_workers: HashSet<perennial::WorkerId> = invariants::history(&app, &m3)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker),
            _ => None,
        })
        .collect();
    assert_eq!(m3_workers, HashSet::from([build2_id]));

    // effects_once and bodies_bounded: six sections for the two three-section reports, four for the control, one
    // assembly each, one ping.
    let section_keys = [
        "2026-11:1",
        "2026-11:2",
        "2026-11:3",
        "2026-12:1",
        "2026-12:2",
        "2026-12:3",
        "2027-01:1",
        "2027-01:2",
        "2027-01:3",
        "2027-01:4",
    ];
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("section", &section_keys),
            ("assemble", &[M1, M2, M3]),
            ("ping", &["alive"]),
        ]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for key in section_keys {
        let _ = starts.insert(body_key("section", key), 1);
    }
    for month in [M1, M2, M3] {
        let _ = starts.insert(body_key("assemble", month), 1);
    }
    let _ = starts.insert(body_key("ping", "alive"), 1);
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    app_no_report.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [Isolated => ver_04_isolated, SharedAsync => ver_04_shared_async]
);

async fn unreadable_builder_input(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver04_bad_input")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(
        monthly_report::definitions(mode, Build::ReportThreeSections),
        &url,
    )
    .expect("the report producer");
    // Build 1 installs the schema and registers the version, then stops: the run is started while no worker runs.
    let w1 = scenario
        .workers
        .start(
            Selection {
                program: Program::MonthlyReport,
                mode,
                build: Build::ReportThreeSections,
            },
            "build1",
            &[],
        )
        .expect("build 1 starts");
    let w1_pid = scenario.workers.pid(w1);
    let _build1_id = live_worker_id(&app, w1_pid).await;
    let _exit = scenario.workers.get(w1).terminate().expect("build 1 stops");
    let run = start_report(&app, mode, Build::ReportThreeSections, "2027-02").await;
    let w5 = scenario
        .workers
        .start(
            Selection {
                program: Program::MonthlyReport,
                mode,
                build: Build::ReportBadInput,
            },
            "build5",
            &[],
        )
        .expect("the bad-input build starts");
    let w5_pid = scenario.workers.pid(w5);
    let _build5_id = live_worker_id(&app, w5_pid).await;
    let held = wait_quarantined(&app, &run, "M4 quarantined by build 5").await;
    // guarantee: G10p
    assert_eq!(held.reason, QuarantineReason::RecordUnreadable, "{held:?}");
    // guarantee: G10p
    assert!(
        nodes_of(&app, &run).await.is_empty(),
        "a step was built from an unreadable input"
    );
    let cancelled = app
        .cancel(&run, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(&cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let _end = app.wait(&run, END_BOUND).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    unreadable_builder_input,
    [
        Isolated => ver_04_an_unreadable_builder_input_quarantines_isolated,
        SharedAsync => ver_04_an_unreadable_builder_input_quarantines_shared_async,
    ]
);

async fn no_builder(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ver04_no_builder")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(
        monthly_report::definitions(mode, Build::ReportThreeSections),
        &url,
    )
    .expect("the report producer");
    let app_no_report = producer(
        monthly_report::definitions(mode, Build::ReportNoReport),
        &url,
    )
    .expect("the no-report producer");
    // The only build that has registered in this database has no report graph.
    let w3 = scenario
        .workers
        .start(
            Selection {
                program: Program::MonthlyReport,
                mode,
                build: Build::ReportNoReport,
            },
            "build3",
            &[],
        )
        .expect("build 3 starts");
    let w3_pid = scenario.workers.pid(w3);
    let _build3_id = live_worker_id(&app_no_report, w3_pid).await;
    let registered = app_no_report
        .ops()
        .registered_workflow(monthly_report::GRAPH_NAME, None)
        .await;
    // guarantee: G10p
    assert!(
        match &registered {
            Ok(found) => found.versions.iter().all(|version| version.version != 1),
            Err(_) => true,
        },
        "{registered:?}"
    );
    let call = monthly_report::monthly_report_call(
        mode,
        Build::ReportThreeSections,
        Month {
            month: M3.to_owned(),
        },
    );
    let started = app.start(call).await;
    // guarantee: G10p
    assert!(
        matches!(
            &started,
            StartOutcome::NotStarted(reason)
                if reason.code() == ReasonCode::WorkflowVersionNotRegistered
        ),
        "start of an unregistered version: {started:?}"
    );
    invariants::check_no_stuck_run(&app_no_report).await;
    app.close().await;
    app_no_report.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    no_builder,
    [
        Isolated => ver_04_a_build_without_the_builder_registers_no_version_isolated,
        SharedAsync => ver_04_a_build_without_the_builder_registers_no_version_shared_async,
    ]
);
