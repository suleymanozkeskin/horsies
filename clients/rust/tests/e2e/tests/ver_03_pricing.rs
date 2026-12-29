//! Scenario VER-03: a pricing engine upgrade. Version routing between workers of two builds, a version move after a
//! verified replay, a move that the replay of the target refuses, a child on the newest version, and a rolling
//! deploy that refuses new runs.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use perennial::{
    Client, Config, Database, FeedEvent, Origin, PageRequest, RunEndKind, RunFilter, RunId,
    RunSummary, SendOutcome, SignalDelivery, SignalOutcome, StartOutcome, StepKind,
    VersionMoveOutcome, WaitAnswer, WorkflowRunEvent, WorkflowRunId,
    sets::{
        SendDeploy, SendReason, StartDeploy, StartReason, VersionMoveDeploy, VersionMoveReason,
    },
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger};
use perennial_e2e::invariants::{self, StepAddress, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::obs_ver_helpers::{
    check_fresh_app_reads, child_run_ref, feed_since, task_run_refs, wait_suspended_in, watch_feed,
};
use perennial_e2e::programs::pricing::{
    self, BEGIN, Begin, GO, Go, Label, PriceFamilyRef, PriceRunRef, Priced,
};
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const MODE: Mode = Mode::SharedAsync;
const END_BOUND: Duration = Duration::from_secs(60);

fn price_run2_ref(id: WorkflowRunId) -> PriceRunRef {
    pricing::price_run_ref(MODE, 2, id)
}

async fn start_price_run(app: &Client, version: u16, label: &str) -> PriceRunRef {
    let call = pricing::price_run_call(
        MODE,
        version,
        Label {
            label: label.to_owned(),
        },
    );
    match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start price_run {label} version {version}: {other:?}"),
    }
}

async fn wait_for_child_step(app: &Client, run: &PriceFamilyRef) -> u32 {
    let read = async || {
        invariants::steps(app, run)
            .await
            .into_iter()
            .find(|step| step.kind() == StepKind::Child)
            .map(|step| step.number())
    };
    wait_until(read, STEP_BOUND, "the child step of the family").await
}

async fn scenario() {
    let mut scenario = Scenario::start(WORKER, "ver03")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(pricing::definitions(MODE, Build::PricingVersions123), &url)
        .expect("the everything producer");

    // Version 2 is registered by a worker of the new build, which then stops: the registry keeps the version. Worker A
    // registers version 1 only. A run of version 2 is started first and a run of version 1 after it: A claims the run of
    // version 1 and never the run of version 2.
    let registrar = scenario
        .workers
        .start(
            Selection {
                program: Program::Pricing,
                mode: MODE,
                build: Build::PricingVersions12,
            },
            "registrar",
            &[],
        )
        .expect("the registrar worker starts");
    let registrar_pid = scenario.workers.pid(registrar);
    let _ = live_worker_id(&app, registrar_pid).await;
    let feed_start = watch_feed(&app, "ver03").await;
    let _exit = scenario
        .workers
        .get(registrar)
        .terminate()
        .expect("the registrar stops");
    let worker_a = scenario
        .workers
        .start(
            Selection {
                program: Program::Pricing,
                mode: MODE,
                build: Build::PricingVersions1,
            },
            "worker-a",
            &[],
        )
        .expect("worker A starts");
    let a_pid = scenario.workers.pid(worker_a);
    let a_id = live_worker_id(&app, a_pid).await;
    let v2_run = start_price_run(&app, 2, "V2").await;
    let p_call = pricing::price_run_call(
        MODE,
        1,
        Label {
            label: "P".to_owned(),
        },
    );
    let p_run = match when_range_open(async || app.start(p_call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start P: {other:?}"),
    };
    wait_suspended_in(
        &app,
        &p_run,
        StepKind::WaitForFirst,
        "P waiting for Go on worker A",
    )
    .await;
    let v2_history = invariants::history(&app, &v2_run).await;
    // guarantee: P8-10
    assert_eq!(v2_history.len(), 1, "{v2_history:?}");
    // guarantee: D40p
    assert!(
        matches!(&v2_history[0].event, WorkflowRunEvent::Started { .. }),
        "worker A claimed the run of version 2: {v2_history:?}"
    );
    let quote_starts = ledger::body_starts(&url, Some("quote"))
        .await
        .expect("read quote starts");
    // guarantee: D41p
    assert!(
        quote_starts.iter().all(|start| start.key == "P"),
        "{quote_starts:?}"
    );
    let worker_b = scenario
        .workers
        .start(
            Selection {
                program: Program::Pricing,
                mode: MODE,
                build: Build::PricingVersions12,
            },
            "worker-b",
            &[],
        )
        .expect("worker B starts");
    let b_pid = scenario.workers.pid(worker_b);
    let b_id = live_worker_id(&app, b_pid).await;
    wait_suspended_in(
        &app,
        &v2_run,
        StepKind::WaitForFirst,
        "V2 waiting for Go on worker B",
    )
    .await;
    let v2_workers: HashSet<perennial::WorkerId> = invariants::history(&app, &v2_run)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker),
            _ => None,
        })
        .collect();
    // guarantee: D42p
    assert_eq!(v2_workers, HashSet::from([b_id.clone()]));
    let p_workers: Vec<perennial::WorkerId> = invariants::history(&app, &p_run)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker),
            _ => None,
        })
        .collect();
    // guarantee: R50p
    assert!(
        p_workers
            .iter()
            .all(|worker| *worker == a_id || *worker == b_id)
            && p_workers[0] == a_id,
        "{p_workers:?}"
    );

    // move: recorded now, and it wakes the run: the version changes when that wake-up replays on version 2, which can be
    // before the next read.
    match app.move_to_version(&p_run, 2, "P moves to version 2").await {
        VersionMoveOutcome::VersionMoveRecorded(recorded) => {
            // guarantee: E08p
            assert_eq!(recorded.version, 2)
        }
        other => panic!("move P: {other:?}"),
    }
    let p_state = app.state(&p_run).await.expect("state of P");
    assert!(
        matches!(
            (p_state.workflow_version, p_state.pending_version_move),
            (1, Some(2)) | (2, None)
        ),
        "{p_state:?}"
    );
    let q_call = pricing::price_run_call(
        MODE,
        1,
        Label {
            label: "Q".to_owned(),
        },
    );
    let q_run = match when_range_open(async || app.start(q_call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start Q: {other:?}"),
    };
    wait_suspended_in(&app, &q_run, StepKind::WaitForFirst, "Q waiting for Go").await;
    let unregistered = app
        .move_to_version(&q_run, 3, "Q to a version nobody registered")
        .await;
    match unregistered {
        VersionMoveOutcome::NotApplied(VersionMoveReason::DeployError(error)) => {
            assert_eq!(error.code, VersionMoveDeploy::WorkflowVersionNotRegistered)
        }
        other => panic!("move Q to version 3 before registration: {other:?}"),
    }
    for (label, run) in [("P", &p_run), ("V2", &v2_run)] {
        let sent = app
            .signal(
                run,
                GO.with_match_key(
                    Go {
                        by: "ops".to_owned(),
                    },
                    label,
                ),
            )
            .await;
        match sent {
            SignalOutcome::Signaled(_) => {}
            other => panic!("signal to {label}: {other:?}"),
        }
    }
    let p_end = match app.wait(&p_run, END_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("P ended with {other:?}"),
    };
    let v2_end = match app.wait(&v2_run, END_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("V2 ended with {other:?}"),
    };
    assert_eq!(
        p_end,
        Priced {
            label: "P".to_owned(),
            code_version: 2
        }
    );
    assert_eq!(
        v2_end,
        Priced {
            label: "V2".to_owned(),
            code_version: 2
        }
    );
    let p_state = app.state(&p_run).await.expect("state of P after end");
    assert_eq!(
        (p_state.workflow_version, p_state.pending_version_move),
        (2, None),
        "{p_state:?}"
    );
    let p_rows = invariants::history(&app, &p_run).await;
    let moved: Vec<(WorkflowRunId, u16)> = p_rows
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::VersionMoved {
                run_id: run,
                version,
            } => Some((run.clone(), *version)),
            _ => None,
        })
        .collect();
    assert_eq!(moved, vec![(p_run.id().clone(), 2)], "{p_rows:?}");
    let moves: Vec<(WorkflowRunId, u16)> = feed_since(&app, "ver03", &feed_start)
        .await
        .into_iter()
        .filter_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::VersionMoved {
                run_id: run,
                version,
            }) => Some((run, version)),
            _ => None,
        })
        .collect();
    // guarantee: E11p
    assert_eq!(moves, vec![(p_run.id().clone(), 2)], "feed version moves");
    let moved_at = p_rows
        .iter()
        .position(|row| matches!(&row.event, WorkflowRunEvent::VersionMoved { .. }))
        .expect("the moved event");
    let after_move = &p_rows[moved_at..];
    let after_move_workers: HashSet<perennial::WorkerId> = after_move
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(after_move_workers, HashSet::from([b_id.clone()]));

    // The family runs its child on the newest registered version once every worker registers version 2: worker A
    // restarts on version 2. The parent stays on version 1.
    let _exit = scenario
        .workers
        .get(worker_a)
        .terminate()
        .expect("worker A stops");
    let worker_a2 = scenario
        .workers
        .start(
            Selection {
                program: Program::Pricing,
                mode: MODE,
                build: Build::PricingVersions12,
            },
            "worker-a2",
            &[],
        )
        .expect("worker A2 starts");
    let a2_pid = scenario.workers.pid(worker_a2);
    let a2_id = live_worker_id(&app, a2_pid).await;
    let f_call = pricing::price_family_call(
        MODE,
        Label {
            label: "F".to_owned(),
        },
    );
    let f_run = match when_range_open(async || app.start(f_call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start F: {other:?}"),
    };
    wait_suspended_in(&app, &f_run, StepKind::WaitForFirst, "F waiting for Begin").await;
    let sent = app
        .signal(
            &f_run,
            BEGIN.with_match_key(
                Begin {
                    by: "ops".to_owned(),
                },
                "F",
            ),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let child_number = wait_for_child_step(&app, &f_run).await;
    let child = child_run_ref(
        &app,
        &f_run,
        StepAddress::Number(child_number),
        price_run2_ref,
        "the child of F",
    )
    .await;
    let child_ref = pricing::price_run_ref(MODE, 2, child.id().clone());
    wait_suspended_in(
        &app,
        &child_ref,
        StepKind::WaitForFirst,
        "the child of F waiting for Go",
    )
    .await;
    let child_wake_workers: HashSet<perennial::WorkerId> = invariants::history(&app, &child_ref)
        .await
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker.clone()),
            _ => None,
        })
        .collect();
    assert!(
        !child_wake_workers.is_empty()
            && child_wake_workers
                .iter()
                .all(|worker| *worker == b_id || *worker == a2_id),
        "the v2 child wake-ups ran on {child_wake_workers:?}, expected workers serving v2: B {b_id:?} or A2 {a2_id:?}"
    );
    let child_state = app.state(&child_ref).await.expect("state of the child");
    let f_state = app.state(&f_run).await.expect("state of F");
    assert_eq!(
        (child_state.workflow_version, f_state.workflow_version),
        (2, 1),
        "child {child_state:?}, parent {f_state:?}"
    );
    let sent = app
        .signal(
            &child_ref,
            GO.with_match_key(
                Go {
                    by: "ops".to_owned(),
                },
                "F-child",
            ),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let f_end = match app.wait(&f_run, END_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("F ended with {other:?}"),
    };
    assert_eq!(
        f_end,
        Priced {
            label: "F-child".to_owned(),
            code_version: 2
        }
    );

    // Version 3 is registered by worker B's replacement: the move of Q is recorded, and the replay on version 3
    // (another first step) refuses it; Q goes on and ends on version 1. Worker A2 is stopped first: it also serves
    // version 1 and could claim Q's continuation, while the assertion expects worker B2 only.
    let _exit_a2 = scenario
        .workers
        .get(worker_a2)
        .terminate()
        .expect("worker A2 stops");
    let _exit = scenario
        .workers
        .get(worker_b)
        .terminate()
        .expect("worker B stops");
    let worker_b2 = scenario
        .workers
        .start(
            Selection {
                program: Program::Pricing,
                mode: MODE,
                build: Build::PricingVersions123,
            },
            "worker-b2",
            &[],
        )
        .expect("worker B2 starts");
    let b2_pid = scenario.workers.pid(worker_b2);
    let b2_id = live_worker_id(&app, b2_pid).await;
    match app.move_to_version(&q_run, 3, "Q to version 3").await {
        VersionMoveOutcome::VersionMoveRecorded(recorded) => assert_eq!(recorded.version, 3),
        other => panic!("move Q to version 3: {other:?}"),
    }
    let sent = app
        .signal(
            &q_run,
            GO.with_match_key(
                Go {
                    by: "ops".to_owned(),
                },
                "Q",
            ),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let q_end = match app.wait(&q_run, END_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("Q ended with {other:?}"),
    };
    assert_eq!(
        q_end,
        Priced {
            label: "Q".to_owned(),
            code_version: 1
        }
    );
    let q_rows = invariants::history(&app, &q_run).await;
    let refused: Vec<(WorkflowRunId, u16, String)> = q_rows
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::VersionMoveRefused {
                run_id: run,
                version,
                detail,
            } => Some((run.clone(), *version, detail.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        refused
            .iter()
            .map(|(run, version, _)| (run.clone(), *version))
            .collect::<Vec<_>>(),
        vec![(q_run.id().clone(), 3)],
        "{q_rows:?}"
    );
    assert!(
        !q_rows
            .iter()
            .any(|row| matches!(&row.event, WorkflowRunEvent::VersionMoved { .. })),
        "{q_rows:?}"
    );
    let q_state = app.state(&q_run).await.expect("state of Q");
    assert_eq!(
        (q_state.workflow_version, q_state.pending_version_move),
        (1, None),
        "{q_state:?}"
    );
    assert!(refused[0].2.contains("step 1"), "{}", refused[0].2);
    let refused_at = q_rows
        .iter()
        .position(|row| matches!(&row.event, WorkflowRunEvent::VersionMoveRefused { .. }))
        .expect("the refused event");
    let refused_workers: Vec<perennial::WorkerId> = q_rows[refused_at..]
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::WakeUpEnded { worker, .. } => Some(worker.clone()),
            _ => None,
        })
        .collect();
    assert!(
        refused_workers.contains(&b2_id),
        "at least one continuation wake-up of Q must run on B2: {q_rows:?}"
    );
    assert!(
        refused_workers
            .iter()
            .all(|worker| *worker == a2_id || *worker == b2_id),
        "every continuation wake-up of Q must run on A2 or B2: {q_rows:?}"
    );

    // A rolling deploy: an app made with refuse_sends_and_starts refuses runs and writes nothing; the workers keep
    // serving the run that is open.
    let r_run = start_price_run(&app, 1, "R").await;
    wait_suspended_in(&app, &r_run, StepKind::WaitForFirst, "R waiting for Go").await;
    let quote_starts_before = ledger::body_starts(&url, Some("quote"))
        .await
        .expect("read quote starts")
        .len();
    let refusing = Client::create(
        pricing::definitions(MODE, Build::PricingVersions123),
        Config::new(Database::new(url.as_str())).refuse_sends_and_starts(),
    );
    let turned_off = match refusing {
        Ok(client) => client,
        Err(invalid) => panic!("the refusing app is refused: {invalid}"),
    };
    let not_started = turned_off
        .start(pricing::price_run_call(
            MODE,
            1,
            Label {
                label: "X".to_owned(),
            },
        ))
        .await;
    let not_sent = turned_off
        .send(pricing::quote_call(
            MODE,
            Label {
                label: "S".to_owned(),
            },
        ))
        .await;
    match not_started {
        StartOutcome::NotStarted(StartReason::DeployError(error)) => {
            assert_eq!(error.code, StartDeploy::SendsAndStartsTurnedOff)
        }
        other => panic!("a refused start: {other:?}"),
    }
    match not_sent {
        SendOutcome::NotSent(SendReason::DeployError(error)) => {
            assert_eq!(error.code, SendDeploy::SendsAndStartsTurnedOff)
        }
        other => panic!("a refused send: {other:?}"),
    }
    let open_runs = app
        .ops()
        .list_runs(
            RunFilter::open_workflow_runs().states(&[perennial::OpenWorkflowRunState::Active]),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .expect("list active workflow runs");
    let open_ids: Vec<WorkflowRunId> = open_runs
        .items
        .iter()
        .map(|row| match row {
            RunSummary::Workflow(row) => row.run_id.clone(),
            RunSummary::Task(row) => panic!("a task row in a workflow list: {}", row.name),
        })
        .collect();
    assert_eq!(open_ids, vec![r_run.id().clone()], "{open_runs:?}");
    let sent = app
        .signal(
            &r_run,
            GO.with_match_key(
                Go {
                    by: "ops".to_owned(),
                },
                "R",
            ),
        )
        .await;
    assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    let r_end = match app.wait(&r_run, END_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("R ended with {other:?}"),
    };
    assert_eq!(
        r_end,
        Priced {
            label: "R".to_owned(),
            code_version: 1
        }
    );
    let quote_starts_after = ledger::body_starts(&url, Some("quote"))
        .await
        .expect("read quote starts")
        .len();
    assert_eq!(
        quote_starts_after, quote_starts_before,
        "a refused send or start ran a body"
    );
    turned_off.close().await;

    // outcome_everywhere: every run read through wait, state, the end event and a fresh app.
    let child_end = Priced {
        label: "F-child".to_owned(),
        code_version: 2,
    };
    let mut ends: Vec<(PriceRunRef, String)> = Vec::new();
    for (run, end) in [
        (&p_run, &p_end),
        (&v2_run, &v2_end),
        (&q_run, &q_end),
        (&f_run, &f_end),
        (&r_run, &r_end),
        (&child_ref, &child_end),
    ] {
        let text = completed_text(end);
        invariants::check_workflow_end(&app, run, RunEndKind::Completed, &text).await;
        ends.push((run.clone(), text));
    }
    check_fresh_app_reads(
        pricing::definitions(MODE, Build::PricingVersions123),
        &url,
        &ends,
    )
    .await;

    // signals_once and lineage.
    for run in [&p_run, &v2_run, &q_run, &r_run, &child_ref, &f_run] {
        invariants::check_signals_once(
            &app,
            run,
            &[(
                SignalDelivery::Delivered,
                invariants::SignalResolution::Consumed,
            )],
        )
        .await;
    }
    for run in [&p_run, &v2_run, &q_run, &r_run, &f_run] {
        invariants::check_origin(&app, run, &Origin::SentByCaller).await;
    }
    invariants::check_origin(
        &app,
        &child_ref,
        &Origin::SentByRun {
            run_id: RunId::Workflow(f_run.id().clone()),
            step: Some(child_number),
        },
    )
    .await;

    // effects_once and bodies_bounded: the steps of each run ran once, whatever the version moves did.
    let everyone = ["P", "V2", "Q", "F-child", "R"];
    let audited = ["P", "V2", "F-child"];
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("quote", &everyone),
            ("finalize", &everyone),
            ("audit", &audited),
        ]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for label in everyone {
        let _ = starts.insert(body_key("quote", label), 1);
        let _ = starts.insert(body_key("finalize", label), 1);
    }
    for label in audited {
        let _ = starts.insert(body_key("audit", label), 1);
    }
    invariants::check_body_starts(&url, &starts).await;

    // history_matches_effects: one completed attempt for each body start.
    let mut bodies: Vec<AttemptsOfBody> = Vec::new();
    for (label, run) in [
        ("P", &p_run),
        ("V2", &v2_run),
        ("Q", &q_run),
        ("R", &r_run),
        ("F-child", &child_ref),
    ] {
        let quote = task_run_refs(&app, run, &[1], pricing::quote_ref).await;
        let finalize = task_run_refs(&app, run, &[3], pricing::finalize_ref).await;
        bodies.push(AttemptsOfBody {
            label: body_key("quote", label),
            attempts: invariants::attempts(&app, &quote[0]).await,
        });
        bodies.push(AttemptsOfBody {
            label: body_key("finalize", label),
            attempts: invariants::attempts(&app, &finalize[0]).await,
        });
        if audited.contains(&label) {
            let audit = task_run_refs(&app, run, &[4], pricing::audit_ref).await;
            bodies.push(AttemptsOfBody {
                label: body_key("audit", label),
                attempts: invariants::attempts(&app, &audit[0]).await,
            });
        }
    }
    check_attempts_match_ledger(&url, &bodies, &[]).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ver_03_workers_serve_the_versions_they_register_a_move_replays_first_and_a_child_takes_the_newest_version()
 {
    scenario().await;
}
