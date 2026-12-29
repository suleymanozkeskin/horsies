//! Scenario CMP-02 (composition): tenant onboarding three levels deep, through a worker kill.
//!
//! The root `onboard_tenant` runs the child graph `provision`, which runs one child durable function
//! `configure_service` for each service, which runs two gated steps and the child graph `migrate`. The kill lands while
//! the four step bodies stand at the gate and the whole tree is suspended; a second worker recovers it.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, Client, CommandOutcome, DurableRunRef, HistoryRow, NoError, Origin,
    PauseReason, PublishedReadAnswer, ReasonCode, RunEndKind, RunId, RunningSteps, SendOutcome,
    StepFacts, StepKind, StepStateCode, WaitError, WorkerId, WorkflowRef, WorkflowRunEvent,
    WorkflowRunId, WorkflowRunOpenCode, WorkflowRunState,
};
use perennial_e2e::flt_helpers::start_run;
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{
    child_run, last_wake_up_suspended, suspended_in_step_of_kind, wait_body_keys, wait_for_end,
};
use perennial_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, task_id, workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::obs_ver_helpers::{child_run_ref, wait_suspended_in};
use perennial_e2e::programs::nested_waits::{self, Crew, CrewDone, Crews, CrewsDone};
use perennial_e2e::programs::onboarding::{
    self as program, MIGRATE_GATE, Migrated, Onboarded, PHASE, PHASE_PROVISIONED, SERVICE_GATE,
    ServiceReady, Smoked, Tenant, host_of,
};
use perennial_e2e::programs::surface_ops::origin_text;
use perennial_e2e::programs::survey;
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::wrk_txn_helpers::wait_for_task_end;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

const SERVICES: [&str; 2] = ["db", "cache"];

/// From the opening of the gate to the end of the root: the retries of four steps, two child graphs, the 2 s sleep.
const END_BOUND: Duration = Duration::from_secs(RECOVERY_BOUND.as_secs() + 30);

// The specification of CMP-02, written out from the scenario (never read from the program).

fn tenant() -> Tenant {
    Tenant {
        tenant_id: "t1".to_owned(),
        services: SERVICES.iter().map(|name| (*name).to_owned()).collect(),
    }
}

fn expected_root() -> Onboarded {
    Onboarded {
        tenant_id: "t1".to_owned(),
        services: SERVICES.iter().map(|name| (*name).to_owned()).collect(),
    }
}

fn expected_provision() -> Smoked {
    Smoked {
        tenant_id: "t1".to_owned(),
        services: SERVICES.iter().map(|name| (*name).to_owned()).collect(),
    }
}

fn expected_service(name: &str) -> ServiceReady {
    ServiceReady {
        tenant_id: "t1".to_owned(),
        name: name.to_owned(),
        host: host_of("t1"),
    }
}

fn expected_migrate(name: &str) -> Migrated {
    Migrated {
        tenant_id: "t1".to_owned(),
        name: name.to_owned(),
    }
}

fn service_keys() -> [&'static str; 2] {
    ["t1:db", "t1:cache"]
}

fn expected_effects() -> invariants::EffectSet {
    let keys = &service_keys()[..];
    effect_set(&[
        ("validate", &["t1"]),
        ("dns", &["t1"]),
        ("schema", keys),
        ("seed", keys),
        ("migrate_up", keys),
        ("verify", keys),
        ("smoke", &["t1"]),
        ("notify", &["t1"]),
    ])
}

fn expected_body_starts() -> std::collections::BTreeMap<invariants::BodyKey, usize> {
    let mut starts = std::collections::BTreeMap::new();
    for body in ["validate", "dns", "smoke", "notify"] {
        starts.insert(body_key(body, "t1"), 1);
    }
    for key in service_keys() {
        starts.insert(body_key("schema", key), 2); // the attempt that the kill ended, and its retry
        starts.insert(body_key("seed", key), 2);
        starts.insert(body_key("migrate_up", key), 1);
        starts.insert(body_key("verify", key), 1);
    }
    starts
}

fn sent_by(run: &WorkflowRunId, step: u32) -> Origin {
    Origin::SentByRun {
        run_id: RunId::Workflow(run.clone()),
        step: Some(step),
    }
}

/// The step `node` of `parent` made a workflow run.
async fn graph_child<W: perennial::WorkflowRef>(
    app: &Client,
    parent: &W,
    node: &str,
    what: &str,
) -> WorkflowRunId {
    workflow_id(
        child_run(app, parent, StepAddress::Node(node), what).await,
        what,
    )
}

async fn expect_completed_end<T: PartialEq + std::fmt::Debug>(
    result: Result<T, impl std::fmt::Display>,
    expected: &T,
    subject: &str,
) {
    match result {
        Ok(found) => {
            // guarantee: W1
            assert_eq!(&found, expected, "{subject}")
        }
        Err(failure) => panic!("{subject}: the run did not complete: {failure}"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    program::install_tenant_rows(&url)
        .await
        .expect("the tenant rows table");
    let selection = Selection::standard(Program::Onboarding, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let killed_worker = live_worker_id(&app, first_pid).await;
    let started =
        when_range_open(async || app.start(program::onboard_call(mode, tenant())).await).await;
    let root = match started {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("the start of the root: {other:?}"),
    };

    // The tree: the root, the graph, one durable function per service, one child graph per service.
    let provision = program::provision_ref(workflow_id(
        child_run(
            &app,
            &root,
            StepAddress::Number(3),
            "the run of the child graph provision",
        )
        .await,
        "provision",
    ));
    let mut services = Vec::new();
    for name in SERVICES {
        let id = graph_child(
            &app,
            &provision,
            &format!("svc_{name}"),
            &format!("the run of svc_{name}"),
        )
        .await;
        services.push((name, program::service_ref(id)));
    }

    // Deterministic kill place: four step bodies stand at the gate; both durable functions wait for them; the graph and
    // the root are suspended.
    wait_body_keys(&url, "schema", &service_keys(), 1).await;
    wait_body_keys(&url, "seed", &service_keys(), 1).await;
    let tree_suspended = async || {
        for (_, run) in &services {
            if !suspended_in_step_of_kind(&app, run, StepKind::WaitForAll).await {
                return None;
            }
        }
        if !last_wake_up_suspended(&app, &provision).await {
            return None;
        }
        suspended_in_step_of_kind(&app, &root, StepKind::Child)
            .await
            .then_some(())
    };
    wait_until(
        tree_suspended,
        STEP_BOUND,
        "the root, the graph and both services suspended",
    )
    .await;
    let mut killed_pids: BTreeSet<u32> = scenario
        .workers
        .get(first)
        .descendants()
        .expect("the children of the first worker");
    killed_pids.insert(first_pid);
    scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    let at_kill: BTreeSet<(String, String)> = invariants::ledger_starts(&url, None)
        .await
        .into_iter()
        .filter(|start| killed_pids.contains(&start.pid))
        .map(|start| (start.body, start.key))
        .collect();
    for body in ["schema", "seed"] {
        for key in service_keys() {
            // guarantee: W11
            assert!(
                at_kill.contains(&body_key(body, key)),
                "the body {body} {key} was not running in the killed worker: {at_kill:?}"
            );
        }
    }

    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _second_id = live_worker_id(&app, scenario.workers.pid(second)).await;
    ledger::open_gate(&url, SERVICE_GATE)
        .await
        .expect("the gate opens");
    ledger::open_gate(&url, MIGRATE_GATE)
        .await
        .expect("the migrate gate opens");
    let end = wait_for_end(&app, &root, END_BOUND).await;
    expect_completed_end(end, &expected_root(), "the root").await;

    // outcome_everywhere: every run of the tree reads its end through its own wait and state, and the parent's step.
    let mut migrates = Vec::new();
    for (name, run) in &services {
        let id = workflow_id(
            child_run(
                &app,
                run,
                StepAddress::Number(4),
                &format!("the run of the migrate graph of {name}"),
            )
            .await,
            "migrate",
        );
        migrates.push((*name, program::migrate_ref(id)));
    }
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected_root()),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &provision,
        RunEndKind::Completed,
        &completed_text(&expected_provision()),
    )
    .await;
    let root_node = app
        .step(&root, 3u32, program::provision_definition())
        .await
        .expect("the provision step of the root");
    // guarantee: D02p
    assert!(
        matches!(&root_node.outcome, Some(Ok(found)) if *found == expected_provision()),
        "{root_node:?}"
    );
    for ((name, service), (_, migrate)) in services.iter().zip(&migrates) {
        invariants::check_workflow_end(
            &app,
            service,
            RunEndKind::Completed,
            &completed_text(&expected_service(name)),
        )
        .await;
        invariants::check_workflow_end(
            &app,
            migrate,
            RunEndKind::Completed,
            &completed_text(&expected_migrate(name)),
        )
        .await;
        let node = app
            .step(
                &provision,
                format!("svc_{name}"),
                program::service_definition(),
            )
            .await
            .expect("the service node");
        // guarantee: D57p
        assert!(
            matches!(&node.outcome, Some(Ok(found)) if *found == expected_service(name)),
            "{node:?}"
        );
        let step = app
            .step(service, 4u32, program::migrate_definition())
            .await
            .expect("the migrate step of the service");
        // guarantee: T08p
        assert!(
            matches!(&step.outcome, Some(Ok(found)) if *found == expected_migrate(name)),
            "{step:?}"
        );
    }
    let fresh = producer(program::definitions(mode), &url).expect("the fresh producer");
    // guarantee: W8
    assert_eq!(
        invariants::read_text(&fresh, &root).await,
        completed_text(&expected_root()),
        "a fresh app read the root"
    );
    // guarantee: D15p
    assert_eq!(
        invariants::read_text(&fresh, &provision).await,
        completed_text(&expected_provision()),
        "a fresh app read the graph"
    );
    for ((name, service), (_, migrate)) in services.iter().zip(&migrates) {
        // guarantee: D21p
        assert_eq!(
            invariants::read_text(&fresh, service).await,
            completed_text(&expected_service(name)),
            "a fresh app read {name}"
        );
        // guarantee: D28p
        assert_eq!(
            invariants::read_text(&fresh, migrate).await,
            completed_text(&expected_migrate(name)),
            "a fresh app read the migrate of {name}"
        );
    }
    fresh.close().await;

    // The published phase and the tenant row (the database step wrote it in its step transaction, once).
    match app.published(&root, PHASE).await {
        Ok(PublishedReadAnswer::Published(phase)) => assert_eq!(phase, PHASE_PROVISIONED),
        other => panic!("the published phase: {other:?}"),
    }
    assert_eq!(
        program::tenant_rows(&url).await.expect("the tenant rows"),
        vec!["t1".to_owned()]
    );

    // effects_once, bodies_bounded, no_overlap.
    invariants::check_effects_once(&url, &expected_effects()).await;
    invariants::check_body_starts(&url, &expected_body_starts()).await;
    for (number, body, make_ref) in [
        (1_u32, "schema", program::schema_task_ref as fn(_) -> _),
        (2_u32, "seed", program::seed_task_ref as fn(_) -> _),
    ] {
        let mut by_key: BTreeMap<String, Vec<AttemptFacts>> = BTreeMap::new();
        for (name, run) in &services {
            let found = child_run(
                &app,
                run,
                StepAddress::Number(number),
                &format!("the run of {body} step {number} of {name}"),
            )
            .await;
            let task = make_ref(task_id(found, "the task step"));
            let _previous = by_key.insert(
                format!("t1:{name}"),
                invariants::attempts(&app, &task).await,
            );
        }
        invariants::check_tokens_grow_with_keys(&url, body, &[], &by_key).await;
    }

    // history_matches_effects and crash_traceable: each step that stood at the gate lost one attempt on the killed worker
    // and completed on the retry; no other attempt is a loss.
    for (name, run) in &services {
        for (number, make_ref) in [
            (1_u32, program::schema_task_ref as fn(_) -> _),
            (2, program::seed_task_ref),
        ] {
            let found = child_run(
                &app,
                run,
                StepAddress::Number(number),
                &format!("the run of step {number} of {name}"),
            )
            .await;
            let task = make_ref(task_id(found, "the task step"));
            let facts = invariants::attempts(&app, &task).await;
            let lost = invariants::check_lost_then_retried(
                &facts,
                &killed_worker,
                &format!("{name} step {number}"),
                true,
            );
            assert_eq!(lost, 1, "{name} step {number}: {lost} lost attempts");
            assert_eq!(facts.len(), 2);
        }
    }
    invariants::check_lost_wake_ups_with(
        &app,
        &root,
        &killed_worker,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    invariants::check_lost_wake_ups_with(
        &app,
        &provision,
        &killed_worker,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    for ((_, service), (_, migrate)) in services.iter().zip(&migrates) {
        invariants::check_lost_wake_ups_with(
            &app,
            service,
            &killed_worker,
            invariants::LostWakeUpExpectation::allowing_no_loss(),
        )
        .await;
        invariants::check_lost_wake_ups_with(
            &app,
            migrate,
            &killed_worker,
            invariants::LostWakeUpExpectation::allowing_no_loss(),
        )
        .await;
    }

    // lineage: each level names the step or node that made it.
    invariants::check_origin(&app, &root, &Origin::SentByCaller).await;
    invariants::check_origin(&app, &provision, &sent_by(root.id(), 3)).await;
    for ((name, service), (_, migrate)) in services.iter().zip(&migrates) {
        let node = app
            .step(
                &provision,
                format!("svc_{name}"),
                program::service_definition(),
            )
            .await
            .expect("the service node");
        invariants::check_origin(&app, service, &sent_by(provision.id(), node.facts.number()))
            .await;
        invariants::check_origin(&app, migrate, &sent_by(service.id(), 4)).await;
        let created = child_run(&app, service, StepAddress::Number(1), "create_schema run").await;
        let created = program::schema_task_ref(task_id(created, "create_schema"));
        invariants::check_task_origin(&app, &created, &sent_by(service.id(), 1)).await;
        let first_node = child_run(
            &app,
            migrate,
            StepAddress::Node("migrate_up"),
            "migrate_up run",
        )
        .await;
        let first_node = program::migrate_up_task_ref(task_id(first_node, "migrate_up"));
        invariants::check_task_origin(&app, &first_node, &sent_by(migrate.id(), 1)).await;
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => cmp_02_onboarding_three_levels_deep_survives_a_worker_kill_isolated,
        SharedAsync => cmp_02_onboarding_three_levels_deep_survives_a_worker_kill_shared_async,
        SharedThread => cmp_02_onboarding_three_levels_deep_survives_a_worker_kill_shared_thread,
    ]
);

async fn wait_status<W: WorkflowRef>(
    app: &Client,
    run: &W,
    wanted: impl Fn(&WorkflowRunState) -> bool,
    what: &str,
) {
    wait_until(
        async || match app.state(run).await {
            Ok(state) => wanted(&state.state).then_some(()),
            Err(reason) => panic!("state of {}: {reason}", run.id()),
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn wait_effects(url: &str, effect: &str, keys: &[&str], what: &str) {
    wait_until(
        async || {
            let applied: BTreeSet<String> = ledger::effects(url)
                .await
                .expect("effects read")
                .into_iter()
                .filter(|item| item.effect == effect)
                .map(|item| item.key)
                .collect();
            keys.iter().all(|key| applied.contains(*key)).then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

struct Tree {
    root: program::OnboardRef,
    provision: program::ProvisionRef,
    services: Vec<(&'static str, program::ServiceRef)>,
    migrates: Vec<(&'static str, program::MigrateRef)>,
}

async fn build_tree(
    app: &Client,
    url: &str,
    mode: Mode,
    tenant_id: &'static str,
    services_names: [&'static str; 2],
) -> Tree {
    let tenant = Tenant {
        tenant_id: tenant_id.to_owned(),
        services: services_names
            .iter()
            .map(|name| (*name).to_owned())
            .collect(),
    };
    let call_tenant = tenant.clone();
    let started = when_range_open(async || {
        app.start(program::onboard_call(mode, call_tenant.clone()))
            .await
    })
    .await;
    let root = match started {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("the start of the root: {other:?}"),
    };
    let keys: Vec<String> = services_names
        .iter()
        .map(|name| format!("{tenant_id}:{name}"))
        .collect();
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    wait_body_keys(url, "schema", &key_refs, 1).await;
    wait_body_keys(url, "seed", &key_refs, 1).await;
    let provision = program::provision_ref(workflow_id(
        child_run(
            app,
            &root,
            StepAddress::Number(3),
            "the run of the child graph provision",
        )
        .await,
        "provision",
    ));
    let mut services = Vec::new();
    for name in services_names {
        let id = graph_child(
            app,
            &provision,
            &format!("svc_{name}"),
            &format!("the run of svc_{name}"),
        )
        .await;
        services.push((name, program::service_ref(id)));
    }
    ledger::open_gate(url, SERVICE_GATE)
        .await
        .expect("the service gate opens");
    wait_body_keys(url, "migrate_up", &key_refs, 1).await;
    let mut migrates = Vec::new();
    for (name, run) in &services {
        let id = workflow_id(
            child_run(
                app,
                run,
                StepAddress::Number(4),
                &format!("the run of the migrate graph of {name}"),
            )
            .await,
            "migrate",
        );
        migrates.push((*name, program::migrate_ref(id)));
    }
    Tree {
        root,
        provision,
        services,
        migrates,
    }
}

async fn scenario_pause_depth3(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp02_pause_depth3")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    program::install_tenant_rows(&url)
        .await
        .expect("the tenant rows table");
    let selection = Selection::standard(Program::Onboarding, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let tree = build_tree(&app, &url, mode, "t2", SERVICES).await;
    let keys = ["t2:db", "t2:cache"];
    let paused = app.pause(&tree.root, "pause at depth 3").await;
    // guarantee: W4
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "pause: {paused:?}"
    );
    wait_status(
        &app,
        &tree.root,
        |status| matches!(status, WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator),
        "root paused",
    )
    .await;
    wait_status(
        &app,
        &tree.provision,
        |status| matches!(status, WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Parent),
        "provision paused by its parent",
    )
    .await;
    for (_, run) in &tree.services {
        wait_status(
            &app,
            run,
            |status| matches!(status, WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Parent),
            "service paused by its parent",
        )
        .await;
    }
    for (_, run) in &tree.migrates {
        wait_status(
            &app,
            run,
            |status| matches!(status, WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Parent),
            "migrate paused by its parent",
        )
        .await;
    }
    ledger::open_gate(&url, MIGRATE_GATE)
        .await
        .expect("the migrate gate opens");
    wait_effects(
        &url,
        "migrate_up",
        &keys,
        "migrate_up effects applied while paused",
    )
    .await;
    for (name, run) in &tree.migrates {
        wait_until(
            async || {
                invariants::step_run_id(&app, run, StepAddress::Node("migrate_up"))
                    .await
                    .map(|_| ())
            },
            STEP_BOUND,
            &format!("the migrate_up node of {name} ended while paused"),
        )
        .await;
    }
    let starts = invariants::ledger_starts(&url, None).await;
    // guarantee: G20
    assert!(
        !starts.iter().any(|start| start.body == "verify"),
        "verify started while the tree was paused"
    );
    let state = app.state(&tree.root).await.expect("root state");
    assert!(
        matches!(&state.state, WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator),
        "{:?}",
        state.state
    );
    let resumed = app.resume(&tree.root, "resume at depth 3").await;
    assert!(
        matches!(resumed, CommandOutcome::Applied { .. }),
        "resume: {resumed:?}"
    );
    let root_end = wait_for_end(&app, &tree.root, END_BOUND).await;
    let expected_root = Onboarded {
        tenant_id: "t2".to_owned(),
        services: SERVICES.iter().map(|name| (*name).to_owned()).collect(),
    };
    expect_completed_end(root_end, &expected_root, "the root").await;
    let provision_end = wait_for_end(&app, &tree.provision, END_BOUND).await;
    let expected_provision = Smoked {
        tenant_id: "t2".to_owned(),
        services: SERVICES.iter().map(|name| (*name).to_owned()).collect(),
    };
    expect_completed_end(provision_end, &expected_provision, "the provision graph").await;
    for (name, run) in &tree.services {
        let end = wait_for_end(&app, run, END_BOUND).await;
        expect_completed_end(
            end,
            &ServiceReady {
                tenant_id: "t2".to_owned(),
                name: (*name).to_owned(),
                host: host_of("t2"),
            },
            name,
        )
        .await;
    }
    for (name, run) in &tree.migrates {
        let end = wait_for_end(&app, run, END_BOUND).await;
        expect_completed_end(
            end,
            &Migrated {
                tenant_id: "t2".to_owned(),
                name: (*name).to_owned(),
            },
            name,
        )
        .await;
    }
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("validate", &["t2"]),
            ("dns", &["t2"]),
            ("schema", &keys),
            ("seed", &keys),
            ("migrate_up", &keys),
            ("verify", &keys),
            ("smoke", &["t2"]),
            ("notify", &["t2"]),
        ]),
    )
    .await;
    let mut starts_map = BTreeMap::from([
        (body_key("validate", "t2"), 1),
        (body_key("dns", "t2"), 1),
        (body_key("smoke", "t2"), 1),
        (body_key("notify", "t2"), 1),
    ]);
    for key in keys {
        for body in ["schema", "seed", "migrate_up", "verify"] {
            let _ = starts_map.insert(body_key(body, key), 1);
        }
    }
    invariants::check_body_starts(&url, &starts_map).await;
    invariants::check_no_stuck_run(&app).await;
    let _exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("worker stops");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn scenario_cancel_depth3(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp02_cancel_depth3")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    program::install_tenant_rows(&url)
        .await
        .expect("the tenant rows table");
    let selection = Selection::standard(Program::Onboarding, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let killed_worker: WorkerId = live_worker_id(&app, first_pid).await;
    let tree = build_tree(&app, &url, mode, "t3", SERVICES).await;
    let keys = ["t3:db", "t3:cache"];
    let cancelled = app
        .cancel(
            &tree.root,
            RunningSteps::LetRunningStepsFinish,
            "cancel at depth 3",
        )
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "cancel: {cancelled:?}"
    );
    let ending = |status: &WorkflowRunState| matches!(status, WorkflowRunState::Open(open) if open.code == WorkflowRunOpenCode::Ending);
    wait_status(
        &app,
        &tree.root,
        ending,
        "root ENDING while the depth-3 work runs",
    )
    .await;
    for (_, run) in tree.services.iter().map(|(name, run)| (*name, run)) {
        wait_status(
            &app,
            run,
            ending,
            "service ENDING by parent cancel before the kill",
        )
        .await;
    }
    for (_, run) in &tree.migrates {
        wait_status(
            &app,
            run,
            ending,
            "migrate ENDING by parent cancel before the kill",
        )
        .await;
    }
    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of w1");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _second_id = live_worker_id(&app, scenario.workers.pid(second)).await;
    ledger::open_gate(&url, MIGRATE_GATE)
        .await
        .expect("the migrate gate opens");
    match app.wait(&tree.root, END_BOUND).await {
        Err(WaitError::NotCompleted(_)) => {}
        other => panic!("root wait: {other:?}"),
    }
    invariants::check_workflow_not_completed(
        &app,
        &tree.root,
        RunEndKind::Cancelled,
        ReasonCode::CancelledByOperator,
    )
    .await;
    let provision_end = app.wait(&tree.provision, END_BOUND).await;
    // guarantee: W3
    assert!(
        matches!(provision_end, Err(WaitError::NotCompleted(_))),
        "provision: {provision_end:?}"
    );
    invariants::check_workflow_not_completed(
        &app,
        &tree.provision,
        RunEndKind::Cancelled,
        ReasonCode::CancelledByParent,
    )
    .await;
    for (name, run) in &tree.services {
        let child_end = app.wait(run, END_BOUND).await;
        assert!(
            matches!(child_end, Err(WaitError::NotCompleted(_))),
            "{name}: {child_end:?}"
        );
        invariants::check_workflow_not_completed(
            &app,
            run,
            RunEndKind::Cancelled,
            ReasonCode::CancelledByParent,
        )
        .await;
    }
    for (name, run) in &tree.migrates {
        let child_end = app.wait(run, END_BOUND).await;
        assert!(
            matches!(child_end, Err(WaitError::NotCompleted(_))),
            "{name}: {child_end:?}"
        );
        invariants::check_workflow_not_completed(
            &app,
            run,
            RunEndKind::Cancelled,
            ReasonCode::CancelledByParent,
        )
        .await;
    }
    let starts = invariants::ledger_starts(&url, None).await;
    // guarantee: G9
    assert!(
        !starts.iter().any(|start| start.body == "verify"),
        "verify started after the root cancel"
    );
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("validate", &["t3"]),
            ("dns", &["t3"]),
            ("schema", &keys),
            ("seed", &keys),
        ]),
    )
    .await;
    let mut starts_map =
        BTreeMap::from([(body_key("validate", "t3"), 1), (body_key("dns", "t3"), 1)]);
    for key in keys {
        for body in ["schema", "seed", "migrate_up"] {
            let _ = starts_map.insert(body_key(body, key), 1);
        }
    }
    invariants::check_body_starts(&url, &starts_map).await;
    for (_, run) in &tree.migrates {
        invariants::check_lost_wake_ups_with(
            &app,
            run,
            &killed_worker,
            invariants::LostWakeUpExpectation::allowing_no_loss(),
        )
        .await;
    }
    invariants::check_lost_wake_ups_with(
        &app,
        &tree.root,
        &killed_worker,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    invariants::check_lost_wake_ups_with(
        &app,
        &tree.provision,
        &killed_worker,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    for (_, run) in &tree.services {
        invariants::check_lost_wake_ups_with(
            &app,
            run,
            &killed_worker,
            invariants::LostWakeUpExpectation::allowing_no_loss(),
        )
        .await;
    }
    let mut lost_steps = 0usize;
    for (name, run) in &tree.migrates {
        let made = invariants::step_run_id(&app, run, StepAddress::Node("migrate_up"))
            .await
            .unwrap_or_else(|| panic!("the migrate_up node of {name} made no run"));
        let node_ref = program::migrate_up_task_ref(task_id(made, "migrate_up"));
        let facts = invariants::attempts(&app, &node_ref).await;
        assert_eq!(facts.len(), 1, "{name}: {facts:?}");
        if let AttemptFacts::Ended(ended) = &facts[0]
            && let AttemptEnd::EndedByEngine { code, ended_by, .. } = &ended.end
            && *code
                == perennial::AttemptEndCode::BuiltIn(perennial::BuiltInCode::AttemptLostWithWorker)
        {
            assert_eq!(ended.worker, killed_worker, "{name}: {ended:?}");
            assert_eq!(*ended_by, perennial::EndedBy::Recovery, "{name}: {ended:?}");
            lost_steps += 1;
        }
    }
    // guarantee: RR4
    assert_eq!(
        lost_steps,
        tree.migrates.len(),
        "the killed migrate_up attempts read {lost_steps} losses"
    );
    for (_, run) in &tree.migrates {
        let history = invariants::history(&app, run).await;
        assert!(
            !history
                .iter()
                .any(|row| matches!(row.event, perennial::WorkflowRunEvent::Quarantined { .. })),
            "a run of the cancelled tree was quarantined"
        );
    }
    let history = invariants::history(&app, &tree.root).await;
    assert!(
        !history
            .iter()
            .any(|row| matches!(row.event, perennial::WorkflowRunEvent::Quarantined { .. }))
    );
    invariants::check_no_stuck_run(&app).await;
    let _exit = scenario
        .workers
        .get(second)
        .terminate()
        .expect("worker stops");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario_pause_depth3,
    [
        Isolated => cmp_02_a_pause_at_depth_three_parks_the_tree_and_its_running_steps_finish_while_paused_isolated,
        SharedAsync => cmp_02_a_pause_at_depth_three_parks_the_tree_and_its_running_steps_finish_while_paused_shared_async,
        SharedThread => cmp_02_a_pause_at_depth_three_parks_the_tree_and_its_running_steps_finish_while_paused_shared_thread,
    ]
);
scenario_per_mode!(
    scenario_cancel_depth3,
    [
        Isolated => cmp_02_root_cancel_at_depth_three_during_the_drain_survives_a_kill_during_unwind_isolated,
        SharedAsync => cmp_02_root_cancel_at_depth_three_during_the_drain_survives_a_kill_during_unwind_shared_async,
        SharedThread => cmp_02_root_cancel_at_depth_three_during_the_drain_survives_a_kill_during_unwind_shared_thread,
    ]
);

/// The number of the step or node `node` in `steps`.
fn step_number_of(steps: &[StepFacts], node: &str) -> u32 {
    steps
        .iter()
        .find(|step| step.node() == Some(node))
        .unwrap_or_else(|| panic!("no node {node} in {steps:?}"))
        .number()
}

/// The values that shape the child graph are written after the parent graph was built and while its nodes run: the child
/// graph has one node for each site of the north, and its report the sites of the south. The survey was started by a
/// task run: the child graph, its durable child and the step of that child all read that start as their root.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cmp_02_a_child_graph_has_the_nodes_that_its_parents_values_name_and_every_level_reads_the_root()
 {
    let mut scenario = Scenario::start(WORKER, "cmp02_survey")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    survey::install_sites(&url).await;
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::Survey, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(survey::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let opener =
        match when_range_open(async || app.send(survey::open_survey_call("s1")).await).await {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("the send of the opener: {other:?}"),
        };
    let opened = wait_for_task_end(&app, &opener, STEP_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("the opener: {failure}"));
    let root = survey::survey_ref(opened.survey_run);

    // The parent graph is built and its two tasks run; nobody has written a site, and the child graph has no run.
    wait_body_keys(&url, "list_sites", &["s1:north", "s1:south"], 1).await;
    let root_steps = invariants::steps(&app, &root).await;
    let nodes: Vec<Option<&str>> = root_steps.iter().map(StepFacts::node).collect();
    assert_eq!(nodes, [Some("north"), Some("south"), Some("visits")]);
    assert_eq!(
        invariants::step_run_id(&app, &root, StepAddress::Node("visits")).await,
        None
    );
    survey::write_sites(&url, "north", &["quay", "mill", "weir"]).await;
    survey::write_sites(&url, "south", &["ford", "lock"]).await;
    ledger::open_gate(&url, survey::SITES_GATE)
        .await
        .expect("open the gate of the sites");

    let end = wait_for_end(&app, &root, END_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("the survey: {failure}"));
    let visits = child_run_ref(
        &app,
        &root,
        StepAddress::Node("visits"),
        survey::visit_sites_ref,
        "the run of the child graph visits",
    )
    .await;
    let visit_steps = invariants::steps(&app, &visits).await;
    let nodes: Vec<Option<&str>> = visit_steps.iter().map(StepFacts::node).collect();
    // guarantee: W1
    assert_eq!(
        nodes,
        [
            Some("visit_quay"),
            Some("visit_mill"),
            Some("visit_weir"),
            Some("report")
        ],
        "the nodes of the child graph: {visit_steps:?}"
    );
    // guarantee: W1
    assert_eq!(end.sites, ["ford", "lock"], "{end:?}");
    let sites = ["s1:quay", "s1:mill", "s1:weir"];
    invariants::check_effects_once(
        &url,
        &effect_set(&[("visit_site", &sites), ("file_report", &["s1"])]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = sites
        .iter()
        .map(|site| (body_key("visit_site", site), 1))
        .collect();
    for (body, key) in [
        ("list_sites", "s1:north"),
        ("list_sites", "s1:south"),
        ("file_report", "s1"),
    ] {
        let _previous = starts.insert(body_key(body, key), 1);
    }
    invariants::check_body_starts(&url, &starts).await;

    // The lineage that each level read: its parent is the level above it, its root the start of the survey.
    let report = child_run_ref(
        &app,
        &visits,
        StepAddress::Node("report"),
        survey::report_sites_ref,
        "the run of the child function report",
    )
    .await;
    let parents = [
        Origin::SentByRun {
            run_id: RunId::Workflow(root.id().clone()),
            step: Some(step_number_of(&root_steps, "visits")),
        },
        Origin::SentByRun {
            run_id: RunId::Workflow(visits.id().clone()),
            step: Some(step_number_of(&visit_steps, "report")),
        },
        Origin::SentByRun {
            run_id: RunId::Workflow(report.id().clone()),
            step: Some(1),
        },
    ];
    let started_by = Origin::SentByRun {
        run_id: RunId::Task(opener.id().clone()),
        step: None,
    };
    invariants::check_origin(&app, &root, &started_by).await;
    let origins: Vec<&str> = end
        .read_by
        .iter()
        .map(|read| read.origin.as_str())
        .collect();
    assert_eq!(origins, parents.each_ref().map(origin_text), "{end:?}");
    let root_origins: Vec<&str> = end
        .read_by
        .iter()
        .map(|read| read.root_origin.as_str())
        .collect();
    // guarantee: W11
    assert_eq!(
        root_origins,
        parents.each_ref().map(|_| origin_text(&started_by)),
        "the root origins that the child graph, its child function and the step of that read"
    );
    invariants::check_workflow_end(&app, &root, RunEndKind::Completed, &completed_text(&end)).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// A run of `gather_crews` and its child runs, by crew.
struct CrewRuns {
    parent: DurableRunRef<Crews, CrewsDone, NoError>,
    members: Vec<(&'static str, DurableRunRef<Crew, CrewDone, NoError>)>,
}

/// Start `gather_crews`; give its runs once each body stands at the gate of its crew and all the waits are open.
async fn start_crews(app: &Client, url: &str, names: [&'static str; 2]) -> CrewRuns {
    let parent = start_run(app, || nested_waits::gather_crews_call(&names)).await;
    let shifts = shift_keys(&names);
    let keys: Vec<&str> = shifts.iter().map(String::as_str).collect();
    wait_body_keys(url, "work", &keys, 1).await;
    let mut members = Vec::new();
    for (number, name) in (1_u32..).zip(names) {
        let what = format!("the run of crew {name}");
        let member = child_run_ref(
            app,
            &parent,
            StepAddress::Number(number),
            nested_waits::gather_crew_ref,
            &what,
        )
        .await;
        let what = format!("the wait of crew {name} open");
        wait_suspended_in(app, &member, StepKind::WaitForAll, &what).await;
        members.push((name, member));
    }
    wait_suspended_in(
        app,
        &parent,
        StepKind::WaitForAll,
        "the wait of the parent open",
    )
    .await;
    CrewRuns { parent, members }
}

fn shift_keys(names: &[&str]) -> Vec<String> {
    names
        .iter()
        .flat_map(|name| {
            (0..nested_waits::WORKERS_PER_CREW).map(|number| nested_waits::shift_key(name, number))
        })
        .collect()
}

async fn open_crew_gate(url: &str, name: &str) {
    ledger::open_gate(url, &nested_waits::crew_gate(name))
        .await
        .expect("open the gate of a crew");
}

/// What `gather_crews` answers for `names`.
fn crews_done(names: [&str; 2]) -> CrewsDone {
    CrewsDone {
        crews: names
            .iter()
            .map(|name| CrewDone {
                name: (*name).to_owned(),
                workers: (0..nested_waits::WORKERS_PER_CREW).collect(),
            })
            .collect(),
    }
}

/// The positions in the record of a run at which an event that `matches` accepts was written.
fn positions(record: &[HistoryRow], matches: impl Fn(&WorkflowRunEvent) -> bool) -> Vec<usize> {
    record
        .iter()
        .enumerate()
        .filter(|(_, row)| matches(&row.event))
        .map(|(position, _)| position)
        .collect()
}

/// The positions in the record of a run at which a step of `kind` succeeded.
fn succeeded(record: &[HistoryRow], kind: StepKind) -> Vec<usize> {
    positions(record, |event| {
        matches!(
            event,
            WorkflowRunEvent::StepRecorded { kind: recorded, state: StepStateCode::Succeeded, .. }
                if *recorded == kind
        )
    })
}

/// In the record of each member run, its wait resolved before the run ended; in the record of the parent, the steps of all
/// member runs ended before its wait resolved.
async fn check_waits_resolved_from_below(app: &Client, runs: &CrewRuns) {
    for (name, member) in &runs.members {
        let record = invariants::history(app, member).await;
        let resolved = succeeded(&record, StepKind::WaitForAll);
        let ended = positions(&record, |event| {
            matches!(event, WorkflowRunEvent::Ended { .. })
        });
        // guarantee: D15p
        assert!(
            resolved.len() == 1 && ended.len() == 1 && resolved < ended,
            "{name}: its run ended before its wait resolved: {record:?}"
        );
    }
    let record = invariants::history(app, &runs.parent).await;
    let resolved = succeeded(&record, StepKind::WaitForAll);
    let ended_members = succeeded(&record, StepKind::Child);
    // guarantee: D15p
    assert!(
        resolved.len() == 1
            && ended_members.len() == runs.members.len()
            && ended_members.iter().all(|position| *position < resolved[0]),
        "the wait of the parent resolved before its member runs ended: {record:?}"
    );

    // The recorded times agree with that order.
    let steps = invariants::steps(app, &runs.parent).await;
    let wait_ended_at = steps
        .iter()
        .find_map(|step| match step {
            StepFacts::Ended(ended) if ended.kind == StepKind::WaitForAll => Some(ended.ended_at),
            StepFacts::Ended(_)
            | StepFacts::Open(_)
            | StepFacts::Skipped(_)
            | StepFacts::KeptRunning(_) => None,
        })
        .unwrap_or_else(|| panic!("the wait of the parent has not ended: {steps:?}"));
    for (name, member) in &runs.members {
        let (ended_at, _) = invariants::end_event(app, member).await;
        // guarantee: D15p
        assert!(
            wait_ended_at >= ended_at,
            "{name}: its run ended at {ended_at}, after the recorded end of the wait of its parent, {wait_ended_at}"
        );
    }
}

/// Two child runs are the members of the wait of their parent, and each waits for its own steps. While the wait of one
/// child is open, the end of the other child does not resolve the wait of the parent. When the members of both inner
/// waits end together, each inner wait still resolves before the outer one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cmp_02_a_wait_resolves_only_after_the_waits_of_its_member_runs() {
    let mut scenario = Scenario::start(WORKER, "cmp02_nested_waits")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::NestedWaits, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(nested_waits::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    // The crew `early` ends while the wait of the crew `late` is open.
    let apart = start_crews(&app, &url, ["early", "late"]).await;
    open_crew_gate(&url, "early").await;
    let steps = wait_until(
        async || {
            let steps = invariants::steps(&app, &apart.parent).await;
            matches!(steps.first(), Some(StepFacts::Ended(_))).then_some(steps)
        },
        STEP_BOUND,
        "the parent took the end of the crew early",
    )
    .await;
    let (_, late) = &apart.members[1];
    let open_waits = |steps: &[StepFacts]| -> Vec<bool> {
        steps
            .iter()
            .filter(|step| step.kind() == StepKind::WaitForAll)
            .map(|step| matches!(step, StepFacts::Open(_)))
            .collect()
    };
    let late_steps = invariants::steps(&app, late).await;
    assert_eq!(open_waits(&late_steps), [true], "{late_steps:?}");
    // guarantee: D15p
    assert_eq!(
        open_waits(&steps),
        [true],
        "the wait of the parent while the wait of its member run is open: {steps:?}"
    );
    open_crew_gate(&url, "late").await;
    let end = wait_for_end(&app, &apart.parent, END_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("the crews early and late: {failure}"));
    assert_eq!(end, crews_done(["early", "late"]));
    check_waits_resolved_from_below(&app, &apart).await;

    // Every member of both inner waits ends in one window.
    let together = start_crews(&app, &url, ["left", "right"]).await;
    open_crew_gate(&url, "left").await;
    open_crew_gate(&url, "right").await;
    let end = wait_for_end(&app, &together.parent, END_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("the crews left and right: {failure}"));
    assert_eq!(end, crews_done(["left", "right"]));
    check_waits_resolved_from_below(&app, &together).await;

    let shifts = shift_keys(&["early", "late", "left", "right"]);
    let keys: Vec<&str> = shifts.iter().map(String::as_str).collect();
    invariants::check_effects_once(&url, &effect_set(&[("work", &keys)])).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
