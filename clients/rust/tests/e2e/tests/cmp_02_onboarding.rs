//! Scenario CMP-02 (composition): tenant onboarding three levels deep, through a worker kill.
//!
//! The root `onboard_tenant` runs the child graph `provision`, which runs one child durable function
//! `configure_service` for each service, which runs two gated steps and the child graph `migrate`. The kill lands while
//! the four step bodies stand at the gate and the whole tree is suspended; a second worker recovers it.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use horsies::{
    AttemptFacts, Client, Origin, PublishedAnswer, RunEndKind, RunId, StepKind, WorkflowRunId,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::helpers::{
    child_run, last_wake_up_suspended, suspended_in_step_of_kind, wait_body_keys, wait_for_end,
};
use horsies_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, task_id, workflow_id,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use horsies_e2e::programs::onboarding::{
    self as program, Migrated, Onboarded, PHASE, PHASE_PROVISIONED, SERVICE_GATE, ServiceReady,
    Smoked, Tenant, host_of,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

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
        run: RunId::Workflow(run.clone()),
        step: Some(step),
    }
}

/// The step `node` of `parent` made a workflow run.
async fn graph_child<W: horsies::WorkflowRef>(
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
        // guarantee: W1
        Ok(found) => assert_eq!(&found, expected, "{subject}"),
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
        horsies::StartOutcome::Started(started) => started.run,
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
        Ok(PublishedAnswer::Published(phase)) => assert_eq!(phase, PHASE_PROVISIONED),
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
