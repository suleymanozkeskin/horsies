//! Scenario CMP-05 (composition): children that a deploy bug quarantined hold their parents visibly until a fixed
//! build runs and the operator unblocks each child.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, Client, CommandOutcome, Origin, Quarantine, QuarantineId,
    QuarantineReason, RunEndKind, RunFilter, RunId, RunSummary, RunningSteps, SignalOutcome,
    StartOutcome, StateChangeCause, StepFacts, TaskRunOpenCode, TaskRunState, WaitAnswer,
    WaitError, WorkflowRef, WorkflowRunEvent, WorkflowRunId, WorkflowRunOpenCode, WorkflowRunState,
    sets::{DurableRunEndReason, UnblockReason, WorkflowRunEndCancel},
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{
    AttemptsOfBody, check_attempts_match_ledger, child_run, wait_body_keys, wait_for_end,
};
use perennial_e2e::invariants::{
    self, PAGE_SIZE, StepAddress, body_key, completed_text, effect_set, workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::obs_ver_helpers::{check_fresh_app_reads, task_run_refs, wait_quarantined};
use perennial_e2e::programs::catalog_import::{
    self as program, Catalog, EXPLODE_SHARDS, FRONTIER, FrontierRef, FrontierSignal, Item,
    Normalized, Rebuild, Rebuilt, Report, ShardIn, ShardPart, Sharded, normalize_definition,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const END_BOUND: Duration = Duration::from_secs(120);
const SKUS: [&str; 3] = ["A1", "X2", "X3"];
const SHARDS: u32 = 3;

type NormalizeRunRef = perennial::DurableRunRef<Item, Normalized, perennial::NoError>;
type ShardRunRef = perennial::GraphRunRef<ShardIn, Sharded>;

const QUARANTINED: [(&str, QuarantineReason); 5] = [
    ("import/X2", QuarantineReason::WorkflowCodeRaised),
    ("import/X3", QuarantineReason::WorkflowCodeRaised),
    ("import/shards", QuarantineReason::GraphBuildRefused),
    ("rebuild/shards", QuarantineReason::GraphBuildRefused),
    ("rebuild/X4", QuarantineReason::WorkflowCodeRaised),
];

fn skus() -> Vec<String> {
    SKUS.iter().map(|sku| (*sku).to_owned()).collect()
}

fn expected_import() -> Report {
    Report {
        catalog_id: "c1".to_owned(),
        items: SKUS
            .iter()
            .map(|sku| Normalized {
                sku: (*sku).to_owned(),
                text: format!("normalized:{sku}"),
            })
            .collect(),
        sharded: Sharded {
            label: "import".to_owned(),
            parts: (0..SHARDS).collect(),
        },
    }
}

fn expected_rebuild() -> Rebuilt {
    Rebuilt {
        rebuild_id: "r1".to_owned(),
        sharded: Sharded {
            label: "rebuild".to_owned(),
            parts: (0..SHARDS).collect(),
        },
        item: Normalized {
            sku: "X4".to_owned(),
            text: "normalized:X4".to_owned(),
        },
    }
}

fn expected_child_text(name: &str) -> String {
    match name {
        "import/A1" | "import/X2" | "import/X3" => {
            let sku = &name["import/".len()..];
            completed_text(&Normalized {
                sku: sku.to_owned(),
                text: format!("normalized:{sku}"),
            })
        }
        "import/shards" => completed_text(&Sharded {
            label: "import".to_owned(),
            parts: (0..SHARDS).collect(),
        }),
        "rebuild/shards" => completed_text(&Sharded {
            label: "rebuild".to_owned(),
            parts: (0..SHARDS).collect(),
        }),
        "rebuild/X4" => completed_text(&Normalized {
            sku: "X4".to_owned(),
            text: "normalized:X4".to_owned(),
        }),
        other => panic!("the scenario has no child {other}"),
    }
}

enum Child {
    Graph(ShardRunRef),
    Durable(NormalizeRunRef),
}

impl Child {
    fn id(&self) -> &WorkflowRunId {
        match self {
            Child::Graph(run) => run.id(),
            Child::Durable(run) => run.id(),
        }
    }

    async fn quarantine(&self, app: &Client) -> Option<Quarantine> {
        let state = match self {
            Child::Graph(run) => app.state(run).await,
            Child::Durable(run) => app.state(run).await,
        };
        match state {
            Ok(found) => match found.state {
                WorkflowRunState::Quarantined(quarantined) => Some(quarantined.quarantine.clone()),
                _ => None,
            },
            Err(reason) => panic!("state of {}: {reason}", self.id()),
        }
    }

    async fn unblock(
        &self,
        app: &Client,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> CommandOutcome<UnblockReason> {
        match self {
            Child::Graph(run) => app.unblock(run, quarantine, reason).await,
            Child::Durable(run) => app.unblock(run, quarantine, reason).await,
        }
    }

    async fn check_workflow_end(&self, app: &Client, end: RunEndKind, expected_text: &str) {
        match self {
            Child::Graph(run) => invariants::check_workflow_end(app, run, end, expected_text).await,
            Child::Durable(run) => {
                invariants::check_workflow_end(app, run, end, expected_text).await
            }
        }
    }

    async fn read_text(&self, app: &Client) -> String {
        match self {
            Child::Graph(run) => invariants::read_text(app, run).await,
            Child::Durable(run) => invariants::read_text(app, run).await,
        }
    }

    async fn check_origin(&self, app: &Client, expected: &Origin) {
        match self {
            Child::Graph(run) => invariants::check_origin(app, run, expected).await,
            Child::Durable(run) => invariants::check_origin(app, run, expected).await,
        }
    }

    async fn history(&self, app: &Client) -> Vec<perennial::HistoryRow> {
        match self {
            Child::Graph(run) => invariants::history(app, run).await,
            Child::Durable(run) => invariants::history(app, run).await,
        }
    }

    async fn state_causes(&self, app: &Client) -> Vec<StateChangeCause> {
        match self {
            Child::Graph(run) => invariants::state_causes(app, run).await,
            Child::Durable(run) => invariants::state_causes(app, run).await,
        }
    }
}

fn task_run_id_of_step(facts: &StepFacts, subject: &str) -> perennial::TaskRunId {
    let run = match facts {
        StepFacts::Open(open) => match &open.run {
            perennial::OpenStepRun::StepHasRun(made) => made.run_id.clone(),
            other => panic!("{subject}: step run {other:?}"),
        },
        StepFacts::Ended(ended) => match &ended.run {
            perennial::StepRun::StepHasRun(made) => made.run_id.clone(),
            other => panic!("{subject}: step run {other:?}"),
        },
        other => panic!("{subject}: step has no run: {other:?}"),
    };
    match run {
        RunId::Task(id) => id,
        RunId::Workflow(id) => panic!("{subject}: step run {id} is not a task run"),
    }
}

async fn check_parent_open<W>(app: &Client, parent: &W)
where
    W: WorkflowRef,
    W::Output: std::fmt::Debug,
    W::Error: std::fmt::Debug,
    W::EndReason: std::fmt::Debug,
{
    let state = match app.state(parent).await {
        Ok(state) => state,
        Err(reason) => panic!("state of {}: {reason}", parent.id()),
    };
    match &state.state {
        WorkflowRunState::Open(open) => {
            // guarantee: R44p
            assert_eq!(
                open.code,
                WorkflowRunOpenCode::Active,
                "parent {}: {}",
                parent.id(),
                state.state
            )
        }
        other => panic!("parent {}: {other}", parent.id()),
    }
    match app.wait(parent, Duration::ZERO).await {
        Ok(WaitAnswer::StillOpen(_)) => {}
        other => panic!("parent {}: expected still open, got {other:?}", parent.id()),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp05")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let bug_selection = Selection {
        program: Program::CatalogImport,
        mode,
        build: Build::Bug,
    };
    let first = scenario
        .workers
        .start(bug_selection, "build1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _first_worker = live_worker_id(&app, first_pid).await;

    let imported = when_range_open(async || {
        app.start(program::import_call(
            mode,
            Catalog {
                catalog_id: program::CATALOG_ID.to_owned(),
                skus: skus(),
                shards: SHARDS,
            },
        ))
        .await
    })
    .await;
    let import_run = match imported {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of import_catalog: {other:?}"),
    };
    let rebuilt = when_range_open(async || {
        app.start(program::rebuild_call(
            mode,
            Rebuild {
                rebuild_id: program::REBUILD_ID.to_owned(),
                sku: "X4".to_owned(),
                shards: SHARDS,
            },
        ))
        .await
    })
    .await;
    let rebuild_run = match rebuilt {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of rebuild_index: {other:?}"),
    };

    let mut children: BTreeMap<&'static str, Child> = BTreeMap::new();
    for (name, node) in [
        ("import/A1", "n_A1"),
        ("import/X2", "n_X2"),
        ("import/X3", "n_X3"),
        ("import/shards", "shards"),
    ] {
        let found = child_run(
            &app,
            &import_run,
            StepAddress::Node(node),
            &format!("the run of {node}"),
        )
        .await;
        let id = workflow_id(found, node);
        let child = if node == "shards" {
            Child::Graph(program::shard_ref(id))
        } else {
            Child::Durable(program::normalize_ref(id))
        };
        let _previous = children.insert(name, child);
    }
    let rebuild_shards = child_run(
        &app,
        &rebuild_run,
        StepAddress::Number(1),
        "the shard child of rebuild",
    )
    .await;
    let rebuild_shards =
        program::shard_ref(workflow_id(rebuild_shards, "the shard child of rebuild"));
    let _previous = children.insert("rebuild/shards", Child::Graph(rebuild_shards));
    let rebuild_item = child_run(
        &app,
        &rebuild_run,
        StepAddress::Number(2),
        "the item child of rebuild",
    )
    .await;
    let rebuild_item =
        program::normalize_ref(workflow_id(rebuild_item, "the item child of rebuild"));
    let _previous = children.insert("rebuild/X4", Child::Durable(rebuild_item));

    let names: Vec<&'static str> = QUARANTINED.iter().map(|(name, _)| *name).collect();
    let all_quarantined = async || {
        for name in &names {
            let child = &children[name];
            let _ = child.quarantine(&app).await.as_ref()?;
        }
        Some(())
    };
    wait_until(
        all_quarantined,
        STEP_BOUND,
        "the five children quarantined by build 1",
    )
    .await;

    let mut ids: BTreeMap<&'static str, QuarantineId> = BTreeMap::new();
    for (name, reason) in QUARANTINED {
        let quarantine = children[name]
            .quarantine(&app)
            .await
            .unwrap_or_else(|| panic!("{name}: no quarantine"));
        // guarantee: R45p
        assert_eq!(
            quarantine.reason, reason,
            "{name}: quarantine {:?}, expected {reason:?}",
            quarantine.reason
        );
        let _previous = ids.insert(name, quarantine.id);
    }

    // The quarantined list names exactly those five runs; the parents stay open; no step of a quarantined child ran.
    let listed = match app
        .ops()
        .list_runs(
            RunFilter::quarantined_workflow_runs(),
            perennial::PageRequest::first(PAGE_SIZE),
        )
        .await
    {
        Ok(page) => page,
        Err(reason) => panic!("list quarantined runs: {reason}"),
    };
    let listed_ids: HashSet<WorkflowRunId> = listed
        .items
        .iter()
        .map(|item| match item {
            RunSummary::Workflow(row) => row.run_id.clone(),
            other => panic!("quarantined list row: {other:?}"),
        })
        .collect();
    let expected_ids: HashSet<WorkflowRunId> = QUARANTINED
        .iter()
        .map(|(name, _)| children[name].id().clone())
        .collect();
    // guarantee: R49p
    assert_eq!(listed_ids, expected_ids, "{:?}", listed.items);
    let quarantined_runs = async |filter: RunFilter| -> HashSet<WorkflowRunId> {
        let page = app
            .ops()
            .list_runs(filter, perennial::PageRequest::first(PAGE_SIZE))
            .await
            .unwrap_or_else(|reason| panic!("list quarantined runs: {reason}"));
        page.items
            .into_iter()
            .map(|item| match item {
                RunSummary::Workflow(row) => row.run_id,
                other => panic!("quarantined list row: {other:?}"),
            })
            .collect()
    };
    let refused: HashSet<WorkflowRunId> = QUARANTINED
        .iter()
        .filter(|(_, reason)| *reason == QuarantineReason::GraphBuildRefused)
        .map(|(name, _)| children[name].id().clone())
        .collect();
    let of_reason = quarantined_runs(
        RunFilter::quarantined_workflow_runs()
            .reasons(&[QuarantineReason::GraphBuildRefused])
            .into(),
    )
    .await;
    // guarantee: E01p
    assert_eq!(of_reason, refused, "quarantined run list by a filter");
    let shard_children: HashSet<WorkflowRunId> = ["import/shards", "rebuild/shards"]
        .iter()
        .map(|name| children[name].id().clone())
        .collect();
    let of_definition = quarantined_runs(
        RunFilter::quarantined_workflow_runs()
            .definition(program::shard_definition())
            .into(),
    )
    .await;
    // guarantee: E01p
    assert_eq!(
        of_definition, shard_children,
        "quarantined run list by a filter"
    );
    let of_unused_reason = quarantined_runs(
        RunFilter::quarantined_workflow_runs()
            .reasons(&[QuarantineReason::JournalMismatch])
            .into(),
    )
    .await;
    // guarantee: E01p
    assert_eq!(
        of_unused_reason,
        HashSet::new(),
        "quarantined run list by a filter"
    );
    check_parent_open(&app, &import_run).await;
    check_parent_open(&app, &rebuild_run).await;
    let an_effect_is_applied = async || {
        let effects = ledger::effects(&url).await.expect("the effects");
        (!effects.is_empty()).then_some(())
    };
    wait_until(
        an_effect_is_applied,
        STEP_BOUND,
        "the effect of A1, the child that build 1 serves",
    )
    .await;
    invariants::check_effects_once(&url, &effect_set(&[("normalize", &["A1"])])).await;
    let mut early_starts = BTreeMap::new();
    let _previous = early_starts.insert(body_key("normalize", "A1"), 1);
    invariants::check_body_starts(&url, &early_starts).await;
    for (name, _) in QUARANTINED {
        let child = &children[name];
        let child_steps = match child {
            Child::Graph(run) => invariants::steps(&app, run).await,
            Child::Durable(run) => invariants::steps(&app, run).await,
        };
        // guarantee: W10
        assert!(
            child_steps.is_empty(),
            "{name}: a step ran before the unblock: {child_steps:?}"
        );
    }

    // Deploy build 2; unblock each child with its current id; a second unblock with the old id is refused: the run is
    // not quarantined any more (NotQuarantined; QuarantineNotCurrent is for a run that is quarantined again).
    let _exit = scenario
        .workers
        .get(first)
        .terminate()
        .expect("the drain of build 1");
    let fixed_selection = Selection {
        program: Program::CatalogImport,
        mode,
        build: Build::Fixed,
    };
    let second = scenario
        .workers
        .start(fixed_selection, "build2", &[])
        .expect("the second worker starts");
    let _second_worker = live_worker_id(&app, scenario.workers.pid(second)).await;
    for (name, _) in QUARANTINED {
        let child = &children[name];
        let unblocked = child
            .unblock(&app, &ids[name], &format!("deploy fixed: unblock {name}"))
            .await;
        match unblocked {
            CommandOutcome::Applied { .. } => {}
            other => panic!("{name}: unblock: {other:?}"),
        }
        let again = child
            .unblock(&app, &ids[name], &format!("again {name}"))
            .await;
        match again {
            CommandOutcome::NotApplied(UnblockReason::NotQuarantined(_)) => {}
            other => panic!("{name}: second unblock: {other:?}"),
        }
    }
    let import_end = wait_for_end(&app, &import_run, END_BOUND).await;
    let rebuild_end = wait_for_end(&app, &rebuild_run, END_BOUND).await;
    match import_end {
        Ok(actual) => {
            // guarantee: G10p
            assert_eq!(actual, expected_import())
        }
        other => panic!("import_catalog end: {other:?}"),
    }
    match rebuild_end {
        Ok(actual) => {
            // guarantee: D34p
            assert_eq!(actual, expected_rebuild())
        }
        other => panic!("rebuild_index end: {other:?}"),
    }

    // outcome_everywhere: both parents and every child, through wait, state, end event, and a fresh app.
    invariants::check_workflow_end(
        &app,
        &import_run,
        RunEndKind::Completed,
        &completed_text(&expected_import()),
    )
    .await;
    invariants::check_workflow_end(
        &app,
        &rebuild_run,
        RunEndKind::Completed,
        &completed_text(&expected_rebuild()),
    )
    .await;
    for (name, child) in &children {
        child
            .check_workflow_end(&app, RunEndKind::Completed, &expected_child_text(name))
            .await;
    }
    let mut expected_nodes: Vec<(&str, Normalized)> = Vec::new();
    for sku in SKUS {
        expected_nodes.push((
            match sku {
                "A1" => "n_A1",
                "X2" => "n_X2",
                "X3" => "n_X3",
                other => panic!("the scenario has no sku {other}"),
            },
            Normalized {
                sku: sku.to_owned(),
                text: format!("normalized:{sku}"),
            },
        ));
    }
    for (node_id, expected) in &expected_nodes {
        let node = app
            .step(&import_run, (*node_id).to_owned(), normalize_definition())
            .await
            .unwrap_or_else(|reason| panic!("the node {node_id} of import_catalog: {reason}"));
        // guarantee: R41p
        assert!(
            matches!(node.outcome, Some(Ok(ref found)) if found == expected),
            "{node_id}: {node:?}"
        );
    }
    let import_sharded = Sharded {
        label: "import".to_owned(),
        parts: (0..SHARDS).collect(),
    };
    let shards_node = app
        .step(
            &import_run,
            "shards".to_owned(),
            program::shard_definition(),
        )
        .await
        .expect("the shards node of import_catalog");
    // guarantee: R41p
    assert!(
        matches!(shards_node.outcome, Some(Ok(ref found)) if *found == import_sharded),
        "shards: {shards_node:?}"
    );
    let rebuild_shard_step = app
        .step(&rebuild_run, 1u32, program::shard_definition())
        .await
        .expect("the shard step of rebuild_index");
    let rebuild_sharded = Sharded {
        label: "rebuild".to_owned(),
        parts: (0..SHARDS).collect(),
    };
    // guarantee: R41p
    assert!(
        matches!(rebuild_shard_step.outcome, Some(Ok(ref found)) if *found == rebuild_sharded),
        "rebuild shard step: {rebuild_shard_step:?}"
    );
    let rebuild_item_step = app
        .step(&rebuild_run, 2u32, normalize_definition())
        .await
        .expect("the item step of rebuild_index");
    let expected_x4 = Normalized {
        sku: "X4".to_owned(),
        text: "normalized:X4".to_owned(),
    };
    // guarantee: R41p
    assert!(
        matches!(rebuild_item_step.outcome, Some(Ok(ref found)) if *found == expected_x4),
        "rebuild item step: {rebuild_item_step:?}"
    );

    // history_matches_effects: every task run of the shape has one completed attempt and its origin, and its body
    // start and effect count.
    let mut bodies: Vec<AttemptsOfBody> = Vec::new();
    let mut normalize_tasks: Vec<(program::NormalizeTaskRef, Normalized, RunId, u32)> = Vec::new();
    for (name, sku) in [
        ("import/A1", "A1"),
        ("import/X2", "X2"),
        ("import/X3", "X3"),
        ("rebuild/X4", "X4"),
    ] {
        let child = match &children[name] {
            Child::Durable(run) => run,
            Child::Graph(_) => panic!("{name}: a graph child"),
        };
        let step = app
            .step(child, 1u32, program::normalize_step_definition())
            .await
            .unwrap_or_else(|reason| panic!("the normalize step of {name}: {reason}"));
        let task_id = task_run_id_of_step(&step.facts, name);
        let task_ref = program::normalize_step_ref(task_id);
        let expected = Normalized {
            sku: sku.to_owned(),
            text: format!("normalized:{sku}"),
        };
        normalize_tasks.push((
            task_ref.clone(),
            expected,
            RunId::Workflow(child.id().clone()),
            1,
        ));
        bodies.push(AttemptsOfBody {
            label: body_key("normalize", sku),
            attempts: invariants::attempts(&app, &task_ref).await,
        });
    }
    let mut shard_tasks: Vec<(program::ShardTaskRef, ShardPart, RunId, u32)> = Vec::new();
    let mut collect_tasks: Vec<(program::CollectTaskRef, Sharded, RunId, u32)> = Vec::new();
    for (graph_name, label) in [("import/shards", "import"), ("rebuild/shards", "rebuild")] {
        let graph = match &children[graph_name] {
            Child::Graph(run) => run,
            Child::Durable(_) => panic!("{graph_name}: a durable-function child"),
        };
        for number in 0..SHARDS {
            let node_id = format!("shard_{number}");
            let step = app
                .step(graph, node_id.clone(), program::shard_task_definition())
                .await
                .unwrap_or_else(|reason| panic!("the step {number} of {graph_name}: {reason}"));
            let task_id = task_run_id_of_step(&step.facts, &format!("{graph_name} {node_id}"));
            let task_ref = program::shard_task_ref(task_id);
            let key = format!("{label}:{number}");
            shard_tasks.push((
                task_ref.clone(),
                ShardPart {
                    label: label.to_owned(),
                    number,
                },
                RunId::Workflow(graph.id().clone()),
                step.facts.number(),
            ));
            bodies.push(AttemptsOfBody {
                label: body_key("shard", &key),
                attempts: invariants::attempts(&app, &task_ref).await,
            });
        }
        let collect_step = app
            .step(
                graph,
                "collect".to_owned(),
                program::collect_task_definition(),
            )
            .await
            .unwrap_or_else(|reason| panic!("the collect step of {graph_name}: {reason}"));
        let task_id = task_run_id_of_step(&collect_step.facts, &format!("{graph_name} collect"));
        let task_ref = program::collect_task_ref(task_id);
        let expected = Sharded {
            label: label.to_owned(),
            parts: (0..SHARDS).collect(),
        };
        collect_tasks.push((
            task_ref.clone(),
            expected,
            RunId::Workflow(graph.id().clone()),
            collect_step.facts.number(),
        ));
        bodies.push(AttemptsOfBody {
            label: body_key("collect", label),
            attempts: invariants::attempts(&app, &task_ref).await,
        });
    }
    let report_step = app
        .step(
            &import_run,
            "report".to_owned(),
            program::report_task_definition(),
        )
        .await
        .expect("the report step of import_catalog");
    let report_id = task_run_id_of_step(&report_step.facts, "import_catalog report");
    let report_ref = program::report_task_ref(report_id);
    bodies.push(AttemptsOfBody {
        label: body_key("report", program::CATALOG_ID),
        attempts: invariants::attempts(&app, &report_ref).await,
    });
    check_attempts_match_ledger(&url, &bodies, &[]).await;
    for (task_ref, expected, parent, step_number) in &normalize_tasks {
        assert_eq!(
            invariants::read_text(&app, task_ref).await,
            completed_text(expected),
            "a task run read another outcome"
        );
        invariants::check_task_origin(
            &app,
            task_ref,
            &Origin::SentByRun {
                run_id: parent.clone(),
                step: Some(*step_number),
            },
        )
        .await;
    }
    for (task_ref, expected, parent, step_number) in &shard_tasks {
        assert_eq!(
            invariants::read_text(&app, task_ref).await,
            completed_text(expected),
            "a task run read another outcome"
        );
        invariants::check_task_origin(
            &app,
            task_ref,
            &Origin::SentByRun {
                run_id: parent.clone(),
                step: Some(*step_number),
            },
        )
        .await;
    }
    for (task_ref, expected, parent, step_number) in &collect_tasks {
        assert_eq!(
            invariants::read_text(&app, task_ref).await,
            completed_text(expected),
            "a task run read another outcome"
        );
        invariants::check_task_origin(
            &app,
            task_ref,
            &Origin::SentByRun {
                run_id: parent.clone(),
                step: Some(*step_number),
            },
        )
        .await;
    }
    assert_eq!(
        invariants::read_text(&app, &report_ref).await,
        completed_text(&expected_import()),
        "the report task run read another outcome"
    );
    invariants::check_task_origin(
        &app,
        &report_ref,
        &Origin::SentByRun {
            run_id: RunId::Workflow(import_run.id().clone()),
            step: Some(report_step.facts.number()),
        },
    )
    .await;

    let fresh = producer(program::definitions(mode), &url).expect("the fresh producer");
    // guarantee: R47p
    assert_eq!(
        invariants::read_text(&fresh, &import_run).await,
        completed_text(&expected_import()),
        "a fresh app read import_catalog"
    );
    // guarantee: G11p
    assert_eq!(
        invariants::read_text(&fresh, &rebuild_run).await,
        completed_text(&expected_rebuild()),
        "a fresh app read rebuild_index"
    );
    for (name, child) in &children {
        // guarantee: G09p
        assert_eq!(
            child.read_text(&fresh).await,
            expected_child_text(name),
            "{name}: a fresh app read another outcome"
        );
    }
    fresh.close().await;
    let normalize_fresh: Vec<(program::NormalizeTaskRef, String)> = normalize_tasks
        .iter()
        .map(|(run, expected, _, _)| (run.clone(), completed_text(expected)))
        .collect();
    check_fresh_app_reads(program::definitions(mode), &url, &normalize_fresh).await;
    let shard_fresh: Vec<(program::ShardTaskRef, String)> = shard_tasks
        .iter()
        .map(|(run, expected, _, _)| (run.clone(), completed_text(expected)))
        .collect();
    check_fresh_app_reads(program::definitions(mode), &url, &shard_fresh).await;
    let collect_fresh: Vec<(program::CollectTaskRef, String)> = collect_tasks
        .iter()
        .map(|(run, expected, _, _)| (run.clone(), completed_text(expected)))
        .collect();
    check_fresh_app_reads(program::definitions(mode), &url, &collect_fresh).await;
    check_fresh_app_reads(
        program::definitions(mode),
        &url,
        &[(report_ref.clone(), completed_text(&expected_import()))],
    )
    .await;

    // history: each quarantined child records its quarantine with the reason, then the operator's unblock, then ends.
    for (name, reason) in QUARANTINED {
        let events = children[name]
            .history(&app)
            .await
            .into_iter()
            .map(|row| row.event)
            .collect::<Vec<_>>();
        let quarantined: Vec<(QuarantineReason, QuarantineId)> = events
            .iter()
            .filter_map(|event| match event {
                WorkflowRunEvent::Quarantined {
                    reason,
                    quarantine_id,
                    ..
                } => Some((*reason, quarantine_id.clone())),
                _ => None,
            })
            .collect();
        // guarantee: R01p
        // guarantee: G21
        assert_eq!(
            quarantined,
            vec![(reason, ids[name].clone())],
            "{name}: {quarantined:?}"
        );
        let causes = children[name].state_causes(&app).await;
        // guarantee: G21
        assert!(
            causes.contains(&StateChangeCause::UnblockedByOperator),
            "{name}: {causes:?}"
        );
        assert_eq!(
            causes
                .iter()
                .filter(|cause| **cause == StateChangeCause::UnblockedByOperator)
                .count(),
            1,
            "{name}: {causes:?}"
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, WorkflowRunEvent::CommandApplied { .. }))
                .count(),
            0,
            "{name}: a CommandApplied event was written for the unblock"
        );
        let quarantine_at = events
            .iter()
            .position(|event| matches!(event, WorkflowRunEvent::Quarantined { .. }))
            .unwrap_or_else(|| panic!("{name}: no quarantine event"));
        let ended_at = events
            .iter()
            .position(|event| matches!(event, WorkflowRunEvent::Ended { .. }))
            .unwrap_or_else(|| panic!("{name}: no end event"));
        assert!(
            quarantine_at < ended_at,
            "{name}: quarantine at {quarantine_at}, end at {ended_at}"
        );
    }
    let a1_causes = children["import/A1"].state_causes(&app).await;
    assert!(
        !a1_causes.contains(&StateChangeCause::UnblockedByOperator),
        "import/A1: {a1_causes:?}"
    );

    // effects_once and bodies_bounded: every normalize and shard step ran once, none before the unblock.
    let normalize_keys = ["A1", "X2", "X3", "X4"];
    let shard_keys: Vec<String> = ["import", "rebuild"]
        .iter()
        .flat_map(|label| (0..SHARDS).map(move |number| format!("{label}:{number}")))
        .collect();
    let shard_refs: Vec<&str> = shard_keys.iter().map(String::as_str).collect();
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("normalize", &normalize_keys),
            ("shard", &shard_refs),
            ("collect", &["import", "rebuild"]),
            ("report", &[program::CATALOG_ID]),
        ]),
    )
    .await;
    let mut starts = BTreeMap::new();
    for sku in normalize_keys {
        let _previous = starts.insert(body_key("normalize", sku), 1);
    }
    for key in &shard_keys {
        let _previous = starts.insert(body_key("shard", key), 1);
    }
    let _previous = starts.insert(body_key("collect", "import"), 1);
    let _previous = starts.insert(body_key("collect", "rebuild"), 1);
    let _previous = starts.insert(body_key("report", program::CATALOG_ID), 1);
    invariants::check_body_starts(&url, &starts).await;

    // lineage: each child names the node or step of its parent.
    invariants::check_origin(&app, &import_run, &Origin::SentByCaller).await;
    invariants::check_origin(&app, &rebuild_run, &Origin::SentByCaller).await;
    for (name, child) in &children {
        let (parent_id, position): (&WorkflowRunId, u32) = match *name {
            "import/A1" => (import_run.id(), 1),
            "import/X2" => (import_run.id(), 2),
            "import/X3" => (import_run.id(), 3),
            "import/shards" => (import_run.id(), 4),
            "rebuild/shards" => (rebuild_run.id(), 1),
            "rebuild/X4" => (rebuild_run.id(), 2),
            other => panic!("the scenario has no child {other}"),
        };
        let expected = Origin::SentByRun {
            run_id: RunId::Workflow(parent_id.clone()),
            step: Some(position),
        };
        child.check_origin(&app, &expected).await;
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => cmp_05_children_quarantined_by_a_deploy_bug_hold_their_parents_until_a_bulk_unblock_isolated,
        SharedAsync => cmp_05_children_quarantined_by_a_deploy_bug_hold_their_parents_until_a_bulk_unblock_shared_async,
    ]
);

async fn raising_builder(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp05_explode")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(mode), &url).expect("the app");
    let buggy = Selection {
        program: Program::CatalogImport,
        mode,
        build: Build::Bug,
    };
    let fixed = Selection {
        build: Build::Fixed,
        ..buggy
    };
    let first = scenario
        .workers
        .start(buggy, "build1", &[])
        .expect("build 1 starts");
    let first_pid = scenario.workers.pid(first);
    let _build1_id = live_worker_id(&app, first_pid).await;
    let input = ShardIn {
        label: "explode".to_owned(),
        count: EXPLODE_SHARDS,
    };
    let call = program::explode_call(mode, input);
    let run = match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start explode_index: {other:?}"),
    };
    let held = wait_quarantined(&app, &run, "explode_index quarantined by its builder").await;
    // guarantee: G10p
    assert_eq!(
        held.reason,
        QuarantineReason::WorkflowCodeRaised,
        "quarantine of the raising builder: {held:?}"
    );
    // guarantee: G10p
    assert!(
        held.detail.contains("the bug of build 1"),
        "quarantine of the raising builder: {}",
        held.detail
    );
    // guarantee: G10p
    assert!(invariants::steps(&app, &run).await.is_empty(), "{held:?}");

    let _exit = scenario
        .workers
        .get(first)
        .terminate()
        .expect("build 1 stops");
    let second = scenario
        .workers
        .start(fixed, "build2", &[])
        .expect("build 2 starts");
    let second_pid = scenario.workers.pid(second);
    let _build2_id = live_worker_id(&app, second_pid).await;
    let unblocked = app.unblock(&run, &held.id, "the builder is fixed").await;
    assert!(
        matches!(&unblocked, CommandOutcome::Applied { .. }),
        "{unblocked:?}"
    );
    let expected = Sharded {
        label: "explode".to_owned(),
        parts: (0..EXPLODE_SHARDS).collect(),
    };
    match wait_for_end(&app, &run, STEP_BOUND).await {
        Ok(actual) => assert_eq!(actual, expected),
        Err(failure) => panic!("explode_index end: {failure}"),
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    raising_builder,
    [
        Isolated => cmp_05_a_raising_builder_quarantines_with_workflow_code_raised_isolated,
        SharedAsync => cmp_05_a_raising_builder_quarantines_with_workflow_code_raised_shared_async,
    ]
);

async fn check_kept_open(app: &Client, run: &FrontierRef, kid: &FrontierRef, label: &str) {
    let steps = invariants::steps(app, run).await;
    // guarantee: D34p
    assert!(
        matches!(steps.first(), Some(StepFacts::Open(_))),
        "open step of the quarantined run: {label}: {steps:?}"
    );
    let refs = task_run_refs(app, run, &[1], program::frontier_step_ref).await;
    let task = app.state(&refs[0]).await;
    // guarantee: D34p
    assert!(
        matches!(&task, Ok(found) if matches!(&found.state, TaskRunState::Open(open) if open.code == TaskRunOpenCode::Running)),
        "open step of the quarantined run: {label}: {task:?}"
    );
    let attempts = invariants::attempts(app, &refs[0]).await;
    // guarantee: D34p
    assert!(
        matches!(attempts.as_slice(), [AttemptFacts::Open(_)]),
        "open step of the quarantined run: {label}: {attempts:?}"
    );
    let state = app.state(kid).await;
    // guarantee: D34p
    assert!(
        matches!(&state, Ok(found) if matches!(&found.state, WorkflowRunState::Open(open) if open.code == WorkflowRunOpenCode::Active)),
        "child of the quarantined run: {label}: {state:?}"
    );
}

async fn frontier(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp05_frontier")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let app = producer(program::definitions(mode), &url).expect("the app");
    let fixed = Selection {
        program: Program::CatalogImport,
        mode,
        build: Build::Fixed,
    };
    let worker = scenario
        .workers
        .start(fixed, "frontier", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let _id = live_worker_id(&app, pid).await;
    let labels = ["f1", "f2"];
    let mut runs: Vec<(FrontierRef, FrontierRef)> = Vec::new();
    for label in labels {
        let call = program::frontier_call(
            mode,
            Item {
                sku: label.to_owned(),
            },
        );
        let run = match when_range_open(async || app.start(call.clone()).await).await {
            StartOutcome::Started(started) => started.run,
            other => panic!("start frontier {label}: {other:?}"),
        };
        let found = child_run(
            &app,
            &run,
            StepAddress::Number(2),
            &format!("the kid of {label}"),
        )
        .await;
        let kid = program::frontier_kid_ref(workflow_id(found, label));
        runs.push((run, kid));
    }
    wait_body_keys(&url, "frontier_step", &labels, 1).await;
    for (label, (run, _)) in labels.iter().zip(&runs) {
        let sent = app
            .signal(
                run,
                FRONTIER.with_match_key(
                    FrontierSignal {
                        label: (*label).to_owned(),
                    },
                    *label,
                ),
            )
            .await;
        assert!(matches!(&sent, SignalOutcome::Signaled(_)), "{sent:?}");
    }
    for (run, _) in &runs {
        let held = wait_quarantined(&app, run, "a frontier run quarantined").await;
        assert_eq!(
            held.reason,
            QuarantineReason::WorkflowCodeRaised,
            "{held:?}"
        );
    }
    // 2 s: time in which a product that stops the open work at the quarantine would have done it.
    tokio::time::sleep(Duration::from_secs(2)).await;
    for (label, (run, kid)) in labels.iter().zip(&runs) {
        check_kept_open(&app, run, kid, label).await;
    }

    // f1 stops its running steps; f2 lets them finish.
    let stop = app
        .cancel(&runs[0].0, RunningSteps::StopRunningSteps, "stop frontier")
        .await;
    assert!(matches!(&stop, CommandOutcome::Applied { .. }), "{stop:?}");
    let finish = app
        .cancel(
            &runs[1].0,
            RunningSteps::LetRunningStepsFinish,
            "finish frontier",
        )
        .await;
    assert!(
        matches!(&finish, CommandOutcome::Applied { .. }),
        "{finish:?}"
    );
    ledger::open_gate(&url, "frontier_step:f2")
        .await
        .expect("the gate of f2 opens");
    for (label, (run, kid)) in labels.iter().zip(&runs) {
        let end = app.wait(run, STEP_BOUND).await;
        // guarantee: D34p
        assert!(
            matches!(&end, Err(WaitError::NotCompleted(not_completed)) if matches!(not_completed.reason, DurableRunEndReason::Cancelled(_))),
            "cancel of the quarantined run: {label}: {end:?}"
        );
        let kid_end = app.wait(kid, STEP_BOUND).await;
        // guarantee: D34p
        assert!(
            matches!(&kid_end, Err(WaitError::NotCompleted(not_completed)) if matches!(&not_completed.reason, DurableRunEndReason::Cancelled(cancelled) if cancelled.code == WorkflowRunEndCancel::CancelledByParent)),
            "cancel of the quarantined run: {label}: {kid_end:?}"
        );
    }
    let stopped = task_run_refs(&app, &runs[0].0, &[1], program::frontier_step_ref).await;
    let attempts = invariants::attempts(&app, &stopped[0]).await;
    // guarantee: D34p
    assert!(
        matches!(
            attempts.as_slice(),
            [AttemptFacts::Ended(ended)] if matches!(ended.end, AttemptEnd::Cancelled { .. })
        ),
        "cancel of the quarantined run: {attempts:?}"
    );
    let finished: Vec<String> = ledger::effects(&url)
        .await
        .expect("the effects")
        .into_iter()
        .filter(|effect| effect.effect == "frontier_step")
        .map(|effect| effect.key)
        .collect();
    // guarantee: D34p
    assert_eq!(
        finished,
        vec!["f2".to_owned()],
        "cancel of the quarantined run"
    );
    invariants::check_effects_once(&url, &effect_set(&[("frontier_step", &["f2"])])).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    frontier,
    [
        Isolated => cmp_05_an_escaping_panic_keeps_open_steps_and_children_until_a_later_cancel_isolated,
        SharedAsync => cmp_05_an_escaping_panic_keeps_open_steps_and_children_until_a_later_cancel_shared_async,
    ]
);
