//! Scenario LIM-05 (limits): the limit key of a whole-value graph node comes from the real upstream value.
//!
//! A graph node whose whole input is `resolve.value()` has no key at the build. The core reads the key from the value
//! that `resolve` ended with: two graph runs whose accounts have the same tenant share the one place of that tenant (the
//! second node waits and takes the place when the first ends); a run whose account has another tenant holds a place of
//! its own; `limits().list_runs` finds the node runs under the tenant text, and no run under the account text.

use std::collections::{BTreeMap, BTreeSet};

use perennial::{Client, LimitKey, LimitRole, PageRequest, RunEndKind, RunSummary, StartOutcome};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{describe_run, wait_for_end};
use perennial_e2e::invariants::{self, BodyKey, StepAddress, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mix_helpers::wait_step_run_id;
use perennial_e2e::programs::whole_key::{
    self as program, AccountFlowRef, AccountIn, LIMIT_NAME, Worked, work_gate,
};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const MODE: Mode = Mode::SharedAsync;
const TENANT: &str = "acme";
const OTHER_TENANT: &str = "globex";

fn account(name: &str, reference: &str) -> AccountIn {
    AccountIn {
        account: name.to_owned(),
        reference: reference.to_owned(),
    }
}

/// The ids of the runs that hold or wait for a place of the key `key`, in list order, as text.
async fn runs_at(app: &Client, role: LimitRole, key: &str) -> Vec<String> {
    let page = app
        .limits()
        .list_runs(
            LIMIT_NAME,
            LimitKey::Text(key),
            Some(role),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .unwrap_or_else(|reason| panic!("list the runs of the key {key}: {reason}"));
    page.items
        .iter()
        .map(|item| RunSummary::run_id(item).to_string())
        .collect()
}

async fn wait_began(url: &str, reference: &str, what: &str) {
    wait_until(
        async || {
            invariants::ledger_starts(url, Some("work"))
                .await
                .iter()
                .any(|start| start.key == reference)
                .then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn begun(url: &str) -> BTreeSet<String> {
    invariants::ledger_starts(url, Some("work"))
        .await
        .into_iter()
        .map(|start| start.key)
        .collect()
}

async fn start_flow(app: &Client, input: AccountIn) -> AccountFlowRef {
    match when_range_open(async || app.start(program::account_flow_call(input.clone())).await).await
    {
        StartOutcome::Started(started) => started.run,
        other => panic!("start the account flow: {other:?}"),
    }
}

/// The id of the task run that the node `work` of `graph` made, as text, once it made it.
async fn node_run(app: &Client, graph: &AccountFlowRef, what: &str) -> String {
    wait_step_run_id(app, graph, StepAddress::Node("work"), what)
        .await
        .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lim_05_a_whole_value_node_takes_its_limit_key_from_the_upstream_value() {
    let mut scenario = Scenario::start(WORKER, "lim05")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(Selection::standard(Program::WholeKey, MODE), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(MODE), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    // limit_where per_key|graph_child_node: the first node of the tenant takes the one place of its key.
    let east = start_flow(&app, account("acme-east", "east")).await;
    wait_began(
        &url,
        "east",
        "the node of the first acme account at its gate",
    )
    .await;
    let east_run = node_run(
        &app,
        &east,
        "the work node of the first acme account made its run",
    )
    .await;

    // A second account of the same tenant: its node waits for the place of the tenant text, not of its account text.
    let west = start_flow(&app, account("acme-west", "west")).await;
    let west_run = node_run(
        &app,
        &west,
        "the work node of the second acme account made its run",
    )
    .await;
    let waiting = wait_until(
        async || {
            let found = runs_at(&app, LimitRole::WaitsForPlace, TENANT).await;
            (found.len() == 1).then_some(found)
        },
        STEP_BOUND,
        "the second acme node waits for the place",
    )
    .await;
    // guarantee: R08p
    assert_eq!(waiting, vec![west_run.clone()]);

    // An account of another tenant holds a place of its own.
    let headquarters = start_flow(&app, account("globex-hq", "hq")).await;
    wait_began(&url, "hq", "the node of the other tenant at its gate").await;
    let headquarters_run = node_run(
        &app,
        &headquarters,
        "the work node of the other tenant made its run",
    )
    .await;

    // guarantee: R09p
    assert_eq!(
        runs_at(&app, LimitRole::HoldsPlace, TENANT).await,
        vec![east_run.clone()]
    );
    // guarantee: R10p
    assert_eq!(
        runs_at(&app, LimitRole::WaitsForPlace, TENANT).await,
        vec![west_run.clone()]
    );
    assert_eq!(
        runs_at(&app, LimitRole::HoldsPlace, OTHER_TENANT).await,
        vec![headquarters_run]
    );
    assert_eq!(
        begun(&url).await,
        BTreeSet::from(["east".to_owned(), "hq".to_owned()]),
        "no node of the tenant began beside its holder"
    );
    for name in ["acme-east", "acme-west", "globex-hq"] {
        for role in [LimitRole::HoldsPlace, LimitRole::WaitsForPlace] {
            assert!(
                runs_at(&app, role, name).await.is_empty(),
                "a run is keyed by the account text {name}"
            );
        }
    }

    // The gate of the holder opens: the waiting node takes the place of its tenant.
    ledger::open_gate(&url, &work_gate("east"))
        .await
        .expect("open the east gate");
    wait_began(
        &url,
        "west",
        "the second acme node begins when the first ends",
    )
    .await;
    assert_eq!(
        runs_at(&app, LimitRole::HoldsPlace, TENANT).await,
        vec![west_run]
    );
    assert!(
        runs_at(&app, LimitRole::WaitsForPlace, TENANT)
            .await
            .is_empty()
    );
    for reference in ["west", "hq"] {
        ledger::open_gate(&url, &work_gate(reference))
            .await
            .expect("open a gate");
    }

    for (run, reference) in [(&east, "east"), (&west, "west"), (&headquarters, "hq")] {
        let expected = Worked {
            reference: reference.to_owned(),
        };
        match wait_for_end(&app, run, STEP_BOUND).await {
            Ok(actual) => assert_eq!(
                actual,
                expected,
                "{}: {}",
                run.id(),
                describe_run(&app, run).await
            ),
            Err(failure) => panic!("{reference} did not complete: {failure:?}"),
        }
        invariants::check_workflow_end(
            &app,
            run,
            RunEndKind::Completed,
            &completed_text(&expected),
        )
        .await;
    }
    let starts = ledger::start_times(&url, "work")
        .await
        .expect("read the start times");
    assert!(
        starts["east"][0] < starts["west"][0],
        "the second acme node began after the first: {starts:?}"
    );
    let applied = ledger::effect_times(&url, "work")
        .await
        .expect("read the effect times");
    assert!(
        applied["east"] <= starts["west"][0],
        "the second acme node began before the first applied its effect"
    );
    wait_until(
        async || {
            let held = [
                runs_at(&app, LimitRole::HoldsPlace, TENANT).await,
                runs_at(&app, LimitRole::HoldsPlace, OTHER_TENANT).await,
            ];
            (held[0].is_empty() && held[1].is_empty()).then_some(())
        },
        STEP_BOUND,
        "both tenants are free after their last node ended",
    )
    .await;

    let refs = ["east", "west", "hq"];
    let effects = effect_set(&[("resolve", &refs[..]), ("work", &refs[..])]);
    invariants::check_effects_once(&url, &effects).await;
    let mut expected_starts: BTreeMap<BodyKey, usize> = BTreeMap::new();
    for reference in refs {
        let _ = expected_starts.insert(body_key("resolve", reference), 1);
        let _ = expected_starts.insert(body_key("work", reference), 1);
    }
    invariants::check_body_starts(&url, &expected_starts).await;
    let repeats = ledger::repeats(&url).await.expect("read the repeats");
    assert!(repeats.is_empty(), "repeats: {repeats:?}");
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
