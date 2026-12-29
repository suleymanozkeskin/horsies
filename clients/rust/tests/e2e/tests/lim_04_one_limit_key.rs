//! Scenario LIM-04: one key value is one limit key on every path that makes a run.
//!
//! A sent run, a durable step, a graph node that starts after the build and a recorded send of one key value share the
//! one place of their key and take it in arrival order; a run of another key value holds its own place; `limits().list_runs`
//! by the key value finds every run of the key.

use std::collections::{BTreeMap, BTreeSet};

use perennial::{Client, LimitKey, LimitRole, PageRequest, RunSummary, SendOutcome};
use perennial_e2e::flt_helpers::start_run;
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{describe_run, wait_for_end};
use perennial_e2e::invariants::{self, BodyKey, body_key, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::one_key::{
    self as program, FlowOut, TENANT_NAME, WorkIn, Worked, work_gate,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const KEY: &str = "acme";
const OTHER_KEY: &str = "globex";

fn work_in(tenant: &str, reference: &str) -> WorkIn {
    WorkIn {
        tenant: tenant.to_owned(),
        reference: reference.to_owned(),
    }
}

/// The ids of the runs that hold or wait for a place of the key `key`, in list order, as text.
async fn runs_at(app: &Client, role: LimitRole, key: &str) -> Vec<String> {
    let page = app
        .limits()
        .list_runs(
            TENANT_NAME,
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

/// Wait until `count` runs wait for the place of `KEY`; answer them in arrival order.
async fn wait_waiting(app: &Client, count: usize, what: &str) -> Vec<String> {
    wait_until(
        async || {
            let waiting = runs_at(app, LimitRole::WaitsForPlace, KEY).await;
            (waiting.len() == count).then_some(waiting)
        },
        STEP_BOUND,
        what,
    )
    .await
}

async fn began(url: &str, reference: &str) -> bool {
    invariants::ledger_starts(url, Some("work"))
        .await
        .iter()
        .any(|start| start.key == reference)
}

async fn wait_began(url: &str, reference: &str, what: &str) {
    wait_until(
        async || began(url, reference).await.then_some(()),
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

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "lim04")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(Selection::standard(Program::OneKey, mode), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    // The sent run takes the one place of its key.
    let sent = when_range_open(async || {
        app.send(program::work_call(mode, work_in(KEY, "sent")))
            .await
    })
    .await;
    let sent_run = match sent {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send work for the key acme: {other:?}"),
    };
    wait_began(&url, "sent", "the sent run at its gate").await;

    // The durable step of the same key value waits for the place.
    let step_flow = start_run(&app, || program::step_flow_call(mode, work_in(KEY, "step"))).await;
    let _one = wait_waiting(&app, 1, "the durable step waits for the place of the key").await;

    // The graph node that starts after the build waits for the same place.
    let graph = start_run(&app, || {
        program::keyed_graph_call(mode, work_in(KEY, "graph"))
    })
    .await;
    let _two = wait_waiting(
        &app,
        2,
        "the graph node after the build waits for the place of the key",
    )
    .await;

    // The recorded send waits for the same place, and its own run ends at once.
    let send_flow = start_run(&app, || {
        program::send_flow_call(mode, work_in(KEY, "recorded"))
    })
    .await;
    let waiting = wait_waiting(&app, 3, "the recorded send waits for the place of the key").await;
    match wait_for_end(&app, &send_flow, STEP_BOUND).await {
        Ok(actual) => {
            // guarantee: R08p
            assert_eq!(
                actual,
                FlowOut {
                    reference: "recorded".to_owned()
                }
            )
        }
        Err(failure) => panic!("send_flow did not complete: {failure:?}"),
    }

    // A run of another key value holds a place of its own.
    let other = start_run(&app, || {
        program::step_flow_call(mode, work_in(OTHER_KEY, "other"))
    })
    .await;
    wait_began(&url, "other", "the run of another key at its gate").await;
    // guarantee: R09p
    assert_eq!(
        runs_at(&app, LimitRole::HoldsPlace, OTHER_KEY).await.len(),
        1
    );
    // guarantee: R10p
    assert_eq!(
        runs_at(&app, LimitRole::HoldsPlace, KEY).await,
        vec![sent_run.id().to_string()]
    );
    assert_eq!(runs_at(&app, LimitRole::WaitsForPlace, KEY).await, waiting);
    assert_eq!(
        begun(&url).await,
        BTreeSet::from(["other".to_owned(), "sent".to_owned()]),
        "no run of the key began beside its holder"
    );

    // The gate of each holder opens: the place goes to the next waiting run in arrival order.
    for (holder, next_reference) in [("sent", "step"), ("step", "graph"), ("graph", "recorded")] {
        ledger::open_gate(&url, &work_gate(holder))
            .await
            .expect("open the gate of the holder");
        wait_began(
            &url,
            next_reference,
            &format!("{next_reference} begins when {holder} ends"),
        )
        .await;
    }
    assert_eq!(
        begun(&url).await,
        BTreeSet::from([
            "graph".to_owned(),
            "other".to_owned(),
            "recorded".to_owned(),
            "sent".to_owned(),
            "step".to_owned(),
        ])
    );
    ledger::open_gate(&url, &work_gate("recorded"))
        .await
        .expect("open the recorded gate");
    ledger::open_gate(&url, &work_gate("other"))
        .await
        .expect("open the other gate");

    let step_end = match wait_for_end(&app, &step_flow, STEP_BOUND).await {
        Ok(actual) => actual,
        Err(failure) => panic!(
            "step_flow did not complete: {failure:?}; {}",
            describe_run(&app, &step_flow).await
        ),
    };
    assert_eq!(
        step_end,
        FlowOut {
            reference: "step".to_owned()
        },
        "{}",
        describe_run(&app, &step_flow).await
    );

    let graph_end = match wait_for_end(&app, &graph, STEP_BOUND).await {
        Ok(actual) => actual,
        Err(failure) => panic!(
            "keyed_graph did not complete: {failure:?}; {}",
            describe_run(&app, &graph).await
        ),
    };
    assert_eq!(
        graph_end,
        Worked {
            reference: "graph".to_owned()
        },
        "{}",
        describe_run(&app, &graph).await
    );

    let other_end = match wait_for_end(&app, &other, STEP_BOUND).await {
        Ok(actual) => actual,
        Err(failure) => panic!(
            "other flow did not complete: {failure:?}; {}",
            describe_run(&app, &other).await
        ),
    };
    assert_eq!(
        other_end,
        FlowOut {
            reference: "other".to_owned()
        }
    );

    match app.wait(&sent_run, STEP_BOUND).await {
        Ok(perennial::WaitAnswer::Completed(done)) => assert_eq!(
            done,
            Worked {
                reference: "sent".to_owned()
            }
        ),
        Ok(other) => panic!("the sent run did not complete: {other:?}"),
        Err(failure) => panic!("the sent run did not complete: {failure:?}"),
    }

    let starts = ledger::start_times(&url, "work")
        .await
        .expect("read the start times");
    assert!(
        starts["sent"][0] < starts["step"][0]
            && starts["step"][0] < starts["graph"][0]
            && starts["graph"][0] < starts["recorded"][0],
        "the starts of work do not follow the arrival order: {starts:?}"
    );

    wait_until(
        async || {
            runs_at(&app, LimitRole::HoldsPlace, KEY)
                .await
                .is_empty()
                .then_some(())
        },
        STEP_BOUND,
        "the key is free after its last run ended",
    )
    .await;

    let refs = ["sent", "step", "graph", "recorded", "other"];
    let effects = effect_set(&[("work", &refs[..]), ("prepare", &["graph"])]);
    invariants::check_effects_once(&url, &effects).await;
    let mut expected_starts: BTreeMap<BodyKey, usize> = BTreeMap::new();
    for reference in refs {
        let _ = expected_starts.insert(body_key("work", reference), 1);
    }
    let _ = expected_starts.insert(body_key("prepare", "graph"), 1);
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => lim_04_isolated,
        SharedAsync => lim_04_shared_async,
    ]
);
