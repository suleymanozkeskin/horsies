//! Scenario FLT-01: a graph loses its worker with two slow nodes in flight.

use std::collections::BTreeMap;

use perennial::{Client, NoError, RunEndKind, StepFacts, TaskRunId};
use perennial_e2e::flt_helpers::{
    RECOVERED_WORK_BOUND, attempt_interval, check_fresh_read, check_lost_once, check_queue_state,
    is_lost_with_worker, max_overlap, start_run, wait_body_starts,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger, wait_for_end};
use perennial_e2e::invariants::{self, StepAddress, body_key, completed_text, effect_set, task_id};
use perennial_e2e::programs::recovery_chain::{
    self as program, AfterOut, ChainIn, ChainRef, Done, Finished, RECOVERY_QUEUE_NAME, StepOut,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CHAIN: &str = "chain-1";

fn expected_e() -> AfterOut {
    AfterOut {
        chain_id: CHAIN.to_owned(),
        c_code: "ATTEMPT_LOST_WITH_WORKER".to_owned(),
        d_code: "ATTEMPT_LOST_WITH_WORKER".to_owned(),
    }
}

fn expected_f() -> Finished {
    Finished {
        chain_id: CHAIN.to_owned(),
        seen: expected_e(),
    }
}

fn expected_effects() -> invariants::EffectSet {
    effect_set(&[
        ("A", &[CHAIN]),
        ("B", &[CHAIN]),
        ("E", &[CHAIN]),
        ("F", &[CHAIN]),
    ])
}

fn expected_body_starts() -> BTreeMap<invariants::BodyKey, usize> {
    [
        ("A", CHAIN, 1),
        ("B", CHAIN, 1),
        ("slow", "C", 1),
        ("slow", "D", 1),
        ("E", CHAIN, 1),
        ("F", CHAIN, 1),
    ]
    .into_iter()
    .map(|(body, key, count)| (body_key(body, key), count))
    .collect()
}

async fn node_task_id(app: &Client, root: &ChainRef, node: &str, what: &str) -> TaskRunId {
    let made = invariants::step_run_id(app, root, StepAddress::Node(node)).await;
    let made = match made {
        Some(made) => made,
        None => panic!("{what}: node {node} made no run"),
    };
    task_id(made, what)
}

async fn read_attempts<T, V, E>(
    app: &Client,
    id: TaskRunId,
    make_ref: fn(TaskRunId) -> perennial::TaskRunRef<T, V, E>,
) -> Vec<perennial::AttemptFacts> {
    invariants::attempts(app, &make_ref(id)).await
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "flt01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::RecoveryChain, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let killed = live_worker_id(&app, first_pid).await;
    let input = ChainIn {
        chain_id: CHAIN.to_owned(),
    };
    let root = start_run(&app, || program::chain_call(mode, input.clone())).await;
    for node_id in ["C", "D"] {
        let _starts = wait_body_starts(&url, "slow", node_id, 1).await;
    }
    scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let second_pid = scenario.workers.pid(second);
    let _second_id = live_worker_id(&app, second_pid).await;
    let end = match wait_for_end(&app, &root, RECOVERED_WORK_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the chain did not complete: {failure}"),
    };
    let expected = expected_f();
    // guarantee: G4
    assert_eq!(end, expected, "the chain value");
    let expected_text = completed_text(&expected);
    invariants::check_workflow_end(&app, &root, RunEndKind::Completed, &expected_text).await;

    for (node, name, state) in [
        (
            "A",
            "A",
            app.step(&root, "A".to_owned(), program::first_definition())
                .await
                .expect("node A"),
        ),
        (
            "B",
            "B",
            app.step(&root, "B".to_owned(), program::second_definition())
                .await
                .expect("node B"),
        ),
    ] {
        match state.outcome {
            Some(Ok(value)) => {
                // guarantee: G2
                assert_eq!(
                    value,
                    StepOut {
                        chain_id: CHAIN.to_owned(),
                        name: name.to_owned(),
                    },
                    "node {node}"
                )
            }
            other => panic!("node {node}: outcome {other:?}"),
        }
    }
    let e_state = app
        .step(&root, "E".to_owned(), program::after_definition())
        .await
        .expect("node E");
    match e_state.outcome {
        Some(Ok(value)) => {
            // guarantee: R10
            assert_eq!(value, expected_e(), "node E")
        }
        other => panic!("node E: outcome {other:?}"),
    }
    let f_state = app
        .step(&root, "F".to_owned(), program::finish_definition())
        .await
        .expect("node F");
    match f_state.outcome {
        Some(Ok(value)) => {
            // guarantee: RR4
            assert_eq!(value, expected_f(), "node F")
        }
        other => panic!("node F: outcome {other:?}"),
    }
    for node_id in ["C", "D"] {
        let state = app
            .step(&root, node_id.to_owned(), program::slow_definition())
            .await
            .expect("a slow node");
        match &state.outcome {
            Some(outcome) => {
                // guarantee: C4
                assert!(
                    is_lost_with_worker::<Done, NoError, perennial::sets::NodeEndReason>(outcome),
                    "{node_id}: {outcome:?}"
                )
            }
            None => panic!("node {node_id} has no outcome"),
        }
        match &state.facts {
            StepFacts::Ended(ended) => {
                // guarantee: L2
                assert_eq!(
                    ended.end,
                    RunEndKind::Failed,
                    "node {node_id} facts {ended:?}"
                )
            }
            other => panic!("node {node_id}: {other}"),
        }
    }
    for node_id in ["A", "B", "C", "D", "E", "F"] {
        let facts: Vec<_> = invariants::steps(&app, &root)
            .await
            .into_iter()
            .filter(|step| step.node() == Some(node_id))
            .collect();
        assert_eq!(facts.len(), 1, "node {node_id} facts {facts:?}");
        assert!(
            !matches!(facts[0], StepFacts::Open(_)),
            "node {node_id} did not end: {facts:?}"
        );
    }

    invariants::check_effects_once(&url, &expected_effects()).await;
    invariants::check_body_starts(&url, &expected_body_starts()).await;

    let id_a = node_task_id(&app, &root, "A", "A").await;
    let id_b = node_task_id(&app, &root, "B", "B").await;
    let id_c = node_task_id(&app, &root, "C", "C").await;
    let id_d = node_task_id(&app, &root, "D", "D").await;
    let id_e = node_task_id(&app, &root, "E", "E").await;
    let id_f = node_task_id(&app, &root, "F", "F").await;

    let attempts_a = read_attempts(&app, id_a.clone(), program::first_ref).await;
    let attempts_b = read_attempts(&app, id_b.clone(), program::second_ref).await;
    let attempts_c = read_attempts(&app, id_c.clone(), program::slow_ref).await;
    let attempts_d = read_attempts(&app, id_d.clone(), program::slow_ref).await;
    let attempts_e = read_attempts(&app, id_e.clone(), program::after_ref).await;
    let attempts_f = read_attempts(&app, id_f.clone(), program::finish_ref).await;
    for (node_id, facts) in [("C", &attempts_c), ("D", &attempts_d)] {
        check_lost_once(facts, &killed, node_id);
    }
    let ledger_runs = vec![
        AttemptsOfBody {
            label: body_key("A", CHAIN),
            attempts: attempts_a,
        },
        AttemptsOfBody {
            label: body_key("B", CHAIN),
            attempts: attempts_b,
        },
        AttemptsOfBody {
            label: body_key("slow", "C"),
            attempts: attempts_c,
        },
        AttemptsOfBody {
            label: body_key("slow", "D"),
            attempts: attempts_d,
        },
        AttemptsOfBody {
            label: body_key("E", CHAIN),
            attempts: attempts_e.clone(),
        },
        AttemptsOfBody {
            label: body_key("F", CHAIN),
            attempts: attempts_f.clone(),
        },
    ];
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;
    let _lost_wake_ups = invariants::check_lost_wake_ups_with(
        &app,
        &root,
        &killed,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;

    for (name, state) in [
        (
            "E",
            app.state(&program::after_ref(id_e.clone()))
                .await
                .expect("state of E"),
        ),
        (
            "F",
            app.state(&program::finish_ref(id_f.clone()))
                .await
                .expect("state of F"),
        ),
    ] {
        check_queue_state(&state, RECOVERY_QUEUE_NAME, name);
    }
    let attempts_e = read_attempts(&app, id_e, program::after_ref).await;
    let attempts_f = read_attempts(&app, id_f, program::finish_ref).await;
    assert_eq!(attempts_e.len(), 1, "E attempts {attempts_e:?}");
    assert_eq!(attempts_f.len(), 1, "F attempts {attempts_f:?}");
    let intervals = [
        attempt_interval(&attempts_e[0]),
        attempt_interval(&attempts_f[0]),
    ];
    assert_eq!(
        max_overlap(&intervals),
        1,
        "E and F overlapped: {intervals:?}"
    );
    assert!(
        intervals[0].1 <= intervals[1].0,
        "F began before E ended: {intervals:?}"
    );

    invariants::check_no_stuck_run(&app).await;
    check_fresh_read(program::definitions(mode), &url, &root, &expected_text).await;
    drop(app);
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [Isolated => flt_01_isolated, SharedAsync => flt_01_shared_async]
);
