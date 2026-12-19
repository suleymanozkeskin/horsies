//! Scenario CMP-07: an org-chart walk that reaches the tree depth limit and unwinds typed, a walk within the limit
//! that completes, and a chain of end hooks that stops at the same limit.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use horsies::{
    Client, DurableRunEndReason, EndHookNotStartedCause, EndHooksAnswer, Origin, PageRequest,
    RunEndKind, RunFilter, RunId, StartOutcome, StepError, WaitError, WorkflowRunEvent,
    WorkflowRunId, WorkflowRunStateCode,
};
use horsies_e2e::harness::{
    Scenario, live_worker_id, producer, try_wait_until, wait_for_workers, wait_until,
    when_range_open,
};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, workflow_id, PAGE_SIZE,
};
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::org_chart::{
    self as program, ChainRef, Depth, Done, Level, Walk, WalkRef, LAST_LEVEL, SHALLOW_START_LEVEL,
    TREE_DEPTH_LIMIT,
};
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const MODE: Mode = Mode::SharedAsync;
const END_BOUND: Duration = Duration::from_secs(120);

async fn wait_ended(app: &Client, run: &WalkRef) -> Result<Depth, WaitError<horsies::NoError, DurableRunEndReason>> {
    wait_for_end(app, run, END_BOUND).await
}

async fn wait_hook_runs(
    app: &Client,
    run: &ChainRef,
    count: usize,
    what: &str,
) -> Vec<WorkflowRunId> {
    let read = async || match app.end_hooks(run).await {
        Ok(EndHooksAnswer::Found(runs)) if runs.len() == count => {
            Some(runs.into_iter().map(|run| workflow_id(run, what)).collect())
        }
        Ok(EndHooksAnswer::Found(_)) | Ok(EndHooksAnswer::SubjectNotEnded) | Err(_) => None,
    };
    wait_until(read, END_BOUND, what).await
}

async fn no_open_workflow_run(app: &Client) -> bool {
    for code in [
        WorkflowRunStateCode::Active,
        WorkflowRunStateCode::Ending,
    ] {
        let found = app
            .ops()
            .list_runs(
                RunFilter::workflow_runs().workflow_state(code),
                PageRequest::first(PAGE_SIZE),
            )
            .await;
        match found {
            Ok(page) => {
                if !page.items.is_empty() {
                    return false;
                }
            }
            Err(reason) => panic!("list the workflow runs in state {code}: {reason}"),
        }
    }
    true
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "DEFECT: the Rust client serializes and decodes a nested RunEndHookInput recursively; chain_22 overflows the default 2 MiB child runtime stack (the tree limit allows 33 hook levels). With RUST_MIN_STACK=33554432 the whole scenario passes."]
async fn cmp_07_a_recursive_family_unwinds_typed_at_the_depth_limit_and_an_end_hook_chain_stops_there() {
    let mut scenario = Scenario::start(WORKER, "cmp07")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::OrgChart, MODE);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let w1_pid = scenario.workers.pid(w1);
    let app = producer(program::definitions(MODE), &url).expect("the app");
    let _worker = live_worker_id(&app, w1_pid).await;
    wait_for_workers(&app, 1).await;

    let started = when_range_open(async || {
        app.start(program::walk_call(
            MODE,
            Walk {
                label: "deep".to_owned(),
                level: 0,
            },
        ))
        .await
    })
    .await;
    let deep = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of walk: {other:?}"),
    };
    let ended = wait_ended(&app, &deep).await;
    assert!(matches!(ended, Err(WaitError::NotCompleted(_))), "deep: {ended:?}");

    // The walk from level 0: the run at depth 32 (level 32) cannot start the child of level 33. Follow the child of
    // step 2 of each run down the tree.
    let mut walk_runs: Vec<WalkRef> = vec![deep];
    for _ in 0..TREE_DEPTH_LIMIT {
        let parent = walk_runs.last().expect("a walk run");
        let child = invariants::step_run_id(&app, parent, StepAddress::Number(2))
            .await
            .unwrap_or_else(|| panic!("level {} made no child", walk_runs.len() - 1));
        let child = workflow_id(child, "walk child");
        walk_runs.push(program::walk_ref(child));
    }
    assert_eq!(walk_runs.len(), TREE_DEPTH_LIMIT + 1);
    let last = walk_runs.last().expect("a walk run");
    assert!(
        invariants::step_run_id(&app, last, StepAddress::Number(2))
            .await
            .is_none(),
        "the run at the depth limit made a child"
    );
    let refused = app
        .step(last, 2u32, program::walk_definition())
        .await
        .expect("the refused step");
    match refused.outcome {
        Some(Err(StepError::NotCompleted(not_completed))) => match not_completed.reason {
            horsies::ChildStepEndReason::SystemFailure(failure) => assert_eq!(
                failure.code.text(),
                "CHILD_DEPTH_LIMIT_REACHED",
                "the refused step"
            ),
            other => panic!("the refused step reason: {other:?}"),
        },
        other => panic!("the refused step outcome: {other:?}"),
    }

    // Every run of the tree ended FAILED: the run at the limit, with the cause of its step; every level above, with
    // the failed outcome that it returned (FAILED_OUTCOME_RETURNED), and the root says the same.
    for (level, run) in walk_runs.iter().enumerate() {
        let waited = invariants::check_end_reads(
            &app,
            run,
            RunEndKind::Failed,
            |waited| {
                matches!(
                    waited,
                    Err(WaitError::NotCompleted(not_completed))
                        if matches!(
                            &not_completed.reason,
                            DurableRunEndReason::SystemFailure(failure)
                                if failure.code.text() == "FAILED_OUTCOME_RETURNED"
                        )
                )
            },
            &format!("walk level {level}"),
        )
        .await;
        let detail = match waited {
            Err(WaitError::NotCompleted(not_completed)) => match not_completed.reason {
                DurableRunEndReason::SystemFailure(failure) => failure.detail,
                other => panic!("walk level {level}: reason {other:?}"),
            },
            other => panic!("walk level {level}: {other:?}"),
        };
        if level == TREE_DEPTH_LIMIT {
            assert!(
                detail.contains("CHILD_DEPTH_LIMIT_REACHED"),
                "level {level}: detail {detail}"
            );
        }
        if level > 0 {
            let expected = Origin::SentByRun {
                run: RunId::Workflow(walk_runs[level - 1].id().clone()),
                step: Some(2),
            };
            invariants::check_origin(&app, run, &expected).await;
        }
        if level > 0 && level < TREE_DEPTH_LIMIT {
            assert!(
                detail.contains("FAILED_OUTCOME_RETURNED"),
                "level {level}: detail {detail}"
            );
        }
    }

    // A walk that starts at level 30 stays within the limit (ten levels below it) and completes at level 40.
    let started = when_range_open(async || {
        app.start(program::walk_call(
            MODE,
            Walk {
                label: "shallow".to_owned(),
                level: SHALLOW_START_LEVEL,
            },
        ))
        .await
    })
    .await;
    let shallow = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of shallow walk: {other:?}"),
    };
    let shallow_end = wait_ended(&app, &shallow).await;
    let expected_shallow = Depth {
        level: SHALLOW_START_LEVEL,
        deepest: LAST_LEVEL,
    };
    match shallow_end {
        Ok(actual) => assert_eq!(actual, expected_shallow, "shallow walk"),
        Err(failure) => panic!("shallow walk: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &shallow,
        RunEndKind::Completed,
        &completed_text(&expected_shallow),
    )
    .await;

    // The chain of end hooks: chain_<k> runs at depth k, its hook chain_<k + 1> at depth k + 1. The run at depth 32
    // ends, and its hook (depth 33) is not started.
    let started = when_range_open(async || {
        app.start(program::chain_call(MODE, Level { level: 0 }))
            .await
    })
    .await;
    let first_chain = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of chain_0: {other:?}"),
    };
    let mut chain_runs: Vec<ChainRef> = vec![program::chain_ref(0, first_chain.id().clone())];
    for level in 1..=TREE_DEPTH_LIMIT {
        let previous = chain_runs.last().expect("a chain run").clone();
        let hooked = wait_hook_runs(
            &app,
            &previous,
            1,
            &format!("the hook run of chain_{}", level - 1),
        )
        .await;
        let id = hooked.into_iter().next().expect("one hook run");
        chain_runs.push(program::chain_ref(level, id));
    }
    wait_until(
        async || no_open_workflow_run(&app).await.then_some(()),
        END_BOUND,
        "no open workflow run",
    )
    .await;
    let last_chain = chain_runs.last().expect("a chain run");
    match app.end_hooks(last_chain).await {
        Ok(EndHooksAnswer::Found(runs)) => assert!(runs.is_empty(), "last hooks: {runs:?}"),
        other => panic!("last hooks: {other:?}"),
    }
    let not_started: Vec<(WorkflowRunId, Option<u32>, EndHookNotStartedCause)> =
        invariants::history(&app, last_chain)
            .await
            .into_iter()
            .filter_map(|row| match row.event {
                WorkflowRunEvent::EndHookNotStarted {
                    run, step, code, ..
                } => Some((run, step, code)),
                _ => None,
            })
            .collect();
    assert_eq!(
        not_started,
        vec![(
            last_chain.id().clone(),
            None,
            EndHookNotStartedCause::DepthLimitReached
        )],
        "the refused hook of the run at the depth limit"
    );
    for (level, run) in chain_runs.iter().enumerate() {
        let expected = Done {
            level: u32::try_from(level).expect("the level fits u32"),
        };
        let end = wait_for_end(&app, run, Duration::ZERO).await;
        match end {
            Ok(actual) => assert_eq!(actual, expected, "chain_{level}"),
            Err(failure) => panic!("chain_{level}: {failure}"),
        }
        invariants::check_workflow_end(
            &app,
            run,
            RunEndKind::Completed,
            &completed_text(&expected),
        )
        .await;
        let events = invariants::history(&app, run).await;
        let refused = events
            .iter()
            .filter(|row| matches!(row.event, WorkflowRunEvent::EndHookNotStarted { .. }))
            .count();
        if level < TREE_DEPTH_LIMIT {
            assert_eq!(refused, 0, "chain_{level}: {refused} refused hooks");
        }
        if level > 0 {
            let expected_origin = Origin::EndHookOf {
                run: chain_runs[level - 1].id().clone(),
                step: None,
            };
            invariants::check_origin(&app, run, &expected_origin).await;
        }
    }
    invariants::check_origin(&app, &chain_runs[0], &Origin::SentByCaller).await;

    // effects_once and bodies_bounded: every walk level and every chain level stamped once.
    let mut visits: BTreeSet<String> = (0..=TREE_DEPTH_LIMIT)
        .map(|n| format!("deep:{n}"))
        .collect();
    for n in SHALLOW_START_LEVEL..=LAST_LEVEL {
        let _inserted = visits.insert(format!("shallow:{n}"));
    }
    let visits: Vec<String> = visits.into_iter().collect();
    let stamps: Vec<String> = (0..=TREE_DEPTH_LIMIT)
        .map(|n| n.to_string())
        .collect();
    let visit_refs: Vec<&str> = visits.iter().map(String::as_str).collect();
    let stamp_refs: Vec<&str> = stamps.iter().map(String::as_str).collect();
    invariants::check_effects_once(
        &url,
        &effect_set(&[("visit", &visit_refs), ("stamp", &stamp_refs)]),
    )
    .await;
    let mut expected_starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for key in &visits {
        let _previous = expected_starts.insert(body_key("visit", key), 1);
    }
    for key in &stamps {
        let _previous = expected_starts.insert(body_key("stamp", key), 1);
    }
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

/// Reproduction of the stack overflow: chain_22 (below the tree limit of 32) starts, and its child runtime overflows
/// its stack while it decodes the nested `RunEndHookInput` of 22 levels.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_defect_the_nested_run_end_hook_input_overflows_the_child_stack_at_chain_22() {
    let mut scenario = Scenario::start(WORKER, "cmp07rep")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::OrgChart, MODE);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let w1_pid = scenario.workers.pid(w1);
    let app = producer(program::definitions(MODE), &url).expect("the app");
    let _worker = live_worker_id(&app, w1_pid).await;
    wait_for_workers(&app, 1).await;
    let started = when_range_open(async || {
        app.start(program::chain_call(MODE, Level { level: 0 }))
            .await
    })
    .await;
    let first = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of chain_0: {other:?}"),
    };
    let mut chain_runs: Vec<ChainRef> = vec![program::chain_ref(0, first.id().clone())];
    for level in 1..=22 {
        let previous = chain_runs.last().expect("a chain run").clone();
        let hooked = wait_hook_runs(
            &app,
            &previous,
            1,
            &format!("the hook run of chain_{}", level - 1),
        )
        .await;
        let id = hooked.into_iter().next().expect("one hook run");
        chain_runs.push(program::chain_ref(level, id));
    }
    assert_eq!(chain_runs.len(), 23, "chain_22 did not start");
    assert!(
        TREE_DEPTH_LIMIT >= 22,
        "chain_22 is below the tree depth limit"
    );
    let crashed = async || {
        let tail = scenario.workers.get(w1).log_tail();
        tail.contains("has overflowed its stack").then_some(())
    };
    wait_until(
        crashed,
        STEP_BOUND,
        "the child stack overflow in the worker log",
    )
    .await;
    let next_hook = try_wait_until(
        async || match app.end_hooks(&chain_runs[22]).await {
            Ok(EndHooksAnswer::Found(runs)) if runs.len() == 1 => Some(()),
            _ => None,
        },
        Duration::from_secs(2),
    )
    .await;
    assert!(
        next_hook.is_none(),
        "chain_23 started although chain_22 overflowed its stack"
    );
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
