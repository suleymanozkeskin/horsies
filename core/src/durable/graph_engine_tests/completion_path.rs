//! Live PostgreSQL tests for durable sleeps (including > 365-day durations and past-instant sleeps) woken at their due wake-up, graph `signal_wait` delivery & `SIGNAL_WAIT_TIMED_OUT` at its due wake-up, atomic `origin = 4` step-end inbox + wake-up delivery + single-store invariant, deterministic engine-minted UUIDv8s, `check_graph_inputs`, and `GRAPH_TOO_MANY_NODES`.

use crate::durable::graph_steps::execute_graph_wake_up;
use crate::durable_test_support::graph_harness::{
    plain_stored, FnGraphBuilder, GraphTestHarness, HarnessConfig, TaskExecContext,
    TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::durable_test_support::run_end::{step_of, try_begin_wake_up_of};
use chrono::{DateTime, TimeDelta, Utc};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::defaults::GRAPH_NODE_COUNT_MAXIMUM;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::{
    StepSelector, WorkflowStepOutcomeRead, WorkflowStepReadOutcome, WorkflowStepState,
};
use perennial_core_store::history::identity::uuid7::uuid_time_birth_at;
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::test_support::partitions::covered_workflow_range;
use perennial_core_store::test_support::pass_time;
use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
use perennial_core_store::workflow_engine::graph_runtime::{
    check_graph_inputs, mint_child_workflow_run_id, mint_step_task_run_id,
    validate_graph_blueprint, GraphBlueprint, GraphBuildContext, GraphBuildFuture, GraphBuilder,
    GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget, GraphValidationProblem,
};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

/// A graph of one task whose builder needs more time than one unit of database
/// work has on the pool of the harness (30 s, the default
/// `pool_timeout_seconds`). The time passes on the client clock alone.
struct SlowBuilder;

impl GraphBuilder for SlowBuilder {
    fn build<'a>(&'a self, _ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
        Box::pin(async {
            pass_time(Duration::from_secs(35)).await;
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(
                    1,
                    "only",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![],
                )],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            })
        })
    }
}

/// The builder of a graph is code of the app: its time is bounded by the
/// wake-up, not by the deadline of the database work around it.
#[tokio::test]
async fn a_graph_whose_builder_outlasts_a_unit_of_database_work_is_built() {
    let mut h = GraphTestHarness::default_harness().await;
    let _builders = h.builders.register("wf.main", 1, Arc::new(SlowBuilder));
    let run_id = h.start_graph("wf.main", 1, b"{}").await;
    let begun = try_begin_wake_up_of(&h, "wf.main")
        .await
        .expect("the first wake-up is due");

    let built = execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    )
    .await;
    assert!(built.is_ok(), "the build was not stored: {built:?}");
    let node = step_of(&h, run_id, "only").await;
    assert_eq!(node.state, WorkflowStepState::Started);
    h.teardown().await;
}

/// A sleep has no longest length: one whose end is past the last time of the
/// time type waits until that time. Its wake-up starts it as any other sleep,
/// and the run stays open.
#[tokio::test]
async fn a_sleep_past_the_last_time_keeps_its_run_open() {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        // 262,839 years: the length fits in 64 bits of microseconds.
        let for_ever = Duration::from_secs(96_000_000 * 86_400);
        let target = GraphTimerTarget::after_duration(for_ever);
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::sleep(1, "for_ever", target, vec![])],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        })
    });
    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;

    let turn = perennial_core_model::caught_future::caught(h.pump_one_wake_up(None)).await;
    assert!(
        turn.is_ok(),
        "the wake-up that starts the sleep raised: {turn:?}"
    );
    let sleep = step_of(&h, run_id, "for_ever").await;
    assert_eq!(sleep.state, WorkflowStepState::Started);
    assert_eq!(
        sleep.due_at.map(|due_at| due_at.timestamp_micros()),
        Some(DateTime::<Utc>::MAX_UTC.timestamp_micros())
    );
    assert!(h.wake_up_waits_for_open_wait(run_id, 1).await);
    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Active
    );
    h.teardown().await;
}

#[tokio::test]
async fn durable_sleep_including_over_365_days_and_past_instant_sleep_complete_cleanly() {
    let mut h = GraphTestHarness::default_harness().await;
    h.install_test_clock().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("woke_up")));

    let past_instant = Utc::now() - TimeDelta::minutes(5);
    // 500 days (> 365 days) exercises unbounded positive durable sleep durations!
    let long_sleep = Duration::from_secs(500 * 86_400);

    h.register_builder("wf.main", 1, move |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::sleep(
                    1,
                    "past_sleep",
                    GraphTimerTarget::until(past_instant),
                    vec![],
                ),
                GraphNodeSpec::sleep(
                    2,
                    "long_sleep",
                    GraphTimerTarget::after_duration(long_sleep),
                    vec![GraphEdge::succeeded(1)],
                ),
                GraphNodeSpec::task(
                    3,
                    "after_sleep",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(2)],
                ),
            ],
            end: GraphEndRule::all_of(Some(3), vec![GraphEdge::succeeded(3)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;

    // Past sleep completed immediately in the build slice; long_sleep is open in perennial_workflow_run_open_waits!
    let past_step = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("past_sleep".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found past_sleep, got {other:?}"),
    };
    assert_eq!(past_step.state, WorkflowStepState::Succeeded);

    let long_step = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("long_sleep".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found long_sleep, got {other:?}"),
    };
    assert_eq!(long_step.state, WorkflowStepState::Started);
    assert!(long_step.due_at.is_some());

    // The suspend armed the wake-up entry at the sleep's due time; before
    // it, no wake-up is due.
    assert!(h.wake_up_waits_for_open_wait(run_id, 2).await);
    let _ = h.drive_until_quiescent(None, 5).await;
    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Active
    );

    // The clock passes the due time: the due wake-up entry is claimed and
    // begun, and its wake-up ends the sleep.
    h.advance_clock(501 * 86_400).await;
    let _ = h.drive_until_quiescent(None, 30).await;

    let ended = h.read_run(run_id, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    assert_eq!(
        ended.result_or_error,
        Some(DecodedValue::Decoded(br#""woke_up""#.to_vec()))
    );

    h.teardown().await;
}

#[tokio::test]
async fn graph_signal_wait_times_out_with_signal_wait_timed_out_at_its_due_wake_up() {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 8));
    let mut h = GraphTestHarness::new(cfg).await;
    h.install_test_clock().await;

    h.register_builder("wf.sig", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::signal_wait(
                1,
                "wait_approval",
                GraphSignalWaitNodeSpec {
                    signal_name: "approval".to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key:
                        perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(3600)),
                    publish_as: None,
                },
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let run_id = h.start_graph("wf.sig", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Active
    );

    // The suspend armed the wake-up entry at the wait's time limit; the
    // clock passes it, and the due wake-up ends the wait.
    assert!(h.wake_up_waits_for_open_wait(run_id, 1).await);
    h.advance_clock(3_601).await;
    let _ = h.drive_until_quiescent(None, 30).await;

    let ended = h.read_run(run_id, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Failed);
    let wait_step = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("wait_approval".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found wait_approval, got {other:?}"),
    };
    assert_eq!(wait_step.state, WorkflowStepState::Failed);
    match wait_step.outcome {
        Some(WorkflowStepOutcomeRead::SystemFailure {
            code:
                perennial_core_store::broker::workflow_reads::StepFailureCode::BuiltIn(
                    perennial_core_model::catalog::BuiltInCode::SignalWaitTimedOut,
                ),
            ..
        }) => {}
        other => panic!("expected SIGNAL_WAIT_TIMED_OUT, got {other:?}"),
    }

    h.teardown().await;
}

#[tokio::test]
async fn graph_signal_wait_consumes_matching_signal_and_exposes_payload_as_output() {
    let cfg = HarnessConfig::default().with_workflow(
        WorkflowSpecConfig::graph("wf.sig_ok")
            .with_signal("approval", 8)
            .with_published_value("sig_pub"),
    );
    let mut h = GraphTestHarness::new(cfg).await;

    h.register_builder("wf.sig_ok", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::signal_wait(
                1,
                "wait_approval",
                GraphSignalWaitNodeSpec {
                    signal_name: "approval".to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key:
                        perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(3600)),
                    publish_as: Some("sig_pub".to_owned()),
                },
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let run_id = h.start_graph("wf.sig_ok", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Active
    );

    // Deliver a matching signal row (guarded by covered_workflow_range) + inbox kind=2 + arm wake-up.
    let sig_name_id = *h
        .ids
        .signal_names
        .get(&("wf.sig_ok".to_owned(), "approval".to_owned()))
        .expect("signal_name_id registered");
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let _covered = covered_workflow_range(
        &h.pool,
        h.workflow_class_id,
        uuid_time_birth_at(run_id).unwrap(),
    )
    .await;
    let dedup = Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);
    let req_id = Uuid::from_u128(0x9999_aaaa_bbbb_cccc_dddd_eeee_ffff_0001);
    let pay_digest = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);
    let payload = plain_stored(br#"{"approved":true,"by":"alice"}"#);
    let sig_seq: i64 = client
        .query_one(
            "INSERT INTO perennial.perennial_workflow_run_signals ( \
                 workflow_run_id, dedup_digest, request_id, payload_digest, \
                 signal_seq, arrived_at, signal_name_id, retention_class_id, \
                 accept_answer, payload \
             ) VALUES ( \
                 $1, $2, $3, $4, \
                 nextval('perennial.perennial_workflow_run_signal_seq'), perennial.perennial_now(), $5, $6, \
                 1, $7 \
             ) RETURNING signal_seq",
            &[
                &run_id,
                &dedup,
                &req_id,
                &pay_digest,
                &sig_name_id,
                &h.workflow_class_id,
                &payload,
            ],
        )
        .await
        .unwrap()
        .get(0);
    client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_inbox ( \
                 workflow_run_id, seq, kind, signal_seq \
             ) VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), 2, $2)",
            &[&run_id, &sig_seq],
        )
        .await
        .unwrap();
    let wf_ver_id = *h
        .ids
        .workflow_versions
        .get(&("wf.sig_ok".to_owned(), 1))
        .expect("wf.sig_ok version id");
    let route_id = h
        .all_wake_up_routes()
        .into_iter()
        .find(|r| r.workflow_version_id == wf_ver_id)
        .expect("wf.sig_ok route")
        .route_id;
    // Arms the wake-up with the SQL function that the served paths call.
    let armed_at = Utc::now();
    let no_run_limit_id: Option<i32> = None;
    let no_limit_key_digest: Option<Uuid> = None;
    let status: String = client
        .query_one(
            "SELECT perennial.perennial_arm_wake_up($1, $2, $3, $4, $5, $6, $7)",
            &[
                &run_id,
                &h.workflow_class_id,
                &route_id,
                &50_i16,
                &armed_at,
                &no_run_limit_id,
                &no_limit_key_digest,
            ],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        matches!(status.as_str(), "ARMED" | "UPDATED"),
        "the wake-up of the run is armed or updated: {status}"
    );

    let _ = h.drive_until_quiescent(None, 30).await;

    let ended = h.read_run(run_id, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    assert_eq!(
        ended.result_or_error,
        Some(DecodedValue::Decoded(
            br#"{"approved":true,"by":"alice"}"#.to_vec()
        ))
    );

    let wait_step = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("wait_approval".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found wait_approval, got {other:?}"),
    };
    assert_eq!(wait_step.state, WorkflowStepState::Succeeded);
    assert_eq!(
        wait_step.outcome,
        Some(WorkflowStepOutcomeRead::SignalConsumed {
            signal_seq: sig_seq,
            payload: Some(DecodedValue::Decoded(
                br#"{"approved":true,"by":"alice"}"#.to_vec()
            )),
        })
    );

    h.teardown().await;
}

#[tokio::test]
async fn origin_4_step_end_atomically_writes_single_store_outcome_inbox_and_arms_wake_up() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!({"v": 123})));

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only_step",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("claimed step task");

    // Verify deterministic engine-minted step task_run_id anchored to root birth time!
    let expected_tid = mint_step_task_run_id(run_id, run_id, 1).unwrap();
    assert_eq!(running.claimed.task_run_id, expected_tid);
    assert_eq!(
        uuid_time_birth_at(run_id).unwrap(),
        uuid_time_birth_at(running.claimed.task_run_id).unwrap()
    );
    let expected_cid = mint_child_workflow_run_id(run_id, run_id, 1).unwrap();
    assert_ne!(expected_tid, expected_cid);
    assert_eq!(
        uuid_time_birth_at(run_id).unwrap(),
        uuid_time_birth_at(expected_cid).unwrap()
    );

    // End the step task via `perennial_end_task_run_batch` (BEFORE running parent's next wake-up)!
    h.finish_running_attempt(
        &running,
        TaskHandlerOutcome::ok_json(&json!({"v": 123})),
        None,
    )
    .await;

    let client = perennial_core_store::test_support::connect(h.db.url()).await;

    // 1. Single-store invariant: `perennial_task_run_ends.result` MUST be NULL for origin = 4!
    let end_row = client
        .query_one(
            "SELECT outcome, result IS NULL AS res_null, error_data IS NULL AS err_null \
             FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&running.claimed.task_run_id],
        )
        .await
        .unwrap();
    let outcome: i16 = end_row.get("outcome");
    let res_null: bool = end_row.get("res_null");
    let err_null: bool = end_row.get("err_null");
    assert_eq!(outcome, 1);
    assert!(
        res_null && err_null,
        "origin=4 must NOT duplicate payload on task_run_ends"
    );

    // 2. Step outcome written once to `perennial_workflow_run_step_outcomes`!
    let out_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_step_outcomes \
             WHERE workflow_run_id = $1 AND step_seq = 1 AND outcome_kind = 1",
            &[&run_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(out_count, 1);

    // 3. Atomic inbox item (kind = 1) + armed wake-up row in same commit!
    let inbox_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_inbox \
             WHERE workflow_run_id = $1 AND kind = 1 AND step_seq = 1 AND outcome_kind = 1",
            &[&run_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(inbox_count, 1);

    let wake_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(wake_count, 1);

    // Now drive parent wake-up to finish workflow!
    let _ = h.drive_until_quiescent(None, 20).await;
    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(br#"{"v":123}"#.to_vec()))
    );

    h.teardown().await;
}

#[tokio::test]
async fn check_inputs_and_max_10000_nodes_validation_work_offline() {
    let builder = FnGraphBuilder(|ctx| {
        let j: serde_json::Value =
            serde_json::from_slice(ctx.plain_input.as_deref().unwrap()).unwrap();
        let count = j["count"].as_i64().unwrap() as i32;
        let mut nodes = Vec::new();
        let mut edges = Vec::new();
        for i in 1..=count {
            nodes.push(GraphNodeSpec::task(
                i,
                format!("n{i}"),
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            ));
            edges.push(GraphEdge::succeeded(i));
        }
        Ok(GraphBlueprint {
            nodes,
            end: GraphEndRule::all_of(None, edges),
        })
    });

    // Empty check_inputs rejected.
    let empty_err = check_graph_inputs("wf.main", 1, &builder, &[])
        .await
        .unwrap_err();
    assert!(empty_err
        .iter()
        .any(|p| matches!(p, GraphValidationProblem::CheckInputsEmpty)));

    // Valid inputs pass offline.
    let bps = check_graph_inputs(
        "wf.main",
        1,
        &builder,
        &[br#"{"count":1}"#.to_vec(), br#"{"count":3}"#.to_vec()],
    )
    .await
    .unwrap();
    assert_eq!(bps.len(), 2);

    // 10,001 nodes rejected with GraphTooManyNodes!
    let mut too_many_nodes = Vec::with_capacity(GRAPH_NODE_COUNT_MAXIMUM + 1);
    let mut too_many_edges = Vec::with_capacity(GRAPH_NODE_COUNT_MAXIMUM + 1);
    for i in 1..=(GRAPH_NODE_COUNT_MAXIMUM as i32 + 1) {
        too_many_nodes.push(GraphNodeSpec::task(
            i,
            format!("n{i}"),
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        ));
        too_many_edges.push(GraphEdge::succeeded(i));
    }
    let bp = GraphBlueprint {
        nodes: too_many_nodes,
        end: GraphEndRule::all_of(None, too_many_edges),
    };
    let errs = validate_graph_blueprint(&bp).unwrap_err();
    assert!(errs
        .iter()
        .any(|p| matches!(p, GraphValidationProblem::GraphTooManyNodes { .. })));
}

/// The state check of a workflow step row (`state BETWEEN 1 AND 8`) accepts
/// the code of each state of the step state enum and refuses a code outside
/// them, whichever other column is written. The test runs the one check on a
/// temporary table that carries it and no other constraint.
#[tokio::test]
async fn the_step_state_check_accepts_each_state_of_the_enum_and_refuses_another() {
    use perennial_core_store::broker::workflow_reads::WorkflowStepState;

    let pool = perennial_core_store::test_support::migrated_pool().await;
    let client = perennial_core_store::test_support::connect(pool.url()).await;
    let state_rule = perennial_core_store::test_support::schema_rules::rule_expression(
        &client,
        "perennial_workflow_run_steps",
        "perennial_workflow_run_steps_state_known",
    )
    .await;
    client
        .batch_execute(&format!(
            "CREATE TEMP TABLE step_state_probe (LIKE perennial.perennial_workflow_run_steps); \
             ALTER TABLE step_state_probe \
                 ADD CONSTRAINT perennial_workflow_run_steps_state_known CHECK ({state_rule}); \
             DO $$ DECLARE c record; BEGIN \
                 FOR c IN SELECT attname FROM pg_attribute \
                          WHERE attrelid = 'step_state_probe'::regclass AND attnum > 0 \
                            AND NOT attisdropped AND attname <> 'state' LOOP \
                     EXECUTE format('ALTER TABLE step_state_probe ALTER COLUMN %I DROP NOT NULL', c.attname); \
                 END LOOP; \
             END $$"
        ))
        .await
        .expect("build the probe table of the state check");
    let carries_the_check: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_constraint \
             WHERE conrelid = 'step_state_probe'::regclass \
               AND conname = 'perennial_workflow_run_steps_state_known'",
            &[],
        )
        .await
        .expect("count the checks")
        .get(0);
    assert_eq!(carries_the_check, 1, "the probe carries the state check");

    for code in -1_i16..=10 {
        let written = client
            .execute("INSERT INTO step_state_probe (state) VALUES ($1)", &[&code])
            .await;
        match WorkflowStepState::from_db_code(code) {
            Some(_) => assert!(written.is_ok(), "state {code} is refused: {written:?}"),
            None => {
                let refused = written.expect_err("a state outside the enum is accepted");
                assert_eq!(
                    refused.code(),
                    Some(&tokio_postgres::error::SqlState::CHECK_VIOLATION),
                    "state {code}: {refused}"
                );
            }
        }
    }
}

async fn deliver_signal_and_arm(
    h: &GraphTestHarness,
    workflow_name: &str,
    signal_name: &str,
    run_id: Uuid,
    payload: &[u8],
) {
    let sig_name_id = h.ids.signal_names[&(workflow_name.to_owned(), signal_name.to_owned())];
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let _covered = covered_workflow_range(
        &h.pool,
        h.workflow_class_id,
        uuid_time_birth_at(run_id).unwrap(),
    )
    .await;
    let dedup = Uuid::from_u128(0x2222_3333_4444_5555_6666_7777_8888_9999);
    let req_id = Uuid::from_u128(0xaaaa_bbbb_cccc_dddd_eeee_ffff_0001_0002);
    let pay_digest = Uuid::from_u128(0x2345_6789_abcd_ef01_2345_6789_abcd_ef01);
    let sig_seq: i64 = client
        .query_one(
            "INSERT INTO perennial.perennial_workflow_run_signals \
             (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, arrived_at, \
              signal_name_id, retention_class_id, accept_answer, payload) \
             VALUES ($1, $2, $3, $4, nextval('perennial.perennial_workflow_run_signal_seq'), \
                     perennial.perennial_now(), $5, $6, 1, $7) RETURNING signal_seq",
            &[
                &run_id,
                &dedup,
                &req_id,
                &pay_digest,
                &sig_name_id,
                &h.workflow_class_id,
                &payload,
            ],
        )
        .await
        .unwrap()
        .get(0);
    client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_inbox (workflow_run_id, seq, kind, signal_seq) \
             VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), 2, $2)",
            &[&run_id, &sig_seq],
        )
        .await
        .unwrap();
    let wf_ver_id = h.ids.workflow_versions[&(workflow_name.to_owned(), 1)];
    let route_id = h
        .all_wake_up_routes()
        .into_iter()
        .find(|r| r.workflow_version_id == wf_ver_id)
        .expect("workflow wake-up route")
        .route_id;
    let armed_at = Utc::now();
    let (no_limit, no_key): (Option<i32>, Option<Uuid>) = (None, None);
    let status: String = client
        .query_one(
            "SELECT perennial.perennial_arm_wake_up($1, $2, $3, $4, $5, $6, $7)",
            &[
                &run_id,
                &h.workflow_class_id,
                &route_id,
                &50_i16,
                &armed_at,
                &no_limit,
                &no_key,
            ],
        )
        .await
        .unwrap()
        .get(0);
    assert!(matches!(status.as_str(), "ARMED" | "UPDATED"), "{status}");
}

fn downstream_signal_blueprint() -> GraphBlueprint {
    let mut consumer = GraphTaskNodeSpec::new("t.consume");
    consumer.input_bindings.push(NodeInputBinding::NodeValue {
        field: "approval".to_owned(),
        source_step_seq: 1,
    });
    consumer.input_bindings.push(NodeInputBinding::NodeOutcome {
        field: "outcome".to_owned(),
        source_step_seq: 1,
    });
    let mut child = GraphChildNodeSpec::new("wf.sig_child");
    child.input_bindings.push(NodeInputBinding::NodeValue {
        field: "child_approval".to_owned(),
        source_step_seq: 1,
    });
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::signal_wait(
                1,
                "wait_approval",
                GraphSignalWaitNodeSpec {
                    signal_name: "approval".to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key:
                        perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(3600)),
                    publish_as: None,
                },
                vec![],
            ),
            GraphNodeSpec::task(2, "consume", consumer, vec![GraphEdge::succeeded(1)]),
            GraphNodeSpec::child(3, "child", child, vec![GraphEdge::succeeded(1)]),
        ],
        end: GraphEndRule::all_of(
            Some(2),
            vec![GraphEdge::succeeded(2), GraphEdge::succeeded(3)],
        ),
    }
}

#[tokio::test]
async fn graph_signal_wait_value_and_outcome_reach_downstream_task_and_child() {
    let cfg = HarnessConfig::default()
        .with_task("t.consume", None)
        .with_workflow(WorkflowSpecConfig::graph("wf.sig_downstream").with_signal("approval", 8))
        .with_workflow(WorkflowSpecConfig::graph("wf.sig_child"));
    let mut h = GraphTestHarness::new(cfg).await;

    let task_input: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let task_capture = Arc::clone(&task_input);
    h.on_task("t.consume", move |ctx: &TaskExecContext| {
        let parsed: Value = serde_json::from_str(&ctx.plain_text()).expect("task input JSON");
        *task_capture.lock().unwrap() = Some(parsed.clone());
        TaskHandlerOutcome::ok_json(&parsed)
    });

    let child_input: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let child_capture = Arc::clone(&child_input);
    h.on_task("t.echo", move |ctx: &TaskExecContext| {
        let parsed: Value = serde_json::from_str(&ctx.plain_text()).expect("child task JSON");
        *child_capture.lock().unwrap() = Some(parsed.clone());
        TaskHandlerOutcome::ok_json(&parsed)
    });

    h.register_builder("wf.sig_child", 1, |ctx| {
        let mut echo = GraphTaskNodeSpec::new("t.echo");
        echo.static_input = Some(ctx.stored_input.clone());
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "echo", echo, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder(
        "wf.sig_downstream",
        1,
        |_| Ok(downstream_signal_blueprint()),
    );

    let run_id = h.start_graph("wf.sig_downstream", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Active
    );

    let payload = plain_stored(br#"{"approved":true,"by":"alice"}"#);
    deliver_signal_and_arm(&h, "wf.sig_downstream", "approval", run_id, &payload).await;
    let _ = h.drive_until_quiescent(None, 40).await;

    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Completed
    );
    let expected_sig = json!({"approved": true, "by": "alice"});
    let seen_task = task_input.lock().unwrap().clone().expect("t.consume ran");
    assert_eq!(seen_task["approval"], expected_sig);
    assert_eq!(seen_task["outcome"]["kind"], json!("ok"));
    assert_eq!(seen_task["outcome"]["value"], expected_sig);
    let seen_child = child_input.lock().unwrap().clone().expect("child ran");
    assert_eq!(seen_child["child_approval"], expected_sig);

    h.teardown().await;
}

#[tokio::test]
async fn graph_downstream_outcome_binding_carries_ended_at_and_causes() {
    use perennial_core_model::core::task::send_types::DeadlineScope;
    use perennial_core_store::history::enqueue::TaskSendDeadline;

    let cfg = HarnessConfig::default()
        .with_task("t.expire", None)
        .with_task("t.inspect", None)
        .with_workflow(WorkflowSpecConfig::graph("wf.child_fail"))
        .with_workflow(WorkflowSpecConfig::graph("wf.outcome_facts"));
    let mut h = GraphTestHarness::new(cfg).await;

    h.on_task("t.fail", |_ctx| {
        TaskHandlerOutcome::fail("BOOM", "child task failed")
    });
    let inspected: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let capture = Arc::clone(&inspected);
    h.on_task("t.inspect", move |ctx: &TaskExecContext| {
        let parsed: Value = serde_json::from_str(&ctx.plain_text()).expect("inspect JSON");
        *capture.lock().unwrap() = Some(parsed.clone());
        TaskHandlerOutcome::ok_json(&parsed)
    });

    h.register_builder("wf.child_fail", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "failing",
                GraphTaskNodeSpec::new("t.fail"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.outcome_facts", 1, |_| {
        let mut exp_task = GraphTaskNodeSpec::new("t.expire");
        exp_task.deadline = Some(TaskSendDeadline::At {
            instant: Utc::now() - TimeDelta::seconds(5),
            scope: DeadlineScope::BeforeFirstAttempt,
        });
        let child = GraphChildNodeSpec::new("wf.child_fail");
        let mut inspect = GraphTaskNodeSpec::new("t.inspect");
        inspect.input_bindings.push(NodeInputBinding::NodeOutcome {
            field: "expired".to_owned(),
            source_step_seq: 1,
        });
        inspect.input_bindings.push(NodeInputBinding::NodeOutcome {
            field: "child_err".to_owned(),
            source_step_seq: 2,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "exp_node", exp_task, vec![]),
                GraphNodeSpec::child(2, "child_node", child, vec![]),
                GraphNodeSpec::task(
                    3,
                    "inspect_node",
                    inspect,
                    vec![GraphEdge::ended(1), GraphEdge::ended(2)],
                ),
            ],
            end: GraphEndRule::all_of(Some(3), vec![GraphEdge::succeeded(3)]),
        })
    });

    let run_id = h.start_graph("wf.outcome_facts", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 40).await;

    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Completed
    );
    let seen = inspected.lock().unwrap().clone().expect("t.inspect ran");
    assert_eq!(seen["expired"]["kind"], json!("err"));
    assert_eq!(
        seen["expired"]["code"],
        json!("DEADLINE_PASSED_BEFORE_ATTEMPT")
    );
    assert!(
        seen["expired"]["ended_at"].as_str().is_some(),
        "expired outcome must carry ended_at: {seen}"
    );
    assert_eq!(seen["expired"]["cancel_cause"], Value::Null);
    assert_eq!(
        seen["expired"]["deadline_cause"],
        json!("DEADLINE_PASSED_BEFORE_ATTEMPT")
    );

    assert_eq!(seen["child_err"]["kind"], json!("err"));
    assert_eq!(seen["child_err"]["code"], json!("END_JOIN_NOT_MET"));
    assert!(
        seen["child_err"]["ended_at"].as_str().is_some(),
        "EndJoinNotMet outcome must carry ended_at: {seen}"
    );
    assert_eq!(seen["child_err"]["cancel_cause"], Value::Null);
    assert_eq!(seen["child_err"]["deadline_cause"], Value::Null);

    h.teardown().await;
}
