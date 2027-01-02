//! PostgreSQL 18.2 integration tests for attempt claim, queue pause
//! gating, permit stripes, skipped task names under `force_generic_plan`,
//! pre-begin leaf-named input reads, parent batch `begin` (Group A & Group B),
//! lease renewal, unstarted release, and cancel-stop polling.

use std::collections::HashSet;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use uuid::Uuid;

use super::*;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::queue_pauses::{
    pause_queue, resume_queue, QueuePauseRequest, QueueResumeRequest,
};
use crate::broker::registries::{
    register_worker, RegisteredIds, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE,
    TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
};
use crate::history::commands::CoverageOptions;
use crate::history::enqueue::{
    prepare_task_send, PrepareSendConfig, TaskSendDeadline, TaskSendItem,
};
use crate::history::identity::uuid7::{mint_engine_v8_id, mint_task_id};
use crate::test_support::registries::registration_of;
use crate::test_support::sql::TestPool;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::declarations::{
    ClusterCapDeclaration, ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration,
    RetentionFamily, RetentionKind, TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement,
    WaitTarget, WorkflowDeclaration, WorkflowForm, WorkflowVersionBody, WorkflowVersionDeclaration,
    TEST_DURABLE_SEGMENT_STEPS,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_model::core::value_codec::digest_plain_bytes;

mod batch_plans;
mod claim_plans;
mod claims_under_dead_rows;
mod early_plan;
mod failed_begin_isolation;
mod function_plans;
mod left_in_routes;
mod unreached_release;
mod waiting_isolated_route;

fn mint_id_at(ts: DateTime<Utc>, tag: &[u8]) -> Uuid {
    mint_engine_v8_id(ts.timestamp_millis(), b"perennial.claims_test", &[tag])
}

async fn route_id_for(client: &tokio_postgres::Client, queue_id: i16, mode: i16) -> i32 {
    client
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
            &[&queue_id, &mode],
        )
        .await
        .expect("claim route exists")
        .get(0)
}

async fn send_plain(fx: &TaskSendFixture, task_name: &str, payload: &[u8]) -> Uuid {
    let item = TaskSendItem::new(task_name, fx.period_14d_class, payload.to_vec());
    let prep = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare send");
    let ans = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep,
        SendMode::Fresh,
    )
    .await
    .expect("send succeeds");
    match ans.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

#[tokio::test]
async fn claim_respects_queue_pause_and_resume() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;

    let default_qid = fx.ids.queues["default"];
    let capped_qid = fx.ids.queues["capped"];
    let default_route = route_id_for(&client, default_qid, 1).await;
    let capped_route = route_id_for(&client, capped_qid, 1).await;

    let t_default = send_plain(&fx, "plain_task", br#"{"q":"default"}"#).await;
    let t_capped = send_plain(&fx, "capped_task", br#"{"q":"capped"}"#).await;

    // Pause `capped` (higher queue priority 30 < 50).
    let pause_cmd = mint_task_id().unwrap();
    let _ = pause_queue(
        &fx.core,
        StatementLog::Off,
        &QueuePauseRequest {
            queue_name: "capped".to_owned(),
            command_id: pause_cmd,
            operator_reason: "drain capped".to_owned(),
        },
        None,
    )
    .await
    .expect("pause capped queue");

    let routes = vec![
        ClaimRouteInput {
            route_id: capped_route,
            queue_id: capped_qid,
            queue_priority: 30,
            execution_mode: ExecutionMode::Isolated,
        },
        ClaimRouteInput {
            route_id: default_route,
            queue_id: default_qid,
            queue_priority: 50,
            execution_mode: ExecutionMode::Isolated,
        },
    ];

    // Claiming across both routes must skip paused `capped` and claim `default`.
    let out1 = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: routes.clone(),
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim pass while capped paused");
    assert_eq!(out1.claimed.len(), 1);
    assert_eq!(out1.claimed[0].task_run_id, t_default);

    // Resume `capped` -> next claim takes `t_capped`.
    let resume_cmd = mint_task_id().unwrap();
    let _ = resume_queue(
        &fx.core,
        StatementLog::Off,
        &QueueResumeRequest {
            queue_name: "capped".to_owned(),
            command_id: resume_cmd,
            operator_reason: "resume capped".to_owned(),
        },
        None,
    )
    .await
    .expect("resume capped queue");

    let out2 = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes,
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim pass after resume");
    assert_eq!(out2.claimed.len(), 1);
    assert_eq!(out2.claimed[0].task_run_id, t_capped);
}

struct CustomCapFixture {
    _test_pool: TestPool,
    core: CorePool,
    client: tokio_postgres::Client,
    ids: RegisteredIds,
    task_class: i16,
}

async fn setup_cap_fixture(cluster_cap: Option<i32>) -> CustomCapFixture {
    let test_pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(test_pool.url(), 6);
    let mut client = crate::test_support::connect(test_pool.url()).await;

    let class_14d = RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    };
    let opts = b"{}".to_vec();
    let opts_digest = digest_plain_bytes(b"perennial.task_options", &[&opts]);

    let ids = register_worker(
        &mut client,
        &RegistrationRequest {
            worker: WorkerIdentity {
                pid: 7001,
                hostname: "cap-host".to_owned(),
                process_name: "cap-worker".to_owned(),
                capabilities: vec![1, 2, 3],
                death_span: TEST_DEATH_SPAN,
                settle_span: TEST_SETTLE_SPAN,
                claim_lease: TEST_CLAIM_LEASE,
                configuration: crate::broker::registries::StartedConfiguration::NoProfile,
            },
            prefetch_buffer: 0,
            retention_classes: vec![class_14d],
            error_codes: vec!["DEADLINE_PASSED_BEFORE_ATTEMPT".to_owned()],
            queues: vec![
                QueueDeclaration {
                    name: "capped_q".to_owned(),
                    priority: 10,
                    permit_limit: Some(2),
                    stripe_count: None, // defaults to 2 stripes of capacity 1 each
                },
                QueueDeclaration {
                    name: "unlimited_q".to_owned(),
                    priority: 20,
                    permit_limit: None,
                    stripe_count: None,
                },
            ],
            run_limits: Vec::new(),
            tasks: vec![
                TaskDeclaration {
                    name: "cap_task".to_owned(),
                    placement: TaskPlacement::Queued {
                        queue_name: "capped_q".to_owned(),
                        execution_mode: ExecutionMode::Isolated,
                        run_limit: None,
                        retention: Some(RetentionKind::Period { days: 14 }),
                    },
                    options: TaskOptionsSpec::new(opts_digest, opts.clone()),
                    published_value_names: Vec::new(),
                },
                TaskDeclaration {
                    name: "unlim_task".to_owned(),
                    placement: TaskPlacement::Queued {
                        queue_name: "unlimited_q".to_owned(),
                        execution_mode: ExecutionMode::Isolated,
                        run_limit: None,
                        retention: Some(RetentionKind::Period { days: 14 }),
                    },
                    options: TaskOptionsSpec::new(opts_digest, opts),
                    published_value_names: Vec::new(),
                },
            ],
            workflows: Vec::new(),
            workflow_versions: Vec::new(),
            code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(8 * 1024 * 1024),
                cluster_cap: cluster_cap.map(|limit| ClusterCapDeclaration {
                    limit,
                    stripes: None,
                }),
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 1,
                batches_at_once: 4,
                lock_entries_for_other_apps:
                    perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
                suspected_tasks:
                    perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
            },
        },
    )
    .await
    .expect("register cap fixture");

    let _ = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("ensure partition coverage");

    let task_class = ids.retention_classes[&class_14d];
    CustomCapFixture {
        _test_pool: test_pool,
        core,
        client,
        ids,
        task_class,
    }
}

#[tokio::test]
async fn claim_enforces_queue_cap_cluster_cap_unlimited_and_release_frees_permits() {
    // Cluster Cap::AtMost(3), capped_q Cap::AtMost(2), unlimited_q Cap::Unlimited.
    let fx = setup_cap_fixture(Some(3)).await;
    let capped_qid = fx.ids.queues["capped_q"];
    let unlim_qid = fx.ids.queues["unlimited_q"];
    let capped_route = route_id_for(&fx.client, capped_qid, 1).await;
    let unlim_route = route_id_for(&fx.client, unlim_qid, 1).await;

    for i in 0..4 {
        let item = TaskSendItem::new("cap_task", fx.task_class, format!("{i}").into_bytes());
        let prep = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            SendMode::Fresh,
        )
        .await
        .unwrap();
    }
    for i in 0..4 {
        let item = TaskSendItem::new("unlim_task", fx.task_class, format!("{i}").into_bytes());
        let prep = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            SendMode::Fresh,
        )
        .await
        .unwrap();
    }

    let routes = vec![
        ClaimRouteInput {
            route_id: capped_route,
            queue_id: capped_qid,
            queue_priority: 10,
            execution_mode: ExecutionMode::Isolated,
        },
        ClaimRouteInput {
            route_id: unlim_route,
            queue_id: unlim_qid,
            queue_priority: 20,
            execution_mode: ExecutionMode::Isolated,
        },
    ];

    // Claiming up to 5 across both routes must respect queue cap (2 on capped_q)
    // AND cluster cap (3 total -> 2 from capped_q + 1 from unlimited_q).
    let out1 = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: routes.clone(),
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(5),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("first bounded claim");
    assert_eq!(out1.claimed.len(), 3);
    let capped_claimed: Vec<&ClaimedAttempt> = out1
        .claimed
        .iter()
        .filter(|c| c.queue_id == capped_qid)
        .collect();
    let unlim_claimed: Vec<&ClaimedAttempt> = out1
        .claimed
        .iter()
        .filter(|c| c.queue_id == unlim_qid)
        .collect();
    assert_eq!(capped_claimed.len(), 2);
    assert_eq!(unlim_claimed.len(), 1);
    for c in &capped_claimed {
        assert!(c.queue_stripe.is_some());
        assert!(c.cluster_stripe.is_some());
    }
    assert!(unlim_claimed[0].queue_stripe.is_none());
    assert!(unlim_claimed[0].cluster_stripe.is_some());

    // Next claim sees cluster permits exhausted -> 0 claimed.
    let out2 = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: routes.clone(),
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(5),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("exhausted cluster claim");
    assert!(out2.claimed.is_empty());
    assert!(out2.cluster_permits_exhausted);

    // Releasing one capped_q attempt returns BOTH its queue stripe and cluster stripe.
    let released = release_attempt(
        &fx.core,
        StatementLog::Off,
        capped_claimed[0].task_run_id,
        fx.ids.worker_id,
        capped_claimed[0].claim_generation,
        None,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("release attempt");
    assert_eq!(released, ReleaseAttemptOutcome::Released);

    // Now 1 permit is free on both capped_q and cluster -> claims 1 row from capped_q.
    let out3 = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes,
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(5),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim after release");
    assert_eq!(out3.claimed.len(), 1);
    assert_eq!(out3.claimed[0].queue_id, capped_qid);
    assert!(!out3.cluster_permits_exhausted);
}

#[tokio::test]
async fn claim_unlimited_cluster_claims_without_stripe_rows() {
    // Cluster Cap::Unlimited + unlimited_q Cap::Unlimited claims freely with NULL stripes.
    let unlim_fx = setup_cap_fixture(None).await;
    let u_qid = unlim_fx.ids.queues["unlimited_q"];
    let u_route = route_id_for(&unlim_fx.client, u_qid, 1).await;
    for i in 0..5 {
        let item = TaskSendItem::new(
            "unlim_task",
            unlim_fx.task_class,
            format!("{i}").into_bytes(),
        );
        let prep = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
        let _ = send_task(
            &unlim_fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            SendMode::Fresh,
        )
        .await
        .unwrap();
    }
    let u_out = claim_attempts(
        &unlim_fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&unlim_fx.core, unlim_fx.ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id: u_route,
                queue_id: u_qid,
                queue_priority: 20,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(5),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("unlimited cluster claim");
    assert_eq!(u_out.claimed.len(), 5);
    assert!(u_out
        .claimed
        .iter()
        .all(|c| c.queue_stripe.is_none() && c.cluster_stripe.is_none()));
}

#[tokio::test]
async fn claim_skips_task_names_under_force_generic_plan_and_uses_claim_index() {
    let test_pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(test_pool.url(), 4);
    let mut client = crate::test_support::connect(test_pool.url()).await;

    let class_14d = RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    };
    let opts = b"{}".to_vec();
    let opts_digest = digest_plain_bytes(b"perennial.task_options", &[&opts]);

    let ids = register_worker(
        &mut client,
        &RegistrationRequest {
            worker: WorkerIdentity {
                pid: 7002,
                hostname: "skip-host".to_owned(),
                process_name: "skip-worker".to_owned(),
                capabilities: vec![1],
                death_span: TEST_DEATH_SPAN,
                settle_span: TEST_SETTLE_SPAN,
                claim_lease: TEST_CLAIM_LEASE,
                configuration: crate::broker::registries::StartedConfiguration::NoProfile,
            },
            prefetch_buffer: 0,
            retention_classes: vec![class_14d],
            error_codes: Vec::new(),
            queues: vec![QueueDeclaration {
                name: "shared_q".to_owned(),
                priority: 50,
                permit_limit: None,
                stripe_count: None,
            }],
            run_limits: Vec::new(),
            tasks: vec![
                TaskDeclaration {
                    name: "task_a".to_owned(),
                    placement: TaskPlacement::Queued {
                        queue_name: "shared_q".to_owned(),
                        execution_mode: ExecutionMode::Isolated,
                        run_limit: None,
                        retention: Some(RetentionKind::Period { days: 14 }),
                    },
                    options: TaskOptionsSpec::new(opts_digest, opts.clone()),
                    published_value_names: Vec::new(),
                },
                TaskDeclaration {
                    name: "task_b".to_owned(),
                    placement: TaskPlacement::Queued {
                        queue_name: "shared_q".to_owned(),
                        execution_mode: ExecutionMode::Isolated,
                        run_limit: None,
                        retention: Some(RetentionKind::Period { days: 14 }),
                    },
                    options: TaskOptionsSpec::new(opts_digest, opts),
                    published_value_names: Vec::new(),
                },
            ],
            workflows: Vec::new(),
            workflow_versions: Vec::new(),
            code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(8 * 1024 * 1024),
                cluster_cap: None,
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 1,
                batches_at_once: 4,
                lock_entries_for_other_apps:
                    perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
                suspected_tasks:
                    perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
            },
        },
    )
    .await
    .expect("register skip test");

    let _ = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .unwrap();

    let class_id = ids.retention_classes[&class_14d];
    let qid = ids.queues["shared_q"];
    let route_id = route_id_for(&client, qid, 1).await;
    let task_a_id = ids.task_names["task_a"];

    // Send 2 rows of task_a (earlier due) and 2 rows of task_b on the same queue & priority.
    let mut task_b_ids = HashSet::new();
    for i in 0..2 {
        let item = TaskSendItem::new("task_a", class_id, format!("a{i}").into_bytes());
        let prep = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
        let _ = send_task(
            &core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            SendMode::Fresh,
        )
        .await
        .unwrap();
    }
    for i in 0..2 {
        let item = TaskSendItem::new("task_b", class_id, format!("b{i}").into_bytes());
        let prep = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
        let ans = send_task(
            &core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            SendMode::Fresh,
        )
        .await
        .unwrap();
        if let SendItemOutcome::Sent { task_run_id, .. } = ans.item {
            task_b_ids.insert(task_run_id);
        }
    }

    // Verify generic plan uses perennial_attempt_queue_claim index with NOT coalesce(... = ANY($skipped), false).
    client
        .batch_execute("SET plan_cache_mode = 'force_generic_plan'; SET enable_seqscan = off;")
        .await
        .expect("configure force_generic_plan");
    client
        .execute(
            "PREPARE test_claim_generic(int4, int2, int4[], int4) AS \
             SELECT e.task_run_id \
             FROM perennial.perennial_attempt_queue e \
             WHERE e.route_id = $1 \
               AND e.priority = $2 \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND (e.deadline IS NULL OR e.deadline > perennial.perennial_now()) \
               AND NOT coalesce(e.task_name_id = ANY($3::int4[]), false) \
             ORDER BY e.due_at, e.task_run_id \
             LIMIT $4 \
             FOR UPDATE SKIP LOCKED",
            &[],
        )
        .await
        .expect("prepare generic claim scan");
    let plan_rows = client
        .query(
            &format!(
                "EXPLAIN EXECUTE test_claim_generic({route_id}, 50, ARRAY[{task_a_id}]::int4[], 4)"
            ),
            &[],
        )
        .await
        .expect("explain generic plan");
    let plan_text: String = plan_rows
        .iter()
        .map(|r| r.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("perennial_attempt_queue_claim"),
        "expected perennial_attempt_queue_claim index scan under force_generic_plan, got:\n{plan_text}"
    );

    // Run claim_attempts skipping task_a -> must claim only task_b rows.
    let out = claim_attempts(
        &core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&core, ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id: qid,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(4),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::from_ids([task_a_id]).unwrap(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim skipping task_a");
    let claimed_ids: HashSet<Uuid> = out.claimed.iter().map(|c| c.task_run_id).collect();
    assert_eq!(claimed_ids, task_b_ids);

    // task_a rows must remain state = 1 waiting.
    let remaining_a: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_name_id = $1 AND state = 1",
            &[&task_a_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(remaining_a, 2);
}

#[tokio::test]
async fn claim_route_priority_order_and_concurrent_skip_locked_isolation() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;

    let default_qid = fx.ids.queues["default"]; // queue_priority 50
    let capped_qid = fx.ids.queues["capped"]; // queue_priority 30, permit_limit 4
    let default_route = route_id_for(&client, default_qid, 1).await;
    let capped_route = route_id_for(&client, capped_qid, 1).await;

    // Register a second live worker on the same DB.
    let client2 = crate::test_support::connect(fx.pool.url()).await;
    let w2_id: i32 = client2
        .query_one(
            "INSERT INTO perennial.perennial_workers ( \
                 worker_id, beat_count, booted_at, alive_at, dead_at, reaped_at, \
                 drain_requested_at, drain_command_id, pid, hostname, process_name, capabilities, \
                 schema_version, death_span, settle_span, claim_lease \
             ) VALUES ( \
                 nextval('perennial.perennial_worker_id'), 0, perennial.perennial_now(), perennial.perennial_now(), NULL, NULL, \
                 NULL, NULL, 9002, 'test-host-2', 'worker-2', E'\\\\x01'::bytea, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds' \
             ) RETURNING worker_id",
            &[],
        )
        .await
        .expect("insert second worker")
        .get(0);

    // 1. Verify route priority order: capped (queue_priority 30) beats default (queue_priority 50),
    //    and within default, task priority 10 beats task priority 50.
    let t_low_prio = send_plain(&fx, "plain_task", br#"{"p":50}"#).await;
    let mut high_item =
        TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"p":10}"#.to_vec());
    high_item.priority = 10;
    let high_prep = prepare_task_send(&high_item, &PrepareSendConfig::default()).unwrap();
    let t_high_prio = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &high_prep,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let t_high_queue = send_plain(&fx, "capped_task", br#"{"q":"capped"}"#).await;

    let ordered = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![
                ClaimRouteInput {
                    route_id: default_route,
                    queue_id: default_qid,
                    queue_priority: 50,
                    execution_mode: ExecutionMode::Isolated,
                },
                ClaimRouteInput {
                    route_id: capped_route,
                    queue_id: capped_qid,
                    queue_priority: 30,
                    execution_mode: ExecutionMode::Isolated,
                },
            ],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(3),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("ordered claim");
    let got_ids: Vec<Uuid> = ordered.claimed.iter().map(|c| c.task_run_id).collect();
    assert_eq!(got_ids, vec![t_high_queue, t_high_prio, t_low_prio]);

    // 2. Concurrent FOR UPDATE SKIP LOCKED isolation across 2 workers over 12 tasks.
    let mut sent = HashSet::new();
    for i in 0..12 {
        let id = send_plain(&fx, "plain_task", format!("conc-{i}").as_bytes()).await;
        sent.insert(id);
    }

    let req1 = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes: vec![ClaimRouteInput {
            route_id: default_route,
            queue_id: default_qid,
            queue_priority: 50,
            execution_mode: ExecutionMode::Isolated,
        }],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(12),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let req2 = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, w2_id).await,
        ..req1.clone()
    };

    let (r1, r2) = tokio::join!(
        claim_attempts(&fx.core, StatementLog::Off, &req1),
        claim_attempts(&fx.core, StatementLog::Off, &req2),
    );
    let c1 = r1.expect("worker 1 claim").claimed;
    let c2 = r2.expect("worker 2 claim").claimed;
    let s1: HashSet<Uuid> = c1.iter().map(|c| c.task_run_id).collect();
    let s2: HashSet<Uuid> = c2.iter().map(|c| c.task_run_id).collect();
    assert!(s1.is_disjoint(&s2), "concurrent claims must not overlap");
    let union: HashSet<Uuid> = s1.union(&s2).copied().collect();
    assert_eq!(union, sent);
}

/// Sends one run on each of two routes, in both orders, and claims them one
/// at a time over the two routes: the ids in the order of the sends, and the
/// ids in the order of the claims.
async fn sends_and_claims_over_two_routes(
    fx: &TaskSendFixture,
    routes: [ClaimRouteInput; 2],
    tasks: [&str; 2],
) -> (Vec<Uuid>, Vec<Uuid>) {
    let request = ClaimAttemptsRequest {
        routes: routes.to_vec(),
        ..claim_request(fx, routes[0], 1).await
    };
    let mut sent = Vec::new();
    let mut claimed = Vec::new();
    for [first, second] in [tasks, [tasks[1], tasks[0]]] {
        sent.push(send_plain(fx, first, br#"{"due":"first"}"#).await);
        sent.push(send_plain(fx, second, br#"{"due":"second"}"#).await);
        for _ in 0..2 {
            let pass = claim_attempts(&fx.core, StatementLog::Off, &request)
                .await
                .expect("claim over two routes");
            claimed.extend(pass.claimed.iter().map(|entry| entry.task_run_id));
        }
    }
    (sent, claimed)
}

/// One queue has one route for each execution mode of its tasks. At one queue
/// priority and one task priority the run that was due first is claimed
/// first, whatever its execution mode.
#[tokio::test]
async fn the_runs_of_one_queue_are_claimed_by_due_time_across_their_execution_modes() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let isolated = default_isolated_route(&fx, &client).await;
    let shared = ClaimRouteInput {
        route_id: route_id_for(&client, isolated.queue_id, 2).await,
        execution_mode: ExecutionMode::SharedAsync,
        ..isolated
    };

    let (sent, claimed) =
        sends_and_claims_over_two_routes(&fx, [isolated, shared], ["plain_task", "shared_task"])
            .await;

    assert_eq!(claimed, sent);
}

/// Two queues of one priority share the claims of a worker: the run that was
/// due first is claimed first, whatever its queue.
#[tokio::test]
async fn the_runs_of_two_queues_of_one_priority_are_claimed_by_due_time() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let default = default_isolated_route(&fx, &client).await;
    let secondary_id = fx.ids.queues["secondary"];
    let secondary = ClaimRouteInput {
        route_id: route_id_for(&client, secondary_id, 1).await,
        queue_id: secondary_id,
        ..default
    };

    let (sent, claimed) = sends_and_claims_over_two_routes(
        &fx,
        [default, secondary],
        ["plain_task", "retrying_task"],
    )
    .await;

    assert_eq!(claimed, sent);
}

#[tokio::test]
async fn read_task_run_inputs_and_missing_leaf_handling() {
    let fx = TaskSendFixture::new().await;
    let t_live = send_plain(&fx, "plain_task", br#"{"hello":"world"}"#).await;

    // Mint an ID far in the past (year 2020) whose leaf partition does not exist (42P01).
    let old_ts = chrono::DateTime::parse_from_rfc3339("2020-01-15T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let t_missing_leaf = mint_id_at(old_ts, b"missing-input-leaf");

    let read = read_task_run_inputs(
        &fx.core,
        StatementLog::Off,
        &[
            TaskRunInputKey {
                task_run_id: t_live,
                retention_class_id: fx.period_14d_class,
                attempt: 1,
                workflow_run_id: None,
            },
            TaskRunInputKey {
                task_run_id: t_missing_leaf,
                retention_class_id: fx.period_14d_class,
                attempt: 1,
                workflow_run_id: None,
            },
        ],
    )
    .await
    .expect("read inputs tolerates missing leaf");

    let live_row = read.found.get(&t_live).expect("live task input found");
    assert_eq!(live_row.replaced_attempt, ReplacedAttempt::FirstAttempt);
    assert_eq!(
        live_row.input[0],
        perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN
    );
    assert_eq!(&live_row.input[1..], br#"{"hello":"world"}"#);
    assert_eq!(live_row.retention_class_id, fx.period_14d_class);
    assert!(
        read.missing_leaves.contains_key(&t_missing_leaf),
        "expected missing_leaves entry for 2020 task id"
    );
}

#[tokio::test]
async fn begin_attempt_batch_group_a_all_classifications() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let default_qid = fx.ids.queues["default"];
    let default_route = route_id_for(&client, default_qid, 1).await;

    let now_db: DateTime<Utc> = client
        .query_one("SELECT perennial.perennial_now()", &[])
        .await
        .unwrap()
        .get(0);

    // 1. Clean begin with deadline_scope = 1 (before_first_attempt) -> deadline cleared on attempt 1.
    let mut item_clear =
        TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"c":1}"#.to_vec());
    item_clear.deadline = Some(TaskSendDeadline::At {
        instant: now_db + ChronoDuration::minutes(10),
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let prep_clear = prepare_task_send(&item_clear, &PrepareSendConfig::default()).unwrap();
    let t_clear = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_clear,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    // 2. Clean begin with deadline_scope = 2 (before_every_attempt) -> deadline preserved.
    let mut item_keep =
        TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"c":2}"#.to_vec());
    item_keep.deadline = Some(TaskSendDeadline::At {
        instant: now_db + ChronoDuration::minutes(10),
        scope: DeadlineScope::BeforeEveryAttempt,
    });
    let prep_keep = prepare_task_send(&item_keep, &PrepareSendConfig::default()).unwrap();
    let t_keep = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_keep,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    // 3. Lease expired before begin -> LeaseExpired (released to state 1).
    let t_lease_exp = send_plain(&fx, "plain_task", br#"{"c":3}"#).await;

    // 4. NotDue (probation retry waiting for future due_at) -> NotDue.
    let t_not_due = send_plain(&fx, "plain_task", br#"{"c":4}"#).await;

    // 5. DeadlinePassed before begin -> DeadlinePassed (ended via perennial_end_task_run ended_by=5).
    let mut item_dl = TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"c":5}"#.to_vec());
    item_dl.deadline = Some(TaskSendDeadline::At {
        instant: now_db + ChronoDuration::seconds(30),
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let prep_dl = prepare_task_send(&item_dl, &PrepareSendConfig::default()).unwrap();
    let t_dl_passed = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep_dl,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    // 6. AlreadyEnded -> ended prior to begin.
    let t_already_ended = send_plain(&fx, "plain_task", br#"{"c":6}"#).await;

    // 7. Claim all 6 tasks first.
    let claim = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id: default_route,
                queue_id: default_qid,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(10),
            lease: Duration::from_secs(600),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim all 6");
    assert_eq!(claim.claimed.len(), 6);
    let by_id: HashMap<Uuid, ClaimedAttempt> = claim
        .claimed
        .into_iter()
        .map(|c| (c.task_run_id, c))
        .collect();

    // Manipulate test rows for each edge case:
    // - t_lease_exp: shorten lease_until to already-expired (keeping lease_until > claimed_at).
    client
        .execute(
            "UPDATE perennial.perennial_attempt_queue \
             SET claimed_at = perennial.perennial_now() - interval '10 seconds', \
                 lease_until = perennial.perennial_now() - interval '1 second' \
             WHERE task_run_id = $1",
            &[&t_lease_exp],
        )
        .await
        .unwrap();

    // - t_not_due: push due_at into the future while lease stays live.
    client
        .execute(
            "UPDATE perennial.perennial_attempt_queue \
             SET due_at = perennial.perennial_now() + interval '30 seconds' \
             WHERE task_run_id = $1",
            &[&t_not_due],
        )
        .await
        .unwrap();

    // - t_dl_passed: set deadline into the past relative to perennial_clock_timestamp().
    client
        .execute(
            "UPDATE perennial.perennial_attempt_queue \
             SET deadline = perennial.perennial_clock_timestamp() - interval '1 second' \
             WHERE task_run_id = $1",
            &[&t_dl_passed],
        )
        .await
        .unwrap();

    // - t_already_ended: end it now via perennial_end_task_run (operator cancel ended_by=3, outcome=3).
    let _ = client
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, \
                 p_retention_class_id => $2, \
                 p_ended_by => 3::smallint, \
                 p_outcome => 3::smallint, \
                 p_error_code => 'TASK_CANCELLED' \
             )",
            &[&t_already_ended, &fx.period_14d_class],
        )
        .await
        .unwrap();

    // Also include a LostClaim item (wrong generation for t_keep? Use a fresh synthetic id in current leaf)
    // and a MissingLeaf item (year 2020 id).
    let t_lost = mint_task_id().unwrap();
    let old_ts = chrono::DateTime::parse_from_rfc3339("2020-02-01T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let t_missing_leaf = mint_id_at(old_ts, b"missing-end-leaf");

    let batch = vec![
        BeginAttemptItem::from_claimed(&by_id[&t_clear], Some(DEADLINE_SCOPE_BEFORE_FIRST_ATTEMPT)),
        BeginAttemptItem::from_claimed(&by_id[&t_keep], Some(2)),
        BeginAttemptItem::from_claimed(&by_id[&t_lease_exp], None),
        BeginAttemptItem::from_claimed(&by_id[&t_not_due], None),
        BeginAttemptItem::from_claimed(
            &by_id[&t_dl_passed],
            Some(DEADLINE_SCOPE_BEFORE_FIRST_ATTEMPT),
        ),
        BeginAttemptItem::from_claimed(&by_id[&t_already_ended], None),
        BeginAttemptItem {
            task_run_id: t_lost,
            claim_generation: 999_999,
            retention_class_id: fx.period_14d_class,
            origin: 1,
            attempt: 1,
            deadline: None,
            deadline_scope: None,
            workflow_run_id: None,
            run_limit_id: None,
            limit_key_digest: None,
        },
        BeginAttemptItem {
            task_run_id: t_missing_leaf,
            claim_generation: 888_888,
            retention_class_id: fx.period_14d_class,
            origin: 1,
            attempt: 1,
            deadline: None,
            deadline_scope: None,
            workflow_run_id: None,
            run_limit_id: None,
            limit_key_digest: None,
        },
    ];

    let res = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &batch,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("Group A batch begin");

    // Verify t_clear: Begun AND deadline cleared to NULL.
    let clear_begun_at = match &res.outcomes[&t_clear] {
        BeginAttemptOutcome::Begun {
            begun_at,
            effective_deadline,
        } => {
            assert!(
                effective_deadline.is_none(),
                "scope 1 clears deadline on attempt 1"
            );
            *begun_at
        }
        other => panic!("expected Begun for t_clear, got {other:?}"),
    };

    // Verify t_keep: Begun AND deadline preserved.
    match &res.outcomes[&t_keep] {
        BeginAttemptOutcome::Begun {
            effective_deadline, ..
        } => assert!(effective_deadline.is_some(), "scope 2 keeps deadline"),
        other => panic!("expected Begun for t_keep, got {other:?}"),
    }

    // Verify LeaseExpired released back to state = 1.
    assert_eq!(
        res.outcomes[&t_lease_exp],
        BeginAttemptOutcome::LeaseExpired
    );
    let lease_exp_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&t_lease_exp],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(lease_exp_state, 1);

    // Verify NotDue left state = 2.
    assert!(matches!(
        res.outcomes[&t_not_due],
        BeginAttemptOutcome::NotDue { .. }
    ));

    // Verify DeadlinePassed ended the run in perennial_task_run_ends with outcome=4, ended_by=5.
    assert!(matches!(
        res.outcomes[&t_dl_passed],
        BeginAttemptOutcome::DeadlinePassed { .. }
    ));
    let dl_end: (i16, i16) = {
        let row = client
            .query_one(
                "SELECT outcome, ended_by FROM perennial.perennial_task_run_ends WHERE task_run_id = $1 AND retention_class_id = $2",
                &[&t_dl_passed, &fx.period_14d_class],
            )
            .await
            .unwrap();
        (row.get(0), row.get(1))
    };
    assert_eq!(dl_end, (4, 5));

    // Verify AlreadyEnded, LostClaim, MissingLeaf.
    assert!(matches!(
        res.outcomes[&t_already_ended],
        BeginAttemptOutcome::AlreadyEnded {
            outcome: 3,
            ended_by: 3,
            ..
        }
    ));
    assert_eq!(res.outcomes[&t_lost], BeginAttemptOutcome::LostClaim);
    assert!(matches!(
        res.outcomes[&t_missing_leaf],
        BeginAttemptOutcome::MissingLeaf { .. }
    ));

    // Now test AlreadyBegun idempotency:
    // - Repeat begin on t_clear (state 3) -> AlreadyBegun { stop_requested: None }
    // - Move t_keep to state 5 (stop requested, stop_cause = 3) and repeat begin ->
    //   AlreadyBegun { stop_requested: Some(stop_cause = 3) }
    client
        .execute(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 5, stop_cause = 3, stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
             WHERE task_run_id = $1",
            &[&t_keep],
        )
        .await
        .unwrap();

    let repeat_res = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[
            BeginAttemptItem::from_claimed(
                &by_id[&t_clear],
                Some(DEADLINE_SCOPE_BEFORE_FIRST_ATTEMPT),
            ),
            BeginAttemptItem::from_claimed(&by_id[&t_keep], Some(2)),
        ],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("repeat begin for AlreadyBegun");

    assert_eq!(
        repeat_res.outcomes[&t_clear],
        BeginAttemptOutcome::AlreadyBegun {
            begun_at: clear_begun_at,
            effective_deadline: None,
            stop_requested: None,
        }
    );
    match &repeat_res.outcomes[&t_keep] {
        BeginAttemptOutcome::AlreadyBegun {
            stop_requested: Some(stop),
            ..
        } => {
            assert_eq!(stop.stop_cause, AttemptStopCause::TaskRunCancel);
        }
        other => panic!("expected AlreadyBegun with stop_requested for t_keep, got {other:?}"),
    }
}

#[tokio::test]
async fn begin_attempt_batch_group_b_workflow_states() {
    let test_pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(test_pool.url(), 4);
    let mut client = crate::test_support::connect(test_pool.url()).await;

    let wf_class_decl = RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Period { days: 14 },
    };
    let opts = b"{}".to_vec();
    let opts_digest = digest_plain_bytes(b"perennial.task_options", &[&opts]);

    let ids = register_worker(
        &mut client,
        &RegistrationRequest {
            worker: WorkerIdentity {
                pid: 7003,
                hostname: "wf-begin-host".to_owned(),
                process_name: "wf-begin-worker".to_owned(),
                capabilities: vec![1],
                death_span: TEST_DEATH_SPAN,
                settle_span: TEST_SETTLE_SPAN,
                claim_lease: TEST_CLAIM_LEASE,
                configuration: crate::broker::registries::StartedConfiguration::NoProfile,
            },
            prefetch_buffer: 0,
            retention_classes: vec![
                wf_class_decl,
                RetentionClassDeclaration {
                    family: RetentionFamily::Task,
                    kind: RetentionKind::Period { days: 14 },
                },
            ],
            error_codes: vec![
                "CANCELLED_BY_WORKFLOW_ENDING".to_owned(),
                "TASK_CANCELLED".to_owned(),
            ],
            queues: vec![QueueDeclaration {
                name: "wf_q".to_owned(),
                priority: 20,
                permit_limit: Some(10),
                stripe_count: Some(2),
            }],
            run_limits: Vec::new(),
            tasks: vec![TaskDeclaration {
                name: "wf_step_task".to_owned(),
                placement: TaskPlacement::Queued {
                    queue_name: "wf_q".to_owned(),
                    execution_mode: ExecutionMode::Isolated,
                    run_limit: None,
                    retention: Some(RetentionKind::Period { days: 14 }),
                },
                options: TaskOptionsSpec::new(opts_digest, opts),
                published_value_names: Vec::new(),
            }],
            workflows: vec![WorkflowDeclaration {
                name: "demo_wf".to_owned(),
                form: WorkflowForm::DurableFunction,
                signals: Vec::new(),
                published_value_names: Vec::new(),
            }],
            workflow_versions: vec![WorkflowVersionDeclaration {
                workflow_name: "demo_wf".to_owned(),
                body: WorkflowVersionBody::DurableFunction {
                    segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                    observed_definitions: Vec::new(),
                    sent_definitions: Vec::new(),
                },
                version: 1,
                wake_up_queue: "wf_q".to_owned(),
                wake_up_priority: 50,
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                run_deadline:
                    perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                run_hooks: Vec::new(),
                step_definitions: vec![WaitTarget::Task("wf_step_task".to_owned())],
                signals: vec![],
                retention: Some(RetentionKind::Period { days: 14 }),
            }],
            code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(8 * 1024 * 1024),
                cluster_cap: None,
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 1,
                batches_at_once: 4,
                lock_entries_for_other_apps:
                    perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
                suspected_tasks:
                    perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
            },
        },
    )
    .await
    .expect("register workflow fixture");

    let _ = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .unwrap();

    let wf_class = ids.retention_classes[&wf_class_decl];
    let qid = ids.queues["wf_q"];
    let route_id = route_id_for(&client, qid, 1).await;
    let task_name_id = ids.task_names["wf_step_task"];
    let options_id: i32 = client
        .query_one(
            "SELECT options_id FROM perennial.perennial_task_names WHERE task_name_id = $1",
            &[&task_name_id],
        )
        .await
        .unwrap()
        .get(0);
    let wf_version_id: i32 = client
        .query_one(
            "SELECT workflow_version_id FROM perennial.perennial_workflow_versions LIMIT 1",
            &[],
        )
        .await
        .unwrap()
        .get(0);

    // Seed 4 workflow runs: active (1), paused (2), quarantined (3), ending (4).
    let wf_active = mint_task_id().unwrap();
    let wf_paused = mint_task_id().unwrap();
    let wf_quarantined = mint_task_id().unwrap();
    let wf_ending = mint_task_id().unwrap();
    let old_ts = chrono::DateTime::parse_from_rfc3339("2020-03-01T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let wf_missing_leaf = mint_id_at(old_ts, b"missing-wf-leaf");

    async fn seed_wf_run(
        core: &CorePool,
        client: &tokio_postgres::Client,
        wf_id: Uuid,
        wf_version_id: i32,
        wf_class: i16,
        state: i16,
    ) {
        let _covered =
            crate::test_support::partitions::covered_workflow_range(core, wf_class, Utc::now())
                .await;
        let pause_reason: Option<i16> = if state == 2 { Some(1) } else { None };
        let pause_seq: Option<i64> = if state == 2 { Some(1) } else { None };
        let q_reason: Option<i16> = if state == 3 { Some(1) } else { None };
        let q_detail: Option<Vec<u8>> = if state == 3 { Some(vec![1]) } else { None };
        let q_seq: Option<i64> = if state == 3 { Some(2) } else { None };
        let q_at: Option<chrono::DateTime<Utc>> = if state == 3 { Some(Utc::now()) } else { None };
        let intended_end: Option<i16> = if state == 4 { Some(9) } else { None };
        let ending_policy: Option<i16> = if state == 4 { Some(2) } else { None };
        let is_ending = state == 4;

        client
            .execute(
                "INSERT INTO perennial.perennial_workflow_runs ( \
                     id, root_workflow_run_id, request_digest, started_at, due_at, \
                     ending_started_at, pause_event_seq, quarantine_event_seq, quarantined_at, \
                     workflow_version_id, open_steps, failed_steps, next_ended_rank, \
                     segment, segment_first_seq, state, pause_reason, quarantine_reason, \
                     intended_end, form, depth, wake_up_state, wake_up_crash_count, \
                     wake_up_suspect_count, wake_up_placement, origin, ending_task_policy, \
                     ending_cause, retention_class_id, input, quarantine_detail, \
                     state_change_seq, run_trace_id, run_span_id \
                 ) VALUES ( \
                     $1, $1, $1, perennial.perennial_now(), perennial.perennial_now(), \
                     CASE WHEN $12 THEN perennial.perennial_now() ELSE NULL END, \
                     $6, $8, $9, \
                     $2, 1, 0, 1, \
                     1, 0, $4, $5, $7, \
                     $10, 2, 0, 1, 0, \
                     0, 1, 1, $11, \
                     CASE WHEN $12 THEN 10 ELSE NULL END, \
                     $3, E'\\\\x7b7d'::bytea, $13, 1, \
                     perennial.perennial_mint_trace_id(), perennial.perennial_mint_span_id() \
                 )",
                &[
                    &wf_id,
                    &wf_version_id,
                    &wf_class,
                    &state,
                    &pause_reason,
                    &pause_seq,
                    &q_reason,
                    &q_seq,
                    &q_at,
                    &intended_end,
                    &ending_policy,
                    &is_ending,
                    &q_detail,
                ],
            )
            .await
            .expect("seed workflow run");
    }

    seed_wf_run(&core, &client, wf_active, wf_version_id, wf_class, 1).await;
    seed_wf_run(&core, &client, wf_paused, wf_version_id, wf_class, 2).await;
    seed_wf_run(&core, &client, wf_quarantined, wf_version_id, wf_class, 3).await;
    seed_wf_run(&core, &client, wf_ending, wf_version_id, wf_class, 4).await;

    // Seed 5 origin=4 task runs with the core id generator and enqueue them
    // into perennial_attempt_queue.
    async fn seed_step_task(
        core: &CorePool,
        client: &tokio_postgres::Client,
        wf_id: Uuid,
        wf_class: i16,
        route_id: i32,
        task_name_id: i32,
        options_id: i32,
        step_seq: i32,
    ) -> Uuid {
        client
            .execute(
                "INSERT INTO perennial.perennial_route_priorities (route_id, priority) VALUES ($1, 50) \
                 ON CONFLICT DO NOTHING",
                &[&route_id],
            )
            .await
            .unwrap();
        // The step task runs take the workflow class: its range covers the task fact tables too.
        let _covered =
            crate::test_support::partitions::covered_workflow_range(core, wf_class, Utc::now())
                .await;
        let task_id = mint_task_id().expect("mint a step task run id");
        client
            .execute(
                "INSERT INTO perennial.perennial_task_runs ( \
                     id, workflow_run_id, request_digest, sent_at, due_at, \
                     task_name_id, route_id, options_id, step_seq, priority, \
                     max_attempts, retention_class_id, origin, invocation, input \
                 ) VALUES ( \
                     $7, $1, NULL, perennial.perennial_now(), perennial.perennial_now(), \
                     $2, $3, $4, $5, 50, \
                     1, $6, 4, 1, E'\\\\x7b7d'::bytea \
                 )",
                &[
                    &wf_id,
                    &task_name_id,
                    &route_id,
                    &options_id,
                    &step_seq,
                    &wf_class,
                    &task_id,
                ],
            )
            .await
            .expect("insert step task run");
        client
            .execute(
                "INSERT INTO perennial.perennial_attempt_queue ( \
                     task_run_id, workflow_run_id, due_at, route_id, task_name_id, \
                     priority, state, attempt, claims, origin, suspect_count, retention_class_id, \
                     step_seq \
                 ) VALUES ( \
                     $1, $2, perennial.perennial_now(), $3, $4, \
                     50, 1, 1, 0, 4, 0, $5, \
                     1 \
                 )",
                &[&task_id, &wf_id, &route_id, &task_name_id, &wf_class],
            )
            .await
            .expect("insert step attempt queue");
        task_id
    }

    let s_active = seed_step_task(
        &core,
        &client,
        wf_active,
        wf_class,
        route_id,
        task_name_id,
        options_id,
        1,
    )
    .await;
    let s_paused = seed_step_task(
        &core,
        &client,
        wf_paused,
        wf_class,
        route_id,
        task_name_id,
        options_id,
        2,
    )
    .await;
    let s_quar = seed_step_task(
        &core,
        &client,
        wf_quarantined,
        wf_class,
        route_id,
        task_name_id,
        options_id,
        3,
    )
    .await;
    let s_ending = seed_step_task(
        &core,
        &client,
        wf_ending,
        wf_class,
        route_id,
        task_name_id,
        options_id,
        4,
    )
    .await;
    let s_missing = seed_step_task(
        &core,
        &client,
        wf_missing_leaf,
        wf_class,
        route_id,
        task_name_id,
        options_id,
        5,
    )
    .await;

    let claimed = claim_attempts(
        &core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&core, ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id: qid,
                queue_priority: 20,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(10),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim 5 workflow steps");
    assert_eq!(claimed.claimed.len(), 5);

    let begin_items: Vec<BeginAttemptItem> = claimed
        .claimed
        .iter()
        .filter(|c| c.task_run_id != s_missing)
        .map(|c| BeginAttemptItem::from_claimed(c, None))
        .collect();

    let res = begin_attempt_batch(
        &core,
        StatementLog::Off,
        ids.worker_id,
        &begin_items,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("Group B batch begin");

    assert!(matches!(
        res.outcomes[&s_active],
        BeginAttemptOutcome::Begun { .. }
    ));
    assert_eq!(res.outcomes[&s_paused], BeginAttemptOutcome::RunPaused);
    assert_eq!(res.outcomes[&s_quar], BeginAttemptOutcome::RunQuarantined);
    assert!(matches!(
        res.outcomes[&s_ending],
        BeginAttemptOutcome::RunEnding { .. }
    ));
    let end = client
        .query_one(
            "SELECT e.ended_by, c.code FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1",
            &[&s_ending],
        )
        .await
        .expect("the end of the step of the ending run");
    assert_eq!(
        (end.get::<_, i16>(0), end.get::<_, String>(1)),
        (
            perennial_core_model::catalog::AttemptEndedBy::WorkflowRunEnding.to_db_code(),
            "CANCELLED_BY_WORKFLOW_ENDING".to_owned()
        )
    );

    // A step attempt whose owning workflow run has no leaf is a defect of the
    // stored data (a claimed step keeps the range of its owner open): the
    // begin fails loud with the leaf and the attempt, and begins nothing.
    let missing_item: Vec<BeginAttemptItem> = claimed
        .claimed
        .iter()
        .filter(|c| c.task_run_id == s_missing)
        .map(|c| BeginAttemptItem::from_claimed(c, None))
        .collect();
    let refused = begin_attempt_batch(
        &core,
        StatementLog::Off,
        ids.worker_id,
        &missing_item,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect_err("a missing owner leaf is a defect");
    match refused {
        BrokerError::ReadContract(breach) => {
            let text = breach.to_string();
            assert!(text.contains(&s_missing.to_string()), "{text}");
            assert!(text.contains("does not exist"), "{text}");
        }
        other => panic!("expected a contract defect, got {other:?}"),
    }

    // The root run of a claimed step has a row while the step is open. A stored tree
    // that lacks it is a defect of the data: the read names the root.
    let gone_root = mint_task_id().unwrap();
    client
        .execute(
            "UPDATE perennial.perennial_workflow_runs \
             SET root_workflow_run_id = $2, parent_workflow_run_id = $2, parent_step_seq = 1, \
                 origin = 3, depth = 1 \
             WHERE id = $1",
            &[&wf_active, &gone_root],
        )
        .await
        .expect("make the owner a child of a run with no row");
    let step_of_a_child = TaskRunInputKey {
        task_run_id: s_active,
        retention_class_id: wf_class,
        attempt: 1,
        workflow_run_id: Some(wf_active),
    };
    let refused = read_task_run_inputs(&core, StatementLog::Off, &[step_of_a_child])
        .await
        .expect_err("a root with no row is a defect");
    match refused {
        BrokerError::ReadContract(breach) => {
            assert!(
                breach.to_string().contains(&gone_root.to_string()),
                "{breach}"
            );
        }
        other => panic!("expected a contract defect, got {other:?}"),
    }

    // Verify paused & quarantined parked in state = 4 with permits returned.
    for parked_id in [s_paused, s_quar] {
        let row = client
            .query_one(
                "SELECT state, queue_stripe, worker_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
                &[&parked_id],
            )
            .await
            .unwrap();
        assert_eq!(row.get::<_, i16>(0), 4);
        assert!(row.get::<_, Option<i16>>(1).is_none());
        assert!(row.get::<_, Option<i32>>(2).is_none());
    }

    // Verify permits returned for paused + quarantined + ending (3 returned; 2 still held: active + missing).
    let total_free: i64 = client
        .query_one(
            "SELECT sum(free)::bigint FROM perennial.perennial_queue_permit_stripes",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        total_free, 8,
        "10 permits - 2 held (s_active, s_missing) = 8 free"
    );
}

#[tokio::test]
async fn renew_attempt_leases_and_poll_attempt_stop_states() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let default_qid = fx.ids.queues["default"];
    let default_route = route_id_for(&client, default_qid, 1).await;

    let t1 = send_plain(&fx, "plain_task", br#"{"n":1}"#).await;
    let t2 = send_plain(&fx, "plain_task", br#"{"n":2}"#).await;
    let t3 = send_plain(&fx, "plain_task", br#"{"n":3}"#).await;

    let claim = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id: default_route,
                queue_id: default_qid,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(3),
            lease: Duration::from_secs(30),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .unwrap();
    let by_id: HashMap<Uuid, ClaimedAttempt> = claim
        .claimed
        .into_iter()
        .map(|c| (c.task_run_id, c))
        .collect();

    // Begin t1 and t2; leave t3 in state = 2 (claimed not begun).
    let _ = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[
            BeginAttemptItem::from_claimed(&by_id[&t1], None),
            BeginAttemptItem::from_claimed(&by_id[&t2], None),
        ],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .unwrap();

    // Renew leases on all 3: only t3 (state = 2) should be renewed.
    let renewed = renew_attempt_leases(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[
            (t1, by_id[&t1].claim_generation),
            (t2, by_id[&t2].claim_generation),
            (t3, by_id[&t3].claim_generation),
        ],
        Duration::from_secs(120),
    )
    .await
    .expect("renew leases");
    assert_eq!(renewed, 1);

    // Move t2 to state = 5 (stop requested).
    client
        .execute(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 5, stop_cause = 3, stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
             WHERE task_run_id = $1",
            &[&t2],
        )
        .await
        .unwrap();

    let missing_id = mint_task_id().unwrap();
    let polled = poll_attempt_stop_states(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[
            (t1, by_id[&t1].claim_generation),
            (t2, by_id[&t2].claim_generation),
            (t3, by_id[&t3].claim_generation),
            (missing_id, 42),
        ],
    )
    .await
    .expect("poll stop states");

    assert_eq!(
        polled[&(t1, by_id[&t1].claim_generation)],
        AttemptStopState::Running
    );
    assert!(matches!(
        polled[&(t2, by_id[&t2].claim_generation)],
        AttemptStopState::StopRequested(StopRequestFacts {
            stop_cause: AttemptStopCause::TaskRunCancel,
            ..
        })
    ));
    assert_eq!(
        polled[&(t3, by_id[&t3].claim_generation)],
        AttemptStopState::ClaimedNotBegun
    );
    assert_eq!(polled[&(missing_id, 42)], AttemptStopState::ClaimLost);
}

/// The replaced attempts of `attempt` of the task run 1, whose stored rows are
/// whole.
fn replaced(
    attempt: i16,
    (attempts, seat_ends): (Option<Vec<i16>>, Option<Vec<i16>>),
) -> ReplacedAttempt {
    ReplacedAttempt::of_probe(Uuid::from_u128(1), attempt, attempts, seat_ends)
        .expect("whole superseded rows")
}

/// The probe rows of the attempts `attempt - 1` down, newest first, with
/// the seat ends `codes`.
fn rows_before(attempt: i16, codes: &[i16]) -> (Option<Vec<i16>>, Option<Vec<i16>>) {
    let attempts = (1..=codes.len())
        .map(|back| attempt - i16::try_from(back).expect("a small count"))
        .collect();
    (Some(attempts), Some(codes.to_vec()))
}

#[test]
fn a_replaced_attempt_is_the_first_seat_end_before_it_that_is_not_a_worker_loss() {
    assert_eq!(replaced(1, (None, None)), ReplacedAttempt::FirstAttempt);
    let reused = replaced(2, rows_before(2, &[16]));
    assert_eq!(
        reused,
        ReplacedAttempt::Ended {
            seat_end: SeatEndCode::LostInReusedChildProcess
        }
    );
    assert!(reused.needs_fresh_process_confirmation());
    let behind_losses = replaced(4, rows_before(4, &[10, 10, 16]));
    assert_eq!(behind_losses, reused, "the walk passes the worker losses");
    assert_eq!(
        replaced(4, rows_before(4, &[10, 8, 16])),
        ReplacedAttempt::Ended {
            seat_end: SeatEndCode::CrashedAloneInFreshChildProcess
        },
        "a crash in the fresh child settled the confirmation"
    );
    assert!(!replaced(3, rows_before(3, &[19, 19])).needs_fresh_process_confirmation());
    assert!(!ReplacedAttempt::FirstAttempt.needs_fresh_process_confirmation());
}

#[test]
fn worker_losses_back_to_the_first_attempt_give_no_verdict_and_past_the_bound_fail_closed() {
    let depth = usize::try_from(FRESH_RULE_PROBE_DEPTH).expect("a small bound");
    let losses = vec![10; depth];
    let (last_in_reach, past) = (FRESH_RULE_PROBE_DEPTH + 1, FRESH_RULE_PROBE_DEPTH + 2);
    let to_the_first = replaced(last_in_reach, rows_before(last_in_reach, &losses));
    assert_eq!(to_the_first, ReplacedAttempt::OnlyWorkerLosses);
    assert!(!to_the_first.needs_fresh_process_confirmation());
    let past_the_bound = replaced(past, rows_before(past, &losses));
    assert_eq!(past_the_bound, ReplacedAttempt::ProbeBoundReached);
    assert!(past_the_bound.needs_fresh_process_confirmation());
}

/// Superseded rows that do not fit the claimed attempt, or that hold a seat end
/// that no build wrote, are refused with the attempt and what is wrong.
#[test]
fn broken_superseded_rows_are_refused_with_their_attempt() {
    let run = Uuid::from_u128(1);
    for (attempt, (attempts, seat_ends), refusal) in [
        (
            2,
            (None, None),
            format!(
                "attempt 2 of task run {run} breaks its contract: it reads superseded attempt \
                 rows of attempts [], not [1]"
            ),
        ),
        (
            4,
            (Some(vec![3, 1]), Some(vec![10, 16])),
            format!(
                "attempt 4 of task run {run} breaks its contract: it reads superseded attempt \
                 rows of attempts [3, 1], not [3, 2, 1]"
            ),
        ),
        (
            2,
            rows_before(2, &[99]),
            format!(
                "superseded attempt 1 of task run {run} has the seat end 99, outside its CHECK"
            ),
        ),
        (
            1,
            (Some(vec![1]), Some(vec![16])),
            format!(
                "attempt 1 of task run {run} breaks its contract: it is the first and reads the \
                 superseded attempt rows [(1, 16)]"
            ),
        ),
    ] {
        let refused = ReplacedAttempt::of_probe(run, attempt, attempts, seat_ends)
            .expect_err("broken superseded rows");
        assert_eq!(refused.to_string(), refusal);
    }
}

/// A registration of one queue with the given name and one task that runs
/// on it.
fn one_queue_request(queue_name: &str, class: RetentionClassDeclaration) -> RegistrationRequest {
    let opts = b"{}".to_vec();
    let opts_digest = digest_plain_bytes(b"perennial.task_options", &[&opts]);
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 7101,
            hostname: "long-queue-host".to_owned(),
            process_name: "long-queue-worker".to_owned(),
            capabilities: vec![1, 2, 3],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration: crate::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![class],
        error_codes: vec!["DEADLINE_PASSED_BEFORE_ATTEMPT".to_owned()],
        queues: vec![QueueDeclaration {
            name: queue_name.to_owned(),
            priority: 10,
            permit_limit: None,
            stripe_count: None,
        }],
        run_limits: Vec::new(),
        tasks: vec![TaskDeclaration {
            name: "long_queue_task".to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: queue_name.to_owned(),
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                retention: Some(class.kind),
            },
            options: TaskOptionsSpec::new(opts_digest, opts),
            published_value_names: Vec::new(),
        }],
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    8 * 1024 * 1024,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 1,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

/// A queue of 255 bytes, the bound of every registered name, registers, takes
/// a send and gives its task to a claim. A name of 256 bytes is refused by
/// the registration and by the send.
#[tokio::test]
async fn a_queue_name_of_255_bytes_registers_sends_and_claims_and_256_bytes_is_refused() {
    let longest = "q".repeat(perennial_core_model::core::defaults::QUEUE_NAME_MAX_BYTES);
    assert_eq!(longest.len(), 255);
    let class = RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    };

    let test_pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(test_pool.url(), 6);
    let mut client = crate::test_support::connect(test_pool.url()).await;

    let too_long = "q".repeat(256);
    match register_worker(&mut client, &one_queue_request(&too_long, class)).await {
        Err(crate::broker::registries::RegistrationError::InvalidDeclaration(text)) => {
            assert!(text.contains("byte length 256"), "{text}");
        }
        other => panic!("a 256-byte queue name must be refused: {other:?}"),
    }

    let ids = register_worker(&mut client, &one_queue_request(&longest, class))
        .await
        .expect("a 255-byte queue name registers");
    let _ = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("ensure partition coverage");

    let mut item = TaskSendItem::new(
        "long_queue_task",
        ids.retention_classes[&class],
        b"{}".to_vec(),
    );
    let refused = prepare_task_send(
        &TaskSendItem {
            queue_override: Some(too_long),
            ..item.clone()
        },
        &PrepareSendConfig::default(),
    );
    assert!(matches!(
        refused,
        Err(crate::history::enqueue::SendValidationError::InvalidQueueName { .. })
    ));

    item.queue_override = Some(longest.clone());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let sent = send_task(
        &core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send on the 255-byte queue");
    let task_run_id = match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let queue_id = ids.queues[longest.as_str()];
    let route_id = route_id_for(&client, queue_id, 1).await;
    let claimed = claim_attempts(
        &core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&core, ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority: 10,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim on the 255-byte queue");
    assert_eq!(claimed.claimed.len(), 1);
    assert_eq!(claimed.claimed[0].task_run_id, task_run_id);
}

/// The default queue's isolated route as a claim input.
async fn default_isolated_route(
    fx: &TaskSendFixture,
    client: &tokio_postgres::Client,
) -> ClaimRouteInput {
    let queue_id = fx.ids.queues["default"];
    ClaimRouteInput {
        route_id: route_id_for(client, queue_id, 1).await,
        queue_id,
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    }
}

async fn claim_request(
    fx: &TaskSendFixture,
    route: ClaimRouteInput,
    limit: usize,
) -> ClaimAttemptsRequest {
    ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes: vec![route],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::try_from(limit)
            .expect("positive claim limit"),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    }
}

#[tokio::test]
async fn a_claimed_row_of_a_class_outside_the_check_is_refused_and_stays_waiting() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let route = default_isolated_route(&fx, &client).await;
    let task = send_plain(&fx, "plain_task", br#"{"n":1}"#).await;
    crate::test_support::broken_rows::lift_checks(
        &client,
        "perennial_claim_routes",
        &["perennial_claim_routes_mode_known"],
    )
    .await;
    client
        .batch_execute(
            "UPDATE perennial.perennial_claim_routes SET execution_mode = 9 WHERE route_id = (SELECT route_id \
             FROM perennial.perennial_attempt_queue LIMIT 1)",
        )
        .await
        .expect("store a class outside the check");

    let refused = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &claim_request(&fx, route, 1).await,
    )
    .await
    .expect_err("a class outside the enum breaks the row contract");

    match refused {
        BrokerError::RowDecode(RowDecodeError::Shape { reason, .. }) => {
            assert!(reason.contains(&task.to_string()), "{reason}");
            assert!(reason.contains("unknown execution_mode code 9"), "{reason}");
        }
        other => panic!("expected a row contract refusal, got {other:?}"),
    }
    let state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task],
        )
        .await
        .expect("the entry")
        .get(0);
    assert_eq!(state, 1, "the refused pass claims nothing");
}

#[test]
fn a_claim_limit_past_the_integer_range_is_refused_by_the_bounded_type() {
    use perennial_core_model::core::config::bounded::ClaimLimit;
    for limit in [0_usize, i32::MAX as usize + 1, usize::MAX] {
        assert!(
            ClaimLimit::try_from(limit).is_err(),
            "limit {limit} must be refused at the config boundary"
        );
    }
    assert_eq!(ClaimLimit::try_from(1_usize).expect("1").as_i32(), 1);
    assert_eq!(
        ClaimLimit::try_from(i32::MAX as usize)
            .expect("i32::MAX")
            .as_i32(),
        i32::MAX
    );
}

#[tokio::test]
async fn the_claim_returns_the_attempt_and_claim_counts_of_its_rows() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let route = default_isolated_route(&fx, &client).await;
    let task = send_plain(&fx, "plain_task", br#"{"n":1}"#).await;

    let first = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &claim_request(&fx, route, 1).await,
    )
    .await
    .expect("first claim");
    assert_eq!(first.claimed.len(), 1);
    assert_eq!((first.claimed[0].attempt, first.claimed[0].claims), (1, 1));

    let released = release_attempt(
        &fx.core,
        StatementLog::Off,
        task,
        fx.ids.worker_id,
        first.claimed[0].claim_generation,
        None,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("release");
    assert_eq!(released, ReleaseAttemptOutcome::Released);

    let second = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &claim_request(&fx, route, 1).await,
    )
    .await
    .expect("claim after the release");
    assert_eq!(second.claimed.len(), 1);
    assert_eq!(
        (second.claimed[0].attempt, second.claimed[0].claims),
        (1, 2)
    );
}

/// A claim on a shared route that is released to the `ISOLATED` route of its
/// queue is claimed there next, with its attempt number and its priority, which
/// no other entry of that route has. The older claim moves nothing: neither while
/// the new one holds the entry, nor for a run with no entry.
#[tokio::test]
async fn a_claim_released_to_the_isolated_route_is_claimed_there_and_an_older_claim_moves_nothing()
{
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let isolated = default_isolated_route(&fx, &client).await;
    let shared = ClaimRouteInput {
        route_id: route_id_for(&client, isolated.queue_id, 2).await,
        execution_mode: ExecutionMode::SharedAsync,
        ..isolated
    };
    let mut item = TaskSendItem::new("shared_task", fx.period_14d_class, b"{}".to_vec());
    item.priority = 7;
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare send");
    let _sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send succeeds");
    let on_shared = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &claim_request(&fx, shared, 1).await,
    )
    .await
    .expect("claim on the shared route");
    let task = on_shared.claimed[0].task_run_id;
    let older = on_shared.claimed[0].claim_generation;
    let release_of = |run: Uuid| {
        release_attempt_to_isolated_route(
            &fx.core,
            StatementLog::Off,
            run,
            fx.ids.worker_id,
            older,
            NoticeDrain::LeaveInOutbox,
        )
    };

    let released = release_of(task).await.expect("release");

    assert_eq!(released, ReleaseAttemptOutcome::Released);
    let on_isolated = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &claim_request(&fx, isolated, 1).await,
    )
    .await
    .expect("claim on the isolated route");
    let claimed: Vec<_> = on_isolated
        .claimed
        .iter()
        .map(|entry| {
            (
                entry.task_run_id,
                entry.attempt,
                entry.claims,
                entry.priority,
            )
        })
        .collect();
    assert_eq!(claimed, vec![(task, 1, 2, 7)]);
    assert_eq!(
        release_of(task)
            .await
            .expect("the release of the older claim"),
        ReleaseAttemptOutcome::LostClaim
    );
    assert_eq!(
        release_of(mint_task_id().unwrap())
            .await
            .expect("the release of no entry"),
        ReleaseAttemptOutcome::TaskAbsent
    );
}

#[tokio::test]
async fn a_release_outcome_outside_the_contract_fails_closed_with_its_statement() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "CREATE OR REPLACE FUNCTION perennial.perennial_release_attempt( \
                 p_task_run_id uuid, p_worker_id integer, p_generation bigint, p_delay interval DEFAULT NULL \
             ) RETURNS text LANGUAGE sql AS $$ SELECT 'KEPT'::text $$",
        )
        .await
        .expect("replace the release function");

    let refused = release_attempt(
        &fx.core,
        StatementLog::Off,
        mint_task_id().unwrap(),
        fx.ids.worker_id,
        1,
        None,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect_err("an outcome outside the four breaks the contract");

    match refused {
        BrokerError::RowDecode(RowDecodeError::Shape { statement, reason }) => {
            assert_eq!(statement, "claims_release_attempt");
            assert!(reason.contains("KEPT"), "{reason}");
        }
        other => panic!("expected a row contract refusal, got {other:?}"),
    }
}

/// The statements that the claim passes of a test ran, by name, in order.
fn statements_of(capture: &crate::test_support::LogCapture) -> Vec<String> {
    capture
        .events()
        .iter()
        .filter(|event| event.target == "perennial.sql")
        .filter_map(|event| event.field("statement").map(str::to_owned))
        .collect()
}

/// A claim pass on a queue with no cap runs the same statements whatever the
/// number of rows it claims: one row or three, the round trips of a pass do
/// not grow with its rows. A pass that finds nothing due runs the same
/// statements as one that claims. (A queue with a permit cap also reads the
/// stripes that its earlier passes used, so its statements follow the
/// permits left and not the rows.)
#[tokio::test]
async fn a_claim_pass_runs_the_same_statements_whatever_the_rows_it_claims() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let route = default_isolated_route(&fx, &client).await;
    let capture = crate::test_support::LogCapture::new();
    let _installed = capture.set_default();

    let pass_of = |rows_due: usize| {
        let fx = &fx;
        let capture = &capture;
        async move {
            for _ in 0..rows_due {
                send_plain(fx, "plain_task", b"{}").await;
            }
            let before = statements_of(capture).len();
            let pass = claim_attempts(
                &fx.core,
                StatementLog::Info,
                &claim_request(fx, route, 4).await,
            )
            .await
            .expect("claim pass");
            assert_eq!(pass.claimed.len(), rows_due);
            statements_of(capture)[before..].to_vec()
        }
    };
    let nothing_due = pass_of(0).await;
    let one_row = pass_of(1).await;
    let three_rows = pass_of(3).await;

    assert_eq!(
        one_row, three_rows,
        "the statements do not grow with the rows"
    );
    assert_eq!(
        nothing_due, one_row,
        "a pass that finds nothing runs the statements of one that claims"
    );
}

/// Marks the worker of the fixture dead, as the reaper does.
async fn mark_worker_dead(client: &tokio_postgres::Client, worker_id: i32) {
    client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("mark the worker dead");
}

/// A dead worker claims nothing and the pass says so, on a queue with no
/// permit pool and on a queue with one (the statement that finds the pool and
/// the statement that takes under its stripes both lock the worker row).
#[tokio::test]
async fn a_dead_worker_claims_nothing_and_the_pass_says_the_worker_is_not_live() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let plain_route = default_isolated_route(&fx, &client).await;
    let capped_queue = fx.ids.queues["capped"];
    let capped_route = ClaimRouteInput {
        route_id: route_id_for(&client, capped_queue, 1).await,
        queue_id: capped_queue,
        queue_priority: 30,
        execution_mode: ExecutionMode::Isolated,
    };
    let plain = send_plain(&fx, "plain_task", b"{}").await;
    let capped = send_plain(&fx, "capped_task", b"{}").await;
    mark_worker_dead(&client, fx.ids.worker_id).await;

    for route in [plain_route, capped_route] {
        let pass = claim_attempts(
            &fx.core,
            StatementLog::Off,
            &claim_request(&fx, route, 4).await,
        )
        .await
        .expect("claim pass of a dead worker");
        assert!(!pass.worker_live, "queue {}", route.queue_id);
        assert!(pass.claimed.is_empty());
        assert!(!pass.cluster_permits_exhausted);
    }
    let states: Vec<i16> = client
        .query(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = ANY($1)",
            &[&vec![plain, capped]],
        )
        .await
        .expect("entries")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(states, vec![1, 1], "no entry was claimed");
}

/// A stopped worker claims nothing, on a queue with no permit pool and on a
/// queue with one: both claim statements lock the worker row and read
/// `stopped_at`.
#[tokio::test]
async fn a_stopped_worker_claims_nothing_and_the_pass_says_the_worker_is_not_live() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let plain_route = default_isolated_route(&fx, &client).await;
    let capped_queue = fx.ids.queues["capped"];
    let capped_route = ClaimRouteInput {
        route_id: route_id_for(&client, capped_queue, 1).await,
        queue_id: capped_queue,
        queue_priority: 30,
        execution_mode: ExecutionMode::Isolated,
    };
    let plain = send_plain(&fx, "plain_task", b"{}").await;
    let capped = send_plain(&fx, "capped_task", b"{}").await;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET stopped_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&fx.ids.worker_id],
        )
        .await
        .expect("stop the worker");

    for route in [plain_route, capped_route] {
        let pass = claim_attempts(
            &fx.core,
            StatementLog::Off,
            &claim_request(&fx, route, 4).await,
        )
        .await
        .expect("claim pass of a stopped worker");
        assert!(!pass.worker_live, "queue {}", route.queue_id);
        assert!(pass.claimed.is_empty());
    }
    let states: Vec<i16> = client
        .query(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = ANY($1)",
            &[&vec![plain, capped]],
        )
        .await
        .expect("entries")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(states, vec![1, 1], "no entry was claimed");
}

/// A dead worker is reported as dead before an exhausted cluster: the pass
/// that finds no free permit still reads the worker row.
#[tokio::test]
async fn a_dead_worker_is_reported_before_an_exhausted_cluster() {
    let fx = setup_cap_fixture(Some(1)).await;
    let unlimited_queue = fx.ids.queues["unlimited_q"];
    let route = ClaimRouteInput {
        route_id: route_id_for(&fx.client, unlimited_queue, 1).await,
        queue_id: unlimited_queue,
        queue_priority: 20,
        execution_mode: ExecutionMode::Isolated,
    };
    let request = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes: vec![route],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(4),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    for payload in [b"{}", b"{}"] {
        send_cap_task(&fx, "unlim_task", payload).await;
    }
    let first = claim_attempts(&fx.core, StatementLog::Off, &request)
        .await
        .expect("first claim");
    assert_eq!(first.claimed.len(), 1, "the cluster holds one permit");
    let exhausted = claim_attempts(&fx.core, StatementLog::Off, &request)
        .await
        .expect("second claim");
    assert!(exhausted.worker_live && exhausted.cluster_permits_exhausted);
    mark_worker_dead(&fx.client, fx.ids.worker_id).await;
    let dead = claim_attempts(&fx.core, StatementLog::Off, &request)
        .await
        .expect("claim of a dead worker");
    assert!(!dead.worker_live);
    assert!(!dead.cluster_permits_exhausted);
}

async fn send_cap_task(fx: &CustomCapFixture, task_name: &str, payload: &[u8]) -> Uuid {
    let item = TaskSendItem::new(task_name, fx.task_class, payload.to_vec());
    let prep = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare send");
    match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep,
        SendMode::Fresh,
    )
    .await
    .expect("send")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

async fn seed_claimed_plain_task(fx: &TaskSendFixture) -> (Uuid, i64) {
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare send");
    let task_run_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let claim_generation: i64 = crate::test_support::sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 2, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .expect("seed claimed row");
    (task_run_id, claim_generation)
}

async fn short_bound_pool(url: &str, bound: Duration) -> perennial_core_db::db::CorePool {
    let env = perennial_core_db::db::ConnectionEnvironment::isolated();
    let settings = perennial_core_db::db::parse_connection_url(url, &env).expect("url");
    let connect = perennial_core_db::db::ConnectPlan::load(
        &settings,
        &env,
        &perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS,
        perennial_core_db::db::ConnectPurpose::Writes,
    )
    .expect("connect plan");
    let pool = perennial_core_db::db::CorePool::on_checkout_runtime(
        perennial_core_db::db::PoolPlan {
            role: perennial_core_db::db::PoolRole::WorkerProfile,
            sizing: perennial_core_db::db::PoolSizing::new(
                2,
                perennial_core_db::db::Reserve::NoReserve,
            )
            .expect("sizing"),
            checkout_wait: bound,
            idle_ping: perennial_core_db::db::IdlePing::Off,
            max_age: perennial_core_db::db::ConnectionAge::Unlimited,
            idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
            protocol: perennial_core_db::db::StatementProtocol::PreparedPerConnection,
        },
        std::sync::Arc::new(connect),
    );
    // Warm up one connection so the bound measures the lock wait, not connection setup.
    let _ = pool
        .query(
            perennial_core_db::db::CheckoutClass::Batch,
            &perennial_core_db::db::TypedStatement::new("begin_lock_warmup", "SELECT 1", &[])
                .bind()
                .finish(),
            pool.worker_parent_work_deadline(),
        )
        .await
        .expect("warmup");
    pool
}

/// A begin that waits for a row lock has no answer at its bound. No cancel ends it: when the
/// lock is free, it begins the attempt. The same begin sent again says so, and then the body
/// runs: the worker sends it for each begin with no answer.
#[tokio::test]
async fn a_begin_that_waits_on_a_row_lock_past_its_bound_is_answered_by_the_same_begin() {
    let fx = TaskSendFixture::new().await;
    let (task_run_id, claim_generation) = seed_claimed_plain_task(&fx).await;
    let short_pool = short_bound_pool(fx.pool.url(), Duration::from_millis(300)).await;

    let mut lock_holder = crate::test_support::connect(fx.pool.url()).await;
    let tx = lock_holder.transaction().await.expect("begin lock tx");
    let locked: i64 = tx
        .query_one(
            "SELECT 1::bigint FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
            &[&task_run_id],
        )
        .await
        .expect("lock row")
        .get(0);
    assert_eq!(locked, 1);

    let begin_item = BeginAttemptItem {
        task_run_id,
        claim_generation,
        retention_class_id: fx.period_14d_class,
        origin: 1,
        attempt: 1,
        deadline: None,
        deadline_scope: None,
        workflow_run_id: None,
        run_limit_id: None,
        limit_key_digest: None,
    };
    let began = std::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        begin_attempt_batch(
            &short_pool,
            StatementLog::Off,
            fx.ids.worker_id,
            std::slice::from_ref(&begin_item),
            NoticeDrain::LeaveInOutbox,
        ),
    )
    .await
    .expect("begin ends at its bound while the row lock is held");
    let elapsed = began.elapsed();
    tx.rollback().await.expect("release row lock");

    assert!(
        matches!(
            result,
            Err(crate::broker::error::BrokerError::Statement(
                StatementFailure::OutcomeUnknown { .. }
            ))
        ),
        "expected no answer at the bound, got {result:?}"
    );
    assert!(elapsed >= Duration::from_millis(200), "{elapsed:?}");
    let begun_at = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let begun_at: Option<chrono::DateTime<chrono::Utc>> =
                crate::test_support::sql::query_scalar(
                    "SELECT begun_at FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
                )
                .bind(task_run_id)
                .fetch_one(&fx.pool)
                .await
                .expect("read queue row");
            match begun_at {
                Some(begun_at) => return begun_at,
                None => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    })
    .await
    .expect("the late begin commits after the lock is free");
    let again = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[begin_item],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("the same begin again");
    assert!(
        matches!(
            again.outcomes.get(&task_run_id),
            Some(BeginAttemptOutcome::AlreadyBegun { begun_at: first, stop_requested: None, .. })
                if *first == begun_at
        ),
        "{again:?}"
    );
    short_pool.close();
}

/// Each answer of `perennial_end_task_run` to a begin that owes an end has its
/// own reading: a lost claim, a state conflict and an absent task run are three
/// answers, and none of them is another one.
#[test]
fn each_write_status_of_an_owed_end_is_read_as_its_own_answer() {
    let ended_at = Utc::now();
    let read = |status: &str, at: Option<DateTime<Utc>>| {
        begin_end_write_of("claims_end_begin_deadline_passed", status, at)
    };
    assert_eq!(
        read("APPLIED", Some(ended_at)).expect("applied"),
        BeginEndWrite::Ended { ended_at }
    );
    assert_eq!(
        read("ALREADY_APPLIED", Some(ended_at)).expect("already applied"),
        BeginEndWrite::Ended { ended_at }
    );
    assert_eq!(
        read("LOST_CLAIM", None).expect("lost claim"),
        BeginEndWrite::LostClaim
    );
    assert_eq!(
        read("SOURCE_STATE_CONFLICT", None).expect("state conflict"),
        BeginEndWrite::SourceStateConflict
    );
    assert_eq!(
        read("TASK_ABSENT", None).expect("task absent"),
        BeginEndWrite::TaskAbsent
    );
    assert_eq!(
        BeginEndWrite::SourceStateConflict
            .into_outcome(|ended_at| BeginAttemptOutcome::RunEnding { ended_at }),
        BeginAttemptOutcome::SourceStateConflict
    );
    assert_eq!(
        BeginEndWrite::TaskAbsent
            .into_outcome(|ended_at| BeginAttemptOutcome::RunEnding { ended_at }),
        BeginAttemptOutcome::TaskAbsent
    );
}

/// A status outside the five, and an applied status with no `ended_at`, break
/// the contract of the statement: a shape error that names the statement, never
/// a lost claim.
#[test]
fn an_unknown_write_status_and_an_applied_status_without_an_end_time_are_shape_errors() {
    for (status, ended_at) in [
        ("APPLIED", None),
        ("ALREADY_APPLIED", None),
        ("BOGUS", None),
    ] {
        match begin_end_write_of("claims_end_begin_run_ending", status, ended_at) {
            Err(RowDecodeError::Shape { statement, reason }) => {
                assert_eq!(statement, "claims_end_begin_run_ending");
                assert!(reason.contains(status), "{reason}");
            }
            other => panic!("status {status} is a shape error, not {other:?}"),
        }
    }
}

async fn due_of(fx: &TaskSendFixture, routes: &[ClaimRouteInput], held: &[Uuid]) -> bool {
    has_due_unclaimed_attempt(&fx.core, StatementLog::Off, routes, &[], held)
        .await
        .expect("due check")
}

/// A due attempt of a task run that the claiming worker still holds is not
/// an unclaimed attempt: the due check and the claim skip the same held set
/// (one predicate, one source). The same entry stays due for a worker that
/// holds another run.
#[tokio::test]
async fn a_due_attempt_of_a_run_the_worker_holds_is_not_counted_as_unclaimed() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let queue_id = fx.ids.queues["default"];
    let route_id = route_id_for(&client, queue_id, 1).await;
    let task_run_id = send_plain(&fx, "plain_task", br#"{"x":1}"#).await;
    let routes = vec![ClaimRouteInput {
        route_id,
        queue_id,
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    }];

    assert!(
        !due_of(&fx, &routes, &[task_run_id]).await,
        "the held run is skipped"
    );
    assert!(
        due_of(&fx, &routes, &[Uuid::new_v4()]).await,
        "another held run hides nothing"
    );
    assert!(
        due_of(&fx, &routes, &[]).await,
        "with no held run the attempt is due"
    );

    let held_claim = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: routes.clone(),
            limit: ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: vec![task_run_id],
        },
    )
    .await
    .expect("claim pass with a held run");
    assert!(
        held_claim.claimed.is_empty(),
        "the claim skips the held run"
    );
    assert!(
        !due_of(&fx, &routes, &[task_run_id]).await,
        "the entry stayed due and skipped"
    );

    let free_claim = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes,
            limit: ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim pass with no held run");
    assert_eq!(free_claim.claimed.len(), 1);
    assert_eq!(free_claim.claimed[0].task_run_id, task_run_id);
}
