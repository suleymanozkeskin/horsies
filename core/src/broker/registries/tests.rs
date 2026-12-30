use std::time::Duration;

use chrono::{TimeZone, Utc};
use uuid::Uuid;

use super::*;
use crate::test_support::TestDatabase;
use crate::worker::own_stop::{write_own_stop, OwnStopWrite};
use perennial_core_model::core::keys::MatchKeyRule;

fn default_worker(name: &str) -> WorkerIdentity {
    WorkerIdentity {
        pid: 4242,
        hostname: "worker-host-1".to_owned(),
        process_name: name.to_owned(),
        capabilities: vec![1, 2, 3],
        death_span: TEST_DEATH_SPAN,
        settle_span: TEST_SETTLE_SPAN,
        claim_lease: TEST_CLAIM_LEASE,
        configuration: crate::broker::registries::StartedConfiguration::NoProfile,
    }
}

/// The stored `perennial_cluster_settings` values that these tests check.
struct StoredClusterSettings {
    registered_by: i32,
    stored_value_limit: i64,
    cluster_cap: Option<i32>,
    batches_at_once: i32,
}

/// The one `perennial_cluster_settings` row of the database of `client`.
async fn stored_cluster_settings(client: &tokio_postgres::Client) -> StoredClusterSettings {
    let row = client
        .query_one(
            "SELECT registered_by, stored_value_limit, cluster_cap, batches_at_once \
             FROM perennial.perennial_cluster_settings",
            &[],
        )
        .await
        .expect("the cluster settings row");
    StoredClusterSettings {
        registered_by: row.get(0),
        stored_value_limit: row.get(1),
        cluster_cap: row.get(2),
        batches_at_once: row.get(3),
    }
}

pub(super) fn cap_of(limit: i32, stripes: Option<i16>) -> ClusterCapDeclaration {
    ClusterCapDeclaration { limit, stripes }
}

fn default_cluster_settings() -> ClusterSettingsDeclaration {
    ClusterSettingsDeclaration {
        stored_value_limit: 1_048_576,
        cluster_cap: None,
        worker_snapshot_days: 30,
        incident_record_days: 30,
        request_record_days: 30,
        batches_at_once: 4,
        lock_entries_for_other_apps:
            perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
    }
}

pub(crate) fn empty_request(worker_name: &str) -> RegistrationRequest {
    RegistrationRequest {
        worker: default_worker(worker_name),
        prefetch_buffer: 0,
        retention_classes: vec![
            RetentionClassDeclaration {
                family: RetentionFamily::Task,
                kind: RetentionKind::Period { days: 14 },
            },
            RetentionClassDeclaration {
                family: RetentionFamily::Workflow,
                kind: RetentionKind::Period { days: 14 },
            },
        ],
        error_codes: vec![],
        queues: vec![],
        run_limits: vec![],
        tasks: vec![],
        workflows: vec![],
        workflow_versions: vec![],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: default_cluster_settings(),
    }
}

pub(super) fn uncapped_queue(name: &str, priority: i16) -> QueueDeclaration {
    QueueDeclaration {
        name: name.to_owned(),
        priority,
        permit_limit: None,
        stripe_count: None,
    }
}

pub(super) fn queued_task(name: &str, queue: &str, mode: ExecutionMode) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        placement: TaskPlacement::Queued {
            queue_name: queue.to_owned(),
            execution_mode: mode,
            run_limit: None,
            retention: Some(RetentionKind::Period { days: 14 }),
        },
        options: TaskOptionsSpec::from_encoded(b"default-task-options".to_vec()),
        published_value_names: vec![],
    }
}

pub(super) fn simple_workflow(name: &str, form: WorkflowForm) -> WorkflowDeclaration {
    WorkflowDeclaration {
        name: name.to_owned(),
        form,
        signals: vec![],
        published_value_names: vec![],
    }
}

/// The graph workflows that `simple_version` declares versions of.
const GRAPH_WORKFLOWS_WITH_VERSIONS: [&str; 2] = ["wf.long_hook", "wf.timed"];

pub(super) fn simple_version(
    workflow_name: &str,
    version: i16,
    wake_up_queue: &str,
    mode: ExecutionMode,
) -> WorkflowVersionDeclaration {
    WorkflowVersionDeclaration {
        workflow_name: workflow_name.to_owned(),
        body: match GRAPH_WORKFLOWS_WITH_VERSIONS.contains(&workflow_name) {
            true => WorkflowVersionBody::Graph,
            false => test_durable_body(),
        },
        version,
        wake_up_queue: wake_up_queue.to_owned(),
        wake_up_priority: 50,
        execution_mode: mode,
        run_limit: None,
        run_deadline: perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
        run_hooks: vec![],
        step_definitions: vec![],
        signals: vec![],
        retention: Some(RetentionKind::Period { days: 14 }),
    }
}

// ---------------------------------------------------------------------------
// Pure unit tests
// ---------------------------------------------------------------------------

#[test]
fn an_unknown_stored_code_keeps_its_column_its_code_and_its_text() {
    let unknown = UnknownStoredCode {
        column: "when_full",
        code: 9,
    };
    let refused = RegistrationError::from(unknown);
    assert_eq!(refused.to_string(), unknown.to_string());
    assert!(matches!(
        refused,
        RegistrationError::StoredCodeUnexpected {
            column: "when_full",
            code: 9,
        }
    ));
}

#[test]
fn a_retention_period_out_of_range_is_an_invalid_declaration() {
    let refused = RegistrationError::from(RetentionPeriodOutOfRange { days: 0 });
    assert!(
        matches!(
            &refused,
            RegistrationError::InvalidDeclaration(text)
                if text == "retention period_days 0 out of range 1..=18250"
        ),
        "{refused:?}"
    );
}

#[test]
fn permit_stripe_distribution_sums_exactly_to_limit() {
    for (limit, stripes) in [(1, 1), (5, 5), (10, 4), (100, 64), (100, 6), (1_000, 64)] {
        let dist = distribute_permits(limit, stripes);
        assert_eq!(dist.len(), usize::try_from(stripes).unwrap());
        let sum: i32 = dist.iter().map(|(_, cap)| *cap).sum();
        assert_eq!(sum, limit, "limit={limit} stripes={stripes}");
        assert!(dist.iter().all(|(_, cap)| *cap >= 1));
        assert_eq!(dist.first().unwrap().0, 1);
        assert_eq!(dist.last().unwrap().0, stripes);
    }
}

#[test]
fn validation_rejects_cluster_cap_with_prefetch() {
    let mut req = empty_request("prefetch-worker");
    req.prefetch_buffer = 4;
    req.cluster_settings.cluster_cap = Some(cap_of(20, None));
    assert!(matches!(
        validate_registration_request(&req),
        Err(RegistrationError::ClusterCapWithPrefetch)
    ));
}

#[test]
fn validation_rejects_reserved_signal_and_graph_end_request() {
    let mut req_durable = empty_request("durable-worker");
    req_durable.workflows.push(WorkflowDeclaration {
        name: "wf.durable".to_owned(),
        form: WorkflowForm::DurableFunction,
        signals: vec![SignalDeclaration {
            name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
            buffer_limit: 1,
            match_key_rule: MatchKeyRule::NotTaken,
        }],
        published_value_names: vec![],
    });
    assert!(matches!(
        validate_registration_request(&req_durable),
        Err(RegistrationError::ReservedSignalName { .. })
    ));

    let mut req_graph = empty_request("graph-worker");
    req_graph.workflows.push(WorkflowDeclaration {
        name: "wf.graph".to_owned(),
        form: WorkflowForm::Graph,
        signals: vec![SignalDeclaration {
            name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
            buffer_limit: 1,
            match_key_rule: MatchKeyRule::NotTaken,
        }],
        published_value_names: vec![],
    });
    assert!(matches!(
        validate_registration_request(&req_graph),
        Err(RegistrationError::SignalOnGraphWorkflow { .. })
    ));
}

#[test]
fn validation_rejects_oversized_definition_lists_and_bad_durations() {
    let mut req = empty_request("list-check");
    let mut wv = simple_version("wf.big", 1, "default", ExecutionMode::Isolated);
    wv.step_definitions = (0..=WORKFLOW_DEFINITION_LIST_MAXIMUM)
        .map(|i| WaitTarget::Task(format!("t.{i}")))
        .collect();
    req.workflow_versions.push(wv);
    assert!(matches!(
        validate_registration_request(&req),
        Err(RegistrationError::InvalidDeclaration(_))
    ));

    let mut req_zero = empty_request("dur-check");
    req_zero.run_limits.push(RunLimitDeclaration {
        name: "lim.zero".to_owned(),
        initial_max_open: 2,
        place_reuse: Some(
            perennial_core_model::core::declarations::PlaceReuse::from_take(Duration::ZERO),
        ),
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    assert!(matches!(
        validate_registration_request(&req_zero),
        Err(RegistrationError::InvalidDeclaration(_))
    ));

    let mut req_sub_us = empty_request("sub-us-check");
    req_sub_us.run_limits.push(RunLimitDeclaration {
        name: "lim.subus".to_owned(),
        initial_max_open: 2,
        place_reuse: Some(
            perennial_core_model::core::declarations::PlaceReuse::from_take(Duration::from_nanos(
                500,
            )),
        ),
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    assert!(matches!(
        validate_registration_request(&req_sub_us),
        Err(RegistrationError::InvalidDeclaration(_))
    ));
}

// ---------------------------------------------------------------------------
// Integration Test 1: Full registration round-trip
// ---------------------------------------------------------------------------

#[tokio::test]
async fn full_registration_round_trip_populates_every_registry_table() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;

    let shared_opts = TaskOptionsSpec::from_encoded(b"shared-opts-payload".to_vec());
    let distinct_opts = TaskOptionsSpec::from_encoded(b"distinct-opts-payload".to_vec());

    let task_rc_14 = RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    };
    let task_rc_100 = RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 100 },
    };
    let task_rc_forever = RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Forever,
    };
    let wf_rc_365 = RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Period { days: 365 },
    };
    let wf_rc_forever = RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Forever,
    };

    let hook_task_timed = HookTargetSpec::Task {
        task_name: "task.isolated".to_owned(),
        deadline: EndHookDeadline::AfterEnd(Duration::from_secs(60)),
    };
    // A hook target's task has no run limit keyed by an input field: the
    // registration refuses one (RUN_LIMIT_KEY_ON_END_HOOK_TARGET).
    let hook_task_no_deadline = HookTargetSpec::Task {
        task_name: "task.shared_thread".to_owned(),
        deadline: EndHookDeadline::NoDeadline,
    };
    let hook_wf_durable = HookTargetSpec::WorkflowVersion {
        workflow_name: "wf.durable".to_owned(),
        version: 1,
    };
    let hook_wf_graph = HookTargetSpec::WorkflowVersion {
        workflow_name: "wf.graph".to_owned(),
        version: 1,
    };

    let req = RegistrationRequest {
        worker: default_worker("full-roundtrip-worker"),
        prefetch_buffer: 0,
        retention_classes: vec![
            task_rc_14,
            task_rc_100,
            task_rc_forever,
            wf_rc_365,
            wf_rc_forever,
        ],
        error_codes: vec!["TASK_CANCELLED".to_owned(), "CUSTOM_BOOM".to_owned()],
        queues: vec![
            uncapped_queue("default", 50),
            uncapped_queue("wakeups", 10),
            QueueDeclaration {
                name: "capped_small".to_owned(),
                priority: 20,
                permit_limit: Some(5),
                stripe_count: None,
            },
            QueueDeclaration {
                name: "capped_large".to_owned(),
                priority: 30,
                permit_limit: Some(100),
                stripe_count: Some(6),
            },
        ],
        run_limits: vec![
            RunLimitDeclaration {
                name: "lim.wait".to_owned(),
                initial_max_open: 10,
                place_reuse: Some(
                    perennial_core_model::core::declarations::PlaceReuse::from_take(
                        Duration::from_secs(5),
                    ),
                ),
                when_full: RunLimitWhenFull::Wait,
                key_field: None,
                scope: RunLimitScope::WholeLimit,
            },
            RunLimitDeclaration {
                name: "lim.refuse".to_owned(),
                initial_max_open: 3,
                place_reuse: None,
                when_full: RunLimitWhenFull::Refuse,
                key_field: Some("tenant".to_owned()),
                scope: RunLimitScope::InputField,
            },
        ],
        tasks: vec![
            TaskDeclaration {
                name: "task.isolated".to_owned(),
                placement: TaskPlacement::Queued {
                    queue_name: "default".to_owned(),
                    execution_mode: ExecutionMode::Isolated,
                    run_limit: Some(RunLimitBinding {
                        limit_name: "lim.wait".to_owned(),
                        scope: RunLimitScope::WholeLimit,
                    }),
                    retention: Some(task_rc_14.kind),
                },
                options: shared_opts.clone(),
                published_value_names: vec!["progress".to_owned(), "summary".to_owned()],
            },
            TaskDeclaration {
                name: "task.shared_async".to_owned(),
                placement: TaskPlacement::Queued {
                    queue_name: "capped_small".to_owned(),
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: Some(RunLimitBinding {
                        limit_name: "lim.refuse".to_owned(),
                        scope: RunLimitScope::InputField,
                    }),
                    retention: Some(task_rc_100.kind),
                },
                options: shared_opts.clone(),
                published_value_names: vec![],
            },
            TaskDeclaration {
                name: "task.shared_thread".to_owned(),
                placement: TaskPlacement::Queued {
                    queue_name: "default".to_owned(),
                    execution_mode: ExecutionMode::SharedThread,
                    run_limit: None,
                    retention: Some(task_rc_forever.kind),
                },
                options: distinct_opts.clone(),
                published_value_names: vec![],
            },
            TaskDeclaration {
                name: "task.db_step".to_owned(),
                placement: TaskPlacement::DatabaseStep,
                options: distinct_opts.clone(),
                published_value_names: vec!["db_val".to_owned()],
            },
        ],
        workflows: vec![
            WorkflowDeclaration {
                name: "wf.graph".to_owned(),
                form: WorkflowForm::Graph,
                signals: vec![SignalDeclaration {
                    name: "approval".to_owned(),
                    buffer_limit: 5,
                    match_key_rule: MatchKeyRule::NotTaken,
                }],
                published_value_names: vec!["graph_stage".to_owned()],
            },
            WorkflowDeclaration {
                name: "wf.durable".to_owned(),
                form: WorkflowForm::DurableFunction,
                signals: vec![SignalDeclaration {
                    name: "update".to_owned(),
                    buffer_limit: 12,
                    match_key_rule: MatchKeyRule::NotTaken,
                }],
                published_value_names: vec!["durable_state".to_owned()],
            },
        ],
        workflow_versions: vec![
            WorkflowVersionDeclaration {
                workflow_name: "wf.graph".to_owned(),
                body: WorkflowVersionBody::Graph,
                version: 1,
                wake_up_queue: "wakeups".to_owned(),
                wake_up_priority: 25,
                execution_mode: ExecutionMode::SharedAsync,
                run_limit: None,
                run_deadline:
                    perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                run_hooks: vec![hook_task_timed.clone(), hook_wf_durable.clone()],
                step_definitions: vec![WaitTarget::Task("task.shared_thread".to_owned())],
                signals: vec![],
                retention: Some(wf_rc_365.kind),
            },
            WorkflowVersionDeclaration {
                workflow_name: "wf.durable".to_owned(),
                body: WorkflowVersionBody::DurableFunction {
                    segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                    observed_definitions: vec![],
                    sent_definitions: vec![WaitTarget::Task("task.isolated".to_owned())],
                },
                version: 1,
                wake_up_queue: "wakeups".to_owned(),
                wake_up_priority: 40,
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                run_deadline:
                    perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                run_hooks: vec![hook_task_no_deadline.clone(), hook_wf_graph.clone()],
                step_definitions: vec![WaitTarget::Task("task.db_step".to_owned())],
                signals: vec![],
                retention: Some(wf_rc_forever.kind),
            },
        ],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::test_set(vec![
            CodeScheduleDeclaration {
                name: "sched.task".to_owned(),
                target: ScheduleTargetSpec::Task {
                    task_name: "task.isolated".to_owned(),
                    priority: Some(20),
                    deadline_after: Some(Duration::from_secs(300)),
                    retention: task_rc_14.kind,
                },
                pattern: perennial_core_model::core::SchedulePattern::Interval(
                    perennial_core_model::core::IntervalSchedule {
                        every: Duration::from_secs(300),
                    },
                ),
                time_zone: "UTC".to_owned(),
                catch_up: 3,
                input: b"{\"hello\":\"world\"}".to_vec(),
            },
            CodeScheduleDeclaration {
                name: "sched.workflow".to_owned(),
                target: ScheduleTargetSpec::Workflow {
                    workflow_name: "wf.durable".to_owned(),
                    version: 1,
                    retention: wf_rc_365.kind,
                },
                pattern: perennial_core_model::core::SchedulePattern::Hourly(
                    perennial_core_model::core::HourlySchedule {
                        minute: 0,
                        second: 0,
                    },
                ),
                time_zone: "America/New_York".to_owned(),
                catch_up: 1,
                input: b"{}".to_vec(),
            },
        ]),
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 2_097_152,
            cluster_cap: Some(cap_of(50, Some(8))),
            worker_snapshot_days: 14,
            incident_record_days: 21,
            request_record_days: 7,
            batches_at_once: 16,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
        },
    };

    let ids = register_worker(&mut client, &req)
        .await
        .expect("full registration succeeds");
    assert!(ids.findings.is_empty());

    // Sweep marks and feed counter seeded.
    let sweep_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_sweep_marks WHERE deleted_below = '-infinity'::timestamptz",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(sweep_count, 2);

    let feed_row = client
        .query_one(
            "SELECT next_position, dropped_below FROM perennial.perennial_feed_counter",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(feed_row.get::<_, i64>(0), 1);
    assert_eq!(feed_row.get::<_, i64>(1), 1);

    // Queue permit pools + stripes sum == permit_limit and free == capacity.
    for (qname, expected_limit, expected_stripes) in
        [("capped_small", 5, 5), ("capped_large", 100, 6)]
    {
        let pool_id = *ids.queue_permit_pools.get(qname).unwrap();
        let stripe_row = client
            .query_one(
                "SELECT count(*)::int, SUM(capacity)::int, SUM(free)::int \
                 FROM perennial.perennial_queue_permit_stripes \
                 WHERE pool_id = $1",
                &[&pool_id],
            )
            .await
            .unwrap();
        assert_eq!(stripe_row.get::<_, i32>(0), expected_stripes);
        assert_eq!(stripe_row.get::<_, i32>(1), expected_limit);
        assert_eq!(stripe_row.get::<_, i32>(2), expected_limit);
    }

    // Cluster permit pool + stripes sum == 50 across 8 stripes.
    let cluster_pool_id = ids.cluster_permit_pool.expect("cluster pool registered");
    let cluster_stripe_row = client
        .query_one(
            "SELECT count(*)::int, SUM(capacity)::int, SUM(free)::int \
             FROM perennial.perennial_queue_permit_stripes \
             WHERE pool_id = $1",
            &[&cluster_pool_id],
        )
        .await
        .unwrap();
    assert_eq!(cluster_stripe_row.get::<_, i32>(0), 8);
    assert_eq!(cluster_stripe_row.get::<_, i32>(1), 50);
    assert_eq!(cluster_stripe_row.get::<_, i32>(2), 50);

    // Task options dedup: two tasks sharing shared_opts have the same options_id.
    assert_eq!(ids.task_options.len(), 2);
    let shared_opt_id = *ids.task_options.get(&shared_opts.digest).unwrap();
    let shared_tasks: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_names WHERE options_id = $1",
            &[&shared_opt_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(shared_tasks, 2);

    // Reserved signal 'perennial.end_request' exists ONLY on durable workflow, NOT on graph.
    let durable_wf_id = *ids.workflows.get("wf.durable").unwrap();
    let graph_wf_id = *ids.workflows.get("wf.graph").unwrap();
    let end_req_durable: Option<i32> = client
        .query_opt(
            "SELECT buffer_limit FROM perennial.perennial_signal_names WHERE workflow_id = $1 AND name = $2",
            &[&durable_wf_id, &RESERVED_END_REQUEST_SIGNAL],
        )
        .await
        .unwrap()
        .map(|r| r.get(0));
    assert_eq!(end_req_durable, Some(1));
    assert!(ids.signal_names.contains_key(&(
        "wf.durable".to_owned(),
        RESERVED_END_REQUEST_SIGNAL.to_owned()
    )));

    let end_req_graph = client
        .query_opt(
            "SELECT signal_name_id FROM perennial.perennial_signal_names WHERE workflow_id = $1 AND name = $2",
            &[&graph_wf_id, &RESERVED_END_REQUEST_SIGNAL],
        )
        .await
        .unwrap();
    assert!(end_req_graph.is_none());
    assert!(!ids.signal_names.contains_key(&(
        "wf.graph".to_owned(),
        RESERVED_END_REQUEST_SIGNAL.to_owned()
    )));

    // Attempt routes: capped_small has both SharedAsync AND Isolated.
    let capped_small_qid = *ids.queues.get("capped_small").unwrap();
    assert!(ids
        .attempt_routes
        .contains_key(&(capped_small_qid, ExecutionMode::SharedAsync)));
    assert!(ids
        .attempt_routes
        .contains_key(&(capped_small_qid, ExecutionMode::Isolated)));

    // Wake-up routes & route priorities: wf.graph v1 (SharedAsync) has BOTH declared and Isolated routes with priority 25.
    let wakeups_qid = *ids.queues.get("wakeups").unwrap();
    let graph_v1_id = *ids
        .workflow_versions
        .get(&("wf.graph".to_owned(), 1))
        .unwrap();
    let graph_route_shared = *ids
        .wake_up_routes
        .get(&(wakeups_qid, graph_v1_id, ExecutionMode::SharedAsync))
        .unwrap();
    let graph_route_iso = *ids
        .wake_up_routes
        .get(&(wakeups_qid, graph_v1_id, ExecutionMode::Isolated))
        .unwrap();
    for route_id in [graph_route_shared, graph_route_iso] {
        let prio: i16 = client
            .query_one(
                "SELECT priority FROM perennial.perennial_route_priorities WHERE route_id = $1",
                &[&route_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(prio, 25);
    }

    // Mutual hook targets persisted in hook index order on both workflow versions.
    let stored_graph_hooks: Vec<i32> = client
        .query_one(
            "SELECT hook_target_ids FROM perennial.perennial_workflow_versions WHERE workflow_version_id = $1",
            &[&graph_v1_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        stored_graph_hooks,
        vec![
            *ids.hook_targets.get(&hook_task_timed).unwrap(),
            *ids.hook_targets.get(&hook_wf_durable).unwrap(),
        ]
    );

    // The registration wrote the cluster settings row and one claim route
    // row per registered route.
    let cs = stored_cluster_settings(&client).await;
    assert_eq!(cs.registered_by, ids.worker_id);
    assert_eq!(cs.stored_value_limit, 2_097_152);
    assert_eq!(cs.cluster_cap, Some(50));
    assert_eq!(cs.batches_at_once, 16);
    let routes: i64 = client
        .query_one("SELECT count(*) FROM perennial.perennial_claim_routes", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        usize::try_from(routes).unwrap(),
        ids.attempt_routes.len() + ids.wake_up_routes.len()
    );
}

// ---------------------------------------------------------------------------
// Integration Test 2: Re-registration idempotency + newest registration wins
// ---------------------------------------------------------------------------

#[tokio::test]
async fn reregistration_is_idempotent_and_newest_registration_wins_for_mutable_fields() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;

    let task_rc = RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 7 },
    };
    let t1 = Utc.with_ymd_and_hms(2026, 12, 8, 1, 0, 0).unwrap();
    let initial_pattern = perennial_core_model::core::SchedulePattern::Hourly(
        perennial_core_model::core::HourlySchedule {
            minute: 0,
            second: 0,
        },
    );
    let updated_pattern = perennial_core_model::core::SchedulePattern::Interval(
        perennial_core_model::core::IntervalSchedule {
            every: Duration::from_secs(900),
        },
    );

    let mut req = empty_request("worker-v1");
    req.retention_classes.push(task_rc);
    req.queues.push(uncapped_queue("q1", 50));
    req.queues.push(uncapped_queue("q2", 40));
    req.tasks
        .push(queued_task("t.movable", "q1", ExecutionMode::SharedAsync));
    req.workflows
        .push(simple_workflow("wf.d", WorkflowForm::DurableFunction));
    req.workflow_versions
        .push(simple_version("wf.d", 1, "q1", ExecutionMode::SharedAsync));
    req.code_schedules
        .listed_mut()
        .push(CodeScheduleDeclaration {
            name: "sched.keep".to_owned(),
            target: ScheduleTargetSpec::Task {
                task_name: "t.movable".to_owned(),
                priority: Some(50),
                deadline_after: None,
                retention: task_rc.kind,
            },
            pattern: initial_pattern.clone(),
            time_zone: "UTC".to_owned(),
            catch_up: 1,
            input: b"{}".to_vec(),
        });

    let ids1 = register_worker(&mut client, &req).await.unwrap();

    // Simulate schedule having fired and been paused, with pinned next_fire_at.
    let sched_id = *ids1.schedule_names.get("sched.keep").unwrap();
    let last_fire_id = Uuid::new_v4();
    let pause_cmd_id = Uuid::new_v4();
    client
        .execute(
            "UPDATE perennial.perennial_schedule_state \
             SET next_fire_at = $2, last_fire_at = $2, last_fire_subject_id = $3, fire_count = 7, \
                 firing_state = 2, paused_at = $2, pause_command_id = $4 \
             WHERE schedule_name_id = $1",
            &[&sched_id, &t1, &last_fire_id, &pause_cmd_id],
        )
        .await
        .unwrap();

    // Re-register identical payload as worker-v2: IDs must match and schedule state preserved.
    let mut req2 = req.clone();
    req2.worker = default_worker("worker-v2");
    let ids2 = register_worker(&mut client, &req2).await.unwrap();
    assert!(ids2.worker_id > ids1.worker_id);
    assert_eq!(ids2.queues, ids1.queues);
    assert_eq!(ids2.task_names, ids1.task_names);
    assert_eq!(ids2.workflows, ids1.workflows);
    assert_eq!(ids2.workflow_versions, ids1.workflow_versions);
    assert_eq!(ids2.attempt_routes, ids1.attempt_routes);
    assert_eq!(ids2.wake_up_routes, ids1.wake_up_routes);
    assert_eq!(ids2.schedule_names, ids1.schedule_names);
    assert!(ids2.findings.is_empty());

    let state_row = client
        .query_one(
            "SELECT next_fire_at, fire_count, firing_state FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1",
            &[&sched_id],
        )
        .await
        .unwrap();
    assert_eq!(state_row.get::<_, chrono::DateTime<Utc>>(0), t1);
    assert_eq!(state_row.get::<_, i32>(1), 7);
    assert_eq!(state_row.get::<_, i16>(2), 2);

    // Worker 3 changes task queue/mode/options, cluster settings, and schedule config_hash.
    let mut req3 = req2.clone();
    req3.worker = default_worker("worker-v3");
    let new_opts = TaskOptionsSpec::from_encoded(b"updated-task-options".to_vec());
    req3.tasks[0].set_queue_name("q2");
    req3.tasks[0].set_execution_mode(ExecutionMode::SharedThread);
    req3.tasks[0].options = new_opts.clone();
    req3.cluster_settings.stored_value_limit = 4_194_304;
    req3.cluster_settings.batches_at_once = 9;
    req3.code_schedules.listed_mut()[0].pattern = updated_pattern.clone();

    let ids3 = register_worker(&mut client, &req3).await.unwrap();
    let task_row = client
        .query_one(
            "SELECT options_id, registered_by, queue_id, execution_mode \
             FROM perennial.perennial_task_names WHERE name = 't.movable'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        task_row.get::<_, i32>(0),
        *ids3.task_options.get(&new_opts.digest).unwrap()
    );
    assert_eq!(task_row.get::<_, i32>(1), ids3.worker_id);
    assert_eq!(task_row.get::<_, i16>(2), *ids3.queues.get("q2").unwrap());
    assert_eq!(
        task_row.get::<_, i16>(3),
        ExecutionMode::SharedThread.to_db_code()
    );

    // Attempt routes for (q2, SharedThread) and (q2, Isolated) created.
    let q2_id = *ids3.queues.get("q2").unwrap();
    assert!(ids3
        .attempt_routes
        .contains_key(&(q2_id, ExecutionMode::SharedThread)));
    assert!(ids3
        .attempt_routes
        .contains_key(&(q2_id, ExecutionMode::Isolated)));

    // Schedule config_hash changed -> next_fire_at updated while fire_count & pause preserved.
    let state_row3 = client
        .query_one(
            "SELECT next_fire_at, fire_count, firing_state, config_hash \
             FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1",
            &[&sched_id],
        )
        .await
        .unwrap();
    let expected_hash =
        perennial_core_model::core::schedule_digest::config_digest(&updated_pattern, "UTC");
    assert_ne!(state_row3.get::<_, chrono::DateTime<Utc>>(0), t1);
    assert_eq!(state_row3.get::<_, i32>(1), 7);
    assert_eq!(state_row3.get::<_, i16>(2), 2);
    assert_eq!(state_row3.get::<_, Vec<u8>>(3), expected_hash.to_vec());

    // Cluster settings reflect worker 3.
    let cs = stored_cluster_settings(&client).await;
    assert_eq!(cs.registered_by, ids3.worker_id);
    assert_eq!(cs.stored_value_limit, 4_194_304);
    assert_eq!(cs.batches_at_once, 9);
}

// ---------------------------------------------------------------------------
// Integration Test 3: Conflicts, findings, rollback cleanliness, and schedules
// ---------------------------------------------------------------------------

#[tokio::test]
async fn registration_conflicts_roll_back_cleanly_and_live_max_open_emits_finding() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;

    let mut base = empty_request("seed-worker");
    base.queues.push(uncapped_queue("default", 50));
    base.queues.push(uncapped_queue("alt_q", 50));
    base.run_limits.push(RunLimitDeclaration {
        name: "lim.a".to_owned(),
        initial_max_open: 10,
        place_reuse: Some(
            perennial_core_model::core::declarations::PlaceReuse::from_take(Duration::from_secs(5)),
        ),
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    base.run_limits.push(RunLimitDeclaration {
        name: "lim.b".to_owned(),
        initial_max_open: 4,
        place_reuse: None,
        when_full: RunLimitWhenFull::Refuse,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    let mut limited_task = queued_task("task.lim", "default", ExecutionMode::Isolated);
    limited_task.set_run_limit(Some(RunLimitBinding {
        limit_name: "lim.a".to_owned(),
        scope: RunLimitScope::WholeLimit,
    }));
    base.tasks.push(limited_task);
    base.tasks
        .push(queued_task("task.free", "default", ExecutionMode::Isolated));
    base.workflows
        .push(simple_workflow("wf.g", WorkflowForm::Graph));
    base.workflows
        .push(simple_workflow("wf.d", WorkflowForm::DurableFunction));

    let mut wv = simple_version("wf.d", 1, "default", ExecutionMode::SharedAsync);
    wv.wake_up_priority = 30;
    wv.run_limit = Some(RunLimitBinding {
        limit_name: "lim.a".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wv.run_hooks.push(HookTargetSpec::Task {
        task_name: "task.free".to_owned(),
        deadline: EndHookDeadline::AfterEnd(Duration::from_secs(60)),
    });
    wv.step_definitions
        .push(WaitTarget::Task("task.free".to_owned()));
    base.workflow_versions.push(wv);

    let seed_ids = register_worker(&mut client, &base).await.unwrap();

    // Helper verifying worker row count did not grow after a refused registration.
    async fn worker_count(c: &Client) -> i64 {
        c.query_one("SELECT count(*) FROM perennial.perennial_workers", &[])
            .await
            .unwrap()
            .get(0)
    }

    // 1. RunLimitDefinitionConflict: the reuse delay changed, or the point from which it counts.
    let mut bad_reuse = base.clone();
    bad_reuse.queues.push(uncapped_queue("must_rollback_q", 50));
    bad_reuse.run_limits[0].place_reuse = Some(PlaceReuse::from_take(Duration::from_secs(10)));
    let before_workers = worker_count(&client).await;
    assert!(matches!(
        register_worker(&mut client, &bad_reuse).await,
        Err(RegistrationError::RunLimitDefinitionConflict {
            field: "place_reuse_delay",
            ..
        })
    ));
    let mut bad_start = base.clone();
    bad_start.run_limits[0].place_reuse = base.run_limits[0].place_reuse.map(|reuse| PlaceReuse {
        counts_from: PlaceReuseStart::HolderEnd,
        ..reuse
    });
    assert!(matches!(
        register_worker(&mut client, &bad_start).await,
        Err(RegistrationError::RunLimitDefinitionConflict {
            field: "place_reuse_from",
            ..
        })
    ));
    assert_eq!(worker_count(&client).await, before_workers);
    let leaked_q: Option<i16> = client
        .query_opt(
            "SELECT queue_id FROM perennial.perennial_queues WHERE name = 'must_rollback_q'",
            &[],
        )
        .await
        .unwrap()
        .map(|r| r.get(0));
    assert!(leaked_q.is_none());

    // 2. RunLimitDefinitionConflict: when_full changed.
    let mut bad_when_full = base.clone();
    bad_when_full.run_limits[0].when_full = RunLimitWhenFull::Refuse;
    assert!(matches!(
        register_worker(&mut client, &bad_when_full).await,
        Err(RegistrationError::RunLimitDefinitionConflict {
            field: "when_full",
            ..
        })
    ));
    assert_eq!(worker_count(&client).await, before_workers);

    // 3. RunLimitLiveMaxOpenDiffersFromSeed: operator raised live max_open -> NOT refused, keeps live value, emits finding.
    let lim_a_id = *seed_ids.run_limits.get("lim.a").unwrap();
    client
        .execute(
            "UPDATE perennial.perennial_run_limits SET max_open = 42 WHERE run_limit_id = $1",
            &[&lim_a_id],
        )
        .await
        .unwrap();
    let ok_finding = register_worker(&mut client, &base).await.unwrap();
    assert_eq!(
        ok_finding.findings,
        vec![RegistrationFinding::RunLimitLiveMaxOpenDiffersFromSeed {
            limit_name: "lim.a".to_owned(),
            live_max_open: 42,
            seed_max_open: 10,
        }]
    );
    let stored_max_open: i32 = client
        .query_one(
            "SELECT max_open FROM perennial.perennial_run_limits WHERE run_limit_id = $1",
            &[&lim_a_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(stored_max_open, 42);

    let before_conflicts = worker_count(&client).await;

    // 4. TaskRunLimitConflict: remove limit, change limit, change scope, add limit.
    let mut task_drop_limit = base.clone();
    task_drop_limit.tasks[0].set_run_limit(None);
    assert!(matches!(
        register_worker(&mut client, &task_drop_limit).await,
        Err(RegistrationError::TaskRunLimitConflict { .. })
    ));

    let mut task_swap_limit = base.clone();
    task_swap_limit.tasks[0].set_run_limit(Some(RunLimitBinding {
        limit_name: "lim.b".to_owned(),
        scope: RunLimitScope::WholeLimit,
    }));
    assert!(matches!(
        register_worker(&mut client, &task_swap_limit).await,
        Err(RegistrationError::TaskRunLimitConflict { .. })
    ));

    let mut task_change_scope = base.clone();
    task_change_scope.tasks[0].set_run_limit(Some(RunLimitBinding {
        limit_name: "lim.a".to_owned(),
        scope: RunLimitScope::InputField,
    }));
    assert!(matches!(
        register_worker(&mut client, &task_change_scope).await,
        Err(RegistrationError::RunLimitBindingScopeConflict {
            limit_scope: RunLimitScope::WholeLimit,
            binding_scope: RunLimitScope::InputField,
            ..
        })
    ));

    let mut task_add_limit = base.clone();
    task_add_limit.tasks[1].set_run_limit(Some(RunLimitBinding {
        limit_name: "lim.b".to_owned(),
        scope: RunLimitScope::WholeLimit,
    }));
    assert!(matches!(
        register_worker(&mut client, &task_add_limit).await,
        Err(RegistrationError::TaskRunLimitConflict { .. })
    ));

    // 5. WorkflowFormConflict: Graph <-> DurableFunction.
    let mut wf_flip = base.clone();
    wf_flip.workflows[0].form = WorkflowForm::DurableFunction;
    assert!(matches!(
        register_worker(&mut client, &wf_flip).await,
        Err(RegistrationError::WorkflowFormConflict {
            stored: WorkflowForm::Graph,
            declared: WorkflowForm::DurableFunction,
            ..
        })
    ));

    // 6. VersionDefinitionConflict across all immutable version fields.
    let mut v_mode = base.clone();
    v_mode.workflow_versions[0].execution_mode = ExecutionMode::Isolated;
    assert!(matches!(
        register_worker(&mut client, &v_mode).await,
        Err(RegistrationError::VersionDefinitionConflict {
            field: "execution_mode",
            ..
        })
    ));

    let mut v_queue = base.clone();
    v_queue.workflow_versions[0].wake_up_queue = "alt_q".to_owned();
    assert!(matches!(
        register_worker(&mut client, &v_queue).await,
        Err(RegistrationError::VersionDefinitionConflict {
            field: "wake_up_queue_id",
            ..
        })
    ));

    let mut v_prio = base.clone();
    v_prio.workflow_versions[0].wake_up_priority = 99;
    assert!(matches!(
        register_worker(&mut client, &v_prio).await,
        Err(RegistrationError::VersionDefinitionConflict {
            field: "wake_up_priority",
            ..
        })
    ));

    let mut v_limit = base.clone();
    v_limit.workflow_versions[0].run_limit = None;
    assert!(matches!(
        register_worker(&mut client, &v_limit).await,
        Err(RegistrationError::VersionDefinitionConflict {
            field: "run_limit",
            ..
        })
    ));

    let mut v_hooks = base.clone();
    v_hooks.workflow_versions[0].run_hooks = vec![HookTargetSpec::Task {
        task_name: "task.free".to_owned(),
        deadline: EndHookDeadline::AfterEnd(Duration::from_secs(120)),
    }];
    assert!(matches!(
        register_worker(&mut client, &v_hooks).await,
        Err(RegistrationError::VersionDefinitionConflict {
            field: "hook_target_ids",
            ..
        })
    ));

    let mut v_edges = base.clone();
    v_edges.workflow_versions[0].step_definitions.clear();
    assert!(matches!(
        register_worker(&mut client, &v_edges).await,
        Err(RegistrationError::VersionDefinitionConflict {
            field: "wait_edges",
            ..
        })
    ));

    // 7. ReservedSignalName on durable workflow and SignalOnGraphWorkflow on graph workflow.
    let mut bad_sig_durable = base.clone();
    bad_sig_durable.workflows[1]
        .signals
        .push(SignalDeclaration {
            name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
            buffer_limit: 1,
            match_key_rule: MatchKeyRule::NotTaken,
        });
    assert!(matches!(
        register_worker(&mut client, &bad_sig_durable).await,
        Err(RegistrationError::ReservedSignalName { .. })
    ));

    let mut bad_sig_graph = base.clone();
    bad_sig_graph.workflows[0].signals.push(SignalDeclaration {
        name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
        buffer_limit: 1,
        match_key_rule: MatchKeyRule::NotTaken,
    });
    assert!(matches!(
        register_worker(&mut client, &bad_sig_graph).await,
        Err(RegistrationError::SignalOnGraphWorkflow { .. })
    ));

    assert_eq!(worker_count(&client).await, before_conflicts);
}

#[tokio::test]
async fn code_schedules_refuse_data_owner_and_delete_dropped_definitions_keeping_names() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;

    let task_rc = RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    };
    let fire_at = Utc.with_ymd_and_hms(2026, 12, 8, 6, 0, 0).unwrap();

    let make_sched = |name: &str| CodeScheduleDeclaration {
        name: name.to_owned(),
        target: ScheduleTargetSpec::Task {
            task_name: "t.sched".to_owned(),
            priority: Some(50),
            deadline_after: None,
            retention: task_rc.kind,
        },
        pattern: perennial_core_model::core::SchedulePattern::Hourly(
            perennial_core_model::core::HourlySchedule {
                minute: 0,
                second: 0,
            },
        ),
        time_zone: "UTC".to_owned(),
        catch_up: 1,
        input: b"{}".to_vec(),
    };

    let mut req1 = empty_request("sched-w1");
    req1.retention_classes.push(task_rc);
    req1.queues.push(uncapped_queue("default", 50));
    req1.tasks
        .push(queued_task("t.sched", "default", ExecutionMode::Isolated));
    req1.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(vec![
        make_sched("code.keep"),
        make_sched("code.drop"),
    ]);

    let ids1 = register_worker(&mut client, &req1).await.unwrap();
    let rc_id = *ids1.retention_classes.get(&task_rc).unwrap();
    let task_id = *ids1.task_names.get("t.sched").unwrap();
    let dropped_sched_id = *ids1.schedule_names.get("code.drop").unwrap();

    // Seed a data-owned schedule (owner = 2).
    let data_sched_id: i32 = 900;
    let data_cmd_id = Uuid::new_v4();
    let data_digest = Uuid::new_v4();
    let data_hash: &[u8] = &[0x99; 32];
    client
        .execute(
            "INSERT INTO perennial.perennial_schedule_names (schedule_name_id, name) VALUES ($1, 'data.owned')",
            &[&data_sched_id],
        )
        .await
        .unwrap();
    client
        .execute(
            "INSERT INTO perennial.perennial_schedule_definitions ( \
                 schedule_name_id, command_id, request_digest, created_at, deadline_after, \
                 task_name_id, workflow_id, catch_up, priority, retention_class_id, \
                 owner, target_kind, input, pattern, time_zone \
             ) VALUES ( \
                 $1, $2, $3, perennial.perennial_now(), NULL, $4, NULL, 1, 50, $5, \
                 2, 1, $6, '0 * * * *', 'UTC' \
             )",
            &[
                &data_sched_id,
                &data_cmd_id,
                &data_digest,
                &task_id,
                &rc_id,
                &b"\x01{}".as_slice(),
            ],
        )
        .await
        .unwrap();
    client
        .execute(
            "INSERT INTO perennial.perennial_schedule_state ( \
                 schedule_name_id, next_fire_at, last_fire_at, resumed_at, paused_at, \
                 last_fire_subject_id, pause_command_id, fire_count, skipped_since_fire, \
                 firing_state, config_hash, updated_at, fire_deferred \
             ) VALUES ($1, $2, NULL, NULL, NULL, NULL, NULL, 0, 0, 1, $3, perennial.perennial_now(), false)",
            &[&data_sched_id, &fire_at, &data_hash],
        )
        .await
        .unwrap();

    // Attempt to register a code schedule with the data-owned name -> refused and rolled back.
    let mut req_conflict = req1.clone();
    req_conflict
        .code_schedules
        .listed_mut()
        .push(make_sched("data.owned"));
    let err = register_worker(&mut client, &req_conflict)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        RegistrationError::ScheduleNameOwnedByData { ref name } if name == "data.owned"
    ));

    // Re-register dropping `code.drop`: definition deleted, state row and schedule_name kept,
    // data.owned untouched.
    let mut req2 = req1.clone();
    req2.worker = default_worker("sched-w2");
    req2.code_schedules =
        perennial_core_model::core::declarations::CodeSchedules::test_set(vec![make_sched(
            "code.keep",
        )]);
    let _ids2 = register_worker(&mut client, &req2).await.unwrap();

    let drop_def = client
        .query_opt(
            "SELECT 1 FROM perennial.perennial_schedule_definitions WHERE schedule_name_id = $1",
            &[&dropped_sched_id],
        )
        .await
        .unwrap();
    assert!(
        drop_def.is_none(),
        "dropped code schedule definition removed"
    );

    let drop_state = client
        .query_opt(
            "SELECT 1 FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1",
            &[&dropped_sched_id],
        )
        .await
        .unwrap();
    assert!(
        drop_state.is_some(),
        "the pause and the counts of a dropped code schedule stay"
    );

    let drop_name: String = client
        .query_one(
            "SELECT name FROM perennial.perennial_schedule_names WHERE schedule_name_id = $1",
            &[&dropped_sched_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(drop_name, "code.drop", "schedule_names row preserved");

    let data_still_owner: i16 = client
        .query_one(
            "SELECT owner FROM perennial.perennial_schedule_definitions WHERE schedule_name_id = $1",
            &[&data_sched_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(data_still_owner, 2);
}

// ---------------------------------------------------------------------------
// Integration Test 4: Run-limit wait cycles, scopes, source versions, concurrency
// ---------------------------------------------------------------------------

#[tokio::test]
async fn limit_wait_cycle_rules_for_direct_indirect_creating_run_and_sent_definitions() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;

    // Seed shared queues and limits.
    let mut seed = empty_request("cycle-seed");
    seed.queues.push(uncapped_queue("default", 50));
    seed.run_limits.push(RunLimitDeclaration {
        name: "lim.alpha".to_owned(),
        initial_max_open: 5,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    seed.run_limits.push(RunLimitDeclaration {
        name: "lim.beta".to_owned(),
        initial_max_open: 5,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    seed.run_limits.push(RunLimitDeclaration {
        name: "lim.tree".to_owned(),
        initial_max_open: 5,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::CreatingRun,
    });
    let mut task_alpha = queued_task("task.alpha", "default", ExecutionMode::Isolated);
    task_alpha.set_run_limit(Some(RunLimitBinding {
        limit_name: "lim.alpha".to_owned(),
        scope: RunLimitScope::WholeLimit,
    }));
    seed.tasks.push(task_alpha);
    seed.workflows
        .push(simple_workflow("wf.a", WorkflowForm::DurableFunction));
    seed.workflows
        .push(simple_workflow("wf.b", WorkflowForm::DurableFunction));
    seed.workflows
        .push(simple_workflow("wf.tree", WorkflowForm::DurableFunction));
    seed.workflows
        .push(simple_workflow("wf.sender", WorkflowForm::DurableFunction));
    let _ = register_worker(&mut client, &seed).await.unwrap();

    // 1. Direct cycle: wf.a v1 (lim.alpha) -> task.alpha (lim.alpha) via step_definitions -> REFUSED.
    let mut direct = empty_request("direct-cycle");
    let mut wa_direct = simple_version("wf.a", 1, "default", ExecutionMode::Isolated);
    wa_direct.run_limit = Some(RunLimitBinding {
        limit_name: "lim.alpha".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wa_direct
        .step_definitions
        .push(WaitTarget::Task("task.alpha".to_owned()));
    direct.workflow_versions.push(wa_direct);
    let err = register_worker(&mut client, &direct).await.unwrap_err();
    assert!(matches!(
        err,
        RegistrationError::RunLimitWaitCycle { ref cycle } if cycle.contains("lim.alpha -> lim.alpha")
    ));

    // Verify rollback left no wf.a versions.
    let v_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_versions",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(v_count, 0);

    // 2. Indirect cycle: wf.a v1 (lim.alpha) -> wf.b -> task.alpha (lim.alpha) -> REFUSED.
    let mut indirect = empty_request("indirect-cycle");
    let mut wa = simple_version("wf.a", 1, "default", ExecutionMode::Isolated);
    wa.run_limit = Some(RunLimitBinding {
        limit_name: "lim.alpha".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wa.step_definitions
        .push(WaitTarget::Workflow("wf.b".to_owned()));
    let mut wb = simple_version("wf.b", 1, "default", ExecutionMode::Isolated);
    wb.run_limit = Some(RunLimitBinding {
        limit_name: "lim.beta".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wb.step_definitions
        .push(WaitTarget::Task("task.alpha".to_owned()));
    indirect.workflow_versions.push(wa);
    indirect.workflow_versions.push(wb);
    let err = register_worker(&mut client, &indirect).await.unwrap_err();
    assert!(matches!(
        err,
        RegistrationError::RunLimitWaitCycle { ref cycle }
            if cycle.contains("lim.alpha -> lim.beta") && cycle.contains("lim.beta -> lim.alpha")
    ));

    // 3. CreatingRun (scope 3) self-child via step_definitions (kind 1) -> ACCEPTED!
    let mut tree_ok = empty_request("tree-safe");
    let mut wt1 = simple_version("wf.tree", 1, "default", ExecutionMode::Isolated);
    wt1.run_limit = Some(RunLimitBinding {
        limit_name: "lim.tree".to_owned(),
        scope: RunLimitScope::CreatingRun,
    });
    wt1.step_definitions
        .push(WaitTarget::Workflow("wf.tree".to_owned()));
    tree_ok.workflow_versions.push(wt1);
    let _ = register_worker(&mut client, &tree_ok)
        .await
        .expect("CreatingRun self-child via step_definitions must be accepted");

    // 4. Same workflow with observed_definitions (kind 2) -> REFUSED!
    let mut tree_obs = empty_request("tree-observed");
    let mut wt2 = simple_version("wf.tree", 2, "default", ExecutionMode::Isolated);
    wt2.run_limit = Some(RunLimitBinding {
        limit_name: "lim.tree".to_owned(),
        scope: RunLimitScope::CreatingRun,
    });
    wt2.observed_definitions_mut()
        .push(WaitTarget::Workflow("wf.tree".to_owned()));
    tree_obs.workflow_versions.push(wt2);
    let err = register_worker(&mut client, &tree_obs).await.unwrap_err();
    assert!(matches!(
        err,
        RegistrationError::RunLimitWaitCycle { ref cycle } if cycle.contains("lim.tree -> lim.tree")
    ));

    // 5. sent_definitions makes NO wait edge and is ACCEPTED even for same WholeLimit.
    let mut sent_ok = empty_request("sent-only");
    let mut ws = simple_version("wf.sender", 1, "default", ExecutionMode::Isolated);
    ws.run_limit = Some(RunLimitBinding {
        limit_name: "lim.alpha".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    ws.sent_definitions_mut()
        .push(WaitTarget::Task("task.alpha".to_owned()));
    sent_ok.workflow_versions.push(ws);
    let sent_ids = register_worker(&mut client, &sent_ok)
        .await
        .expect("sent_definitions must make no wait edge");
    let sender_v1_id = *sent_ids
        .workflow_versions
        .get(&("wf.sender".to_owned(), 1))
        .unwrap();
    let edge_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_version_waits WHERE workflow_version_id = $1",
            &[&sender_v1_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(edge_count, 0);
}

/// A later build changes the mode of `task.moved` on the queue `kept`, and it no
/// longer declares the queue `dropped`. Its worker gets the route of the old
/// mode, and no route of the queue that it does not serve.
#[tokio::test]
async fn a_registration_gives_each_attempt_route_of_its_declared_queues() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut first = empty_request("first-build");
    first.queues.push(uncapped_queue("kept", 50));
    first.queues.push(uncapped_queue("dropped", 50));
    first.tasks = vec![
        queued_task("task.moved", "kept", ExecutionMode::SharedAsync),
        queued_task("task.dropped", "dropped", ExecutionMode::SharedThread),
    ];
    let first = register_worker(&mut client, &first)
        .await
        .expect("the first build registers");
    let mut later = empty_request("later-build");
    later.queues.push(uncapped_queue("kept", 50));
    later.tasks = vec![queued_task("task.moved", "kept", ExecutionMode::Isolated)];

    let later = register_worker(&mut client, &later)
        .await
        .expect("the later build registers");

    let kept = first.queues["kept"];
    let expected: HashMap<(i16, ExecutionMode), i32> =
        [ExecutionMode::SharedAsync, ExecutionMode::Isolated]
            .into_iter()
            .map(|mode| ((kept, mode), first.attempt_routes[&(kept, mode)]))
            .collect();
    assert_eq!(later.attempt_routes, expected);
}

/// The count of the workflow versions that the worker `worker_id` serves.
async fn served_versions(client: &tokio_postgres::Client, worker_id: i32) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("count the served versions")
        .get(0)
}

/// An own stop that matches no row writes nothing: the versions of a worker that
/// was declared dead stay for the reaper, which deletes them with its claims.
#[tokio::test]
async fn an_own_stop_that_matches_no_row_keeps_the_served_versions() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut request = empty_request("declared-dead");
    request.queues.push(uncapped_queue("default", 50));
    request
        .workflows
        .push(simple_workflow("wf.served", WorkflowForm::DurableFunction));
    let version = simple_version("wf.served", 1, "default", ExecutionMode::Isolated);
    request.workflow_versions.push(version);
    let worker_id = register_worker(&mut client, &request)
        .await
        .expect("register the worker")
        .worker_id;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = alive_at WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("declare the worker dead");

    let pool = crate::broker::pools::session_core_pool_for_test_url(db.url(), 1);
    let log = crate::broker::core_rows::StatementLog::Off;
    let stopped = write_own_stop(&pool, log, worker_id).await;

    assert!(matches!(stopped, OwnStopWrite::NotMatched), "{stopped:?}");
    assert_eq!(served_versions(&client, worker_id).await, 1);
}

#[tokio::test]
async fn limit_wait_cycle_respects_source_versions_and_lowest_target_version() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;

    // Part A: retired source version still served by a live worker blocks cycle until that worker stops.
    let mut req1 = empty_request("source-w1");
    req1.queues.push(uncapped_queue("default", 50));
    req1.run_limits.push(RunLimitDeclaration {
        name: "lim.src_a".to_owned(),
        initial_max_open: 4,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    req1.run_limits.push(RunLimitDeclaration {
        name: "lim.src_b".to_owned(),
        initial_max_open: 4,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    let mut task_a = queued_task("task.src_a", "default", ExecutionMode::Isolated);
    task_a.set_run_limit(Some(RunLimitBinding {
        limit_name: "lim.src_a".to_owned(),
        scope: RunLimitScope::WholeLimit,
    }));
    req1.tasks.push(task_a);
    req1.workflows
        .push(simple_workflow("wf.src_a", WorkflowForm::DurableFunction));
    req1.workflows
        .push(simple_workflow("wf.src_b", WorkflowForm::DurableFunction));

    let mut wfa_v1 = simple_version("wf.src_a", 1, "default", ExecutionMode::Isolated);
    wfa_v1.run_limit = Some(RunLimitBinding {
        limit_name: "lim.src_a".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wfa_v1
        .step_definitions
        .push(WaitTarget::Workflow("wf.src_b".to_owned()));
    let mut wfb_v1 = simple_version("wf.src_b", 1, "default", ExecutionMode::Isolated);
    wfb_v1.run_limit = Some(RunLimitBinding {
        limit_name: "lim.src_b".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    req1.workflow_versions.push(wfa_v1);
    req1.workflow_versions.push(wfb_v1);
    let ids1 = register_worker(&mut client, &req1).await.unwrap();

    // Deploy wf.src_a v2 with no limit and no edges, while worker 1 still serves v1.
    let mut req2 = empty_request("source-w2");
    req2.workflow_versions.push(simple_version(
        "wf.src_a",
        2,
        "default",
        ExecutionMode::Isolated,
    ));
    let _ids2 = register_worker(&mut client, &req2).await.unwrap();

    // Attempting wf.src_b v2 (lim.src_b -> task.src_a [lim.src_a]) is REFUSED while worker 1 serves wf.src_a v1.
    let mut req3 = empty_request("source-w3");
    let mut wfb_v2 = simple_version("wf.src_b", 2, "default", ExecutionMode::Isolated);
    wfb_v2.run_limit = Some(RunLimitBinding {
        limit_name: "lim.src_b".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wfb_v2
        .step_definitions
        .push(WaitTarget::Task("task.src_a".to_owned()));
    req3.workflow_versions.push(wfb_v2);
    assert!(matches!(
        register_worker(&mut client, &req3).await,
        Err(RegistrationError::RunLimitWaitCycle { .. })
    ));

    // Worker 1 stops cleanly: wf.src_a v1 is no longer a source.
    let pool = crate::broker::pools::session_core_pool_for_test_url(db.url(), 1);
    let log = crate::broker::core_rows::StatementLog::Off;
    let stopped = write_own_stop(&pool, log, ids1.worker_id).await;
    assert!(
        matches!(stopped, OwnStopWrite::Written { .. }),
        "{stopped:?}"
    );
    assert_eq!(served_versions(&client, ids1.worker_id).await, 0);
    let _ids3 = register_worker(&mut client, &req3)
        .await
        .expect("cycle clears once retired v1 is no longer served");

    // Part B: lowest_target_version = 2 on kind-1 edge ignores retired wf.x v1 (which had lim.x),
    // while kind-2 observed edge still sees v1 and refuses.
    let mut req_x1 = empty_request("ltv-w1");
    req_x1.run_limits.push(RunLimitDeclaration {
        name: "lim.x".to_owned(),
        initial_max_open: 2,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    req_x1
        .workflows
        .push(simple_workflow("wf.x", WorkflowForm::DurableFunction));
    req_x1
        .workflows
        .push(simple_workflow("wf.y", WorkflowForm::DurableFunction));
    let mut wfx_v1 = simple_version("wf.x", 1, "default", ExecutionMode::Isolated);
    wfx_v1.run_limit = Some(RunLimitBinding {
        limit_name: "lim.x".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    req_x1.workflow_versions.push(wfx_v1);
    let ids_x1 = register_worker(&mut client, &req_x1).await.unwrap();

    // Register wf.x v2 with NO limit, and reap ltv-w1.
    let mut req_x2 = empty_request("ltv-w2");
    req_x2.workflow_versions.push(simple_version(
        "wf.x",
        2,
        "default",
        ExecutionMode::Isolated,
    ));
    let _ = register_worker(&mut client, &req_x2).await.unwrap();
    client
        .execute(
            "DELETE FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&ids_x1.worker_id],
        )
        .await
        .unwrap();

    // wf.y v1 (lim.x) -> wf.x via step_definitions records lowest_target_version = 2 and is ACCEPTED.
    let mut req_y1 = empty_request("ltv-y1");
    let mut wfy_v1 = simple_version("wf.y", 1, "default", ExecutionMode::Isolated);
    wfy_v1.run_limit = Some(RunLimitBinding {
        limit_name: "lim.x".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wfy_v1
        .step_definitions
        .push(WaitTarget::Workflow("wf.x".to_owned()));
    req_y1.workflow_versions.push(wfy_v1);
    let ids_y1 = register_worker(&mut client, &req_y1)
        .await
        .expect("kind-1 edge with lowest_target_version = 2 ignores retired wf.x v1");
    let wfy_v1_id = *ids_y1
        .workflow_versions
        .get(&("wf.y".to_owned(), 1))
        .unwrap();
    let stored_ltv: Option<i16> = client
        .query_one(
            "SELECT lowest_target_version FROM perennial.perennial_workflow_version_waits \
             WHERE workflow_version_id = $1 AND edge_kind = 1 AND target_kind = 2",
            &[&wfy_v1_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(stored_ltv, Some(2));

    // wf.y v2 (lim.x) -> wf.x via observed_definitions (kind 2, lowest_target_version NULL) reaches v1 -> REFUSED.
    let mut req_y2 = empty_request("ltv-y2");
    let mut wfy_v2 = simple_version("wf.y", 2, "default", ExecutionMode::Isolated);
    wfy_v2.run_limit = Some(RunLimitBinding {
        limit_name: "lim.x".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wfy_v2
        .observed_definitions_mut()
        .push(WaitTarget::Workflow("wf.x".to_owned()));
    req_y2.workflow_versions.push(wfy_v2);
    assert!(matches!(
        register_worker(&mut client, &req_y2).await,
        Err(RegistrationError::RunLimitWaitCycle { .. })
    ));
}

#[tokio::test]
async fn concurrent_registrations_serialize_on_advisory_lock_and_refuse_closing_cycle() {
    let db = crate::test_support::installed_database().await;
    let mut setup_client = db.connect().await;

    let mut seed = empty_request("concurrent-seed");
    seed.queues.push(uncapped_queue("default", 50));
    seed.run_limits.push(RunLimitDeclaration {
        name: "lim.c1".to_owned(),
        initial_max_open: 3,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    seed.run_limits.push(RunLimitDeclaration {
        name: "lim.c2".to_owned(),
        initial_max_open: 3,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    seed.workflows
        .push(simple_workflow("wf.c1", WorkflowForm::DurableFunction));
    seed.workflows
        .push(simple_workflow("wf.c2", WorkflowForm::DurableFunction));
    let _ = register_worker(&mut setup_client, &seed).await.unwrap();

    // Hold the registry order lock on a barrier session so both registrations start together.
    let mut barrier_client = db.connect().await;
    let barrier_tx = barrier_client.transaction().await.unwrap();
    barrier_tx
        .execute(
            "SELECT pg_advisory_xact_lock($1, $2)",
            &[&REGISTRY_ORDER_LOCK_KEY1, &REGISTRY_ORDER_LOCK_KEY2],
        )
        .await
        .unwrap();

    let mut client1 = db.connect().await;
    let mut client2 = db.connect().await;

    let mut req1 = empty_request("racer-1");
    let mut w1 = simple_version("wf.c1", 1, "default", ExecutionMode::Isolated);
    w1.run_limit = Some(RunLimitBinding {
        limit_name: "lim.c1".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    w1.step_definitions
        .push(WaitTarget::Workflow("wf.c2".to_owned()));
    req1.workflow_versions.push(w1);

    let mut req2 = empty_request("racer-2");
    let mut w2 = simple_version("wf.c2", 1, "default", ExecutionMode::Isolated);
    w2.run_limit = Some(RunLimitBinding {
        limit_name: "lim.c2".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    w2.step_definitions
        .push(WaitTarget::Workflow("wf.c1".to_owned()));
    req2.workflow_versions.push(w2);

    let mut h1 = tokio::spawn(async move { register_worker(&mut client1, &req1).await });
    let mut h2 = tokio::spawn(async move { register_worker(&mut client2, &req2).await });

    // Confirm both racers are blocked on the advisory lock while barrier_tx holds it.
    let blocked = tokio::time::timeout(Duration::from_millis(80), async {
        tokio::select! {
            _ = &mut h1 => true,
            _ = &mut h2 => true,
        }
    })
    .await;
    assert!(
        blocked.is_err(),
        "both registrations must wait behind the registry order advisory lock"
    );

    // Release the lock; exactly one commits and the second sees the cycle and rolls back.
    barrier_tx.commit().await.unwrap();
    let r1 = h1.await.unwrap();
    let r2 = h2.await.unwrap();

    let ok_count = usize::from(r1.is_ok()) + usize::from(r2.is_ok());
    let cycle_count = usize::from(matches!(
        r1,
        Err(RegistrationError::RunLimitWaitCycle { .. })
    )) + usize::from(matches!(
        r2,
        Err(RegistrationError::RunLimitWaitCycle { .. })
    ));
    assert_eq!(ok_count, 1, "r1={r1:?}, r2={r2:?}");
    assert_eq!(cycle_count, 1, "r1={r1:?}, r2={r2:?}");

    let stored_cycle: Option<String> = setup_client
        .query_one("SELECT perennial.perennial_limit_wait_cycle()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(stored_cycle.is_none(), "no cycle committed to database");
}

#[tokio::test]
async fn a_registration_with_a_cluster_cap_and_a_prefetch_buffer_writes_nothing() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;

    let mut bad_prefetch = empty_request("prefetch-fail");
    bad_prefetch.prefetch_buffer = 2;
    bad_prefetch.cluster_settings.cluster_cap = Some(cap_of(10, None));
    assert!(matches!(
        register_worker(&mut client, &bad_prefetch).await,
        Err(RegistrationError::ClusterCapWithPrefetch)
    ));
    let workers: i64 = client
        .query_one("SELECT count(*) FROM perennial.perennial_workers", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(workers, 0);
}

#[tokio::test]
async fn registration_accepts_extended_reuse_hook_deadline_schedule_deadline_and_catch_up() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;

    let task_rc = RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    };
    let weekly_reuse = Duration::from_secs(7 * 86_400);
    let ninety_day_hook = Duration::from_secs(90 * 86_400);
    let four_hundred_day_deadline = Duration::from_secs(400 * 86_400);

    let mut req = empty_request("extended-bounds-worker");
    req.retention_classes.push(task_rc);
    req.queues.push(uncapped_queue("default", 50));
    req.run_limits.push(RunLimitDeclaration {
        name: "lim.weekly_reuse".to_owned(),
        initial_max_open: 4,
        place_reuse: Some(
            perennial_core_model::core::declarations::PlaceReuse::from_take(weekly_reuse),
        ),
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    let mut task = queued_task("task.long_bounds", "default", ExecutionMode::Isolated);
    task.set_run_limit(Some(RunLimitBinding {
        limit_name: "lim.weekly_reuse".to_owned(),
        scope: RunLimitScope::WholeLimit,
    }));
    req.tasks.push(task);
    req.workflows
        .push(simple_workflow("wf.long_hook", WorkflowForm::Graph));
    let mut wv = simple_version("wf.long_hook", 1, "default", ExecutionMode::Isolated);
    let hook = HookTargetSpec::Task {
        task_name: "task.long_bounds".to_owned(),
        deadline: EndHookDeadline::AfterEnd(ninety_day_hook),
    };
    wv.run_hooks.push(hook.clone());
    req.workflow_versions.push(wv);
    req.code_schedules
        .listed_mut()
        .push(CodeScheduleDeclaration {
            name: "sched.large_catchup".to_owned(),
            target: ScheduleTargetSpec::Task {
                task_name: "task.long_bounds".to_owned(),
                priority: Some(50),
                deadline_after: Some(four_hundred_day_deadline),
                retention: task_rc.kind,
            },
            pattern: perennial_core_model::core::SchedulePattern::Interval(
                perennial_core_model::core::IntervalSchedule {
                    every: Duration::from_secs(300),
                },
            ),
            time_zone: "UTC".to_owned(),
            catch_up: 50_000,
            input: b"{}".to_vec(),
        });

    let ids = register_worker(&mut client, &req)
        .await
        .expect("extended durations and catch_up register cleanly");

    let reuse_secs: f64 = client
        .query_one(
            "SELECT EXTRACT(EPOCH FROM place_reuse_after)::double precision \
             FROM perennial.perennial_run_limits WHERE run_limit_id = $1",
            &[&ids.run_limits["lim.weekly_reuse"]],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(reuse_secs as u64, weekly_reuse.as_secs());

    let hook_secs: f64 = client
        .query_one(
            "SELECT EXTRACT(EPOCH FROM deadline_length)::double precision \
             FROM perennial.perennial_hook_targets WHERE hook_target_id = $1",
            &[&ids.hook_targets[&hook]],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(hook_secs as u64, ninety_day_hook.as_secs());

    let sched_row = client
        .query_one(
            "SELECT catch_up, EXTRACT(EPOCH FROM deadline_after)::double precision \
             FROM perennial.perennial_schedule_definitions WHERE schedule_name_id = $1",
            &[&ids.schedule_names["sched.large_catchup"]],
        )
        .await
        .unwrap();
    assert_eq!(sched_row.get::<_, i32>(0), 50_000);
    assert_eq!(
        sched_row.get::<_, f64>(1) as u64,
        four_hundred_day_deadline.as_secs()
    );

    // Non-positive catch_up and non-positive hook/schedule durations remain refused.
    let mut bad_catchup = req.clone();
    bad_catchup.code_schedules.listed_mut()[0].catch_up = 0;
    assert!(matches!(
        validate_registration_request(&bad_catchup),
        Err(RegistrationError::InvalidDeclaration(_))
    ));

    let mut bad_hook = req.clone();
    bad_hook.workflow_versions[0].run_hooks = vec![HookTargetSpec::Task {
        task_name: "task.long_bounds".to_owned(),
        deadline: EndHookDeadline::AfterEnd(Duration::ZERO),
    }];
    assert!(matches!(
        validate_registration_request(&bad_hook),
        Err(RegistrationError::InvalidDeclaration(_))
    ));
}

#[tokio::test]
async fn registration_writes_the_run_deadline_of_a_version_and_refuses_another_for_the_same_version(
) {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut base = empty_request("deadline-worker");
    base.queues.push(uncapped_queue("default", 50));
    base.workflows
        .push(simple_workflow("wf.timed", WorkflowForm::Graph));
    let mut timed = simple_version("wf.timed", 1, "default", ExecutionMode::SharedAsync);
    timed.run_deadline = WorkflowRunDeadline::AfterDue(Duration::from_secs(5400));
    let mut open = simple_version("wf.timed", 2, "default", ExecutionMode::SharedAsync);
    open.run_deadline = WorkflowRunDeadline::NoDeadline;
    base.workflow_versions.push(timed);
    base.workflow_versions.push(open);
    let _ids = register_worker(&mut client, &base).await.expect("register");

    let rows: Vec<(i16, i16, Option<f64>)> = client
        .query(
            "SELECT v.version, v.run_deadline_kind, \
                    EXTRACT(EPOCH FROM v.run_deadline_length)::float8 \
             FROM perennial.perennial_workflow_versions v ORDER BY v.version",
            &[],
        )
        .await
        .expect("versions")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(rows, vec![(1, 1, Some(5400.0)), (2, 2, None)]);

    let _again = register_worker(&mut client, &base)
        .await
        .expect("the same deadline registers again");
    let mut changed = base.clone();
    changed.workflow_versions[0].run_deadline = WorkflowRunDeadline::NoDeadline;
    assert!(matches!(
        register_worker(&mut client, &changed).await,
        Err(RegistrationError::VersionDefinitionConflict {
            field: "run_deadline",
            ..
        })
    ));

    let mut too_long = base.clone();
    too_long.workflow_versions[0].run_deadline =
        WorkflowRunDeadline::AfterDue(DEADLINE_LENGTH_MAXIMUM + Duration::from_secs(1));
    assert!(matches!(
        validate_registration_request(&too_long),
        Err(RegistrationError::InvalidDeclaration(_))
    ));
    let mut zero = base.clone();
    zero.workflow_versions[1].run_deadline = WorkflowRunDeadline::AfterDue(Duration::ZERO);
    assert!(matches!(
        validate_registration_request(&zero),
        Err(RegistrationError::InvalidDeclaration(_))
    ));
}

/// A length above the longest one leaves the time range when it is added to the
/// end of a run, so the read of its row refuses it.
#[test]
fn a_stored_deadline_with_a_length_that_no_definition_stores_is_refused() {
    let longest = i64::try_from(DEADLINE_LENGTH_MAXIMUM.as_micros()).expect("an int8");
    assert_eq!(
        EndHookDeadline::from_stored(1, Some(longest)),
        Ok(EndHookDeadline::AfterEnd(DEADLINE_LENGTH_MAXIMUM))
    );
    assert_eq!(
        WorkflowRunDeadline::from_stored(1, Some(longest)),
        Ok(WorkflowRunDeadline::AfterDue(DEADLINE_LENGTH_MAXIMUM))
    );
    for micros in [longest + 1, i64::MAX, 0, -1].map(Some) {
        let refused = StoredDeadlineError { kind: 1, micros };
        assert_eq!(EndHookDeadline::from_stored(1, micros), Err(refused));
        assert_eq!(WorkflowRunDeadline::from_stored(1, micros), Err(refused));
    }
}

/// The buffer limit and the match key rule of a signal name belong to the
/// newest declaration, so a registration writes both. The end request keeps
/// the rule "not taken".
#[tokio::test]
async fn registration_writes_the_match_key_rule_of_a_signal_and_a_later_one_changes_it() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let request = |rule: MatchKeyRule| {
        let mut request = empty_request("rules-worker");
        let mut workflow = simple_workflow("wf.rules", WorkflowForm::DurableFunction);
        workflow.signals.push(SignalDeclaration {
            name: "paid".to_owned(),
            buffer_limit: 4,
            match_key_rule: rule,
        });
        request.workflows.push(workflow);
        request
    };
    for (rule, code) in [(MatchKeyRule::NotTaken, 1_i16), (MatchKeyRule::Required, 2)] {
        register_worker(&mut client, &request(rule))
            .await
            .expect("register");
        let stored: Vec<(String, i16)> = client
            .query(
                "SELECT name, match_key_rule FROM perennial.perennial_signal_names ORDER BY name",
                &[],
            )
            .await
            .expect("the signal names")
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        assert_eq!(
            stored,
            [
                ("paid".to_owned(), code),
                (RESERVED_END_REQUEST_SIGNAL.to_owned(), 1),
            ]
        );
    }
}

#[tokio::test]
async fn registration_writes_the_signals_that_a_version_accepts_once_and_refuses_another_list_for_it(
) {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut base = empty_request("signals-worker");
    base.queues.push(uncapped_queue("default", 50));
    let mut workflow = simple_workflow("wf.signals", WorkflowForm::DurableFunction);
    for name in ["approve", "reject"] {
        workflow.signals.push(SignalDeclaration {
            name: name.to_owned(),
            buffer_limit: 4,
            match_key_rule: MatchKeyRule::NotTaken,
        });
    }
    base.workflows.push(workflow);
    let mut both = simple_version("wf.signals", 1, "default", ExecutionMode::SharedAsync);
    both.signals = vec!["reject".to_owned(), "approve".to_owned()];
    let mut only_approve = simple_version("wf.signals", 2, "default", ExecutionMode::SharedAsync);
    only_approve.signals = vec!["approve".to_owned()];
    base.workflow_versions.push(both);
    base.workflow_versions.push(only_approve);
    let _ids = register_worker(&mut client, &base).await.expect("register");

    let name_ids: Vec<(String, i32)> = client
        .query(
            "SELECT name, signal_name_id FROM perennial.perennial_signal_names ORDER BY signal_name_id",
            &[],
        )
        .await
        .expect("names")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let id_of = |name: &str| {
        name_ids
            .iter()
            .find(|(stored, _)| stored == name)
            .map(|(_, id)| *id)
            .expect("a signal name row")
    };
    let mut accepted_by_both = vec![
        id_of("approve"),
        id_of("reject"),
        id_of(RESERVED_END_REQUEST_SIGNAL),
    ];
    accepted_by_both.sort_unstable();
    let mut accepted_by_second = vec![id_of("approve"), id_of(RESERVED_END_REQUEST_SIGNAL)];
    accepted_by_second.sort_unstable();
    let stored: Vec<Option<Vec<i32>>> = client
        .query(
            "SELECT signal_name_ids FROM perennial.perennial_workflow_versions ORDER BY version",
            &[],
        )
        .await
        .expect("versions")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        stored,
        vec![Some(accepted_by_both), Some(accepted_by_second)],
        "ascending ids, with the end request of a durable function"
    );

    let _again = register_worker(&mut client, &base)
        .await
        .expect("the same list in another order registers again");
    let mut changed = base.clone();
    changed.workflow_versions[1].signals = vec!["reject".to_owned()];
    assert!(matches!(
        register_worker(&mut client, &changed).await,
        Err(RegistrationError::VersionDefinitionConflict {
            field: "signal_name_ids",
            ..
        })
    ));
    let mut undeclared = base.clone();
    undeclared.workflow_versions[1].signals = vec!["escalate".to_owned()];
    assert!(matches!(
        register_worker(&mut client, &undeclared).await,
        Err(RegistrationError::InvalidDeclaration(_))
    ));
    let mut reserved = base.clone();
    reserved.workflow_versions[1].signals = vec![RESERVED_END_REQUEST_SIGNAL.to_owned()];
    assert!(matches!(
        validate_registration_request(&reserved),
        Err(RegistrationError::ReservedSignalName { .. })
    ));
    let mut twice = base.clone();
    twice.workflow_versions[1].signals = vec!["approve".to_owned(), "approve".to_owned()];
    assert!(matches!(
        validate_registration_request(&twice),
        Err(RegistrationError::InvalidDeclaration(_))
    ));
}

// ---------------------------------------------------------------------------
// The cycle check against an uncommitted start of a version that is not the
// newest
// ---------------------------------------------------------------------------

/// The limits of the cycle race: `wf.cyc_b` v1 holds a place of
/// `lim.cyc_1` and creates runs of `wf.cyc_a` from its v1; `wf.cyc_a` v2
/// holds a place of `lim.cyc_2` and observes every version of `wf.cyc_b`.
/// Both versions as sources close the cycle `lim.cyc_1` <-> `lim.cyc_2`.
const CYCLE_LIMIT_OF_B: &str = "lim.cyc_1";
const CYCLE_LIMIT_OF_A: &str = "lim.cyc_2";

fn cycle_limit(name: &str) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: 4,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

fn limited_version(workflow: &str, version: i16, limit: &str) -> WorkflowVersionDeclaration {
    let mut declared = simple_version(workflow, version, "default", ExecutionMode::Isolated);
    declared.run_limit = Some(RunLimitBinding {
        limit_name: limit.to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    declared
}

/// `wf.cyc_b` v1, which creates runs of `wf.cyc_a`.
fn b_v1() -> WorkflowVersionDeclaration {
    let mut b_v1 = limited_version("wf.cyc_b", 1, CYCLE_LIMIT_OF_B);
    b_v1.step_definitions
        .push(WaitTarget::Workflow("wf.cyc_a".to_owned()));
    b_v1
}

/// `wf.cyc_a` v2, which observes every version of `wf.cyc_b`.
fn a_v2() -> WorkflowVersionDeclaration {
    let mut a_v2 = limited_version("wf.cyc_a", 2, CYCLE_LIMIT_OF_A);
    a_v2.observed_definitions_mut()
        .push(WaitTarget::Workflow("wf.cyc_b".to_owned()));
    a_v2
}

/// A request of worker `name` that serves `versions`.
fn serving(name: &str, versions: Vec<WorkflowVersionDeclaration>) -> RegistrationRequest {
    let mut request = empty_request(name);
    request.workflow_versions = versions;
    request
}

/// Registers `wf.cyc_a` v1 (no limit, no edges) and `wf.cyc_b` v1 by a
/// worker that is then reaped, then `wf.cyc_b` v2 (no limit, no edges) and
/// `wf.cyc_a` v2: `wf.cyc_b` v1 is retired (not the newest, served by no
/// worker). Returns the workflow retention class.
async fn retired_b_v1(client: &mut tokio_postgres::Client) -> i16 {
    let class = RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Period { days: 14 },
    };
    let mut first = serving(
        "cycle-w1",
        vec![
            simple_version("wf.cyc_a", 1, "default", ExecutionMode::Isolated),
            b_v1(),
        ],
    );
    first.queues.push(uncapped_queue("default", 50));
    first.retention_classes.push(class);
    first.run_limits.push(cycle_limit(CYCLE_LIMIT_OF_B));
    first.run_limits.push(cycle_limit(CYCLE_LIMIT_OF_A));
    for name in ["wf.cyc_a", "wf.cyc_b"] {
        first
            .workflows
            .push(simple_workflow(name, WorkflowForm::DurableFunction));
    }
    let ids = register_worker(client, &first)
        .await
        .expect("register wf.cyc_b v1");
    client
        .execute(
            "DELETE FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&ids.worker_id],
        )
        .await
        .expect("reap the worker of wf.cyc_b v1");
    let newer = serving(
        "cycle-w2",
        vec![
            simple_version("wf.cyc_b", 2, "default", ExecutionMode::Isolated),
            a_v2(),
        ],
    );
    let _newer = register_worker(client, &newer)
        .await
        .expect("wf.cyc_b v1 is no source: no cycle");
    ids.retention_classes[&class]
}

/// A later build has no `wf.removed`, and its `wf.kept` v2 runs a task with the
/// run limit that `wf.removed` v1 has. The worker of the first build stopped, so
/// no run of `wf.removed` takes a wake-up, and none can wait for a place.
#[tokio::test]
async fn a_removed_workflow_that_no_worker_serves_refuses_no_later_build() {
    /// The limit of `wf.removed` and of the task.
    const SHARED_LIMIT: &str = "lim.shared";
    /// The limit of `wf.kept` v2.
    const KEPT_LIMIT: &str = "lim.kept";
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut removed = limited_version("wf.removed", 1, SHARED_LIMIT);
    removed
        .step_definitions
        .push(WaitTarget::Workflow("wf.kept".to_owned()));
    let kept_v1 = simple_version("wf.kept", 1, "default", ExecutionMode::Isolated);
    let mut first = serving("first-build", vec![removed, kept_v1]);
    first.queues.push(uncapped_queue("default", 50));
    for limit in [SHARED_LIMIT, KEPT_LIMIT] {
        first.run_limits.push(cycle_limit(limit));
    }
    for name in ["wf.removed", "wf.kept"] {
        first
            .workflows
            .push(simple_workflow(name, WorkflowForm::DurableFunction));
    }
    let mut task = queued_task("task.kept", "default", ExecutionMode::Isolated);
    task.set_run_limit(Some(RunLimitBinding {
        limit_name: SHARED_LIMIT.to_owned(),
        scope: RunLimitScope::WholeLimit,
    }));
    first.tasks.push(task);
    let worker_id = register_worker(&mut client, &first)
        .await
        .expect("the first build registers")
        .worker_id;
    let pool = crate::broker::pools::session_core_pool_for_test_url(db.url(), 1);
    let log = crate::broker::core_rows::StatementLog::Off;
    let stopped = write_own_stop(&pool, log, worker_id).await;
    assert!(
        matches!(stopped, OwnStopWrite::Written { .. }),
        "{stopped:?}"
    );

    let mut kept_v2 = limited_version("wf.kept", 2, KEPT_LIMIT);
    kept_v2
        .step_definitions
        .push(WaitTarget::Task("task.kept".to_owned()));
    let later = register_worker(&mut client, &serving("later-build", vec![kept_v2])).await;

    assert!(later.is_ok(), "{later:?}");
}

/// A start of a run of `wf.cyc_b` v1 by its explicit version.
fn start_of_b_v1(class: i16) -> crate::workflow_engine::start::PreparedWorkflowStart {
    use crate::history::enqueue::DeclaredRunLimitBinding;
    use crate::workflow_engine::start::{
        prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
    };
    let mut item = WorkflowStartItem::new("wf.cyc_b", Some(1), class, b"{}".to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole(CYCLE_LIMIT_OF_B));
    prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a start")
}

#[tokio::test]
async fn a_registration_does_not_wait_for_an_uncommitted_start_of_a_retired_version_and_its_run_adds_no_source(
) {
    use crate::broker::core_rows::{checkout_batch, StatementLog};
    use crate::broker::partition_maintenance::ensure_partition_coverage;
    use crate::broker::pools::session_core_pool_for_test_url;
    use crate::history::commands::CoverageOptions;
    use crate::workflow_engine::start_statement::{apply_start_items_on_tx, StartMode};
    use perennial_core_db::db::IsolationLevel;

    /// The longest time a registration beside the held start may take.
    const NO_WAIT: Duration = Duration::from_secs(10);

    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let class = retired_b_v1(&mut client).await;
    let core = session_core_pool_for_test_url(db.url(), 4);
    let _covered = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("partition coverage");
    let start = start_of_b_v1(class);
    let deadline = core.caller_work_deadline();
    let mut conn = checkout_batch(&core, &REGISTRATION_TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let _started = apply_start_items_on_tx(
        &mut tx,
        StatementLog::Off,
        std::slice::from_ref(&start),
        StartMode::Fresh,
        deadline,
    )
    .await
    .expect("the start of a run of wf.cyc_b v1");
    let beside = tokio::time::timeout(
        NO_WAIT,
        register_worker(&mut client, &serving("cycle-w3", vec![a_v2()])),
    )
    .await
    .expect("the registration waits for no start");
    let _registered = beside.expect("registered beside the uncommitted start");
    tx.commit(deadline).await.expect("commit the start");
    assert!(
        matches!(
            register_worker(&mut client, &serving("cycle-w4", vec![b_v1()])).await,
            Err(RegistrationError::RunLimitWaitCycle { .. })
        ),
        "a worker that serves wf.cyc_b v1 makes it a source: the cycle"
    );
    let _only_a = register_worker(&mut client, &serving("cycle-w5", vec![a_v2()]))
        .await
        .expect("the open run of wf.cyc_b v1 makes it no source");
    let open_runs: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1 AND ended_at IS NULL",
            &[&start.workflow_run_id],
        )
        .await
        .expect("read the run")
        .get(0);
    assert_eq!(open_runs, 1);
}

/// The statement that the cycle race checks out its start connection with.
static REGISTRATION_TEST_CHECKOUT: perennial_core_db::db::TypedStatement =
    perennial_core_db::db::TypedStatement::new("registration_test_checkout", "SELECT 1", &[]);

#[tokio::test]
async fn a_limit_stores_its_key_field_and_a_registration_with_another_field_is_refused() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut request = empty_request("key-field-worker");
    request.queues.push(uncapped_queue("default", 50));
    request.run_limits.push(RunLimitDeclaration {
        name: "lim.keyed".to_owned(),
        initial_max_open: 2,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: Some("tenant".to_owned()),
        scope: RunLimitScope::InputField,
    });
    register_worker(&mut client, &request).await.unwrap();
    let stored: Option<String> = client
        .query_one(
            "SELECT key_field FROM perennial.perennial_run_limits WHERE name = 'lim.keyed'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(stored.as_deref(), Some("tenant"));

    register_worker(&mut client, &request)
        .await
        .expect("the same declaration registers again");

    let mut another_field = request.clone();
    another_field.run_limits[0].key_field = Some("org".to_owned());
    assert!(matches!(
        register_worker(&mut client, &another_field).await,
        Err(RegistrationError::RunLimitDefinitionConflict {
            field: "key_field",
            ..
        })
    ));
    let mut no_field = request.clone();
    no_field.run_limits[0].key_field = None;
    no_field.run_limits[0].scope = RunLimitScope::WholeLimit;
    assert!(matches!(
        register_worker(&mut client, &no_field).await,
        Err(RegistrationError::RunLimitDefinitionConflict {
            field: "key_field",
            ..
        })
    ));
    let mut empty_field = request.clone();
    empty_field.run_limits[0].key_field = Some(String::new());
    assert!(matches!(
        register_worker(&mut client, &empty_field).await,
        Err(RegistrationError::InvalidDeclaration(_))
    ));
}

fn scoped_limit(name: &str, scope: RunLimitScope) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: 2,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: match scope {
            RunLimitScope::InputField => Some("tenant".to_owned()),
            RunLimitScope::WholeLimit | RunLimitScope::CreatingRun => None,
        },
        scope,
    }
}

#[tokio::test]
async fn the_scope_of_a_limit_is_the_input_field_exactly_when_it_has_a_key_field() {
    let db = crate::test_support::installed_database().await;
    let client = db.connect().await;
    let insert = |scope: i16, key_field: Option<&'static str>, id: i32| {
        let client = &client;
        async move {
            client
                .execute(
                    "INSERT INTO perennial.perennial_run_limits \
                     (run_limit_id, max_open, initial_max_open, when_full, name, key_field, scope) \
                     VALUES ($1, 1, 1, 1, $2, $3, $4)",
                    &[&id, &format!("lim.{id}"), &key_field, &scope],
                )
                .await
        }
    };
    let refused = |outcome: Result<u64, tokio_postgres::Error>| {
        let error = outcome.expect_err("the CHECK refuses the row");
        error
            .as_db_error()
            .and_then(|db_error| db_error.constraint().map(str::to_owned))
            .or_else(|| Some(format!("{error:?}")))
    };
    let check = Some("perennial_run_limits_scope_matches_key_field".to_owned());

    assert_eq!(
        refused(insert(2, None, 1).await),
        check,
        "input field without a field"
    );
    assert_eq!(
        refused(insert(1, Some("tenant"), 2).await),
        check,
        "whole limit with a field"
    );
    assert_eq!(
        refused(insert(3, Some("tenant"), 3).await),
        check,
        "creating run with a field"
    );
    assert_eq!(
        refused(insert(4, None, 4).await),
        check,
        "a scope outside 1 to 3"
    );
    for (scope, key_field, id) in [(1, None, 5), (2, Some("tenant"), 6), (3, None, 7)] {
        insert(scope, key_field, id).await.expect("a fitting row");
    }
}

#[tokio::test]
async fn a_registration_that_finds_another_scope_for_a_limit_is_refused() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut request = empty_request("limit-scope-worker");
    request.queues.push(uncapped_queue("default", 50));
    request
        .run_limits
        .push(scoped_limit("lim.scoped", RunLimitScope::WholeLimit));
    register_worker(&mut client, &request).await.unwrap();
    let stored: i16 = client
        .query_one(
            "SELECT scope FROM perennial.perennial_run_limits WHERE name = 'lim.scoped'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(stored, RunLimitScope::WholeLimit.as_i16());

    let mut another = request.clone();
    another.run_limits[0] = scoped_limit("lim.scoped", RunLimitScope::CreatingRun);
    assert!(matches!(
        register_worker(&mut client, &another).await,
        Err(RegistrationError::RunLimitDefinitionConflict { field: "scope", .. })
    ));

    let mut field_without_scope = request.clone();
    field_without_scope.run_limits[0].key_field = Some("tenant".to_owned());
    assert!(matches!(
        register_worker(&mut client, &field_without_scope).await,
        Err(RegistrationError::InvalidDeclaration(_))
    ));
    let mut scope_without_field = request.clone();
    scope_without_field.run_limits[0].scope = RunLimitScope::InputField;
    assert!(matches!(
        register_worker(&mut client, &scope_without_field).await,
        Err(RegistrationError::InvalidDeclaration(_))
    ));
}

#[tokio::test]
async fn a_binding_of_another_scope_than_its_limit_is_refused_for_a_task_and_a_workflow_version() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut limits = empty_request("binding-scope-worker");
    limits.queues.push(uncapped_queue("default", 50));
    limits
        .run_limits
        .push(scoped_limit("lim.whole", RunLimitScope::WholeLimit));
    register_worker(&mut client, &limits).await.unwrap();

    let mut task_request = limits.clone();
    let mut task = queued_task("task.bound", "default", ExecutionMode::Isolated);
    task.set_run_limit(Some(RunLimitBinding {
        limit_name: "lim.whole".to_owned(),
        scope: RunLimitScope::CreatingRun,
    }));
    task_request.tasks.push(task);
    assert!(matches!(
        register_worker(&mut client, &task_request).await,
        Err(RegistrationError::RunLimitBindingScopeConflict {
            limit_scope: RunLimitScope::WholeLimit,
            binding_scope: RunLimitScope::CreatingRun,
            ..
        })
    ));

    let mut version_request = limits.clone();
    version_request
        .workflows
        .push(simple_workflow("wf.bound", WorkflowForm::DurableFunction));
    let mut version = simple_version("wf.bound", 1, "default", ExecutionMode::Isolated);
    version.run_limit = Some(RunLimitBinding {
        limit_name: "lim.whole".to_owned(),
        scope: RunLimitScope::InputField,
    });
    version_request.workflow_versions.push(version);
    assert!(matches!(
        register_worker(&mut client, &version_request).await,
        Err(RegistrationError::RunLimitBindingScopeConflict {
            limit_scope: RunLimitScope::WholeLimit,
            binding_scope: RunLimitScope::InputField,
            ..
        })
    ));
}

/// The constraint that refused `outcome`, or its text when no constraint did.
fn refusing_constraint(outcome: Result<u64, tokio_postgres::Error>) -> String {
    let error = outcome.expect_err("the database refuses the row");
    error
        .as_db_error()
        .and_then(|db_error| db_error.constraint().map(str::to_owned))
        .unwrap_or_else(|| format!("{error:?}"))
}

#[tokio::test]
async fn the_database_refuses_a_binding_row_that_stores_another_scope_than_its_limit() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut request = empty_request("binding-key-worker");
    request.queues.push(uncapped_queue("default", 50));
    request
        .run_limits
        .push(scoped_limit("lim.whole", RunLimitScope::WholeLimit));
    let mut task = queued_task("task.bound", "default", ExecutionMode::Isolated);
    task.set_run_limit(Some(RunLimitBinding {
        limit_name: "lim.whole".to_owned(),
        scope: RunLimitScope::WholeLimit,
    }));
    request.tasks.push(task);
    request
        .workflows
        .push(simple_workflow("wf.bound", WorkflowForm::DurableFunction));
    let mut version = simple_version("wf.bound", 1, "default", ExecutionMode::Isolated);
    version.run_limit = Some(RunLimitBinding {
        limit_name: "lim.whole".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    request.workflow_versions.push(version);
    register_worker(&mut client, &request).await.unwrap();

    let creating_run = RunLimitScope::CreatingRun.as_i16();
    let task_refusal = client
        .execute(
            "UPDATE perennial.perennial_task_names SET run_limit_scope = $1 WHERE name = 'task.bound'",
            &[&creating_run],
        )
        .await;
    assert_eq!(
        refusing_constraint(task_refusal),
        "perennial_task_names_run_limit_fkey"
    );
    let version_refusal = client
        .execute(
            "UPDATE perennial.perennial_workflow_versions SET run_limit_scope = $1",
            &[&creating_run],
        )
        .await;
    assert_eq!(
        refusing_constraint(version_refusal),
        "perennial_workflow_versions_run_limit_fkey"
    );
    let limit_refusal = client
        .execute(
            "UPDATE perennial.perennial_run_limits SET scope = $1 WHERE name = 'lim.whole'",
            &[&creating_run],
        )
        .await;
    assert_eq!(
        refusing_constraint(limit_refusal),
        "perennial_task_names_run_limit_fkey"
    );
}

#[tokio::test]
async fn a_new_version_stores_its_registration_time_and_a_repeat_keeps_it() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut request = empty_request("registered-at-worker");
    request.queues.push(uncapped_queue("default", 50));
    request.tasks.push(queued_task(
        "task.hooked",
        "default",
        ExecutionMode::Isolated,
    ));
    request
        .workflows
        .push(simple_workflow("wf.timed", WorkflowForm::Graph));
    // A version with a run hook is written by the insert and then by the
    // update that attaches its hook targets: both writes leave the time of
    // the registration in `registered_at`.
    let mut version = simple_version("wf.timed", 1, "default", ExecutionMode::SharedAsync);
    version.run_hooks.push(HookTargetSpec::Task {
        task_name: "task.hooked".to_owned(),
        deadline: EndHookDeadline::AfterEnd(Duration::from_secs(60)),
    });
    request.workflow_versions.push(version);
    register_worker(&mut client, &request).await.unwrap();
    let read = |client: Client| async move {
        client
            .query_one(
                "SELECT registered_at, hook_target_ids IS NOT NULL AS hooked \
                 FROM perennial.perennial_workflow_versions",
                &[],
            )
            .await
            .unwrap()
    };
    let first = read(db.connect().await).await;
    assert!(
        first.get::<_, bool>("hooked"),
        "the version holds its hook targets"
    );
    let first_at: chrono::DateTime<chrono::Utc> = first.get("registered_at");
    let age = chrono::Utc::now() - first_at;
    assert!(
        age >= chrono::TimeDelta::seconds(-5) && age <= chrono::TimeDelta::seconds(300),
        "the registration time is the time of the registration, got {first_at}"
    );
    register_worker(&mut client, &request).await.unwrap();
    let second = read(db.connect().await).await;
    assert_eq!(
        second.get::<_, chrono::DateTime<chrono::Utc>>("registered_at"),
        first_at,
        "a repeated registration does not change the time"
    );
}

#[test]
fn a_registration_that_declares_an_error_code_outside_the_error_code_text_is_refused_by_name() {
    let longest = "C".repeat(64);
    let mut accepted = empty_request("code-shape-accepted");
    accepted.error_codes = vec![longest.clone(), "A".to_owned(), "RATE_LIMITED_2".to_owned()];
    assert!(validate_registration_request(&accepted).is_ok());

    let over_bound = "C".repeat(65);
    for refused_code in [
        over_bound.as_str(),
        "",
        "rate_limited",
        "RATE-LIMITED",
        "RATE LIMITED",
    ] {
        let mut request = empty_request("code-shape-refused");
        request.error_codes = vec!["FINE".to_owned(), refused_code.to_owned()];
        match validate_registration_request(&request) {
            Err(RegistrationError::InvalidDeclaration(text)) => {
                assert!(text.starts_with("error code"), "{text}");
            }
            other => panic!("the code {refused_code:?} is not refused by name: {other:?}"),
        }
    }
}

#[tokio::test]
async fn the_stored_catalog_of_error_codes_holds_every_code_that_the_engine_writes_and_refuses_a_text_outside_the_error_code_text(
) {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut request = empty_request("engine-codes-worker");
    request.error_codes = perennial_core_model::catalog::engine_written_error_codes()
        .into_iter()
        .map(str::to_owned)
        .collect();
    let ids = register_worker(&mut client, &request)
        .await
        .expect("every engine-written code registers");
    assert_eq!(ids.error_codes.len(), request.error_codes.len());

    let refused = client
        .execute(
            "INSERT INTO perennial.perennial_error_codes (error_code_id, code) VALUES (900000, $1)",
            &[&"C".repeat(65)],
        )
        .await
        .expect_err("the check refuses a code of 65 bytes");
    let constraint = refused
        .as_db_error()
        .and_then(|database_error| database_error.constraint().map(str::to_owned));
    assert_eq!(
        constraint.as_deref(),
        Some("perennial_error_codes_code_shape")
    );
}

// ---------------------------------------------------------------------------
// Declarations that a rule of the client check refuses first
// ---------------------------------------------------------------------------

fn refused_rule(error: RegistrationError) -> CheckProblemCode {
    match error {
        RegistrationError::RefusedByCheckRule { rule, .. } => rule,
        other => panic!("expected a refusal by a check rule, got {other:?}"),
    }
}

#[test]
fn a_workflow_declared_twice_in_one_form_is_refused_by_the_name_rule() {
    let mut req = empty_request("twice");
    req.workflows = vec![
        simple_workflow("wf.dup", WorkflowForm::Graph),
        simple_workflow("wf.dup", WorkflowForm::Graph),
    ];
    let error = validate_registration_request(&req).expect_err("a repeated workflow");
    assert_eq!(refused_rule(error), CheckProblemCode::WorkflowNameRepeated);
}

#[test]
fn a_workflow_declared_in_two_forms_is_refused_by_the_form_rule() {
    let mut req = empty_request("two-forms");
    req.workflows = vec![
        simple_workflow("wf.dup", WorkflowForm::Graph),
        simple_workflow("wf.dup", WorkflowForm::DurableFunction),
    ];
    let error = validate_registration_request(&req).expect_err("a workflow in two forms");
    assert_eq!(refused_rule(error), CheckProblemCode::WorkflowFormMismatch);
}

#[test]
fn a_version_of_another_form_than_its_workflow_is_refused_by_the_form_rule() {
    let graph = simple_version("wf.long_hook", 1, "default", ExecutionMode::Isolated);
    let error = check_version_form(&graph, WorkflowForm::DurableFunction)
        .expect_err("a graph version of a durable function");
    assert_eq!(refused_rule(error), CheckProblemCode::WorkflowFormMismatch);
    assert!(check_version_form(&graph, WorkflowForm::Graph).is_ok());
}

#[test]
fn a_schedule_priority_outside_the_range_is_refused_by_the_bound_rule() {
    let mut req = empty_request("priority");
    req.retention_classes = vec![RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Forever,
    }];
    req.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(vec![
        CodeScheduleDeclaration {
            name: "s".to_owned(),
            target: ScheduleTargetSpec::Task {
                task_name: "t".to_owned(),
                priority: Some(101),
                deadline_after: None,
                retention: RetentionKind::Forever,
            },
            pattern: perennial_core_model::core::SchedulePattern::Interval(
                perennial_core_model::core::IntervalSchedule {
                    every: Duration::from_secs(60),
                },
            ),
            time_zone: "UTC".to_owned(),
            catch_up: 1,
            input: b"{}".to_vec(),
        },
    ]);
    let error = validate_registration_request(&req).expect_err("a priority above 100");
    assert_eq!(refused_rule(error), CheckProblemCode::ValueOutOfBound);
}

fn database_step_task(name: &str) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        placement: TaskPlacement::DatabaseStep,
        options: TaskOptionsSpec::from_encoded(b"database-step-options".to_vec()),
        published_value_names: vec![],
    }
}

#[tokio::test]
async fn a_run_hook_on_a_database_step_task_is_refused_by_the_hook_rule() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut req = empty_request("hook-step");
    req.queues.push(uncapped_queue("default", 50));
    req.tasks.push(database_step_task("task.step"));
    let mut hooked = simple_version("wf.long_hook", 1, "default", ExecutionMode::Isolated);
    hooked.run_hooks = vec![HookTargetSpec::Task {
        task_name: "task.step".to_owned(),
        deadline: EndHookDeadline::NoDeadline,
    }];
    req.workflows
        .push(simple_workflow("wf.long_hook", WorkflowForm::Graph));
    req.workflow_versions.push(hooked);
    let error = register_worker(&mut client, &req)
        .await
        .expect_err("a hook on a database step task");
    assert_eq!(
        refused_rule(error),
        CheckProblemCode::EndHookTargetNotQueuedTask
    );
    db.drop().await;
}

#[tokio::test]
async fn a_schedule_on_a_database_step_task_is_refused_by_the_schedule_rule() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut req = empty_request("schedule-step");
    req.queues.push(uncapped_queue("default", 50));
    req.retention_classes = vec![RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Forever,
    }];
    req.tasks.push(database_step_task("task.step"));
    req.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(vec![
        CodeScheduleDeclaration {
            name: "s".to_owned(),
            target: ScheduleTargetSpec::Task {
                task_name: "task.step".to_owned(),
                priority: None,
                deadline_after: None,
                retention: RetentionKind::Forever,
            },
            pattern: perennial_core_model::core::SchedulePattern::Interval(
                perennial_core_model::core::IntervalSchedule {
                    every: Duration::from_secs(60),
                },
            ),
            time_zone: "UTC".to_owned(),
            catch_up: 1,
            input: b"{}".to_vec(),
        },
    ]);
    let error = register_worker(&mut client, &req)
        .await
        .expect_err("a schedule on a database step task");
    assert_eq!(
        refused_rule(error),
        CheckProblemCode::ScheduleTargetNotQueuedTask
    );
    db.drop().await;
}

/// The live bound and the seed of the run limit `lim.seed`.
async fn seeds_of_the_limit(client: &tokio_postgres::Client) -> (i32, i32) {
    let row = client
        .query_one(
            "SELECT max_open, initial_max_open FROM perennial.perennial_run_limits \
             WHERE name = 'lim.seed'",
            &[],
        )
        .await
        .expect("the run limit row");
    (row.get(0), row.get(1))
}

#[tokio::test]
async fn the_seed_of_a_run_limit_is_written_once_and_a_later_registration_never_changes_it() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let limit_of = |seed: i32| RunLimitDeclaration {
        name: "lim.seed".to_owned(),
        initial_max_open: seed,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    };
    let mut first = empty_request("seed-first");
    first.run_limits.push(limit_of(5));
    register_worker(&mut client, &first)
        .await
        .expect("the first registration");
    assert_eq!(seeds_of_the_limit(&client).await, (5, 5));

    client
        .execute(
            "UPDATE perennial.perennial_run_limits SET max_open = 8 WHERE name = 'lim.seed'",
            &[],
        )
        .await
        .expect("an operator raises the bound");
    let mut second = empty_request("seed-second");
    second.run_limits.push(limit_of(3));
    register_worker(&mut client, &second)
        .await
        .expect("the second registration");
    assert_eq!(
        seeds_of_the_limit(&client).await,
        (8, 5),
        "the bound is the operator's and the seed is the first one"
    );
    db.drop().await;
}

/// The declared options of a shared async task with a timeout of 5 s and no
/// retry.
fn shared_async_options(
    timeout_micros: perennial_core_model::core::task::declared_options::DeclaredMicroseconds,
) -> perennial_core_model::core::task::declared_options::DeclaredTaskOptions {
    use perennial_core_model::core::task::declared_options::{
        DeclaredMicroseconds, DeclaredRetry, DeclaredTaskOptions, RetryCodeScope,
    };
    DeclaredTaskOptions {
        task_name: "t.shared".to_owned(),
        queue: "default".to_owned(),
        execution: perennial_core_model::core::task::ExecutionMode::SharedAsync,
        timeout_micros,
        cancel_grace_micros: DeclaredMicroseconds::NotSet,
        retry: DeclaredRetry::NoRetry,
        retry_codes: RetryCodeScope::AnyCustomCode,
        output_limit: perennial_core_model::core::task::TaskOutputLimit::NotDeclared,
    }
}

#[test]
fn declared_task_options_give_the_stored_options_text_that_the_worker_reads() {
    use perennial_core_model::core::task::declared_options::DeclaredMicroseconds;
    let spec =
        TaskOptionsSpec::of_declared(shared_async_options(DeclaredMicroseconds::Set(5_000_000)))
            .expect("the declaration passes");
    let stored: serde_json::Value =
        serde_json::from_slice(&spec.encoded).expect("the stored options are JSON");
    assert_eq!(stored["execution"], "SHARED_ASYNC");
    assert_eq!(stored["timeout_micros"], 5_000_000);
    assert_eq!(stored["retry_policy"], serde_json::Value::Null);
    assert_eq!(
        stored["cancel_grace_micros"],
        perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS
    );
    assert_eq!(spec, TaskOptionsSpec::from_encoded(spec.encoded.clone()));
}

#[test]
fn declared_task_options_that_break_a_rule_give_every_refusal() {
    use perennial_core_model::core::task::declared_options::{
        DeclaredMicroseconds, DeclaredOptionRefusal,
    };
    let refused = TaskOptionsSpec::of_declared(shared_async_options(DeclaredMicroseconds::NotSet))
        .expect_err("a shared async task needs a timeout");
    assert!(
        matches!(
            refused.as_slice(),
            [DeclaredOptionRefusal::SharedClassWithoutTimeout {
                execution: perennial_core_model::core::task::ExecutionMode::SharedAsync
            }]
        ),
        "{refused:?}"
    );
}

#[tokio::test]
async fn code_schedule_registration_computes_digest_hash_encoded_input_and_db_clock_next_fire_at() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;

    // Pin the clock of the database to a fixed future time, to prove that next_fire_at uses it
    // rather than the wall clock. The transaction began an hour earlier: it waited for the
    // registry order lock.
    let pinned_clock = Utc.with_ymd_and_hms(2031, 4, 15, 10, 0, 0).unwrap();
    client
        .batch_execute(
            "CREATE OR REPLACE FUNCTION perennial.perennial_now() RETURNS timestamptz \
             LANGUAGE sql STABLE AS $$ SELECT '2031-04-15T09:00:00Z'::timestamptz $$; \
             CREATE OR REPLACE FUNCTION perennial.perennial_clock_timestamp() RETURNS timestamptz \
             LANGUAGE sql VOLATILE AS $$ SELECT '2031-04-15T10:00:00Z'::timestamptz $$",
        )
        .await
        .expect("pin the clock of the database");

    let task_rc = RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    };
    let pattern = perennial_core_model::core::SchedulePattern::Interval(
        perennial_core_model::core::IntervalSchedule {
            every: Duration::from_secs(300),
        },
    );
    let plain_input = b"{\"order\":42}".to_vec();

    let mut req = empty_request("sched-builder-worker");
    req.retention_classes.push(task_rc);
    req.queues.push(uncapped_queue("default", 50));
    req.tasks.push(queued_task(
        "t.scheduled",
        "default",
        ExecutionMode::Isolated,
    ));
    req.code_schedules
        .listed_mut()
        .push(CodeScheduleDeclaration {
            name: "sched.from_v9".to_owned(),
            target: ScheduleTargetSpec::Task {
                task_name: "t.scheduled".to_owned(),
                priority: Some(25),
                deadline_after: Some(Duration::from_secs(600)),
                retention: task_rc.kind,
            },
            pattern: pattern.clone(),
            time_zone: "UTC".to_owned(),
            catch_up: 2,
            input: plain_input.clone(),
        });

    let ids = register_worker(&mut client, &req)
        .await
        .expect("v9 code schedule registers cleanly");
    let sched_id = *ids.schedule_names.get("sched.from_v9").unwrap();
    let rc_id = *ids.retention_classes.get(&task_rc).unwrap();

    let def_row = client
        .query_one(
            "SELECT request_digest, input, pattern, time_zone \
             FROM perennial.perennial_schedule_definitions WHERE schedule_name_id = $1",
            &[&sched_id],
        )
        .await
        .unwrap();
    let stored_digest: Uuid = def_row.get(0);
    let stored_input: Vec<u8> = def_row.get(1);
    let stored_pattern: String = def_row.get(2);
    let stored_tz: String = def_row.get(3);

    let expected_digest = crate::history::identity::fingerprint::schedule_task_request_digest(
        "t.scheduled",
        &plain_input,
        Some(25),
        Some(600_000_000),
        rc_id,
    );
    assert_eq!(stored_digest, expected_digest);
    assert_eq!(
        stored_input[0],
        perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN
    );
    assert_eq!(&stored_input[1..], plain_input.as_slice());
    assert_eq!(
        stored_pattern,
        perennial_core_model::core::schedule_times::canonical_pattern_text(&pattern).unwrap()
    );
    assert_eq!(stored_tz, "UTC");

    let state_row = client
        .query_one(
            "SELECT next_fire_at, config_hash \
             FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1",
            &[&sched_id],
        )
        .await
        .unwrap();
    let stored_next_fire: chrono::DateTime<Utc> = state_row.get(0);
    let stored_hash: Vec<u8> = state_row.get(1);

    let expected_next_fire = perennial_core_model::core::schedule_times::initial_next_fire_at(
        &pattern,
        pinned_clock,
        "UTC",
    )
    .unwrap()
    .unwrap();
    let expected_hash = perennial_core_model::core::schedule_digest::config_digest(&pattern, "UTC");
    assert_eq!(stored_next_fire, expected_next_fire);
    assert_eq!(stored_hash, expected_hash.to_vec());

    db.drop().await;
}

// ---------------------------------------------------------------------------
// The offline run-limit wait check and the registration check agree
// ---------------------------------------------------------------------------

/// One workflow version of an agreement case: its limit, its step targets and its observed targets.
struct AgreementVersion {
    workflow: &'static str,
    limit: Option<&'static str>,
    steps: Vec<WaitTarget>,
    observed: Vec<WaitTarget>,
}

/// A set of definitions that the offline check and the registration both judge.
struct AgreementCase {
    label: &'static str,
    /// Limit name and scope; every limit allows one open run.
    limits: Vec<(&'static str, RunLimitScope)>,
    /// Task name and its limit.
    tasks: Vec<(&'static str, Option<&'static str>)>,
    versions: Vec<AgreementVersion>,
}

fn limit_binding(case: &AgreementCase, name: &'static str) -> RunLimitBinding {
    let scope = case
        .limits
        .iter()
        .find(|(limit, _)| *limit == name)
        .map(|(_, scope)| *scope)
        .expect("a binding names a limit of the case");
    RunLimitBinding {
        limit_name: name.to_owned(),
        scope,
    }
}

fn agreement_request(case: &AgreementCase) -> RegistrationRequest {
    let mut request = empty_request(case.label);
    request.queues.push(uncapped_queue("default", 50));
    for (name, scope) in &case.limits {
        request.run_limits.push(RunLimitDeclaration {
            name: (*name).to_owned(),
            initial_max_open: 5,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: *scope,
        });
    }
    for (name, limit) in &case.tasks {
        let mut task = queued_task(name, "default", ExecutionMode::Isolated);
        task.set_run_limit(limit.map(|limit| limit_binding(case, limit)));
        request.tasks.push(task);
    }
    for version in &case.versions {
        request.workflows.push(simple_workflow(
            version.workflow,
            WorkflowForm::DurableFunction,
        ));
        let mut declared = simple_version(version.workflow, 1, "default", ExecutionMode::Isolated);
        declared.run_limit = version.limit.map(|limit| limit_binding(case, limit));
        declared.step_definitions = version.steps.clone();
        declared
            .observed_definitions_mut()
            .extend(version.observed.clone());
        request.workflow_versions.push(declared);
    }
    request
}

fn offline_definitions(
    request: &RegistrationRequest,
) -> perennial_core_model::core::declarations::AppDefinitions {
    perennial_core_model::core::declarations::AppDefinitions {
        queues: Vec::new(),
        retention_classes: request.retention_classes.clone(),
        error_codes: request.error_codes.clone(),
        run_limits: request.run_limits.clone(),
        tasks: request.tasks.clone(),
        workflows: request.workflows.clone(),
        workflow_versions: request.workflow_versions.clone(),
        code_schedules: request.code_schedules.clone(),
        cluster_settings: request.cluster_settings.clone(),
    }
}

/// The `(held, waited for)` pairs that a registration names in its refusal.
fn refused_pairs(cycle: &str) -> std::collections::BTreeSet<(String, String)> {
    cycle
        .split("; ")
        .map(|pair| {
            let (held, waited) = pair
                .split_once(" -> ")
                .expect("the refusal text lists `a -> b` pairs");
            (held.to_owned(), waited.to_owned())
        })
        .collect()
}

fn wf(name: &'static str) -> WaitTarget {
    WaitTarget::Workflow(name.to_owned())
}

fn tk(name: &'static str) -> WaitTarget {
    WaitTarget::Task(name.to_owned())
}

fn agreement_cases() -> Vec<AgreementCase> {
    use perennial_core_model::core::declarations::RunLimitScope::{CreatingRun, WholeLimit};
    vec![
        AgreementCase {
            label: "no-limits",
            limits: vec![],
            tasks: vec![("t.none", None)],
            versions: vec![AgreementVersion {
                workflow: "w.none",
                limit: None,
                steps: vec![tk("t.none")],
                observed: vec![],
            }],
        },
        AgreementCase {
            label: "direct",
            limits: vec![("l.direct", WholeLimit)],
            tasks: vec![("t.direct", Some("l.direct"))],
            versions: vec![AgreementVersion {
                workflow: "w.direct",
                limit: Some("l.direct"),
                steps: vec![tk("t.direct")],
                observed: vec![],
            }],
        },
        AgreementCase {
            label: "through-a-limited-workflow",
            limits: vec![("l.one", WholeLimit), ("l.two", WholeLimit)],
            tasks: vec![("t.one", Some("l.one"))],
            versions: vec![
                AgreementVersion {
                    workflow: "w.one",
                    limit: Some("l.one"),
                    steps: vec![wf("w.two")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.two",
                    limit: Some("l.two"),
                    steps: vec![tk("t.one")],
                    observed: vec![],
                },
            ],
        },
        AgreementCase {
            label: "through-an-unlimited-workflow",
            limits: vec![("l.through", WholeLimit)],
            tasks: vec![("t.through", Some("l.through"))],
            versions: vec![
                AgreementVersion {
                    workflow: "w.holder",
                    limit: Some("l.through"),
                    steps: vec![wf("w.middle")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.middle",
                    limit: None,
                    steps: vec![tk("t.through")],
                    observed: vec![],
                },
            ],
        },
        AgreementCase {
            label: "unlimited-parent-limited-child",
            limits: vec![("l.child", WholeLimit)],
            tasks: vec![("t.child", None)],
            versions: vec![
                AgreementVersion {
                    workflow: "w.parent",
                    limit: None,
                    steps: vec![wf("w.child")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.child",
                    limit: Some("l.child"),
                    steps: vec![tk("t.child")],
                    observed: vec![],
                },
            ],
        },
        AgreementCase {
            label: "limited-child-waits-for-its-unlimited-parent",
            limits: vec![("l.back", WholeLimit)],
            tasks: vec![],
            versions: vec![
                AgreementVersion {
                    workflow: "w.top",
                    limit: None,
                    steps: vec![wf("w.under")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.under",
                    limit: Some("l.back"),
                    steps: vec![wf("w.top")],
                    observed: vec![],
                },
            ],
        },
        AgreementCase {
            label: "tree-safe-self-child",
            limits: vec![("l.tree", CreatingRun)],
            tasks: vec![],
            versions: vec![AgreementVersion {
                workflow: "w.tree",
                limit: Some("l.tree"),
                steps: vec![wf("w.tree")],
                observed: vec![],
            }],
        },
        AgreementCase {
            label: "observed-self-child",
            limits: vec![("l.seen", CreatingRun)],
            tasks: vec![],
            versions: vec![AgreementVersion {
                workflow: "w.seen",
                limit: Some("l.seen"),
                steps: vec![],
                observed: vec![wf("w.seen")],
            }],
        },
        AgreementCase {
            label: "whole-limit-parent-of-creating-run-child",
            limits: vec![("l.outer", WholeLimit), ("l.inner", CreatingRun)],
            tasks: vec![],
            versions: vec![
                AgreementVersion {
                    workflow: "w.outer",
                    limit: Some("l.outer"),
                    steps: vec![wf("w.inner")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.inner",
                    limit: Some("l.inner"),
                    steps: vec![],
                    observed: vec![],
                },
            ],
        },
        AgreementCase {
            label: "creating-run-child-waits-for-whole-limit-parent",
            limits: vec![("l.up", WholeLimit), ("l.down", CreatingRun)],
            tasks: vec![],
            versions: vec![
                AgreementVersion {
                    workflow: "w.up",
                    limit: Some("l.up"),
                    steps: vec![wf("w.down")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.down",
                    limit: Some("l.down"),
                    steps: vec![wf("w.up")],
                    observed: vec![],
                },
            ],
        },
    ]
}

#[tokio::test]
async fn offline_wait_cycle_check_and_registration_name_the_same_limit_pairs_for_every_case() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut refused = 0_usize;
    let mut accepted = 0_usize;
    for case in agreement_cases() {
        let request = agreement_request(&case);
        let offline = crate::check::rules::closing_limit_edges(
            &perennial_core_model::check_words::declared::DeclaredDefinitions::widened_for_test(
                &offline_definitions(&request),
            ),
        );
        let registered = register_worker(&mut client, &request).await;
        match registered {
            Ok(_) => {
                accepted += 1;
                assert!(
                    offline.is_empty(),
                    "case {}: registration accepted, the offline check named {offline:?}",
                    case.label
                );
            }
            Err(RegistrationError::RunLimitWaitCycle { cycle }) => {
                refused += 1;
                assert_eq!(
                    offline,
                    refused_pairs(&cycle),
                    "case {}: the pairs of the offline check and of the registration differ",
                    case.label
                );
            }
            Err(other) => panic!("case {}: unexpected refusal {other:?}", case.label),
        }
    }
    assert_eq!(
        (accepted, refused),
        (4, 6),
        "the cases must cover both answers"
    );
    db.drop().await;
}

// ---------------------------------------------------------------------------
// One owner per bound
// ---------------------------------------------------------------------------

/// Each bound of the registry has one owner: `broker::registries` for the
/// four registry bounds, `core::task::execution` for the cancel grace. The
/// unsigned form in `core::defaults` and `worker::retry` is derived from the
/// owner, so it holds the owner's value by construction.
#[test]
fn each_registry_bound_has_one_owner_and_its_unsigned_form_is_derived_from_it() {
    use perennial_core_model::core::defaults;
    use perennial_core_model::core::task::execution;

    assert_eq!(
        defaults::STORED_VALUE_MIN_BYTES,
        STORED_VALUE_MIN_BYTES.unsigned_abs()
    );
    assert_eq!(
        defaults::BATCHES_AT_ONCE_MAXIMUM,
        BATCHES_AT_ONCE_MAXIMUM.unsigned_abs()
    );
    assert_eq!(
        defaults::RUN_LIMIT_MAXIMUM,
        RUN_LIMIT_MAXIMUM.unsigned_abs()
    );
    assert_eq!(
        defaults::RETENTION_PERIOD_MAXIMUM_DAYS,
        RETENTION_PERIOD_MAXIMUM.unsigned_abs()
    );
    assert_eq!(
        perennial_core_model::core::task::retry::MIN_CANCEL_GRACE_MICROS,
        execution::MIN_CANCEL_GRACE_MICROS.unsigned_abs()
    );
    // The stored value maximum has one definition that the registry re-exports.
    assert_eq!(STORED_VALUE_MAXIMUM, defaults::STORED_VALUE_MAXIMUM);
}

/// The owner values are the bounds that the schema checks enforce: a value
/// of the registry that the check refuses, or the reverse, would split the
/// bound in two.
#[tokio::test]
async fn the_registry_bounds_are_the_bounds_of_the_schema_checks() {
    let db = crate::test_support::installed_database().await;
    let client = db.connect().await;
    let definition = |table: &'static str, name: &'static str| {
        crate::test_support::schema_rules::rule_expression(&client, table, name)
    };
    let stored = definition(
        "perennial_cluster_settings",
        "perennial_cluster_settings_stored_value_limit_range",
    )
    .await;
    assert!(
        stored.contains(&STORED_VALUE_MIN_BYTES.to_string()),
        "{stored}"
    );
    assert!(
        stored.contains(&STORED_VALUE_MAXIMUM.to_string()),
        "{stored}"
    );
    let max_open = definition(
        "perennial_run_limits",
        "perennial_run_limits_max_open_range",
    )
    .await;
    assert!(
        max_open.contains(&RUN_LIMIT_MAXIMUM.to_string()),
        "{max_open}"
    );
    let initial = definition(
        "perennial_run_limits",
        "perennial_run_limits_initial_max_open_range",
    )
    .await;
    assert!(
        initial.contains(&RUN_LIMIT_MAXIMUM.to_string()),
        "{initial}"
    );
    let retention = definition(
        "perennial_retention_classes",
        "perennial_retention_classes_shape_by_kind",
    )
    .await;
    assert!(
        retention.contains(&RETENTION_PERIOD_MAXIMUM.to_string()),
        "{retention}"
    );
}

#[tokio::test]
async fn a_registration_refuses_a_missing_or_unregistered_retention_class() {
    let db = crate::test_support::installed_database().await;
    let mut admin = db.connect().await;

    let mut missing_task_ret = empty_request("missing-task-ret");
    missing_task_ret.queues.push(uncapped_queue("default", 50));
    let mut bad_task = queued_task("t.no_ret", "default", ExecutionMode::SharedAsync);
    if let TaskPlacement::Queued { retention, .. } = &mut bad_task.placement {
        *retention = None;
    }
    missing_task_ret.tasks.push(bad_task.clone());
    assert!(matches!(
        register_worker(&mut admin, &missing_task_ret).await,
        Err(RegistrationError::RetentionClassNotRegistered { .. })
    ));

    let mut unlisted_task_ret = empty_request("unlisted-task-ret");
    unlisted_task_ret.queues.push(uncapped_queue("default", 50));
    let mut unlisted_task = queued_task("t.unlisted_ret", "default", ExecutionMode::SharedAsync);
    if let TaskPlacement::Queued { retention, .. } = &mut unlisted_task.placement {
        *retention = Some(RetentionKind::Period { days: 99 });
    }
    unlisted_task_ret.tasks.push(unlisted_task.clone());
    assert!(matches!(
        register_worker(&mut admin, &unlisted_task_ret).await,
        Err(RegistrationError::RetentionClassNotRegistered { .. })
    ));

    let mut missing_wf_ret = empty_request("missing-wf-ret");
    missing_wf_ret.queues.push(uncapped_queue("wakeups", 50));
    missing_wf_ret
        .workflows
        .push(simple_workflow("wf.no_ret", WorkflowForm::DurableFunction));
    let mut bad_wf = simple_version("wf.no_ret", 1, "wakeups", ExecutionMode::SharedAsync);
    bad_wf.retention = None;
    missing_wf_ret.workflow_versions.push(bad_wf);
    assert!(matches!(
        register_worker(&mut admin, &missing_wf_ret).await,
        Err(RegistrationError::RetentionClassNotRegistered { .. })
    ));

    db.drop().await;
}

#[tokio::test]
async fn a_reregistered_workflow_version_takes_the_new_declared_retention_class() {
    let db = crate::test_support::installed_database().await;
    let mut admin = db.connect().await;

    let class_30 = RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Period { days: 30 },
    };
    let mut first = empty_request("wf-ret-first");
    first.queues.push(uncapped_queue("default", 50));
    first
        .workflows
        .push(simple_workflow("wf.ret", WorkflowForm::DurableFunction));
    first.retention_classes.push(class_30);
    first.workflow_versions.push(simple_version(
        "wf.ret",
        1,
        "default",
        ExecutionMode::SharedAsync,
    ));
    let first_ids = register_worker(&mut admin, &first).await.unwrap();
    let version_id = first_ids.workflow_versions[&("wf.ret".to_owned(), 1)];
    let first_class = first_ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Period { days: 14 },
    }];
    let stored_before: i16 = admin
        .query_one(
            "SELECT retention_class_id FROM perennial.perennial_workflow_versions \
             WHERE workflow_version_id = $1",
            &[&version_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(stored_before, first_class);

    let mut second = empty_request("wf-ret-second");
    second.queues.push(uncapped_queue("default", 50));
    second
        .workflows
        .push(simple_workflow("wf.ret", WorkflowForm::DurableFunction));
    second.retention_classes.push(class_30);
    let mut version = simple_version("wf.ret", 1, "default", ExecutionMode::SharedAsync);
    version.retention = Some(RetentionKind::Period { days: 30 });
    second.workflow_versions.push(version);
    let second_ids = register_worker(&mut admin, &second).await.unwrap();
    let new_class = second_ids.retention_classes[&class_30];
    assert_ne!(new_class, first_class);
    let stored_after: i16 = admin
        .query_one(
            "SELECT retention_class_id FROM perennial.perennial_workflow_versions \
             WHERE workflow_version_id = $1",
            &[&version_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(stored_after, new_class);

    db.drop().await;
}

/// The schedule `name` of the task `target`.
fn schedule_of_task(name: &str, target: &str) -> CodeScheduleDeclaration {
    CodeScheduleDeclaration {
        name: name.to_owned(),
        target: ScheduleTargetSpec::Task {
            task_name: target.to_owned(),
            priority: None,
            deadline_after: None,
            retention: RetentionKind::Forever,
        },
        pattern: perennial_core_model::core::SchedulePattern::Interval(
            perennial_core_model::core::IntervalSchedule {
                every: Duration::from_secs(60),
            },
        ),
        time_zone: "UTC".to_owned(),
        catch_up: 1,
        input: b"{}".to_vec(),
    }
}

/// The names of the stored code schedules, each with its set.
async fn stored_code_schedules(client: &tokio_postgres::Client) -> Vec<(String, String)> {
    client
        .query(
            "SELECT d.schedule_set, n.name FROM perennial.perennial_schedule_definitions d \
             JOIN perennial.perennial_schedule_names n USING (schedule_name_id) \
             WHERE d.owner = 1 ORDER BY 1, 2",
            &[],
        )
        .await
        .expect("read the stored code schedules")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// The stored schedule sets, each with the worker that wrote it last.
async fn stored_schedule_sets(client: &tokio_postgres::Client) -> Vec<(String, i32)> {
    client
        .query(
            "SELECT name, registered_by FROM perennial.perennial_schedule_sets ORDER BY name",
            &[],
        )
        .await
        .expect("read the stored schedule sets")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// A registration names its worker as the registrant of its set, also of an
/// empty one. A registration with no set and one with another set leave the row.
#[tokio::test]
async fn a_registration_names_its_worker_as_the_registrant_of_its_schedule_set() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let of = |code_schedules: CodeSchedules| {
        let mut request = empty_request("schedule-set-registrant");
        request.code_schedules = code_schedules;
        request
    };
    let empty_set = |name: &str| {
        CodeSchedules::Set(ScheduleSetDeclaration {
            name: name.to_owned(),
            schedules: Vec::new(),
        })
    };

    let mut workers = Vec::new();
    for code_schedules in [
        CodeSchedules::NoSet,
        empty_set("billing"),
        empty_set("reports"),
        CodeSchedules::NoSet,
        empty_set("reports"),
    ] {
        let ids = register_worker(&mut client, &of(code_schedules))
            .await
            .expect("a worker registers");
        workers.push(ids.worker_id);
        let expected = match workers.as_slice() {
            [_] => vec![],
            [_, billing] => vec![("billing".to_owned(), *billing)],
            [_, billing, reports] | [_, billing, reports, _] | [_, billing, _, _, reports] => vec![
                ("billing".to_owned(), *billing),
                ("reports".to_owned(), *reports),
            ],
            others => panic!("{} registrations", others.len()),
        };
        assert_eq!(stored_schedule_sets(&client).await, expected);
    }
    drop(client);
    db.drop().await;
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(set, name)| ((*set).to_owned(), (*name).to_owned()))
        .collect()
}

/// Two services on one database keep each other's schedules: a registration
/// deletes only schedules of its own set, an empty set removes only its own, a
/// name of another set refuses, and definitions with no set delete nothing.
#[tokio::test]
async fn a_registration_changes_only_the_code_schedules_of_its_own_set() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut base = empty_request("schedule-sets");
    base.retention_classes.push(RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Forever,
    });
    base.queues.push(uncapped_queue("default", 50));
    base.tasks
        .push(queued_task("t.sched", "default", ExecutionMode::Isolated));
    let of_set = |set: &str, names: &[&str]| {
        let mut request = base.clone();
        request.code_schedules = CodeSchedules::Set(ScheduleSetDeclaration {
            name: set.to_owned(),
            schedules: names
                .iter()
                .map(|name| schedule_of_task(name, "t.sched"))
                .collect(),
        });
        request
    };

    for request in [
        of_set("billing", &["invoices", "dunning"]),
        of_set("reports", &["weekly"]),
    ] {
        let _ids = register_worker(&mut client, &request)
            .await
            .expect("a set registers beside the other set");
    }
    let both = pairs(&[
        ("billing", "dunning"),
        ("billing", "invoices"),
        ("reports", "weekly"),
    ]);
    assert_eq!(stored_code_schedules(&client).await, both);

    let refused = register_worker(&mut client, &of_set("reports", &["invoices"]))
        .await
        .expect_err("the name belongs to the set billing");
    assert!(
        matches!(
            &refused,
            RegistrationError::ScheduleNameOwnedByOtherSet { name, declared_set, owner_set }
                if name == "invoices" && declared_set == "reports" && owner_set == "billing"
        ),
        "{refused:?}"
    );
    assert_eq!(stored_code_schedules(&client).await, both);

    let mut no_set = base.clone();
    no_set.code_schedules = CodeSchedules::NoSet;
    let _ids = register_worker(&mut client, &no_set)
        .await
        .expect("definitions with no set register");
    assert_eq!(stored_code_schedules(&client).await, both);

    let _ids = register_worker(&mut client, &of_set("billing", &["invoices"]))
        .await
        .expect("the set drops one schedule");
    assert_eq!(
        stored_code_schedules(&client).await,
        pairs(&[("billing", "invoices"), ("reports", "weekly")])
    );

    let _ids = register_worker(&mut client, &of_set("billing", &[]))
        .await
        .expect("an empty set registers");
    assert_eq!(
        stored_code_schedules(&client).await,
        pairs(&[("reports", "weekly")])
    );

    let _ids = register_worker(&mut client, &of_set("reports", &["invoices", "weekly"]))
        .await
        .expect("a name that its old set lists no more is free");
    assert_eq!(
        stored_code_schedules(&client).await,
        pairs(&[("reports", "invoices"), ("reports", "weekly")])
    );
    drop(client);
    db.drop().await;
}
