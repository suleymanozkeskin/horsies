//! Broker-level root workflow start and start-batch entry points.
//!
//! Delegates atomic transaction execution, advisory lock ordering, run-limit
//! admission, idempotency key resolution, and packed feed event writing to
//! [`crate::workflow_engine::start_statement`].

use crate::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    WorkflowStartBatch, WorkflowStartDeadline, WorkflowStartDue, WorkflowStartItem,
    WorkflowStartValidationError,
};
use crate::workflow_engine::start_statement::{
    start_workflow, start_workflow_batch, StartLimitDisposition, StartMode, StartWorkflowError,
    StartWorkflowItemOutcome,
};

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::Duration;

    use chrono::{DateTime, Utc};
    use uuid::Uuid;

    use super::*;
    use crate::broker::claims::NextDue;
    use crate::broker::core_rows::StatementLog;
    use crate::broker::enqueue_task::{NoticeDrain, ReplayedRunEnd};
    use crate::broker::partition_maintenance::ensure_partition_coverage;
    use crate::broker::pools::core_pool_for_test_url;
    use crate::broker::registries::{
        register_worker, RegistrationError, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE,
        TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
    };
    use crate::broker::repeat::{
        repeat_workflow_start, repeat_workflow_start_batch, LeftOutOptions, NotCommittedCause,
        OutcomeUnknownWorkflowStart, OutcomeUnknownWorkflowStartBatch, RemovedRecord,
        RepeatOutcome,
    };
    use crate::broker::run_limits::{read_next_arrival, run_workflow_arrival_pass};
    use crate::broker::workflow_reads::{
        read_workflow_run, read_workflow_run_events, read_workflow_run_input, WorkflowReadOutcome,
    };
    use crate::history::commands::CoverageOptions;
    use crate::history::enqueue::DeclaredRunLimitBinding;
    use crate::history::reads::DecodedValue;
    use crate::test_support::partitions::covered_workflow_range;
    use crate::test_support::TestDatabase;
    use perennial_core_model::catalog::{
        GraphBuildStage, RunEndKind, WorkflowEventKind, WorkflowRunState,
    };
    use perennial_core_model::core::declarations::{
        ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
        RetentionKind, RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
        SignalDeclaration, WaitTarget, WorkflowDeclaration, WorkflowForm, WorkflowVersionBody,
        WorkflowVersionDeclaration, TEST_DURABLE_SEGMENT_STEPS,
    };
    use perennial_core_model::core::defaults::{
        DEFAULT_MAX_STEPS_PER_SEGMENT, RUN_TO_ARRIVE_NOTICE_PAYLOAD, WAITING_RUNS_NOTICE_CHANNEL,
    };
    use perennial_core_model::core::task::execution::ExecutionMode;
    use perennial_core_model::core::task::SendOnce;
    use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
    use perennial_core_model::core::workflow::{
        WorkflowDefinitionDecl, WorkflowVersionNumber, WorkflowWakeUpPolicy,
    };

    struct XorCodec(u8);

    impl ValueCodec for XorCodec {
        fn encode(&self, data: &[u8], _ctx: &CodecContext) -> Vec<u8> {
            data.iter().map(|b| b ^ self.0).collect()
        }

        fn decode(&self, data: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
            Some(data.iter().map(|b| b ^ self.0).collect())
        }
    }

    struct WorkflowFixture {
        db: TestDatabase,
        pool: Arc<perennial_core_db::db::CorePool>,
        period_class_id: i16,
        forever_class_id: i16,
        wait_limit_id: i32,
        refuse_limit_id: i32,
        worker_id: i32,
    }

    async fn setup_workflow_fixture() -> WorkflowFixture {
        let db = crate::test_support::installed_database().await;
        let mut reg_client = crate::test_support::connect(db.url()).await;

        let period_rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 30 },
        };
        let forever_rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Forever,
        };

        let req = RegistrationRequest {
            worker: WorkerIdentity {
                pid: 4242,
                hostname: "wf-test-host".to_owned(),
                process_name: "wf-test-worker".to_owned(),
                capabilities: vec![1],
                death_span: TEST_DEATH_SPAN,
                settle_span: TEST_SETTLE_SPAN,
                claim_lease: TEST_CLAIM_LEASE,
                configuration: crate::broker::registries::StartedConfiguration::NoProfile,
            },
            prefetch_buffer: 0,
            retention_classes: vec![period_rc, forever_rc],
            error_codes: vec!["APP_ERR".to_owned()],
            queues: vec![QueueDeclaration {
                name: "default".to_owned(),
                priority: 50,
                permit_limit: Some(8),
                stripe_count: Some(2),
            }],
            run_limits: vec![
                RunLimitDeclaration {
                    name: "wf.wait_limit".to_owned(),
                    initial_max_open: 2,
                    place_reuse: None,
                    when_full: RunLimitWhenFull::Wait,
                    key_field: None,
                    scope: RunLimitScope::WholeLimit,
                },
                RunLimitDeclaration {
                    name: "wf.refuse_limit".to_owned(),
                    initial_max_open: 1,
                    place_reuse: None,
                    when_full: RunLimitWhenFull::Refuse,
                    key_field: None,
                    scope: RunLimitScope::WholeLimit,
                },
            ],
            tasks: vec![],
            workflows: vec![
                WorkflowDeclaration {
                    name: "wf.graph".to_owned(),
                    form: WorkflowForm::Graph,
                    signals: vec![],
                    published_value_names: vec!["progress".to_owned()],
                },
                WorkflowDeclaration {
                    name: "wf.durable".to_owned(),
                    form: WorkflowForm::DurableFunction,
                    signals: vec![SignalDeclaration {
                        name: "approved".to_owned(),
                        buffer_limit: 16,
                        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    }],
                    published_value_names: vec!["status".to_owned()],
                },
                WorkflowDeclaration {
                    name: "wf.wait_limited".to_owned(),
                    form: WorkflowForm::DurableFunction,
                    signals: vec![],
                    published_value_names: vec![],
                },
                WorkflowDeclaration {
                    name: "wf.refuse_limited".to_owned(),
                    form: WorkflowForm::Graph,
                    signals: vec![],
                    published_value_names: vec![],
                },
            ],
            workflow_versions: vec![
                WorkflowVersionDeclaration {
                    workflow_name: "wf.graph".to_owned(),
                    body: WorkflowVersionBody::Graph,
                    version: 1,
                    wake_up_queue: "default".to_owned(),
                    wake_up_priority: 40,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline:
                        perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 30 }),
                },
                WorkflowVersionDeclaration {
                    workflow_name: "wf.durable".to_owned(),
                    body: WorkflowVersionBody::DurableFunction {
                        segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                        observed_definitions: vec![],
                        sent_definitions: vec![],
                    },
                    version: 1,
                    wake_up_queue: "default".to_owned(),
                    wake_up_priority: 50,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline:
                        perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 30 }),
                },
                WorkflowVersionDeclaration {
                    workflow_name: "wf.durable".to_owned(),
                    body: WorkflowVersionBody::DurableFunction {
                        segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                        observed_definitions: vec![],
                        sent_definitions: vec![],
                    },
                    version: 2,
                    wake_up_queue: "default".to_owned(),
                    wake_up_priority: 55,
                    execution_mode: ExecutionMode::Isolated,
                    run_limit: None,
                    run_deadline:
                        perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 30 }),
                },
                WorkflowVersionDeclaration {
                    workflow_name: "wf.wait_limited".to_owned(),
                    body: WorkflowVersionBody::DurableFunction {
                        segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                        observed_definitions: vec![],
                        sent_definitions: vec![],
                    },
                    version: 1,
                    wake_up_queue: "default".to_owned(),
                    wake_up_priority: 50,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: Some(RunLimitBinding {
                        limit_name: "wf.wait_limit".to_owned(),
                        scope: RunLimitScope::WholeLimit,
                    }),
                    run_deadline:
                        perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 30 }),
                },
                WorkflowVersionDeclaration {
                    workflow_name: "wf.refuse_limited".to_owned(),
                    body: WorkflowVersionBody::Graph,
                    version: 1,
                    wake_up_queue: "default".to_owned(),
                    wake_up_priority: 50,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: Some(RunLimitBinding {
                        limit_name: "wf.refuse_limit".to_owned(),
                        scope: RunLimitScope::WholeLimit,
                    }),
                    run_deadline:
                        perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 30 }),
                },
            ],
            code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: 8_388_608,
                cluster_cap: None,
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 1,
                batches_at_once: 4,
                lock_entries_for_other_apps:
                    perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            },
        };

        let ids = register_worker(&mut reg_client, &req)
            .await
            .expect("register workflow fixture");
        let period_class_id = *ids.retention_classes.get(&period_rc).unwrap();
        let forever_class_id = *ids.retention_classes.get(&forever_rc).unwrap();
        let wait_limit_id = *ids.run_limits.get("wf.wait_limit").unwrap();
        let refuse_limit_id = *ids.run_limits.get("wf.refuse_limit").unwrap();
        let worker_id = ids.worker_id;

        let pool = Arc::new(core_pool_for_test_url(db.url()));
        ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("provision workflow partition coverage");

        WorkflowFixture {
            db,
            pool,
            period_class_id,
            forever_class_id,
            wait_limit_id,
            refuse_limit_id,
            worker_id,
        }
    }

    #[tokio::test]
    async fn root_graph_and_durable_start_populates_runs_wake_up_feed_codec_and_notice() {
        let fx = setup_workflow_fixture().await;
        let codec = XorCodec(0x3c);
        let cfg = PrepareWorkflowStartConfig::default().with_codec(&codec);

        // 1. Root graph workflow start (deferred build_stage = 2).
        let graph_item = WorkflowStartItem::new(
            "wf.graph",
            Some(1),
            fx.period_class_id,
            br#"{"order":101}"#.to_vec(),
        );
        let prepared_graph = prepare_workflow_start(&graph_item, &cfg).unwrap();
        let graph_ans = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared_graph,
            StartMode::Fresh,
        )
        .await
        .expect("start root graph workflow");

        let (graph_id, graph_route_id) = match graph_ans.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id,
                version,
                form,
                route_id,
                limit,
                ..
            } => {
                assert_eq!(workflow_run_id, prepared_graph.workflow_run_id);
                assert_eq!(version, 1);
                assert_eq!(form, WorkflowForm::Graph);
                assert_eq!(limit, StartLimitDisposition::Unlimited);
                (workflow_run_id, route_id)
            }
            other => panic!("expected Started, got {other:?}"),
        };

        // Verify perennial_workflow_runs row directly.
        let run_row = fx
            .db
            .client()
            .query_one(
                "SELECT root_workflow_run_id, form, state, build_stage, shape_id, segment, \
                        segment_first_seq, depth, origin, wake_up_state, wake_up_placement, input \
                 FROM perennial.perennial_workflow_runs \
                 WHERE id = $1 AND retention_class_id = $2",
                &[&graph_id, &fx.period_class_id],
            )
            .await
            .expect("read graph workflow run row");
        assert_eq!(run_row.get::<_, Uuid>("root_workflow_run_id"), graph_id);
        assert_eq!(run_row.get::<_, i16>("form"), 1);
        assert_eq!(run_row.get::<_, i16>("state"), 1);
        assert_eq!(run_row.get::<_, Option<i16>>("build_stage"), Some(2));
        assert_eq!(run_row.get::<_, Option<i32>>("shape_id"), None);
        assert_eq!(run_row.get::<_, Option<i32>>("segment"), None);
        assert_eq!(run_row.get::<_, Option<i32>>("segment_first_seq"), None);
        assert_eq!(run_row.get::<_, i16>("depth"), 0);
        assert_eq!(run_row.get::<_, i16>("origin"), 1);
        assert_eq!(run_row.get::<_, i16>("wake_up_state"), 1);
        assert_eq!(run_row.get::<_, i16>("wake_up_placement"), 1);
        // Stored bytes must be ValueCodec-framed (not raw plaintext).
        assert_ne!(run_row.get::<_, Vec<u8>>("input"), br#"{"order":101}"#);

        // Verify perennial_wake_up_queue entry.
        let wq_row = fx
            .db
            .client()
            .query_one(
                "SELECT state, route_id, priority, retention_class_id \
                 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
                &[&graph_id],
            )
            .await
            .expect("read wake_up_queue row");
        assert_eq!(wq_row.get::<_, i16>("state"), 1);
        assert_eq!(wq_row.get::<_, i32>("route_id"), graph_route_id);
        assert_eq!(wq_row.get::<_, i16>("priority"), 40);
        assert_eq!(
            wq_row.get::<_, i16>("retention_class_id"),
            fx.period_class_id
        );

        // Verify packed feed event kind 4 in perennial_feed_pending.
        let feed_row = fx
            .db
            .client()
            .query_one(
                "SELECT event_count, events FROM perennial.perennial_feed_pending ORDER BY seq DESC LIMIT 1",
                &[],
            )
            .await
            .expect("read feed pending");
        assert_eq!(feed_row.get::<_, i16>("event_count"), 1);
        let events_bytes: Vec<u8> = feed_row.get("events");
        let event_kind = i16::from_be_bytes([events_bytes[0], events_bytes[1]]);
        assert_eq!(event_kind, 4);
        assert_eq!(&events_bytes[2..18], graph_id.as_bytes());
        let _typed = crate::feed::support::assert_pending_events_known(fx.db.url()).await;

        // Verify owed wake-up route notice in perennial_notice_outbox.
        let expected_channel = format!("perennial_route_{graph_route_id}");
        let notice_count: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1",
                &[&expected_channel],
            )
            .await
            .expect("count notice outbox")
            .get(0);
        assert!(notice_count >= 1);

        // Verify ValueCodec input decode via read_workflow_run_input.
        let decoded_in = read_workflow_run_input(
            &fx.pool,
            StatementLog::Off,
            graph_id,
            Some(fx.period_class_id),
            Some(&codec),
        )
        .await
        .expect("read workflow input");
        match decoded_in {
            WorkflowReadOutcome::Found(read) => {
                assert_eq!(
                    read.input,
                    DecodedValue::Decoded(br#"{"order":101}"#.to_vec())
                );
            }
            other => panic!("expected Found input, got {other:?}"),
        }

        // 2. Durable function start with version = None (resolves latest registered v2) on Forever class.
        let durable_item = WorkflowStartItem::new(
            "wf.durable",
            None,
            fx.forever_class_id,
            br#"{"step":"begin"}"#.to_vec(),
        );
        let prepared_durable = prepare_workflow_start(&durable_item, &cfg).unwrap();
        let durable_ans = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared_durable,
            StartMode::Fresh,
        )
        .await
        .expect("start durable function workflow");
        let durable_id = match durable_ans.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id,
                version,
                form,
                ..
            } => {
                assert_eq!(
                    version, 2,
                    "version=None must bind newest registered version"
                );
                assert_eq!(form, WorkflowForm::DurableFunction);
                workflow_run_id
            }
            other => panic!("expected Started durable, got {other:?}"),
        };

        let dur_row = fx
            .db
            .client()
            .query_one(
                "SELECT form, build_stage, shape_id, segment, segment_first_seq \
                 FROM perennial.perennial_workflow_runs WHERE id = $1 AND retention_class_id = $2",
                &[&durable_id, &fx.forever_class_id],
            )
            .await
            .expect("read durable row");
        assert_eq!(dur_row.get::<_, i16>("form"), 2);
        assert_eq!(dur_row.get::<_, Option<i16>>("build_stage"), None);
        assert_eq!(dur_row.get::<_, Option<i32>>("shape_id"), None);
        assert_eq!(dur_row.get::<_, Option<i32>>("segment"), Some(1));
        assert_eq!(dur_row.get::<_, Option<i32>>("segment_first_seq"), Some(0));

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn start_workflow_batch_atomic_commit_and_all_or_none_rollback_on_key_conflict_and_run_limit_full(
    ) {
        let fx = setup_workflow_fixture().await;
        let cfg = PrepareWorkflowStartConfig::default();

        // 1. Over-cap batch (> 1,000) rejected cleanly before DB I/O.
        let over_cap: Vec<WorkflowStartItem> = (0..1001)
            .map(|i| {
                WorkflowStartItem::new(
                    "wf.graph",
                    Some(1),
                    fx.period_class_id,
                    format!(r#"{{"i":{i}}}"#).into_bytes(),
                )
            })
            .collect();
        assert!(matches!(
            prepare_workflow_start_batch(&WorkflowStartBatch::new(over_cap), &cfg),
            Err(WorkflowStartValidationError::BatchOverMaximum {
                count: 1001,
                maximum: 1000
            })
        ));

        // 2. Atomic mixed batch commit (3 items -> 1 packed feed row with event_count = 3).
        let mut seeded_keyed = WorkflowStartItem::new(
            "wf.graph",
            Some(1),
            fx.period_class_id,
            b"{\"k\":1}".to_vec(),
        );
        seeded_keyed.once = Some(SendOnce::new("batch-key-1", 3600).unwrap());

        let mut refuse_holder = WorkflowStartItem::new(
            "wf.refuse_limited",
            Some(1),
            fx.period_class_id,
            b"{\"hold\":1}".to_vec(),
        );
        refuse_holder.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wf.refuse_limit"));

        let durable_item = WorkflowStartItem::new(
            "wf.durable",
            Some(1),
            fx.period_class_id,
            b"{\"d\":1}".to_vec(),
        );

        let batch = prepare_workflow_start_batch(
            &WorkflowStartBatch::new(vec![seeded_keyed, refuse_holder, durable_item]),
            &cfg,
        )
        .unwrap();
        let ans = start_workflow_batch(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &batch,
            StartMode::Fresh,
        )
        .await
        .expect("commit 3-item workflow batch");
        assert_eq!(ans.items.len(), 3);

        let feed_count: i16 = fx
            .db
            .client()
            .query_one(
                "SELECT event_count FROM perennial.perennial_feed_pending ORDER BY seq DESC LIMIT 1",
                &[],
            )
            .await
            .expect("read batch feed row")
            .get(0);
        assert_eq!(feed_count, 3);

        let before_runs: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_runs",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(before_runs, 3);

        // 3. Batch rollback on KeyConflict: item 0 valid, item 1 conflicts with batch-key-1.
        let innocent = WorkflowStartItem::new(
            "wf.graph",
            Some(1),
            fx.period_class_id,
            b"{\"innocent\":1}".to_vec(),
        );
        let mut conflict_item = WorkflowStartItem::new(
            "wf.graph",
            Some(1),
            fx.period_class_id,
            b"{\"k\":999}".to_vec(),
        );
        conflict_item.once = Some(SendOnce::new("batch-key-1", 3600).unwrap());
        let conflict_batch = prepare_workflow_start_batch(
            &WorkflowStartBatch::new(vec![innocent, conflict_item]),
            &cfg,
        )
        .unwrap();
        let conflict_err = start_workflow_batch(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &conflict_batch,
            StartMode::Fresh,
        )
        .await
        .expect_err("batch must fail on KeyConflict");
        assert!(matches!(
            conflict_err,
            StartWorkflowError::KeyConflict { item_index: 1, .. }
        ));

        let after_conflict_runs: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_runs",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            after_conflict_runs, before_runs,
            "KeyConflict must roll back whole batch"
        );

        // 4. Batch rollback on RunLimitFull: item 0 valid, item 1 hits full REFUSE limit.
        let innocent2 = WorkflowStartItem::new(
            "wf.durable",
            Some(1),
            fx.period_class_id,
            b"{\"innocent\":2}".to_vec(),
        );
        let mut full_item = WorkflowStartItem::new(
            "wf.refuse_limited",
            Some(1),
            fx.period_class_id,
            b"{\"hold\":2}".to_vec(),
        );
        full_item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wf.refuse_limit"));
        let full_batch = prepare_workflow_start_batch(
            &WorkflowStartBatch::new(vec![innocent2, full_item]),
            &cfg,
        )
        .unwrap();
        let full_err = start_workflow_batch(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &full_batch,
            StartMode::Fresh,
        )
        .await
        .expect_err("batch must fail on RunLimitFull");
        assert!(matches!(
            full_err,
            StartWorkflowError::RunLimitFull {
                item_index: 1,
                run_limit_id,
                ..
            } if run_limit_id == fx.refuse_limit_id
        ));

        let after_full_runs: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_runs",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            after_full_runs, before_runs,
            "RunLimitFull must roll back whole batch"
        );

        fx.pool.close();
        fx.db.drop().await;
    }

    /// A start whose reply was lost comes again with its own ids, after its run
    /// ended and its key expired with it: it is the same call, so it gets its
    /// first answer. Another call with the key starts a run of its own.
    #[tokio::test]
    async fn a_keyed_start_that_comes_again_after_its_run_ended_gets_its_first_answer() {
        let fx = setup_workflow_fixture().await;
        let config = PrepareWorkflowStartConfig::default();
        let mut item =
            WorkflowStartItem::new("wf.durable", Some(1), fx.period_class_id, b"{}".to_vec());
        item.once = Some(SendOnce::new("kept-until-the-end", 0).unwrap());
        let prepared = prepare_workflow_start(&item, &config).unwrap();
        let (drain, mode) = (NoticeDrain::LeaveInOutbox, StartMode::Fresh);
        let first = start_workflow(&fx.pool, StatementLog::Off, drain, &prepared, mode)
            .await
            .expect("the first copy commits");
        let ended: String = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
                &[&prepared.workflow_run_id, &fx.period_class_id],
            )
            .await
            .expect("end the run")
            .get(0);
        assert_eq!(ended, "ENDED");

        let again = start_workflow(&fx.pool, StatementLog::Off, drain, &prepared, mode).await;
        assert_eq!(
            again.expect("the same call again has an answer").item,
            first.item
        );

        let other = prepare_workflow_start(&item, &config).unwrap();
        let of_other = start_workflow(&fx.pool, StatementLog::Off, drain, &other, mode)
            .await
            .expect("another call takes the expired key");
        assert!(
            matches!(
                of_other.item,
                StartWorkflowItemOutcome::Started { workflow_run_id, .. }
                    if workflow_run_id == other.workflow_run_id
            ),
            "{:?}",
            of_other.item
        );
        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn keyed_workflow_start_once_zero_positive_forever_conflict_and_six_way_concurrent_race()
    {
        let fx = setup_workflow_fixture().await;
        let cfg = PrepareWorkflowStartConfig::default();

        // A. Once(key, keep = 0): replays while open, conflicts on different input, moves after end.
        let mut zero_item = WorkflowStartItem::new(
            "wf.durable",
            Some(1),
            fx.period_class_id,
            b"{\"z\":1}".to_vec(),
        );
        zero_item.once = Some(SendOnce::new("keep-zero", 0).unwrap());
        let p1 = prepare_workflow_start(&zero_item, &cfg).unwrap();
        let a1 = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p1,
            StartMode::Fresh,
        )
        .await
        .unwrap();
        let run1 = match a1.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        };

        let p1_replay = prepare_workflow_start(&zero_item, &cfg).unwrap();
        let a1_replay = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p1_replay,
            StartMode::Fresh,
        )
        .await
        .unwrap();
        assert_eq!(
            a1_replay.item,
            StartWorkflowItemOutcome::Replayed {
                workflow_run_id: run1,
                end_kind: ReplayedRunEnd::NotEnded,
                kept_until: None,
            }
        );

        let mut zero_conflict = zero_item.clone();
        zero_conflict.plain_input = b"{\"z\":2}".to_vec();
        let p_conflict = prepare_workflow_start(&zero_conflict, &cfg).unwrap();
        let err = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p_conflict,
            StartMode::Fresh,
        )
        .await
        .expect_err("different input must KeyConflict");
        assert!(matches!(
            err,
            StartWorkflowError::KeyConflict {
                existing_workflow_run_id,
                ..
            } if existing_workflow_run_id == run1
        ));

        // End run1 via perennial_end_workflow_run -> keep=0 expires immediately -> key moves to run2!
        let end_status: String = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
                &[&run1, &fx.period_class_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(end_status, "ENDED");

        let p2 = prepare_workflow_start(&zero_conflict, &cfg).unwrap();
        let a2 = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p2,
            StartMode::Fresh,
        )
        .await
        .expect("expired keep=0 key must move to new workflow run");
        match a2.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => {
                assert_ne!(workflow_run_id, run1);
            }
            other => panic!("expected Started new run, got {other:?}"),
        }

        // B. Once(key, keep = 3600): replays after end with end_kind=1 & finite kept_until.
        let mut pos_item = WorkflowStartItem::new(
            "wf.durable",
            Some(1),
            fx.period_class_id,
            b"{\"p\":1}".to_vec(),
        );
        pos_item.once = Some(SendOnce::new("keep-pos", 3600).unwrap());
        let p_pos = prepare_workflow_start(&pos_item, &cfg).unwrap();
        let pos_id = match start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p_pos,
            StartMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        };
        let _ = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
                &[&pos_id, &fx.period_class_id],
            )
            .await
            .unwrap();
        let p_pos_rep = prepare_workflow_start(&pos_item, &cfg).unwrap();
        match start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p_pos_rep,
            StartMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            StartWorkflowItemOutcome::Replayed {
                workflow_run_id,
                end_kind,
                kept_until,
            } => {
                assert_eq!(workflow_run_id, pos_id);
                assert_eq!(end_kind, ReplayedRunEnd::Ended(RunEndKind::Completed));
                assert!(kept_until.is_some());
            }
            other => panic!("expected Replayed with finite kept_until, got {other:?}"),
        }

        // C. Once.forever(key): keep IS NULL -> expires_at = 'infinity' on end!
        let mut forever_item = WorkflowStartItem::new(
            "wf.graph",
            Some(1),
            fx.period_class_id,
            b"{\"f\":1}".to_vec(),
        );
        forever_item.once = Some(SendOnce::forever("keep-forever").unwrap());
        let p_for = prepare_workflow_start(&forever_item, &cfg).unwrap();
        let for_digest = p_for.once.as_ref().unwrap().key_digest;
        let for_id = match start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p_for,
            StartMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        };
        let _ = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
                &[&for_id, &fx.period_class_id],
            )
            .await
            .unwrap();

        let is_inf: bool = fx
            .db
            .client()
            .query_one(
                "SELECT (expires_at = 'infinity'::timestamptz) AND (keep IS NULL) \
                 FROM perennial.perennial_idempotency_keys WHERE key_digest = $1",
                &[&for_digest],
            )
            .await
            .unwrap()
            .get(0);
        assert!(is_inf, "Once.forever must set expires_at = 'infinity'");

        let p_for_rep = prepare_workflow_start(&forever_item, &cfg).unwrap();
        assert_eq!(
            start_workflow(
                &fx.pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &p_for_rep,
                StartMode::Fresh
            )
            .await
            .unwrap()
            .item,
            StartWorkflowItemOutcome::Replayed {
                workflow_run_id: for_id,
                end_kind: ReplayedRunEnd::Ended(RunEndKind::Completed),
                kept_until: None,
            }
        );

        // D. 6-way concurrent same-key race commits exactly once.
        let mut handles = Vec::new();
        for _ in 0..6 {
            let pool = Arc::clone(&fx.pool);
            let mut race_item = WorkflowStartItem::new(
                "wf.durable",
                Some(1),
                fx.period_class_id,
                b"{\"race\":true}".to_vec(),
            );
            race_item.once = Some(SendOnce::new("race-6-way", 3600).unwrap());
            let prepared = prepare_workflow_start(&race_item, &cfg).unwrap();
            handles.push(tokio::spawn(async move {
                start_workflow(
                    &pool,
                    StatementLog::Off,
                    NoticeDrain::LeaveInOutbox,
                    &prepared,
                    StartMode::Fresh,
                )
                .await
            }));
        }

        let mut started_count = 0_usize;
        let mut replayed_count = 0_usize;
        let mut seen_ids = HashSet::new();
        for h in handles {
            let ans = h.await.unwrap().expect("concurrent caller must succeed");
            match ans.item {
                StartWorkflowItemOutcome::Started {
                    workflow_run_id, ..
                } => {
                    started_count += 1;
                    seen_ids.insert(workflow_run_id);
                }
                StartWorkflowItemOutcome::Replayed {
                    workflow_run_id, ..
                } => {
                    replayed_count += 1;
                    seen_ids.insert(workflow_run_id);
                }
            }
        }
        assert_eq!(started_count, 1, "exactly 1 winner must commit");
        assert_eq!(replayed_count, 5, "all other 5 callers must replay");
        assert_eq!(
            seen_ids.len(),
            1,
            "all 6 callers must observe the exact same workflow_run_id"
        );

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn workflow_run_limits_wait_refuse_delayed_arrival_and_end_promotion() {
        let fx = setup_workflow_fixture().await;
        let cfg = PrepareWorkflowStartConfig::default();

        // A. WAIT limit (max_open = 2): 2 holders + 1 waiter promoted when holder 1 ends.
        let mut wait_ids = Vec::new();
        for i in 0..3 {
            let mut item = WorkflowStartItem::new(
                "wf.wait_limited",
                Some(1),
                fx.period_class_id,
                format!(r#"{{"i":{i}}}"#).into_bytes(),
            );
            item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wf.wait_limit"));
            if i == 2 {
                item.deadline = WorkflowStartDeadline::AfterDue(Duration::from_secs(600));
            }
            let prep = prepare_workflow_start(&item, &cfg).unwrap();
            let ans = start_workflow(
                &fx.pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prep,
                StartMode::Fresh,
            )
            .await
            .expect("start wait-limited workflow");
            match ans.item {
                StartWorkflowItemOutcome::Started {
                    workflow_run_id,
                    limit,
                    ..
                } => {
                    if i < 2 {
                        assert!(matches!(
                            limit,
                            StartLimitDisposition::HoldsPlace { run_limit_id, .. }
                                if run_limit_id == fx.wait_limit_id
                        ));
                    } else {
                        assert!(matches!(
                            limit,
                            StartLimitDisposition::WaitingForPlace { run_limit_id, wait_seq }
                                if run_limit_id == fx.wait_limit_id && wait_seq >= 1
                        ));
                    }
                    wait_ids.push(workflow_run_id);
                }
                other => panic!("unexpected outcome {other:?}"),
            }
        }

        // Waiter (wait_ids[2]) is in state 6 with deadline stored on wake_up_queue.
        let waiter_row = fx
            .db
            .client()
            .query_one(
                "SELECT state, limit_wait_seq, deadline FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
                &[&wait_ids[2]],
            )
            .await
            .unwrap();
        assert_eq!(waiter_row.get::<_, i16>("state"), 6);
        assert!(waiter_row.get::<_, Option<i64>>("limit_wait_seq").is_some());
        assert!(waiter_row
            .get::<_, Option<DateTime<Utc>>>("deadline")
            .is_some());

        // End holder 0 -> waiter 2 automatically promoted to state 1 with cleared deadline & wait_seq!
        let _ = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
                &[&wait_ids[0], &fx.period_class_id],
            )
            .await
            .unwrap();
        let promoted_row = fx
            .db
            .client()
            .query_one(
                "SELECT state, limit_wait_seq, deadline FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
                &[&wait_ids[2]],
            )
            .await
            .unwrap();
        assert_eq!(promoted_row.get::<_, i16>("state"), 1);
        assert_eq!(promoted_row.get::<_, Option<i64>>("limit_wait_seq"), None);
        assert_eq!(
            promoted_row.get::<_, Option<DateTime<Utc>>>("deadline"),
            None
        );

        // B. REFUSE limit (max_open = 1): immediate 2nd start fails with RunLimitFull & writes nothing.
        let mut r1 = WorkflowStartItem::new(
            "wf.refuse_limited",
            Some(1),
            fx.period_class_id,
            b"{\"r\":1}".to_vec(),
        );
        r1.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wf.refuse_limit"));
        let r1_prep = prepare_workflow_start(&r1, &cfg).unwrap();
        let _ = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &r1_prep,
            StartMode::Fresh,
        )
        .await
        .expect("first REFUSE holder commits");

        let count_before: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_runs",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        let r2_prep = prepare_workflow_start(&r1, &cfg).unwrap();
        let err = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &r2_prep,
            StartMode::Fresh,
        )
        .await
        .expect_err("second REFUSE start must fail");
        assert!(matches!(err, StartWorkflowError::RunLimitFull { .. }));
        let count_after: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_runs",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(count_before, count_after, "RunLimitFull must write 0 rows");

        // C. Delayed REFUSE limited start enters state 7, then arrival pass ends it cancelled (cause 23).
        let mut delayed_refuse = r1.clone();
        delayed_refuse.due = WorkflowStartDue::AfterDelay(Duration::from_secs(300));
        let d_prep = prepare_workflow_start(&delayed_refuse, &cfg).unwrap();
        let d_ans = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &d_prep,
            StartMode::Fresh,
        )
        .await
        .expect("delayed limited start enters state 7");
        let delayed_id = match d_ans.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id,
                limit,
                ..
            } => {
                assert!(matches!(
                    limit,
                    StartLimitDisposition::ArrivesWhenDue { .. }
                ));
                workflow_run_id
            }
            other => panic!("expected ArrivesWhenDue, got {other:?}"),
        };

        // A worker hears of the run and reads when it is due.
        let arrival_notices: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_notice_outbox \
                 WHERE channel = $1 AND payload = $2",
                &[&WAITING_RUNS_NOTICE_CHANNEL, &RUN_TO_ARRIVE_NOTICE_PAYLOAD],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(arrival_notices, 1);
        let next = read_next_arrival(&fx.pool, StatementLog::Off)
            .await
            .expect("the next arrival");
        let NextDue::At(arrives_at) = next else {
            panic!("the delayed run waits for its arrival, not {next:?}");
        };
        let away = arrives_at.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            (Duration::from_secs(240)..=Duration::from_secs(300)).contains(&away),
            "due in {away:?}, written with a delay of 300 s"
        );

        // Make delayed entry due now so run_workflow_arrival_pass processes it.
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
                 SET due_at = perennial.perennial_now() - interval '1 second', \
                     arrives_at = perennial.perennial_now() - interval '1 second' \
                 WHERE workflow_run_id = $1",
                &[&delayed_id],
            )
            .await
            .unwrap();

        let report = run_workflow_arrival_pass(&fx.pool, StatementLog::Off, 16)
            .await
            .expect("workflow arrival pass");
        assert_eq!(report.refused_ended, 1);

        let ended_detail = read_workflow_run(
            &fx.pool,
            StatementLog::Off,
            delayed_id,
            Some(fx.period_class_id),
            None,
        )
        .await
        .unwrap();
        match ended_detail {
            WorkflowReadOutcome::Found(detail) => {
                assert_eq!(detail.run.state, WorkflowRunState::Cancelled);
                assert!(detail.live_wake_up.is_none());
            }
            other => panic!("expected Found cancelled run, got {other:?}"),
        }

        let events = read_workflow_run_events(
            &fx.pool,
            StatementLog::Off,
            delayed_id,
            Some(fx.period_class_id),
        )
        .await
        .unwrap();
        match events {
            WorkflowReadOutcome::Found(evs) => {
                assert_eq!(evs.len(), 1);
                assert_eq!(evs[0].kind, WorkflowEventKind::StateChange);
                assert_eq!(evs[0].code, Some(23));
            }
            other => panic!("expected Found events, got {other:?}"),
        }

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn workflow_sql_functions_leaf_name_arm_release_crash_quarantine_and_end() {
        let fx = setup_workflow_fixture().await;
        let cfg = PrepareWorkflowStartConfig::default();

        let item =
            WorkflowStartItem::new("wf.durable", Some(1), fx.period_class_id, b"{}".to_vec());
        let prep = prepare_workflow_start(&item, &cfg).unwrap();
        let ans = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            StartMode::Fresh,
        )
        .await
        .unwrap();
        let (wf_id, route_id) = match ans.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id,
                route_id,
                ..
            } => (workflow_run_id, route_id),
            other => panic!("expected Started, got {other:?}"),
        };

        // 1. perennial_workflow_fact_leaf_name validates table whitelist + period/forever formats.
        let leaf_period: Option<String> = fx
            .db
            .client()
            .query_one(
                "SELECT perennial.perennial_workflow_fact_leaf_name('perennial_workflow_runs', $1, $2)",
                &[&fx.period_class_id, &wf_id],
            )
            .await
            .unwrap()
            .get(0);
        assert!(leaf_period.as_deref().is_some_and(
            |n| n.starts_with(&format!("perennial_workflow_runs_c{}_", fx.period_class_id))
        ));

        let leaf_forever: Option<String> = fx
            .db
            .client()
            .query_one(
                "SELECT perennial.perennial_workflow_fact_leaf_name('perennial_workflow_runs', $1, $2)",
                &[&fx.forever_class_id, &wf_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            leaf_forever.as_deref(),
            Some(format!("perennial_workflow_runs_c{}", fx.forever_class_id).as_str())
        );

        let leaf_bad: Option<String> = fx
            .db
            .client()
            .query_one(
                "SELECT perennial.perennial_workflow_fact_leaf_name('perennial_task_runs', $1, $2)",
                &[&fx.period_class_id, &wf_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(leaf_bad, None);

        // 2. Simulate claim + begin, then clean suspend (ended_how = 1) -> deletes wake_up_queue & writes wake_ups + feed kind 7.
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
                 SET state = 2, worker_id = $2, claim_generation = 10, claimed_at = perennial.perennial_now() \
                 WHERE workflow_run_id = $1",
                &[&wf_id, &fx.worker_id],
            )
            .await
            .unwrap();
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_workflow_runs \
                 SET wake_up_state = 2, wake_up_span_id = perennial.perennial_mint_span_id(), wake_up_generation = 10, wake_up_began_at = perennial.perennial_now(), wake_up_worker_id = $2 \
                 WHERE id = $1 AND retention_class_id = $3",
                &[&wf_id, &fx.worker_id, &fx.period_class_id],
            )
            .await
            .unwrap();

        let rel_suspend: String = fx
            .db
            .client()
            .query_one(
                "SELECT perennial.perennial_release_wake_up($1, $2, $3, 10::bigint, 1::smallint, NULL, NULL, 2)",
                &[&wf_id, &fx.period_class_id, &fx.worker_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(rel_suspend, "SUSPENDED");

        let wq_cnt: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
                &[&wf_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(wq_cnt, 0);

        // 3. Re-arm via perennial_arm_wake_up, then simulate blamed crash (ended_how = 8) hitting crash_limit = 1 -> QUARANTINED!
        let armed: String = fx
            .db
            .client()
            .query_one(
                "SELECT perennial.perennial_arm_wake_up($1, $2, $3, 50::smallint, perennial.perennial_now())",
                &[&wf_id, &fx.period_class_id, &route_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(armed, "ARMED");

        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
                 SET state = 2, worker_id = $2, claim_generation = 11, claimed_at = perennial.perennial_now() \
                 WHERE workflow_run_id = $1",
                &[&wf_id, &fx.worker_id],
            )
            .await
            .unwrap();
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_workflow_runs \
                 SET wake_up_state = 2, wake_up_span_id = perennial.perennial_mint_span_id(), wake_up_generation = 11, wake_up_began_at = perennial.perennial_now(), wake_up_worker_id = $2 \
                 WHERE id = $1 AND retention_class_id = $3",
                &[&wf_id, &fx.worker_id, &fx.period_class_id],
            )
            .await
            .unwrap();

        let rel_crash: String = fx
            .db
            .client()
            .query_one(
                "SELECT perennial.perennial_release_wake_up($1, $2, $3, 11::bigint, 8::smallint, 1::smallint, 11, 0, NULL, NULL, 1::smallint)",
                &[&wf_id, &fx.period_class_id, &fx.worker_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(rel_crash, "QUARANTINED");

        let q_cnt: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_quarantines WHERE workflow_run_id = $1 AND quarantine_reason = 4",
                &[&wf_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(q_cnt, 1);

        // 4. End quarantined run via perennial_end_workflow_run -> cleans quarantine row & idempotent on repeat.
        let end1: String = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 8::smallint, NULL, NULL, 0, '\\x00'::bytea)",
                &[&wf_id, &fx.period_class_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(end1, "ENDED");

        let q_after: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_quarantines WHERE workflow_run_id = $1",
                &[&wf_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(q_after, 0);

        let end2: String = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 8::smallint)",
                &[&wf_id, &fx.period_class_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(end2, "ALREADY_ENDED");

        let end3: String = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
                &[&wf_id, &fx.period_class_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(end3, "ALREADY_ENDED_OTHER_STATE");

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn workflow_repeat_lost_reply_repair_and_outcome_unknown_round_trip() {
        let fx = setup_workflow_fixture().await;
        let cfg = PrepareWorkflowStartConfig::default();

        // 1. OutcomeUnknownWorkflowStart & OutcomeUnknownWorkflowStartBatch text round-trip.
        let mut item = WorkflowStartItem::new(
            "wf.graph",
            Some(1),
            fx.period_class_id,
            b"{\"rep\":1}".to_vec(),
        );
        item.once = Some(SendOnce::forever("repeat-key-1").unwrap());
        let prep = prepare_workflow_start(&item, &cfg).unwrap();

        let tok = OutcomeUnknownWorkflowStart {
            start: prep.clone(),
            form: perennial_core_model::core::declarations::WorkflowForm::Graph,
            class: LeftOutOptions::AsTheCallReadThem,
        };
        let tok_text = tok.to_text().unwrap();
        assert!(tok_text.starts_with("ou_"));
        assert_eq!(OutcomeUnknownWorkflowStart::parse(&tok_text).unwrap(), tok);
        assert!(OutcomeUnknownWorkflowStartBatch::parse(&tok_text).is_err());

        // 2. Repeat when first call DID NOT commit (open range) -> commits now (first_call_committed = false).
        let rep1 = repeat_workflow_start(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
        )
        .await
        .expect("repeat commits uncommitted workflow");
        let committed_id = match rep1 {
            RepeatOutcome::Repaired {
                first_call_committed,
                answer,
            } => {
                assert!(!first_call_committed);
                match answer.item {
                    StartWorkflowItemOutcome::Started {
                        workflow_run_id, ..
                    } => workflow_run_id,
                    other => panic!("expected Started, got {other:?}"),
                }
            }
            other => panic!("expected Repaired, got {other:?}"),
        };

        // 3. Repeat again when first call ALREADY committed -> probes leaf, returns first_call_committed = true!
        let rep2 = repeat_workflow_start(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
        )
        .await
        .expect("repeat repairs already-committed workflow");
        match rep2 {
            RepeatOutcome::Repaired {
                first_call_committed,
                answer,
            } => {
                assert!(first_call_committed);
                match answer.item {
                    StartWorkflowItemOutcome::Started {
                        workflow_run_id,
                        form,
                        version,
                        ..
                    } => {
                        assert_eq!(workflow_run_id, committed_id);
                        assert_eq!(form, WorkflowForm::Graph);
                        assert_eq!(version, 1);
                    }
                    other => panic!("expected Started from committed probe, got {other:?}"),
                }
            }
            other => panic!("expected Repaired(true), got {other:?}"),
        }

        // 4. Batch repeat round-trip + absent closed range -> RefusedFirstCallNotCommitted,
        //    then purged -> OutcomeUnknowable.
        let past_day = Utc::now() - chrono::TimeDelta::days(120);
        let covered = covered_workflow_range(&fx.pool, fx.period_class_id, past_day).await;
        let mut past_item = WorkflowStartItem::new(
            "wf.durable",
            Some(1),
            fx.period_class_id,
            b"{\"past\":true}".to_vec(),
        );
        // Mint a valid UUIDv7 inside the covered past range.
        let mut gen = crate::history::identity::uuid7::MonotonicUuid7Generator::new(
            move || past_day.timestamp_millis(),
            || 42,
        );
        past_item.workflow_run_id = Some(gen.mint().unwrap());
        let past_batch =
            prepare_workflow_start_batch(&WorkflowStartBatch::new(vec![past_item]), &cfg).unwrap();

        let batch_tok = OutcomeUnknownWorkflowStartBatch {
            batch: past_batch.clone(),
            form: perennial_core_model::core::declarations::WorkflowForm::Graph,
        };
        let batch_text = batch_tok.to_text().unwrap();
        assert_eq!(
            OutcomeUnknownWorkflowStartBatch::parse(&batch_text).unwrap(),
            batch_tok
        );

        // Close range (state = 2, purged_at IS NULL) -> RefusedFirstCallNotCommitted.
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_partition_ranges SET state = 2, closed_at = perennial.perennial_now() WHERE range_id = $1",
                &[&covered.range_id],
            )
            .await
            .unwrap();
        let rep_closed = repeat_workflow_start_batch(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &past_batch,
        )
        .await
        .unwrap();
        assert_eq!(
            rep_closed,
            RepeatOutcome::RefusedFirstCallNotCommitted {
                cause: NotCommittedCause::RangeClosed {
                    retention_class_id: fx.period_class_id,
                    range_id: covered.range_id,
                },
            }
        );

        // Mark range purged -> OutcomeUnknowable.
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_partition_ranges SET purged_at = perennial.perennial_now() WHERE range_id = $1",
                &[&covered.range_id],
            )
            .await
            .unwrap();
        let rep_purged = repeat_workflow_start_batch(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &past_batch,
        )
        .await
        .unwrap();
        assert_eq!(
            rep_purged,
            RepeatOutcome::OutcomeUnknowable {
                removed: RemovedRecord::IdRange {
                    retention_class_id: fx.period_class_id,
                    range_id: covered.range_id,
                },
            }
        );

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn limit_wait_cycle_with_registered_workflow_versions_rejects_cycle_and_accepts_tree() {
        let db = crate::test_support::installed_database().await;
        let mut client = crate::test_support::connect(db.url()).await;

        let wf_rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        };

        // 1. Valid creates-and-waits tree using RunLimitScope::CreatingRun -> ACCEPTED!
        let mut tree_decl = WorkflowDefinitionDecl::durable_function(
            "wf.tree_parent",
            WorkflowVersionNumber::new(1).unwrap(),
            ExecutionMode::SharedAsync,
            "default",
            wf_rc,
            perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
            WorkflowWakeUpPolicy::new(3),
            DEFAULT_MAX_STEPS_PER_SEGMENT,
        );
        tree_decl.run_limit = Some(RunLimitBinding {
            limit_name: "lim.tree".to_owned(),
            scope: RunLimitScope::CreatingRun,
        });
        tree_decl
            .step_definitions
            .push(WaitTarget::Workflow("wf.tree_parent".to_owned()));

        let ok_req = RegistrationRequest {
            worker: WorkerIdentity {
                pid: 5150,
                hostname: "cycle-host".to_owned(),
                process_name: "cycle-worker".to_owned(),
                capabilities: vec![1],
                death_span: TEST_DEATH_SPAN,
                settle_span: TEST_SETTLE_SPAN,
                claim_lease: TEST_CLAIM_LEASE,
                configuration: crate::broker::registries::StartedConfiguration::NoProfile,
            },
            prefetch_buffer: 0,
            retention_classes: vec![wf_rc],
            error_codes: vec![],
            queues: vec![QueueDeclaration {
                name: "default".to_owned(),
                priority: 50,
                permit_limit: None,
                stripe_count: None,
            }],
            run_limits: vec![
                RunLimitDeclaration {
                    name: "lim.tree".to_owned(),
                    initial_max_open: 4,
                    place_reuse: None,
                    when_full: RunLimitWhenFull::Wait,
                    key_field: None,
                    scope: RunLimitScope::CreatingRun,
                },
                RunLimitDeclaration {
                    name: "lim.cycle".to_owned(),
                    initial_max_open: 4,
                    place_reuse: None,
                    when_full: RunLimitWhenFull::Wait,
                    key_field: None,
                    scope: RunLimitScope::WholeLimit,
                },
            ],
            tasks: vec![],
            workflows: vec![tree_decl.to_workflow_declaration().unwrap()],
            workflow_versions: vec![tree_decl.to_workflow_version_declaration().unwrap()],
            code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: 8_388_608,
                cluster_cap: None,
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 1,
                batches_at_once: 4,
                lock_entries_for_other_apps:
                    perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            },
        };
        let ids = register_worker(&mut client, &ok_req)
            .await
            .expect("valid CreatingRun tree must register cleanly");
        let class_id = *ids.retention_classes.get(&wf_rc).unwrap();

        let cycle_after_tree: Option<String> = client
            .query_one("SELECT perennial.perennial_limit_wait_cycle()", &[])
            .await
            .unwrap()
            .get(0);
        assert!(cycle_after_tree.is_none());

        // Start a root run of the valid tree workflow to confirm end-to-end usability.
        let pool = core_pool_for_test_url(db.url());
        ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .unwrap();
        let mut start_item =
            WorkflowStartItem::new("wf.tree_parent", Some(1), class_id, b"{}".to_vec());
        start_item.declared_run_limit =
            Some(DeclaredRunLimitBinding::creating_run("lim.tree", None));
        let prep =
            prepare_workflow_start(&start_item, &PrepareWorkflowStartConfig::default()).unwrap();
        let started = start_workflow(
            &pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            StartMode::Fresh,
        )
        .await
        .expect("start registered tree workflow");
        assert!(matches!(
            started.item,
            StartWorkflowItemOutcome::Started { .. }
        ));

        // 2. Non-tree cycle (WholeLimit self-wait via step_definitions) -> REJECTED!
        let mut bad_decl = WorkflowDefinitionDecl::durable_function(
            "wf.bad_cycle",
            WorkflowVersionNumber::new(1).unwrap(),
            ExecutionMode::SharedAsync,
            "default",
            wf_rc,
            perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
            WorkflowWakeUpPolicy::new(3),
            DEFAULT_MAX_STEPS_PER_SEGMENT,
        );
        bad_decl.run_limit = Some(RunLimitBinding {
            limit_name: "lim.cycle".to_owned(),
            scope: RunLimitScope::WholeLimit,
        });
        bad_decl
            .step_definitions
            .push(WaitTarget::Workflow("wf.bad_cycle".to_owned()));

        let bad_req = RegistrationRequest {
            worker: WorkerIdentity {
                pid: 5151,
                hostname: "cycle-host".to_owned(),
                process_name: "cycle-worker-2".to_owned(),
                capabilities: vec![1],
                death_span: TEST_DEATH_SPAN,
                settle_span: TEST_SETTLE_SPAN,
                claim_lease: TEST_CLAIM_LEASE,
                configuration: crate::broker::registries::StartedConfiguration::NoProfile,
            },
            workflows: vec![bad_decl.to_workflow_declaration().unwrap()],
            workflow_versions: vec![bad_decl.to_workflow_version_declaration().unwrap()],
            ..ok_req
        };
        let err = register_worker(&mut client, &bad_req)
            .await
            .expect_err("WholeLimit cycle must be rejected by perennial_limit_wait_cycle()");
        assert!(matches!(
            err,
            RegistrationError::RunLimitWaitCycle { ref cycle } if cycle.contains("lim.cycle -> lim.cycle")
        ));

        pool.close();
        db.drop().await;
    }

    #[tokio::test]
    async fn a_repaired_keyed_start_answers_the_first_limit_disposition_after_the_queue_changes() {
        let fx = setup_workflow_fixture().await;
        let cfg = PrepareWorkflowStartConfig::default();
        for i in 0..2 {
            let mut holder = WorkflowStartItem::new(
                "wf.wait_limited",
                Some(1),
                fx.period_class_id,
                format!(r#"{{"holder":{i}}}"#).into_bytes(),
            );
            holder.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wf.wait_limit"));
            let prep = prepare_workflow_start(&holder, &cfg).unwrap();
            start_workflow(
                &fx.pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prep,
                StartMode::Fresh,
            )
            .await
            .expect("a holder starts");
        }

        let mut waiting = WorkflowStartItem::new(
            "wf.wait_limited",
            Some(1),
            fx.period_class_id,
            b"{\"wait\":1}".to_vec(),
        );
        waiting.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wf.wait_limit"));
        waiting.once = Some(SendOnce::new("wf-wait-first-answer", 60).expect("a key"));
        let waiting = prepare_workflow_start(&waiting, &cfg).unwrap();
        let waiting_id = waiting.workflow_run_id;
        let first = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &waiting,
            StartMode::Fresh,
        )
        .await
        .expect("the waiting start answers");
        assert!(
            matches!(
                first.item,
                StartWorkflowItemOutcome::Started {
                    limit: StartLimitDisposition::WaitingForPlace { .. },
                    ..
                }
            ),
            "the first answer is WaitingForPlace: {:?}",
            first.item
        );
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
                 SET state = 1, parked_at = NULL, limit_wait_seq = NULL, deadline = NULL \
                 WHERE workflow_run_id = $1",
                &[&waiting_id],
            )
            .await
            .unwrap();
        let repaired = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &waiting,
            StartMode::Fresh,
        )
        .await
        .expect("the repaired start answers");
        assert_eq!(repaired.item, first.item);

        let mut delayed = WorkflowStartItem::new(
            "wf.wait_limited",
            Some(1),
            fx.period_class_id,
            b"{\"delayed\":1}".to_vec(),
        );
        delayed.due = WorkflowStartDue::AfterDelay(Duration::from_secs(60));
        delayed.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wf.wait_limit"));
        delayed.once = Some(SendOnce::new("wf-delayed-first-answer", 60).expect("a key"));
        let delayed = prepare_workflow_start(&delayed, &cfg).unwrap();
        let delayed_id = delayed.workflow_run_id;
        let first_delayed = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &delayed,
            StartMode::Fresh,
        )
        .await
        .expect("the delayed start answers");
        assert!(
            matches!(
                first_delayed.item,
                StartWorkflowItemOutcome::Started {
                    limit: StartLimitDisposition::ArrivesWhenDue { .. },
                    ..
                }
            ),
            "the first delayed answer is ArrivesWhenDue: {:?}",
            first_delayed.item
        );
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
                 SET state = 1, parked_at = NULL, arrives_at = NULL WHERE workflow_run_id = $1",
                &[&delayed_id],
            )
            .await
            .unwrap();
        let repaired_delayed = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &delayed,
            StartMode::Fresh,
        )
        .await
        .expect("the repaired delayed start answers");
        assert_eq!(repaired_delayed.item, first_delayed.item);

        fx.pool.close();
        fx.db.drop().await;
    }

    /// A class that is kept for ever has no id range: it is open once each of its partitions exists. A start before
    /// that is refused as not open, in the form of the engine and in the form of a caller's transaction, also when
    /// only a table that a later write needs has no partition. The next coverage pass opens the class.
    #[tokio::test]
    async fn a_start_before_the_partitions_of_a_class_kept_for_ever_exist_is_refused_as_not_open() {
        use crate::broker::caller_transaction::runner::CallerRun;
        use crate::operations::caller::test_adapter::TestCallerTransaction;
        use crate::workflow_engine::start_statement::inline::{
            apply_start_inline_in_caller, InlineStartError,
        };
        use crate::workflow_engine::start_statement::StartLineage;

        let fx = setup_workflow_fixture().await;
        let class = fx.forever_class_id;
        let not_open = |error: &StartWorkflowError| {
            matches!(
                error,
                StartWorkflowError::IdRangeNotOpen {
                    item_index: 0,
                    retention_class_id,
                    range_id: None,
                } if *retention_class_id == class
            )
        };
        let item = WorkflowStartItem::new("wf.graph", Some(1), class, b"{}".to_vec());
        let prepared =
            prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).unwrap();
        for table in ["perennial_workflow_run_events", "perennial_workflow_runs"] {
            fx.db
                .client()
                .batch_execute(&format!("DROP TABLE perennial.{table}_c{class}"))
                .await
                .expect("drop a partition of the class");

            let refused = start_workflow(
                &fx.pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                StartMode::Fresh,
            )
            .await;
            assert!(
                refused.as_ref().is_err_and(not_open),
                "the class has no partition of {table}: {refused:?}"
            );

            let mut caller = TestCallerTransaction::begin(fx.db.url()).await;
            let refused = apply_start_inline_in_caller(
                &mut CallerRun::new(&mut caller),
                &prepared,
                StartLineage::Caller,
            )
            .await
            .map(|_written| ());
            caller.rollback().await;
            assert!(
                matches!(&refused, Err(InlineStartError::Start(error)) if not_open(error)),
                "the class has no partition of {table}: {refused:?}"
            );
        }

        let _covered =
            ensure_partition_coverage(&fx.pool, StatementLog::Off, &CoverageOptions::default())
                .await
                .expect("a coverage pass");
        let started = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            StartMode::Fresh,
        )
        .await;
        assert!(started.is_ok(), "the class is open: {started:?}");
        fx.pool.close();
        fx.db.drop().await;
    }

    /// A root start whose id falls in a closed id range (the retention of the range ended and it was closed) is
    /// refused with `IdRangeNotOpen` that names the range, and the refusal writes no run, no wake-up and no feed event.
    /// A start of the retention class that keeps its runs forever, whose range is open, still starts.
    #[tokio::test]
    async fn a_root_start_whose_id_range_is_closed_is_refused_and_writes_nothing() {
        let fx = setup_workflow_fixture().await;
        let cfg = PrepareWorkflowStartConfig::default();
        let item = WorkflowStartItem::new("wf.graph", Some(1), fx.period_class_id, b"{}".to_vec());
        let prepared = prepare_workflow_start(&item, &cfg).unwrap();
        let closed = fx
            .db
            .client()
            .execute(
                "UPDATE perennial.perennial_partition_ranges SET state = 2, closed_at = perennial.perennial_now() \
                 WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
                &[&fx.period_class_id, &prepared.workflow_run_id],
            )
            .await
            .expect("close the range of the run id");
        assert_eq!(closed, 1, "one range holds the id of the run");

        let refused = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            StartMode::Fresh,
        )
        .await
        .expect_err("the closed range refuses the start");

        match refused {
            StartWorkflowError::IdRangeNotOpen {
                item_index,
                retention_class_id,
                range_id,
            } => {
                assert_eq!(item_index, 0);
                assert_eq!(retention_class_id, fx.period_class_id);
                assert!(range_id.is_some(), "the refusal names the closed range");
            }
            other => panic!("expected IdRangeNotOpen, got {other:?}"),
        }
        for table in [
            "perennial_workflow_runs",
            "perennial_wake_up_queue",
            "perennial_feed_events",
        ] {
            let rows: i64 = fx
                .db
                .client()
                .query_one(&format!("SELECT count(*) FROM perennial.{table}"), &[])
                .await
                .expect("count the rows")
                .get(0);
            assert_eq!(rows, 0, "the refused start wrote a row of {table}");
        }

        let forever =
            WorkflowStartItem::new("wf.graph", Some(1), fx.forever_class_id, b"{}".to_vec());
        let open_start = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_workflow_start(&forever, &cfg).unwrap(),
            StartMode::Fresh,
        )
        .await
        .expect("an open range starts the run");
        assert!(
            matches!(open_start.item, StartWorkflowItemOutcome::Started { .. }),
            "{:?}",
            open_start.item
        );

        fx.pool.close();
        fx.db.drop().await;
    }
}
