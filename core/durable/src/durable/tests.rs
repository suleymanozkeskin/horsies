#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use uuid::Uuid;

use super::*;
use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::durable::CodedArgument;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{
    BuiltInCode, InvalidCallCode, QuarantineReason, SeatEndCode, WorkflowRunState,
};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
    SignalDeclaration, TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement, WaitTarget,
    WorkflowDeclaration, WorkflowForm, WorkflowVersionBody, WorkflowVersionDeclaration,
    TEST_DURABLE_SEGMENT_STEPS,
};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_model::core::value_codec::NoValueCodec;
use perennial_core_model::refusal::CallField;
use perennial_core_store::broker::claims::{
    claim_attempts, claim_wake_ups, ClaimAttemptsRequest, ClaimRouteInput, ClaimWakeUpsRequest,
    SkippedTaskNameIds, WakeUpClaimRouteInput,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::enqueue_task::{ensure_route_priorities_for_items, SendMode};
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::published_values::{
    read_workflow_published_value, PublishedValueData, ReadWorkflowPublishedValueOutcome,
};
use perennial_core_store::broker::registries::{
    register_worker, RegisteredIds, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE,
    TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
};
use perennial_core_store::broker::terminalization::{
    end_task_run, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::commands::CoverageOptions;
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, TaskSendDeadline, TaskSendDue, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::{PreparedDatabase, TestDatabase, WORKERS_START_NOW_SQL};
use perennial_core_store::workflow_engine::graph_runtime::{ChildAtParentEnd, GraphTimerTarget};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowItemOutcome,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

use perennial_core_store::broker::test_clock::INSTALL_TEST_CLOCK_SQL;

/// The `step_definitions` of the children: every task of the fixture.
pub(super) fn task_steps() -> Vec<WaitTarget> {
    ["work.echo", "work.inline", "work.db", "work.retry"]
        .into_iter()
        .map(|name| WaitTarget::Task(name.to_owned()))
        .collect()
}

/// The stored options of `work.retry`: a retry policy of three attempts.
const RETRY_ATTEMPTS_OPTIONS: &[u8] = br#"{"retry_policy":{"max_retries":2,"intervals_micros":[1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["APP_DECLARED_ERR"]}}"#;

/// The `step_definitions` of `dur.parent`: every task and both children.
pub(super) fn parent_steps() -> Vec<WaitTarget> {
    let mut steps = task_steps();
    steps.push(WaitTarget::Workflow("dur.child".to_owned()));
    steps.push(WaitTarget::Workflow("dur.child_limited".to_owned()));
    steps.push(WaitTarget::Workflow("dur.parent".to_owned()));
    steps
}

pub struct DurableFixture {
    pub db: TestDatabase,
    pub pool: Arc<CorePool>,
    pub ids: RegisteredIds,
    pub(super) wf_rc_id: i16,
    pub(super) task_rc_id: i16,
    pub queue_id: i16,
    pub parent_vid: i32,
    pub child_vid: i32,
    pub(super) limited_child_vid: i32,
    pub parent_route_id: i32,
    pub child_route_id: i32,
    pub(super) limited_child_route_id: i32,
    pub(super) task_route_id: i32,
}

/// The database of the fixture, prepared once per process: the test clock, the
/// registered definitions and their partitions.
static PREPARED_DURABLE_DATABASE: PreparedDatabase<RegisteredIds> = PreparedDatabase::new();

const WORKFLOW_RETENTION: RetentionClassDeclaration = RetentionClassDeclaration {
    family: RetentionFamily::Workflow,
    kind: RetentionKind::Period { days: 14 },
};

const TASK_RETENTION: RetentionClassDeclaration = RetentionClassDeclaration {
    family: RetentionFamily::Task,
    kind: RetentionKind::Period { days: 14 },
};

async fn set_up_durable_database(url: String) -> RegisteredIds {
    let mut client = perennial_core_store::test_support::connect(&url).await;
    client
        .batch_execute(INSTALL_TEST_CLOCK_SQL)
        .await
        .expect("install test clock");
    let ids = register_worker(&mut client, &durable_registration())
        .await
        .expect("register worker");
    let pool = session_core_pool_for_test_url(&url, 1);
    ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("ensure partition coverage");
    ids
}

/// The one worker of the fixture with its definitions.
fn durable_registration() -> RegistrationRequest {
    let wf_rc = WORKFLOW_RETENTION;
    let task_rc = TASK_RETENTION;
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 7701,
            hostname: "durable-test".to_owned(),
            process_name: "durable-test-worker".to_owned(),
            capabilities: vec![1, 2, 3],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![wf_rc, task_rc],
        error_codes: vec![
            "TASK_CANCELLED".to_owned(),
            "CANCELLED_BY_RUN".to_owned(),
            ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING.to_owned(),
            ERROR_CODE_STOPPED_BY_WORKFLOW_CODE.to_owned(),
            ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD.to_owned(),
            ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH.to_owned(),
            BuiltInCode::TaskTimeout.as_str().to_owned(),
            BuiltInCode::UnhandledException.as_str().to_owned(),
            BuiltInCode::RunLimitFull.as_str().to_owned(),
            BuiltInCode::ChildDepthLimitReached.as_str().to_owned(),
            BuiltInCode::InlineStepStoppedByWakeUpTimeLimit
                .as_str()
                .to_owned(),
            BuiltInCode::InlineStepStoppedByDatabaseFailure
                .as_str()
                .to_owned(),
            BuiltInCode::ResultTooLarge.as_str().to_owned(),
            BuiltInCode::ResultRefusedByValueCodec.as_str().to_owned(),
            BuiltInCode::ResultRefusedByDatabase.as_str().to_owned(),
            BuiltInCode::ReturnTextNotJson.as_str().to_owned(),
            "APP_DECLARED_ERR".to_owned(),
        ],
        queues: vec![QueueDeclaration {
            name: "default".to_owned(),
            priority: 50,
            permit_limit: Some(16),
            stripe_count: Some(2),
        }],
        run_limits: vec![RunLimitDeclaration {
            name: "refuse_one".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        }],
        tasks: vec![
            TaskDeclaration {
                name: "work.echo".to_owned(),
                placement: TaskPlacement::Queued {
                    queue_name: "default".to_owned(),
                    execution_mode: ExecutionMode::Isolated,
                    run_limit: None,
                    retention: Some(RetentionKind::Period { days: 14 }),
                },
                options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
                published_value_names: vec![],
            },
            TaskDeclaration {
                name: "work.inline".to_owned(),
                placement: TaskPlacement::Queued {
                    queue_name: "default".to_owned(),
                    execution_mode: ExecutionMode::Isolated,
                    run_limit: None,
                    retention: Some(RetentionKind::Period { days: 14 }),
                },
                options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
                published_value_names: vec![],
            },
            TaskDeclaration {
                name: "work.db".to_owned(),
                placement: TaskPlacement::DatabaseStep,
                options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
                published_value_names: vec![],
            },
            TaskDeclaration {
                name: "work.retry".to_owned(),
                placement: TaskPlacement::Queued {
                    queue_name: "default".to_owned(),
                    execution_mode: ExecutionMode::Isolated,
                    run_limit: None,
                    retention: Some(RetentionKind::Period { days: 14 }),
                },
                options: TaskOptionsSpec::from_encoded(RETRY_ATTEMPTS_OPTIONS.to_vec()),
                published_value_names: vec![],
            },
        ],
        workflows: vec![
            WorkflowDeclaration {
                name: "dur.parent".to_owned(),
                form: WorkflowForm::DurableFunction,
                signals: vec![SignalDeclaration {
                    name: "approval".to_owned(),
                    buffer_limit: 8,
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                }],
                published_value_names: vec!["status".to_owned()],
            },
            WorkflowDeclaration {
                name: "dur.child".to_owned(),
                form: WorkflowForm::DurableFunction,
                signals: vec![SignalDeclaration {
                    name: "approval".to_owned(),
                    buffer_limit: 8,
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                }],
                published_value_names: vec![],
            },
            WorkflowDeclaration {
                name: "dur.child_limited".to_owned(),
                form: WorkflowForm::DurableFunction,
                signals: vec![],
                published_value_names: vec![],
            },
        ],
        workflow_versions: vec![
            WorkflowVersionDeclaration {
                workflow_name: "dur.parent".to_owned(),
                body: WorkflowVersionBody::DurableFunction {
                    segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                    observed_definitions: vec![WaitTarget::Workflow("dur.child".to_owned())],
                    sent_definitions: vec![
                        WaitTarget::Task("work.echo".to_owned()),
                        WaitTarget::Workflow("dur.child".to_owned()),
                    ],
                },
                version: 1,
                wake_up_queue: "default".to_owned(),
                wake_up_priority: 50,
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                run_deadline:
                    perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                run_hooks: vec![],
                step_definitions: parent_steps(),
                signals: vec!["approval".to_owned()],
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            WorkflowVersionDeclaration {
                workflow_name: "dur.parent".to_owned(),
                body: WorkflowVersionBody::DurableFunction {
                    segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                },
                version: 2,
                wake_up_queue: "default".to_owned(),
                wake_up_priority: 50,
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                run_deadline:
                    perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                run_hooks: vec![],
                step_definitions: parent_steps(),
                signals: vec!["approval".to_owned()],
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            WorkflowVersionDeclaration {
                workflow_name: "dur.child".to_owned(),
                body: WorkflowVersionBody::DurableFunction {
                    segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                },
                version: 1,
                wake_up_queue: "default".to_owned(),
                wake_up_priority: 50,
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                run_deadline:
                    perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                run_hooks: vec![],
                step_definitions: task_steps(),
                signals: vec!["approval".to_owned()],
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            WorkflowVersionDeclaration {
                workflow_name: "dur.child_limited".to_owned(),
                body: WorkflowVersionBody::DurableFunction {
                    segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                    observed_definitions: vec![],
                    sent_definitions: vec![],
                },
                version: 1,
                wake_up_queue: "default".to_owned(),
                wake_up_priority: 50,
                execution_mode: ExecutionMode::Isolated,
                run_limit: Some(RunLimitBinding {
                    limit_name: "refuse_one".to_owned(),
                    scope: RunLimitScope::WholeLimit,
                }),
                run_deadline:
                    perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                run_hooks: vec![],
                step_definitions: task_steps(),
                signals: vec![],
                retention: Some(RetentionKind::Period { days: 14 }),
            },
        ],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    8_388_608,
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

impl DurableFixture {
    pub async fn new() -> Self {
        let (db, ids) = PREPARED_DURABLE_DATABASE
            .copy(set_up_durable_database)
            .await;
        db.client()
            .batch_execute(WORKERS_START_NOW_SQL)
            .await
            .expect("the worker starts now");
        let pool = Arc::new(session_core_pool_for_test_url(db.url(), 8));

        let wf_rc_id = ids.retention_classes[&WORKFLOW_RETENTION];
        let task_rc_id = ids.retention_classes[&TASK_RETENTION];

        let parent_vid = ids.workflow_versions[&("dur.parent".to_owned(), 1)];
        let child_vid = ids.workflow_versions[&("dur.child".to_owned(), 1)];
        let limited_child_vid = ids.workflow_versions[&("dur.child_limited".to_owned(), 1)];
        let queue_id = ids.queues["default"];

        let parent_route_id: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM perennial.perennial_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = 1",
                &[&parent_vid],
            )
            .await
            .unwrap()
            .get(0);
        let child_route_id: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM perennial.perennial_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = 1",
                &[&child_vid],
            )
            .await
            .unwrap()
            .get(0);
        let limited_child_route_id: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM perennial.perennial_claim_routes \
                 WHERE kind = 2 AND workflow_version_id = $1 AND execution_mode = 1",
                &[&limited_child_vid],
            )
            .await
            .unwrap()
            .get(0);
        let task_route_id: i32 = db
            .client()
            .query_one(
                "SELECT route_id FROM perennial.perennial_claim_routes \
                 WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
                &[&queue_id],
            )
            .await
            .unwrap()
            .get(0);

        Self {
            db,
            pool,
            ids,
            wf_rc_id,
            task_rc_id,
            queue_id,
            parent_vid,
            child_vid,
            limited_child_vid,
            parent_route_id,
            child_route_id,
            limited_child_route_id,
            task_route_id,
        }
    }

    pub async fn start_parent(&self, input: &[u8]) -> Uuid {
        let item = WorkflowStartItem::new("dur.parent", Some(1), self.wf_rc_id, input.to_vec());
        let prepared =
            prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).unwrap();
        let started = start_workflow(
            &self.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            StartMode::Fresh,
        )
        .await
        .unwrap();
        match started.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        }
    }

    pub async fn claim_and_begin(&self, route_id: i32, workflow_version_id: i32) -> BegunWakeUp {
        let claimed = claim_wake_ups(
            &self.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                registration: registration_of(&self.pool, self.ids.worker_id).await,
                routes: vec![WakeUpClaimRouteInput {
                    route_id,
                    workflow_version_id,
                    queue_id: self.queue_id,
                    queue_priority: 50,
                    execution_mode: ExecutionMode::Isolated,
                }],
                limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(claimed.claimed.len(), 1, "expected 1 claimed wake-up");
        let first = &claimed.claimed[0];
        match begin_wake_up(
            &self.pool,
            StatementLog::Off,
            &BeginWakeUpRequest {
                workflow_run_id: first.workflow_run_id,
                retention_class_id: first.retention_class_id,
                worker_id: self.ids.worker_id,
                claim_generation: first.claim_generation,
                served_version_ids: None,
                crash_limit: Some(5),
            },
        )
        .await
        .unwrap()
        {
            BeginWakeUpOutcome::Begun(b) | BeginWakeUpOutcome::AlreadyBegun(b) => b,
            other => panic!("expected Begun, got {other:?}"),
        }
    }

    pub async fn complete_one_queued_task(&self, output: &[u8]) -> Uuid {
        let claimed = claim_attempts(
            &self.pool,
            StatementLog::Off,
            &ClaimAttemptsRequest {
                registration: registration_of(&self.pool, self.ids.worker_id).await,
                routes: vec![ClaimRouteInput {
                    route_id: self.task_route_id,
                    queue_id: self.queue_id,
                    queue_priority: 50,
                    execution_mode: ExecutionMode::Isolated,
                }],
                limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
                lease: Duration::from_secs(30),
                skipped_task_name_ids: SkippedTaskNameIds::none(),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .unwrap();
        let item = claimed
            .claimed
            .into_iter()
            .next()
            .expect("expected one claimable task");

        // Transition claimed -> begun (state 2 -> 3) before ending.
        self.db
            .client()
            .execute(
                "UPDATE perennial.perennial_attempt_queue \
                 SET state = 3, begun_at = greatest(perennial.perennial_now(), claimed_at) \
                 WHERE task_run_id = $1",
                &[&item.task_run_id],
            )
            .await
            .unwrap();

        let fence = AttemptFence::new(
            item.task_run_id,
            item.claim_generation,
            self.ids.worker_id,
            item.attempt,
        )
        .unwrap();
        let end_item =
            EndTaskRunItem::worker_completed(fence, item.retention_class_id, Some(output.to_vec()))
                .with_key(perennial_core_store::broker::terminalization::RunKey::NoKey);
        let outcome = end_task_run(
            &self.pool,
            StatementLog::Off,
            Some(&NoValueCodec),
            &end_item,
            EndBatchOptions::default(),
            None,
        )
        .await
        .unwrap();
        assert!(
            matches!(outcome, EndTaskRunItemOutcome::Applied { .. }),
            "expected Applied task end, got {outcome:?}"
        );
        item.task_run_id
    }

    /// The stored quarantine detail of a run, for a failure message; empty
    /// when the run has none.
    pub(super) async fn quarantine_text(&self, run_id: Uuid) -> String {
        let row = self
            .db
            .client()
            .query_one(
                "SELECT quarantine_detail FROM perennial.perennial_workflow_runs \
                 WHERE id = $1 AND retention_class_id = $2",
                &[&run_id, &self.wf_rc_id],
            )
            .await
            .unwrap();
        let detail: Option<Vec<u8>> = row.get("quarantine_detail");
        detail
            .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
            .unwrap_or_default()
    }

    pub(super) async fn read_run_state_and_quarantine(&self, run_id: Uuid) -> (i16, Option<i16>) {
        let row = self
            .db
            .client()
            .query_one(
                "SELECT state, quarantine_reason \
                 FROM perennial.perennial_workflow_runs \
                 WHERE id = $1 AND retention_class_id = $2",
                &[&run_id, &self.wf_rc_id],
            )
            .await
            .unwrap();
        (row.get("state"), row.get("quarantine_reason"))
    }
}

// ---------------------------------------------------------------------------
// Pure Unit Tests
// ---------------------------------------------------------------------------

#[test]
fn durable_step_kind_state_and_metadata_roundtrip() {
    for code in 1..=19_i16 {
        let k = DurableStepKind::from_db_code(code).expect("valid kind");
        assert_eq!(k.to_db_code(), code);
    }
    assert!(DurableStepKind::from_db_code(0).is_none());
    assert!(DurableStepKind::from_db_code(20).is_none());

    for code in 1..=8_i16 {
        let s = DurableStepState::from_db_code(code).expect("valid state");
        assert_eq!(s.to_db_code(), code);
        assert_eq!(s.is_ended(), code >= 4);
    }

    let meta = DurableStepMetadata::for_child("child.wf", Some(3), ChildAtParentEnd::KeepRunning);
    let encoded = meta.encode();
    let decoded = DurableStepMetadata::decode(&encoded).expect("decode HDS1");
    assert_eq!(decoded, meta);

    let patch_meta = DurableStepMetadata::for_record("fix-42", DurableRecordSubtype::Patch);
    assert_eq!(
        DurableStepMetadata::decode(&patch_meta.encode()).expect("decode patch"),
        patch_meta
    );
}

/// Whether the wake-up entry of `run` waits for the due time of its one
/// open wait: the suspend armed the entry at its least timer.
pub(super) async fn wake_up_waits_for_open_wait(fx: &DurableFixture, run: Uuid) -> bool {
    fx.db
        .client()
        .query_one(
            "SELECT q.state = 1 AND q.due_at = w.due_at \
             FROM perennial.perennial_wake_up_queue q \
             JOIN perennial.perennial_workflow_run_open_waits w ON w.workflow_run_id = q.workflow_run_id \
             WHERE q.workflow_run_id = $1",
            &[&run],
        )
        .await
        .unwrap()
        .get(0)
}

/// A recorded `now` step of segment 2 at `step_seq`.
pub(super) fn recorded_now_step(step_seq: i32) -> RecordedStepRow {
    RecordedStepRow {
        step_seq,
        kind: DurableStepKind::RecordedValue,
        state: DurableStepState::Succeeded,
        segment: 2,
        task_run_id: None,
        child_workflow_run_id: None,
        input_digest: None,
        due_at: None,
        started_at: Some(Utc::now()),
        ended_at: Some(Utc::now()),
        ended_rank: Some(step_seq),
        wait_member_step_seqs: None,
        remaining_members: None,
        inline_attempt_claimed_at: None,
        inline_attempt_began_at: None,
        inline_attempt_claim_generation: None,
        metadata: Some(DurableStepMetadata::for_record(
            "now",
            DurableRecordSubtype::Now,
        )),
    }
}

/// `segment_steps_left` counts the steps of the active segment from its
/// first step number: the replay position before the first call has all
/// steps left, a replayed step and a new recorded step each take one, it
/// reaches 0 at the segment's last step, and the next call is `SEGMENT_FULL`.
#[test]
fn the_steps_left_in_a_segment_count_down_to_zero_at_its_last_step() {
    let mut cursor = ReplayCursor::new(2, 7, Some(3), vec![recorded_now_step(8)], vec![]);
    assert_eq!(
        cursor.segment_steps_left(),
        3,
        "a recorded step after the replay position is not used yet"
    );
    let ReplayDecision::Replayed(_) = cursor.advance(&DurableReplayOp::Now).expect("step 8") else {
        panic!("step 8 replays");
    };
    assert_eq!(
        cursor.segment_steps_left(),
        2,
        "the replayed step 8 is used"
    );
    for (step_seq, left) in [(9, 1), (10, 0)] {
        let decision = cursor.advance(&DurableReplayOp::Now).expect("a new step");
        assert_eq!(decision, ReplayDecision::NewStep { step_seq });
        cursor.register_persisted_step(recorded_now_step(step_seq), None);
        assert_eq!(cursor.segment_steps_left(), left, "after step {step_seq}");
    }
    let full = cursor
        .advance(&DurableReplayOp::Now)
        .expect_err("the segment is full");
    assert_eq!(full.reason(), QuarantineReason::SegmentFull);
    assert_eq!(cursor.segment_steps_left(), 0);
}

/// The steps left at the replay position are the same on a fresh execution
/// and on every replay with the same recorded history, whether the recorded
/// steps lie before or after the cursor.
#[test]
fn the_steps_left_in_a_segment_are_those_of_the_replay_position() {
    for (first_seq, max_steps, recorded_seqs) in [
        (0, 5, vec![1, 2]),
        (7, 3, vec![8]),
        (4, 4, vec![5, 6, 7, 8]),
    ] {
        let recorded: Vec<_> = recorded_seqs
            .iter()
            .copied()
            .map(recorded_now_step)
            .collect();
        let mut cursor = ReplayCursor::new(2, first_seq, Some(max_steps), recorded, vec![]);
        let mut expected = max_steps;
        assert_eq!(cursor.segment_steps_left(), expected);
        for step_seq in (first_seq + 1)..=(first_seq + max_steps) {
            let decision = cursor.advance(&DurableReplayOp::Now).expect("a step");
            match decision {
                ReplayDecision::Replayed(_) => {}
                ReplayDecision::NewStep { step_seq: seq } => {
                    assert_eq!(seq, step_seq);
                    cursor.register_persisted_step(recorded_now_step(seq), None);
                }
            }
            expected -= 1;
            assert_eq!(
                cursor.segment_steps_left(),
                expected,
                "after step {step_seq} in segment first {first_seq}"
            );
        }
        assert_eq!(cursor.segment_steps_left(), 0);
    }
}

#[test]
fn replay_cursor_classifies_all_divergences_and_bounds() {
    let d1 = compute_durable_input_digest(DurableStepKind::QueuedTask, "task.a", b"{\"x\":1}");
    let step1 = RecordedStepRow {
        step_seq: 1,
        kind: DurableStepKind::QueuedTask,
        state: DurableStepState::Succeeded,
        segment: 1,
        task_run_id: Some(Uuid::nil()),
        child_workflow_run_id: None,
        input_digest: Some(d1),
        due_at: None,
        started_at: Some(Utc::now()),
        ended_at: Some(Utc::now()),
        ended_rank: Some(1),
        wait_member_step_seqs: None,
        remaining_members: None,
        inline_attempt_claimed_at: None,
        inline_attempt_began_at: None,
        inline_attempt_claim_generation: None,
        metadata: Some(DurableStepMetadata::for_target("task.a")),
    };

    // 1. Same task, changed input -> StepInputChanged (3).
    let mut c_input = ReplayCursor::new(1, 0, Some(10), vec![step1.clone()], vec![]);
    let err = c_input
        .advance(&DurableReplayOp::TaskStep {
            task_name: "task.a",
            input_digest: compute_durable_input_digest(
                DurableStepKind::QueuedTask,
                "task.a",
                b"{\"x\":2}",
            ),
        })
        .unwrap_err();
    assert_eq!(err.reason(), QuarantineReason::StepInputChanged);

    // 2. Different task target -> JournalMismatch (2).
    let mut c_target = ReplayCursor::new(1, 0, Some(10), vec![step1.clone()], vec![]);
    let err = c_target
        .advance(&DurableReplayOp::TaskStep {
            task_name: "task.b",
            input_digest: d1,
        })
        .unwrap_err();
    assert_eq!(err.reason(), QuarantineReason::JournalMismatch);

    // 3. Early return with unconsumed recorded step -> JournalMismatch (2).
    let c_early = ReplayCursor::new(1, 0, Some(10), vec![step1.clone()], vec![]);
    let err = c_early.verify_body_return_complete().unwrap_err();
    assert_eq!(err.reason(), QuarantineReason::JournalMismatch);

    // 4. Armed suspend swallowed -> DurableSuspendSwallowed (12).
    let mut c_swallow = ReplayCursor::new(1, 0, Some(10), vec![step1.clone()], vec![]);
    c_swallow.arm_suspend(DurableSuspendSignal {
        step_seq: 1,
        wake_up_generation: Some(1),
        reason: DurableSuspendReason::WaitingOnStep,
        next_due_at: None,
    });
    assert_eq!(
        c_swallow
            .verify_body_return_complete()
            .unwrap_err()
            .reason(),
        QuarantineReason::DurableSuspendSwallowed
    );

    // 5. Segment cap exceeded -> SegmentFull (6).
    let mut c_cap = ReplayCursor::new(1, 0, Some(1), vec![step1], vec![]);
    let _ = c_cap
        .advance(&DurableReplayOp::TaskStep {
            task_name: "task.a",
            input_digest: d1,
        })
        .unwrap();
    let cap_err = c_cap.advance(&DurableReplayOp::Now).unwrap_err();
    assert_eq!(cap_err.reason(), QuarantineReason::SegmentFull);

    // 6. Sleep > 365 days relative digest is deterministic.
    let s400 = GraphTimerTarget::after_duration(Duration::from_secs(400 * 86_400));
    assert_eq!(
        compute_sleep_input_digest(&s400),
        compute_sleep_input_digest(&s400)
    );
}

#[test]
fn the_digest_of_a_recorded_input_and_of_a_sleep_is_its_stored_value() {
    // The values are computed outside this crate, from the form that the functions document. A replay compares them with the
    // digests of the run, so they must not change.
    let input = compute_durable_input_digest(
        DurableStepKind::QueuedTask,
        "orders.charge",
        b"{\"order\":7}",
    );
    assert_eq!(input.to_string(), "75cbccdb-6900-41ed-6bea-5c0a504417a3");
    let minute = GraphTimerTarget::after_duration(Duration::from_secs(60));
    assert_eq!(
        compute_sleep_input_digest(&minute).to_string(),
        "669e9793-c5a0-d35e-4869-91fcf7504921"
    );
    let time = chrono::DateTime::<Utc>::from_timestamp_millis(1_796_688_123_456).expect("a time");
    assert_eq!(
        compute_sleep_input_digest(&GraphTimerTarget::Until(time)).to_string(),
        "e5eb1e87-9f46-115c-166a-9abcb058e19f"
    );
}

/// Replaying 1,000 recorded steps shares each `Arc<RecordedStepRow>` without
/// cloning or boxing step rows, and borrows `DurableReplayOp` names and slices.
#[test]
fn replay_cursor_advance_shares_recorded_step_rows_across_1000_steps() {
    let task_name = "task.replay_zero_copy";
    let digest = compute_durable_input_digest(DurableStepKind::QueuedTask, task_name, b"{}");
    let stop_members = [1_i32, 2];

    let mut steps = Vec::with_capacity(1_000);
    for seq in 1..=999_i32 {
        steps.push(RecordedStepRow {
            step_seq: seq,
            kind: DurableStepKind::QueuedTask,
            state: DurableStepState::Succeeded,
            segment: 1,
            task_run_id: Some(Uuid::from_u128(seq as u128)),
            child_workflow_run_id: None,
            input_digest: Some(digest),
            due_at: None,
            started_at: None,
            ended_at: None,
            ended_rank: Some(seq),
            wait_member_step_seqs: None,
            remaining_members: None,
            inline_attempt_claimed_at: None,
            inline_attempt_began_at: None,
            inline_attempt_claim_generation: None,
            metadata: Some(DurableStepMetadata::for_target(task_name)),
        });
    }
    steps.push(RecordedStepRow {
        step_seq: 1_000,
        kind: DurableStepKind::StopSteps,
        state: DurableStepState::Succeeded,
        segment: 1,
        task_run_id: None,
        child_workflow_run_id: None,
        input_digest: None,
        due_at: None,
        started_at: None,
        ended_at: None,
        ended_rank: Some(1_000),
        wait_member_step_seqs: Some(stop_members.to_vec()),
        remaining_members: None,
        inline_attempt_claimed_at: None,
        inline_attempt_began_at: None,
        inline_attempt_claim_generation: None,
        metadata: None,
    });

    let mut cursor = ReplayCursor::new(1, 0, Some(1_000), steps, Vec::new());
    for seq in 1..=999_i32 {
        let expected_ptr: *const RecordedStepRow = cursor.step(seq).expect("recorded step");
        let decision = cursor
            .advance(&DurableReplayOp::TaskStep {
                task_name,
                input_digest: digest,
            })
            .expect("task step replays");
        let ReplayDecision::Replayed(replayed) = decision else {
            panic!("expected replayed decision at step {seq}");
        };
        assert_eq!(
            Arc::as_ptr(&replayed),
            expected_ptr,
            "step {seq} must share the cursor's RecordedStepRow without cloning"
        );
    }
    let expected_stop_ptr: *const RecordedStepRow = cursor.step(1_000).expect("stop step");
    let stop_decision = cursor
        .advance(&DurableReplayOp::StopSteps {
            member_step_seqs: &stop_members,
        })
        .expect("stop step replays");
    let ReplayDecision::Replayed(replayed_stop) = stop_decision else {
        panic!("expected replayed decision at step 1000");
    };
    assert_eq!(
        Arc::as_ptr(&replayed_stop),
        expected_stop_ptr,
        "stop step must share the cursor's RecordedStepRow without cloning"
    );
}

// ---------------------------------------------------------------------------
// PostgreSQL 18.2 Integration Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn durable_multi_wake_up_replay_record_patch_sleep_over_365d_publish_and_task() {
    let fx = DurableFixture::new().await;
    let run_id = fx.start_parent(b"{\"job\":\"alpha\"}").await;

    let record_calls = Arc::new(AtomicUsize::new(0));
    let recorded_now_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded_id_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let patch_seen = Arc::new(std::sync::Mutex::new(Vec::new()));

    // Wake-up 1: record, now, new_id, patch(true), publish, sleep(400d) -> suspends on sleep.
    let begun1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(begun1.workflow_run_id, run_id);

    let rc1 = Arc::clone(&record_calls);
    let ns1 = Arc::clone(&recorded_now_seen);
    let is1 = Arc::clone(&recorded_id_seen);
    let ps1 = Arc::clone(&patch_seen);
    let rep1 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                assert_eq!(ctx.input(), b"{\"job\":\"alpha\"}");
                let rec = ctx
                    .record(|| {
                        rc1.fetch_add(1, Ordering::SeqCst);
                        b"\"seed-42\"".to_vec()
                    })
                    .await?;
                assert_eq!(rec, DurableStepOutcome::Succeeded(b"\"seed-42\"".to_vec()));
                let ts = ctx.now().await?;
                ns1.lock().unwrap().push(ts);
                let uid = ctx.new_id().await?;
                is1.lock().unwrap().push(uid);
                let patched = ctx.patch("use_new_algo").await?;
                ps1.lock().unwrap().push(patched);
                ctx.publish("status", b"\"sleeping\"").await?;
                // > 365 days sleep (400 days) accepted with NO 365-day cap!
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(
                    400 * 86_400,
                )))
                .await?;
                let task_out = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"{\"n\":1}".to_vec()))
                    .await?;
                match task_out {
                    DurableStepOutcome::Succeeded(bytes) => Ok(DurableBodyResult::Completed(bytes)),
                    other => panic!("unexpected task outcome {other:?}"),
                }
            })
        },
    )
    .await
    .unwrap();

    assert!(matches!(
        rep1.outcome,
        DurableTurnOutcome::Suspend {
            next_due_at: Some(_),
            ..
        }
    ));
    assert_eq!(record_calls.load(Ordering::SeqCst), 1);

    // Verify published value exists in perennial_workflow_run_published_values.
    let pub_count: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_published_values WHERE workflow_run_id = $1",
            &[&run_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(pub_count, 1);

    // The suspend armed the wake-up entry at the sleep's due time; the clock
    // passes it, and the due entry is claimed and begun.
    assert!(wake_up_waits_for_open_wait(&fx, run_id).await);
    fx.db
        .client()
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(interval '401 days')",
            &[],
        )
        .await
        .unwrap();

    // Wake-up 2: replays record/now/new_id/patch (the stored marker)/publish/sleep,
    // launches task step `work.echo` and suspends!
    let begun2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let rc2 = Arc::clone(&record_calls);
    let ns2 = Arc::clone(&recorded_now_seen);
    let is2 = Arc::clone(&recorded_id_seen);
    let ps2 = Arc::clone(&patch_seen);
    let rep2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let rec = ctx
                    .record(|| {
                        rc2.fetch_add(1, Ordering::SeqCst);
                        b"\"SHOULD_NOT_RUN\"".to_vec()
                    })
                    .await?;
                assert_eq!(rec, DurableStepOutcome::Succeeded(b"\"seed-42\"".to_vec()));
                let ts2 = ctx.now().await?;
                ns2.lock().unwrap().push(ts2);
                let uid2 = ctx.new_id().await?;
                is2.lock().unwrap().push(uid2);
                // The marker is replayed: the patch still applies.
                let patched = ctx.patch("use_new_algo").await?;
                ps2.lock().unwrap().push(patched);
                ctx.publish("status", b"\"sleeping\"").await?;
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(
                    400 * 86_400,
                )))
                .await?;
                let task_out = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"{\"n\":1}".to_vec()))
                    .await?;
                match task_out {
                    DurableStepOutcome::Succeeded(bytes) => Ok(DurableBodyResult::Completed(bytes)),
                    other => panic!("unexpected task outcome {other:?}"),
                }
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(rep2.outcome, DurableTurnOutcome::Suspend { .. }));
    assert_eq!(record_calls.load(Ordering::SeqCst), 1);

    // Complete queued task `work.echo` -> delivers inbox kind=1 & re-arms workflow!
    let _tid = fx.complete_one_queued_task(b"{\"echoed\":true}").await;

    // Wake-up 3: replays everything deterministically and completes!
    let begun3 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let rc3 = Arc::clone(&record_calls);
    let ns3 = Arc::clone(&recorded_now_seen);
    let is3 = Arc::clone(&recorded_id_seen);
    let ps3 = Arc::clone(&patch_seen);
    let rep3 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun3,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _ = ctx
                    .record(|| {
                        rc3.fetch_add(1, Ordering::SeqCst);
                        Vec::new()
                    })
                    .await?;
                let ts3 = ctx.now().await?;
                ns3.lock().unwrap().push(ts3);
                let uid3 = ctx.new_id().await?;
                is3.lock().unwrap().push(uid3);
                let patched3 = ctx.patch("use_new_algo").await?;
                ps3.lock().unwrap().push(patched3);
                ctx.publish("status", b"\"sleeping\"").await?;
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(
                    400 * 86_400,
                )))
                .await?;
                let task_out = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"{\"n\":1}".to_vec()))
                    .await?;
                match task_out {
                    DurableStepOutcome::Succeeded(bytes) => Ok(DurableBodyResult::Completed(bytes)),
                    other => panic!("unexpected task outcome {other:?}"),
                }
            })
        },
    )
    .await
    .unwrap();

    assert!(matches!(rep3.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(record_calls.load(Ordering::SeqCst), 1);
    {
        // The guards end here, before the next await.
        let nows = recorded_now_seen.lock().unwrap();
        assert_eq!(nows.len(), 3);
        assert_eq!(nows[0], nows[1]);
        assert_eq!(nows[1], nows[2]);
        let ids = recorded_id_seen.lock().unwrap();
        assert_eq!(ids.len(), 3);
        assert_eq!(ids[0], ids[1]);
        assert_eq!(ids[1], ids[2]);
        assert_eq!(*patch_seen.lock().unwrap(), vec![true, true, true]);
    }

    let (state, q_reason) = fx.read_run_state_and_quarantine(run_id).await;
    assert_eq!(state, 7);
    assert_eq!(q_reason, None);
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(fx.db.url()).await;
}

#[tokio::test]
async fn durable_replay_divergence_quarantines_with_exact_reasons() {
    let fx = DurableFixture::new().await;

    // Case A: StepInputChanged (3)
    let run_a = fx.start_parent(b"{}").await;
    let b1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r1 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let _ = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"{\"v\":1}".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(b"ok".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(r1.outcome, DurableTurnOutcome::Suspend { .. }));
    let _ = fx.complete_one_queued_task(b"\"done\"").await;

    let b2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                // Mutate input bytes on replay -> StepInputChanged (3)!
                let _ = ctx
                    .run_task(DurableTaskRequest::new(
                        "work.echo",
                        b"{\"v\":999}".to_vec(),
                    ))
                    .await?;
                Ok(DurableBodyResult::Completed(b"ok".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        r2.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::StepInputChanged,
            ..
        }
    ));
    let (st_a, qr_a) = fx.read_run_state_and_quarantine(run_a).await;
    assert_eq!(st_a, 3);
    assert_eq!(qr_a, Some(QuarantineReason::StepInputChanged.to_db_code()));

    // Case B: JournalMismatch (2) on patch ID divergence
    let run_b = fx.start_parent(b"{}").await;
    let bb1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let _ = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bb1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let _ = ctx.patch("patch_alpha").await?;
                let _ = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(b"ok".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    let _ = fx.complete_one_queued_task(b"\"done\"").await;

    let bb2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let rb2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bb2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let _ = ctx.patch("patch_BETA_WRONG").await?;
                Ok(DurableBodyResult::Completed(b"ok".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        rb2.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::JournalMismatch,
            ..
        }
    ));
    let (st_b, qr_b) = fx.read_run_state_and_quarantine(run_b).await;
    assert_eq!(st_b, 3);
    assert_eq!(qr_b, Some(QuarantineReason::JournalMismatch.to_db_code()));
}

#[tokio::test]
async fn durable_suspend_swallowed_quarantines_reason_12() {
    let fx = DurableFixture::new().await;

    // Form A: catches Suspend and returns Completed normally -> DurableSuspendSwallowed (12)!
    let run_a = fx.start_parent(b"{}").await;
    let b1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r1 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let res = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                    .await;
                assert!(matches!(res, Err(DurableBodyError::Suspend(_))));
                // Buggy user code swallows Suspend and returns Ok(Completed)!
                Ok(DurableBodyResult::Completed(b"\"swallowed\"".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        r1.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::DurableSuspendSwallowed,
            ..
        }
    ));
    let (st_a, qr_a) = fx.read_run_state_and_quarantine(run_a).await;
    assert_eq!(st_a, 3);
    assert_eq!(
        qr_a,
        Some(QuarantineReason::DurableSuspendSwallowed.to_db_code())
    );

    // Form B: catches Suspend and invokes another ctx method -> DurableSuspendSwallowed (12)!
    let run_b = fx.start_parent(b"{}").await;
    let b2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let _swallowed = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"2".to_vec()))
                    .await;
                let _ = ctx.record(|| b"123".to_vec()).await?;
                Ok(DurableBodyResult::Completed(b"ok".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        r2.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::DurableSuspendSwallowed,
            ..
        }
    ));
    let (st_b, qr_b) = fx.read_run_state_and_quarantine(run_b).await;
    assert_eq!(st_b, 3);
    assert_eq!(
        qr_b,
        Some(QuarantineReason::DurableSuspendSwallowed.to_db_code())
    );
}

#[tokio::test]
async fn durable_segments_open_step_refusal_o_segment_replay_and_segment_full() {
    let fx = DurableFixture::new().await;
    let run_id = fx.start_parent(b"{\"round\":1}").await;

    // Wake-up 1: start task step, attempt new_segment while open -> refused with NewSegmentWithOpenSteps!
    let b1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r1 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let h = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"s1\"".to_vec()))
                    .await?;
                let err = ctx.new_segment(b"{\"round\":2}".to_vec(), None).unwrap_err();
                assert!(matches!(
                    err,
                    DurableBodyError::NewSegment(NewSegmentError::NewSegmentWithOpenSteps { open_steps }) if open_steps >= 1
                ));
                let _ = ctx.await_step(h)?;
                ctx.new_segment(b"{\"round\":2}".to_vec(), None)
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(r1.outcome, DurableTurnOutcome::Suspend { .. }));

    // Complete task step so open_steps drops to 0.
    let _ = fx.complete_one_queued_task(b"\"s1-done\"").await;

    // Wake-up 2: step 1 is now closed -> new_segment succeeds, advances segment 1 -> 2!
    let b2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let h = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"s1\"".to_vec()))
                    .await?;
                // The replay of the refused call gives the recorded refusal,
                // though the step has ended.
                let err = ctx.new_segment(b"{\"round\":2}".to_vec(), None).unwrap_err();
                assert!(matches!(
                    err,
                    DurableBodyError::NewSegment(NewSegmentError::NewSegmentWithOpenSteps { open_steps }) if open_steps >= 1
                ));
                let out = ctx.await_step(h)?;
                assert_eq!(out, DurableStepOutcome::Succeeded(b"\"s1-done\"".to_vec()));
                ctx.new_segment(b"{\"round\":2}".to_vec(), None)
            })
        },
    )
    .await
    .unwrap();
    assert_eq!(
        r2.segment,
        SegmentLoad::Loaded {
            segment: 1,
            first_seq: 0,
            loaded_steps: 2,
        },
        "the step and the record of the refused call"
    );
    assert!(matches!(
        r2.outcome,
        DurableTurnOutcome::NewSegment {
            new_segment: 2,
            new_segment_first_seq: 2,
            ..
        }
    ));

    // Verify wake-up row recorded ended_how = 6 (NewSegment).
    let wu_ended_how: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT ended_how FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1 AND wake_up_generation = $2",
            &[&run_id, &b2.claim_generation],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(wu_ended_how, SeatEndCode::NewSegment.to_db_code());

    // Wake-up 3 (Segment 2): MUST load 0 steps (O(segment) — segment 1 steps NOT loaded!)
    // and see carried input `{"round":2}`!
    let b3 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r3 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b3,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                assert_eq!(ctx.segment(), 2);
                assert_eq!(
                    ctx.segment_first_seq(),
                    2,
                    "the step and the record of the refused call are the first segment"
                );
                assert_eq!(ctx.loaded_step_count(), 0);
                assert_eq!(ctx.input(), b"{\"round\":2}");
                let r = ctx.record(|| b"\"carried-ok\"".to_vec()).await?;
                match r {
                    DurableStepOutcome::Succeeded(b) => Ok(DurableBodyResult::Completed(b)),
                    other => panic!("unexpected {other:?}"),
                }
            })
        },
    )
    .await
    .unwrap();
    assert_eq!(
        r3.segment,
        SegmentLoad::Loaded {
            segment: 2,
            first_seq: 2,
            loaded_steps: 0,
        }
    );
    assert!(matches!(r3.outcome, DurableTurnOutcome::Completed { .. }));

    // Segment overflow (`SEGMENT_FULL` reason 6): cap segment to 2 steps, attempt 3rd!
    let run_full = fx.start_parent(b"{}").await;
    let bf = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let opts = DurableRunOptions {
        max_steps_per_segment: 2,
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let rf = run_durable_wake_up(Arc::clone(&fx.pool), StatementLog::Off, &bf, &opts, |ctx| {
        Box::pin(async move {
            let _ = ctx.record(|| b"1".to_vec()).await?;
            let _ = ctx.record(|| b"2".to_vec()).await?;
            let _ = ctx.record(|| b"3".to_vec()).await?;
            Ok(DurableBodyResult::Completed(b"ok".to_vec()))
        })
    })
    .await
    .unwrap();
    assert!(matches!(
        rf.outcome,
        DurableTurnOutcome::Quarantined {
            reason: QuarantineReason::SegmentFull,
            ..
        }
    ));
    let (st_f, qr_f) = fx.read_run_state_and_quarantine(run_full).await;
    assert_eq!(st_f, 3);
    assert_eq!(qr_f, Some(QuarantineReason::SegmentFull.to_db_code()));
}

#[tokio::test]
async fn durable_inline_step_replays_once_and_emits_code_22_on_wake_up_time_limit() {
    let fx = DurableFixture::new().await;

    // Part A: inline step executes once, records perennial_task_run_ends (invocation=2, ended_how=19),
    // and replays verbatim on wake-up 2 without re-running body!
    let run_a = fx.start_parent(b"{}").await;
    let exec_count = Arc::new(AtomicUsize::new(0));
    let b1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let ec1 = Arc::clone(&exec_count);
    let r1 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let out = ctx
                    .inline_step(
                        "work.inline",
                        b"{\"x\":7}".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        move |inp| {
                            let c = Arc::clone(&ec1);
                            async move {
                                c.fetch_add(1, Ordering::SeqCst);
                                assert_eq!(inp, b"{\"x\":7}");
                                Ok(b"{\"y\":49}".to_vec())
                            }
                        },
                    )
                    .await?;
                assert_eq!(out, DurableStepOutcome::Succeeded(b"{\"y\":49}".to_vec()));
                // Suspend on queued task step to force wake-up 2 replay.
                let _ = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"\"after\"".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(b"{\"y\":49}".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(r1.outcome, DurableTurnOutcome::Suspend { .. }));
    assert_eq!(exec_count.load(Ordering::SeqCst), 1);

    // Verify perennial_task_runs (invocation = 2, route_id IS NULL) & perennial_task_run_ends (ended_how = 19).
    let inline_row = fx
        .db
        .client()
        .query_one(
            "SELECT r.invocation, r.route_id, e.outcome, e.ended_how \
             FROM perennial.perennial_task_runs r \
             JOIN perennial.perennial_task_run_ends e \
               ON e.task_run_id = r.id AND e.retention_class_id = r.retention_class_id \
             WHERE r.workflow_run_id = $1 AND r.step_seq = 1",
            &[&run_a],
        )
        .await
        .unwrap();
    assert_eq!(inline_row.get::<_, i16>("invocation"), 2);
    assert_eq!(inline_row.get::<_, Option<i32>>("route_id"), None);
    assert_eq!(inline_row.get::<_, i16>("outcome"), 1);
    assert_eq!(
        inline_row.get::<_, Option<i16>>("ended_how"),
        Some(SeatEndCode::BodyEnded.to_db_code())
    );

    let _ = fx.complete_one_queued_task(b"\"done\"").await;

    // Wake-up 2: replays inline step WITHOUT invoking closure!
    let b2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let ec2 = Arc::clone(&exec_count);
    let r2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let out = ctx
                    .inline_step(
                        "work.inline",
                        b"{\"x\":7}".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        move |_| {
                            let c = Arc::clone(&ec2);
                            async move {
                                c.fetch_add(1, Ordering::SeqCst);
                                Ok(b"\"SHOULD_NOT_RUN\"".to_vec())
                            }
                        },
                    )
                    .await?;
                assert_eq!(out, DurableStepOutcome::Succeeded(b"{\"y\":49}".to_vec()));
                let _ = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"\"after\"".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(b"{\"y\":49}".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(r2.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(exec_count.load(Ordering::SeqCst), 1);

    // Part B: slow inline step exceeds WAKE_UP_TIME_LIMIT -> emits code 22!
    let run_b = fx.start_parent(b"{}").await;
    let bb = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let tight_opts = crate::durable_test_support::step_attempts::long_wake_up(&fx);
    let rb = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bb,
        &tight_opts,
        |ctx| {
            Box::pin(async move {
                let _ = ctx
                    .inline_step(
                        "work.inline",
                        b"\"slow\"".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        |_| async {
                            perennial_core_store::test_support::pass_time(
                                crate::durable_test_support::step_attempts::WAKE_UP_LIMIT,
                            )
                            .await;
                            std::future::pending::<Result<Vec<u8>, InlineStepBodyError>>().await
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"ok".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        rb.outcome,
        DurableTurnOutcome::WakeUpTimeLimit { .. }
    ));

    let code22_row = fx
        .db
        .client()
        .query_one(
            "SELECT e.ended_how, e.outcome, ec.code \
             FROM perennial.perennial_task_runs r \
             JOIN perennial.perennial_task_run_ends e \
               ON e.task_run_id = r.id AND e.retention_class_id = r.retention_class_id \
             JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
             WHERE r.workflow_run_id = $1 AND r.step_seq = 1",
            &[&run_b],
        )
        .await
        .unwrap();
    assert_eq!(code22_row.get::<_, Option<i16>>("ended_how"), Some(22));
    assert_eq!(code22_row.get::<_, i16>("outcome"), 2);
    assert_eq!(
        code22_row.get::<_, String>("code"),
        BuiltInCode::InlineStepStoppedByWakeUpTimeLimit.as_str()
    );
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(fx.db.url()).await;
}

/// When the wake-up time limit fires inside an inline step body, committing the
/// step end must keep `WakeUpPhase::InlineStep` instead of switching to
/// `WakeUpPhase::PerennialDbCall`. Otherwise the host's deadline sleep racing
/// against the step's end write misattributes the wake-up as unblamed
/// `TimeLimitInDatabaseCall` instead of `TimeLimitAloneInOwnCode` on an
/// isolated seat or `TimeLimitOnSharedSeat` on a shared seat.
#[tokio::test]
async fn inline_step_time_limit_keeps_inline_phase_during_end_write() {
    use crate::host::running_body::wake_up_host::{
        resolve_wake_up_time_limit_code, WakeUpPhaseTracker, WakeUpSeatKind,
    };
    use crate::host::running_body::wake_up_report::WakeUpPhase;

    let fx = DurableFixture::new().await;
    let run_id = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let limit =
        tokio::time::Instant::now() + crate::durable_test_support::step_attempts::WAKE_UP_LIMIT;
    let phase = WakeUpPhaseTracker::with_limit(WakeUpPhase::ReplayOrUserCode, limit.into_std());
    let body_started = Arc::new(tokio::sync::Notify::new());
    let body_started_in = Arc::clone(&body_started);
    let tight_opts = DurableRunOptions {
        wake_up_time_limit: crate::durable_test_support::step_attempts::WAKE_UP_LIMIT,
        phase: phase.clone(),
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let pool = Arc::clone(&fx.pool);

    let mut turn = tokio::spawn(async move {
        run_durable_wake_up(pool, StatementLog::Off, &begun, &tight_opts, |ctx| {
            let body_started_in = Arc::clone(&body_started_in);
            Box::pin(async move {
                let _ = ctx
                    .inline_step(
                        "work.inline",
                        b"\"slow\"".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        move |_| {
                            let body_started_in = Arc::clone(&body_started_in);
                            async move {
                                body_started_in.notify_one();
                                std::future::pending::<Result<Vec<u8>, InlineStepBodyError>>().await
                            }
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"ok".to_vec()))
            })
        })
        .await
    });

    // Wait until the inline body is running under WakeUpPhase::InlineStep, then
    // lock the workflow run row on a separate connection so the step's
    // `finish_inline_failure_tx` blocks deterministically on Postgres.
    tokio::select! {
        () = body_started.notified() => {}
        ended = &mut turn => panic!("the wake-up ended before the inline body started: {ended:?}"),
    }
    let lock_client = fx.db.client();
    lock_client.batch_execute("BEGIN").await.unwrap();
    let _locked = lock_client
        .query_one(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE id = $1 FOR UPDATE",
            &[&run_id],
        )
        .await
        .unwrap();
    // Advance the client clock past the wake-up limit now that the row lock is
    // held, so `finish_inline_failure_tx` starts and blocks on it immediately.
    perennial_core_store::test_support::pass_time(
        crate::durable_test_support::step_attempts::WAKE_UP_LIMIT,
    )
    .await;

    // Wait until `finish_inline_failure_tx` is blocked on our row lock.
    let (observer, observer_conn) = tokio_postgres::connect(fx.db.url(), tokio_postgres::NoTls)
        .await
        .unwrap();
    let observer_task = tokio::spawn(async move {
        let _ = observer_conn.await;
    });
    let mut blocked = false;
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < wait_deadline {
        let count: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE wait_event_type = 'Lock' \
                   AND query LIKE '%FOR UPDATE%' \
                   AND datname = current_database()",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        if count > 0 {
            blocked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let phase_during_end = phase.current();
    lock_client.batch_execute("ROLLBACK").await.unwrap();
    drop(observer);
    let _ = observer_task.await;

    let report = turn.await.unwrap().unwrap();
    assert!(
        blocked,
        "finish_inline_failure_tx never blocked on the workflow run row lock"
    );
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::WakeUpTimeLimit { .. }
    ));
    assert_eq!(phase_during_end, WakeUpPhase::InlineStep);
    // The step wrote its end and left its phase. A host that wakes now reads where the
    // limit passed.
    assert_ne!(phase.current(), WakeUpPhase::InlineStep);
    assert_eq!(phase.at_the_time_limit(), WakeUpPhase::InlineStep);
    assert_eq!(
        resolve_wake_up_time_limit_code(WakeUpSeatKind::Alone, phase_during_end, true),
        SeatEndCode::TimeLimitAloneInOwnCode
    );
    assert_eq!(
        resolve_wake_up_time_limit_code(WakeUpSeatKind::Shared, phase_during_end, true),
        SeatEndCode::TimeLimitOnSharedSeat
    );

    let code22_row = lock_client
        .query_one(
            "SELECT e.ended_how, ec.code \
             FROM perennial.perennial_task_runs r \
             JOIN perennial.perennial_task_run_ends e \
               ON e.task_run_id = r.id AND e.retention_class_id = r.retention_class_id \
             JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
             WHERE r.workflow_run_id = $1 AND r.step_seq = 1",
            &[&run_id],
        )
        .await
        .unwrap();
    assert_eq!(code22_row.get::<_, Option<i16>>("ended_how"), Some(22));
    assert_eq!(
        code22_row.get::<_, String>("code"),
        BuiltInCode::InlineStepStoppedByWakeUpTimeLimit.as_str()
    );
}

#[tokio::test]
async fn a_database_step_pokes_the_notice_pump_when_it_commits() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute("CREATE TABLE app_ledger (id integer PRIMARY KEY, label text NOT NULL)")
        .await
        .unwrap();
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").unwrap(),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let pump = Arc::clone(&options.notice_pump);
    let pokes_before = Arc::new(AtomicU64::new(0));
    let pokes_after = Arc::new(AtomicU64::new(0));
    let before_in_body = Arc::clone(&pokes_before);
    let after_in_body = Arc::clone(&pokes_after);
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| {
            Box::pin(async move {
                before_in_body.store(pump.notices().counts().pokes, Ordering::SeqCst);
                let _step = ctx
                    .database_step(
                        &target,
                        "work.db",
                        b"{}".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        |mut db_tx| {
                            Box::pin(async move {
                                db_tx
                                    .execute_sql(
                                        "ledger",
                                        "INSERT INTO app_ledger VALUES (1, 'committed')",
                                        &[],
                                        &[],
                                    )
                                    .await?;
                                Ok(b"\"done\"".to_vec())
                            })
                        },
                    )
                    .await?;
                after_in_body.store(pump.notices().counts().pokes, Ordering::SeqCst);
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        },
    )
    .await
    .expect("the turn runs");
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(
        pokes_after.load(Ordering::SeqCst),
        pokes_before.load(Ordering::SeqCst) + 1,
        "the database step pokes the notice pump once when it commits"
    );
}

#[tokio::test]
async fn a_database_step_commits_its_sql_and_sends_once_rolls_both_back_on_a_declared_error_and_is_cancelled_at_the_wake_up_limit(
) {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute(
            "CREATE TABLE app_ledger (id integer PRIMARY KEY, label text NOT NULL); \
             CREATE TABLE lock_target (id integer PRIMARY KEY, v integer NOT NULL); \
             INSERT INTO lock_target (id, v) VALUES (1, 10);",
        )
        .await
        .unwrap();

    let app_db_name = AppDatabaseName::parse("main_db").unwrap();
    let same_target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: app_db_name.clone(),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };

    // Prepare an unkeyed caller-tx task send (pre-insert route priority in autocommit first).
    let send_item = TaskSendItem::new(
        "work.echo",
        fx.task_rc_id,
        b"{\"from\":\"db_step\"}".to_vec(),
    );
    let prepared_send = prepare_task_send(&send_item, &PrepareSendConfig::default()).unwrap();
    ensure_route_priorities_for_items(
        &fx.pool,
        StatementLog::Off,
        std::slice::from_ref(&prepared_send),
    )
    .await
    .unwrap();
    let sent_task_id = prepared_send.task_run_id;

    // Part A: Same-DB Transaction C writes user SQL + caller-tx task send atomically,
    // and replays on wake-up 2 without re-running SQL!
    let run_a = fx.start_parent(b"{}").await;
    let sql_runs = Arc::new(AtomicUsize::new(0));
    let b1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let target_a1 = same_target.clone();
    let sr1 = Arc::clone(&sql_runs);
    let ps1 = prepared_send.clone();
    let r1 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let out = ctx
                    .database_step(
                        &target_a1,
                        "work.db",
                        b"{\"row\":1}".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        move |mut db_tx| {
                            let c = Arc::clone(&sr1);
                            let ps = ps1.clone();
                            Box::pin(async move {
                                c.fetch_add(1, Ordering::SeqCst);
                                db_tx
                                    .execute_sql(
                                        "test_insert_app_ledger",
                                        "INSERT INTO app_ledger (id, label) VALUES (1, 'committed')",
                                        &[],
                                        &[],
                                    )
                                    .await?;
                                let _ = db_tx.send_task(&ps, SendMode::Fresh).await?;
                                Ok(b"{\"ledger_id\":1}".to_vec())
                            })
                        },
                    )
                    .await?;
                assert_eq!(out, DurableStepOutcome::Succeeded(b"{\"ledger_id\":1}".to_vec()));
                // Suspend on sleep to trigger wake-up 2 replay!
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
                    .await?;
                Ok(DurableBodyResult::Completed(b"{\"ledger_id\":1}".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(r1.outcome, DurableTurnOutcome::Suspend { .. }));
    assert_eq!(sql_runs.load(Ordering::SeqCst), 1);

    // Verify app_ledger row, caller-tx sent task, and perennial_task_runs (invocation = 3).
    let ledger_cnt: i64 = fx
        .db
        .client()
        .query_one("SELECT count(*) FROM app_ledger WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(ledger_cnt, 1);

    let sent_exists: bool = fx
        .db
        .client()
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1)",
            &[&sent_task_id],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        sent_exists,
        "caller-tx task send must commit atomically with DB step"
    );

    let db_inv: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT invocation FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&run_a],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(db_inv, 3);

    // Advance clock 65 s and run wake-up 2 -> replays DB step without re-running SQL!
    fx.db
        .client()
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(interval '65 seconds')",
            &[],
        )
        .await
        .unwrap();
    let b2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let target_a2 = same_target.clone();
    let sr2 = Arc::clone(&sql_runs);
    let r2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let out = ctx
                    .database_step(
                        &target_a2,
                        "work.db",
                        b"{\"row\":1}".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        move |_db_tx| {
                            let c = Arc::clone(&sr2);
                            Box::pin(async move {
                                c.fetch_add(1, Ordering::SeqCst);
                                Ok(b"\"SHOULD_NOT_RUN\"".to_vec())
                            })
                        },
                    )
                    .await?;
                assert_eq!(
                    out,
                    DurableStepOutcome::Succeeded(b"{\"ledger_id\":1}".to_vec())
                );
                ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
                    .await?;
                Ok(DurableBodyResult::Completed(b"{\"ledger_id\":1}".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(r2.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(sql_runs.load(Ordering::SeqCst), 1);

    // Part B: Declared error rolls back user SQL + task send to savepoint and records failed step!
    let _run_b = fx.start_parent(b"{}").await;
    let rb_send = prepare_task_send(
        &TaskSendItem::new(
            "work.echo",
            fx.task_rc_id,
            b"{\"rolled_back\":true}".to_vec(),
        ),
        &PrepareSendConfig::default(),
    )
    .unwrap();
    let rb_tid = rb_send.task_run_id;
    let bb = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let target_b = same_target.clone();
    let rb = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bb,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let out = ctx
                    .database_step(
                        &target_b,
                        "work.db",
                        b"{\"row\":2}".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        move |mut db_tx| {
                            let rb_send = rb_send.clone();
                            Box::pin(async move {
                                db_tx
                                    .execute_sql(
                                        "test_insert_rolled_back",
                                        "INSERT INTO app_ledger (id, label) VALUES (2, 'must_rollback')",
                                        &[],
                                        &[],
                                    )
                                    .await?;
                                let _ = db_tx.send_task(&rb_send, SendMode::Fresh).await?;
                                Err(DatabaseStepBodyError::Declared {
                                    error_code: "APP_DECLARED_ERR".to_owned(),
                                    error_message: Some("insufficient funds".to_owned()),
                                    error_data: None,
                                })
                            })
                        },
                    )
                    .await?;
                assert!(matches!(
                    out,
                    DurableStepOutcome::Failed { ref error_code, .. } if error_code == "APP_DECLARED_ERR"
                ));
                Ok(DurableBodyResult::Completed(b"\"handled\"".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(rb.outcome, DurableTurnOutcome::Completed { .. }));
    let rb_ledger_cnt: i64 = fx
        .db
        .client()
        .query_one("SELECT count(*) FROM app_ledger WHERE id = 2", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(rb_ledger_cnt, 0, "user SQL must roll back to savepoint");
    let rb_task_exists: bool = fx
        .db
        .client()
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1)",
            &[&rb_tid],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        !rb_task_exists,
        "caller-tx task send must roll back with savepoint"
    );

    // Part C: a statement that waits for the lock of another session ends at
    // the limit of its wake-up (the SET LOCAL timeouts, or a cancel request).
    // Nothing of the attempt commits, and no attempt ends with code 22.
    let blocker = perennial_core_store::test_support::connect(fx.db.url()).await;
    blocker.batch_execute("BEGIN").await.unwrap();
    let _locked: i32 = blocker
        .query_one("SELECT v FROM lock_target WHERE id = 1 FOR UPDATE", &[])
        .await
        .unwrap()
        .get(0);

    let run_y7 = fx.start_parent(b"{}").await;
    let by7 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let target_y7 = same_target.clone();
    let started = std::time::Instant::now();
    let y7_opts = DurableRunOptions {
        wake_up_time_limit: Duration::from_millis(200),
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let ry7 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &by7,
        &y7_opts,
        move |ctx| {
            Box::pin(async move {
                let _ = ctx
                    .database_step(
                        &target_y7,
                        "work.db",
                        b"\"blocked\"".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        |mut db_tx| {
                            Box::pin(async move {
                                // Blocked on Session A's FOR UPDATE row lock!
                                db_tx
                                    .execute_sql(
                                        "blocked_update",
                                        "UPDATE lock_target SET v = 999 WHERE id = 1",
                                        &[],
                                        &[],
                                    )
                                    .await?;
                                Ok(b"\"unreachable\"".to_vec())
                            })
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"ok".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(3),
        "a blocked database step ends at the limit of its wake-up, took {elapsed:?}"
    );
    assert!(matches!(
        ry7.outcome,
        DurableTurnOutcome::WakeUpTimeLimit { .. }
    ));

    blocker.batch_execute("COMMIT").await.unwrap();

    // Verify ZERO partial write, ZERO step row, and ZERO code 22!
    let lock_val: i32 = fx
        .db
        .client()
        .query_one("SELECT v FROM lock_target WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(lock_val, 10, "blocked update must NOT survive rollback");
    let step_cnt: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
            &[&run_y7],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        step_cnt, 0,
        "database step stopped by wake-up limit must record no step row"
    );
    let end_cnt: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_task_runs r ON r.id = e.task_run_id AND r.retention_class_id = e.retention_class_id \
             WHERE r.workflow_run_id = $1",
            &[&run_y7],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        end_cnt, 0,
        "database step stopped by wake-up limit must never emit code 22"
    );
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(fx.db.url()).await;
}

/// The longest time a wake-up with no time left may take: far below the
/// body's sleep, which runs with no statement time limit when it begins.
const NO_TIME_LEFT_TURN_BOUND: Duration = Duration::from_secs(1);

#[tokio::test]
async fn a_database_step_with_no_time_left_never_begins_its_body_and_the_wake_up_stops_at_its_limit(
) {
    let fx = DurableFixture::new().await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").unwrap(),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let body_runs = Arc::new(AtomicUsize::new(0));
    let runs = Arc::clone(&body_runs);
    let no_time_left = DurableRunOptions {
        wake_up_time_limit: Duration::ZERO,
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let started = std::time::Instant::now();
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &no_time_left,
        move |ctx| {
            Box::pin(async move {
                let _ = ctx
                    .database_step(
                        &target,
                        "work.db",
                        b"\"late\"".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        move |mut db_tx| {
                            let runs = Arc::clone(&runs);
                            Box::pin(async move {
                                runs.fetch_add(1, Ordering::SeqCst);
                                db_tx
                                    .execute_sql("sleep", "SELECT pg_sleep(1.5)", &[], &[])
                                    .await?;
                                Ok(b"\"slept\"".to_vec())
                            })
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"ok".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(
        started.elapsed() < NO_TIME_LEFT_TURN_BOUND,
        "a step with no time left must not run with no statement limit"
    );
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::WakeUpTimeLimit { .. }
    ));
    assert_eq!(body_runs.load(Ordering::SeqCst), 0, "the body never begins");
    let steps: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(steps, 0, "no step row");
}

/// The rows of a database step's task run: its superseded attempt rows (by
/// attempt) and its end (attempt, seat end code, error code).
pub async fn database_step_attempts(
    fx: &DurableFixture,
    run: Uuid,
) -> (Vec<i16>, (i16, i16, Option<String>)) {
    let client = fx.db.client();
    let superseded: Vec<i16> = client
        .query(
            "SELECT s.attempt FROM perennial.perennial_task_run_superseded_attempts s \
             JOIN perennial.perennial_task_runs r ON r.id = s.task_run_id \
             WHERE r.workflow_run_id = $1 ORDER BY s.attempt",
            &[&run],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    let end = client
        .query_one(
            "SELECT e.final_attempt, e.ended_how, c.code FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_task_runs r ON r.id = e.task_run_id \
             LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE r.workflow_run_id = $1",
            &[&run],
        )
        .await
        .unwrap();
    (superseded, (end.get(0), end.get(1), end.get(2)))
}

/// A database step whose body raises an error that it does not declare
/// ends failed with that error as its outcome: its writes roll back, the
/// step is failed with `UNHANDLED_EXCEPTION` (seat end 19), and the
/// function receives the failure and goes on; the run is neither
/// quarantined nor failed. A statement of the body whose text holds
/// "57014" while its SQLSTATE is another is the body's own error, not the
/// step's timeout, also when the step's own timeout is the tighter bound.
#[tokio::test]
async fn a_database_step_that_raises_ends_failed_and_the_function_goes_on() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute("CREATE TABLE app_ledger (id integer PRIMARY KEY, label text NOT NULL)")
        .await
        .unwrap();
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").unwrap(),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let raised = ctx
                    .database_step(
                        &target,
                        "work.db",
                        b"{\"n\":1}".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        |mut db_tx| {
                            Box::pin(async move {
                                db_tx
                                    .execute_sql(
                                        "ledger",
                                        "INSERT INTO app_ledger (id, label) VALUES (1, 'raised')",
                                        &[],
                                        &[],
                                    )
                                    .await?;
                                Err(DatabaseStepBodyError::Unhandled("the body raised".to_owned()))
                            })
                        },
                    )
                    .await?;
                let timed = DatabaseStepConfig {
                    step_timeout: Some(Duration::from_secs(5)),
                    ..DatabaseStepConfig::default()
                };
                let text_only = ctx
                    .database_step(&target, "work.db", b"{\"n\":2}".to_vec(), timed, &[], |mut db_tx| {
                        Box::pin(async move {
                            db_tx
                                .execute_sql(
                                    "raise",
                                    "DO $$ BEGIN RAISE EXCEPTION 'code 57014 in the text only'; END $$",
                                    &[],
                                    &[],
                                )
                                .await?;
                            Ok(b"\"unreachable\"".to_vec())
                        })
                    })
                    .await?;
                let codes = [raised, text_only].map(|outcome| match outcome {
                    DurableStepOutcome::Failed { error_code, .. } => error_code,
                    other => format!("not failed: {other:?}"),
                });
                Ok(DurableBodyResult::Completed(
                    serde_json::to_vec(&codes).expect("the codes encode"),
                ))
            })
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let result: Vec<u8> = fx
        .db
        .client()
        .query_one(
            "SELECT result_or_error FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .unwrap()
        .get(0);
    let result = String::from_utf8_lossy(&result).into_owned();
    assert!(
        result.contains(r#"["UNHANDLED_EXCEPTION","UNHANDLED_EXCEPTION"]"#),
        "the function received both failures: {result}"
    );
    let ledger: i64 = fx
        .db
        .client()
        .query_one("SELECT count(*) FROM app_ledger", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(ledger, 0, "the raised body's write rolled back");
    let failed_steps: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND kind = 3 AND state = 5",
            &[&run],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(failed_steps, 2, "both steps ended failed");
}

/// Each attempt of a database step runs in its own transaction with its own
/// attempt row. A policy of 3 attempts that names `FLAKY` retries the first
/// two failures in later wake-ups, each due its delay after the failed
/// attempt: their writes roll back and each leaves its superseded attempt
/// row; the third attempt's write commits with the step's end. A retry
/// commits the started step and suspends the function to the retry's due
/// time; the wake-up at that time runs the next attempt.
#[tokio::test]
async fn each_attempt_of_a_database_step_has_its_own_transaction_and_attempt_row() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute("CREATE TABLE app_ledger (id integer PRIMARY KEY, label text NOT NULL)")
        .await
        .unwrap();
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").unwrap(),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let flaky = |retries: u32, delay_seconds: u32| DatabaseStepConfig {
        retry: StepRetry::from_stored_options(&flaky_retry_options(retries, delay_seconds)),
        ..DatabaseStepConfig::default()
    };
    // Part A: three attempts, one per wake-up, each retry due one second later.
    let run_a = fx.start_parent(b"{}").await;
    let tries_a = Arc::new(AtomicUsize::new(0));
    let mut outcomes_a = Vec::new();
    for _wake_up in 0..3 {
        let begun_a = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (target_a, counted_a) = (target.clone(), Arc::clone(&tries_a));
        let config_a = flaky(2, 1);
        let report_a = run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &begun_a,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let outcome =
                        flaky_attempts(ctx, &target_a, config_a, 100, 3, counted_a).await?;
                    assert_eq!(outcome, DurableStepOutcome::Succeeded(b"\"done\"".to_vec()));
                    Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
                })
            },
        )
        .await
        .unwrap();
        outcomes_a.push(report_a.outcome);
        fx.db
            .client()
            .query_one(
                "SELECT perennial.perennial_test_clock_advance(interval '31 seconds')",
                &[],
            )
            .await
            .unwrap();
    }
    assert!(
        matches!(outcomes_a[2], DurableTurnOutcome::Completed { .. }),
        "{:?}",
        outcomes_a[2]
    );
    assert_eq!(tries_a.load(Ordering::SeqCst), 3);
    let ledger_a: Vec<i32> = fx
        .db
        .client()
        .query(
            "SELECT id FROM app_ledger WHERE id > 100 AND id < 200 ORDER BY id",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(ledger_a, vec![103], "only the third attempt's write stays");
    let (superseded_a, end_a) = database_step_attempts(&fx, run_a).await;
    assert_eq!(
        superseded_a,
        vec![1, 2],
        "one superseded row per failed attempt"
    );
    assert_eq!(end_a, (3, SeatEndCode::BodyEnded.to_db_code(), None));

    // Part B: a retry due 60 s later suspends the function to its due time.
    let run_b = fx.start_parent(b"{}").await;
    let tries_b = Arc::new(AtomicUsize::new(0));
    let mut outcomes = Vec::new();
    for _wake_up in 0..2 {
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (target_b, counted_b) = (target.clone(), Arc::clone(&tries_b));
        let config_b = flaky(1, 60);
        let report = run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let _ = flaky_attempts(ctx, &target_b, config_b, 200, 2, counted_b).await?;
                    Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
                })
            },
        )
        .await
        .unwrap();
        outcomes.push(report.outcome);
        fx.db
            .client()
            .query_one(
                "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
                &[],
            )
            .await
            .unwrap();
    }
    assert!(
        matches!(
            outcomes[0],
            DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            }
        ),
        "the first wake-up suspends to the retry: {:?}",
        outcomes[0]
    );
    assert!(
        matches!(outcomes[1], DurableTurnOutcome::Completed { .. }),
        "{:?}",
        outcomes[1]
    );
    assert_eq!(tries_b.load(Ordering::SeqCst), 2);
    let (superseded_b, end_b) = database_step_attempts(&fx, run_b).await;
    assert_eq!(superseded_b, vec![1]);
    assert_eq!(end_b, (2, SeatEndCode::BodyEnded.to_db_code(), None));
    // The retried step's end closed its open step: the return ended the run
    // with no open step, not through an ending.
    let ending_started: Option<chrono::DateTime<chrono::Utc>> = fx
        .db
        .client()
        .query_one(
            "SELECT ending_started_at FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run_b],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(ending_started, None, "the run ended with no open step");
}

/// An inline step whose first attempt fails with a retry due 60 s later
/// commits the started step and suspends the function to the retry's due
/// time; the wake-up at that time runs the second attempt, which succeeds,
/// and the step's end closes its open step in the wake-up's count: the
/// return ends the run with no open step, not through an ending.
#[tokio::test]
async fn an_inline_step_retried_in_a_later_wake_up_closes_its_open_step() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let tries = Arc::new(AtomicUsize::new(0));
    let mut outcomes = Vec::new();
    for _wake_up in 0..2 {
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let counted = Arc::clone(&tries);
        let report = run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let config = InlineStepConfig {
                        retry: StepRetry::from_stored_options(&flaky_retry_options(1, 60)),
                        ..InlineStepConfig::default()
                    };
                    let outcome = ctx
                        .inline_step("work.inline", b"{}".to_vec(), config, &[], move |_input| {
                            let n = counted.fetch_add(1, Ordering::SeqCst) + 1;
                            async move {
                                match n {
                                    1 => Err(InlineStepBodyError::Declared {
                                        error_code: "FLAKY".to_owned(),
                                        error_message: None,
                                        error_data: None,
                                        retryable: true,
                                    }),
                                    _ => Ok(b"\"done\"".to_vec()),
                                }
                            }
                        })
                        .await?;
                    assert_eq!(outcome, DurableStepOutcome::Succeeded(b"\"done\"".to_vec()));
                    Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
                })
            },
        )
        .await
        .unwrap();
        outcomes.push(report.outcome);
        fx.db
            .client()
            .query_one(
                "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
                &[],
            )
            .await
            .unwrap();
    }
    assert!(
        matches!(
            outcomes[0],
            DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            }
        ),
        "the first wake-up suspends to the retry: {:?}",
        outcomes[0]
    );
    assert!(
        matches!(outcomes[1], DurableTurnOutcome::Completed { .. }),
        "{:?}",
        outcomes[1]
    );
    assert_eq!(tries.load(Ordering::SeqCst), 2);
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT ending_started_at, open_steps, state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .unwrap();
    let ending_started: Option<chrono::DateTime<chrono::Utc>> = row.get(0);
    assert_eq!(ending_started, None, "the run ended with no open step");
    assert_eq!(row.get::<_, i32>(1), 0);
    assert_eq!(
        row.get::<_, i16>(2),
        WorkflowRunState::Completed.to_db_code()
    );
}

/// An inline step that declares an error code that is not an error code text
/// writes no step end and registers no code: the call is invalid, so the
/// function is quarantined as every invalid call is.
#[tokio::test]
async fn an_inline_step_that_declares_a_code_outside_the_error_code_text_quarantines_the_run() {
    for refused_code in ["flaky".to_owned(), "F".repeat(65)] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let declared = refused_code.clone();
        let report = run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    ctx.inline_step(
                        "work.inline",
                        b"{}".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        move |_input| {
                            let declared = declared.clone();
                            async move {
                                Err(InlineStepBodyError::Declared {
                                    error_code: declared,
                                    error_message: None,
                                    error_data: None,
                                    retryable: false,
                                })
                            }
                        },
                    )
                    .await?;
                    Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
                })
            },
        )
        .await
        .unwrap();
        assert!(
            matches!(
                report.outcome,
                DurableTurnOutcome::Quarantined {
                    reason: QuarantineReason::WorkflowCodeRaised,
                    ..
                }
            ),
            "{refused_code:?}: {:?}",
            report.outcome
        );
        let state: i16 = fx
            .db
            .client()
            .query_one(
                "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(state, WorkflowRunState::Quarantined.to_db_code());
        let registered: i64 = fx
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_error_codes WHERE code = $1",
                &[&refused_code],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(registered, 0, "{refused_code:?}");
    }
}

/// Stored task options whose fixed retry policy retries `FLAKY` `retries`
/// times, each `delay_seconds` after the failed attempt.
pub fn flaky_retry_options(retries: u32, delay_seconds: u32) -> Vec<u8> {
    let delay_micros = u64::from(delay_seconds) * 1_000_000;
    let intervals = vec![delay_micros.to_string(); retries as usize].join(",");
    format!(
        r#"{{"retry_policy":{{"max_retries":{retries},"intervals_micros":[{intervals}],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["FLAKY"]}}}}"#
    )
    .into_bytes()
}

/// Runs one database step `work.db` of `config` whose attempt n writes the
/// ledger row `first_id + n` and fails with `FLAKY` while n is below
/// `succeeds_at`; `tries` counts the attempts.
pub(super) async fn flaky_attempts(
    ctx: &mut DurableContext,
    target: &DatabaseStepTarget,
    config: DatabaseStepConfig,
    first_id: i32,
    succeeds_at: usize,
    tries: Arc<AtomicUsize>,
) -> Result<DurableStepOutcome, DurableBodyError> {
    ctx.database_step(
        target,
        "work.db",
        b"{}".to_vec(),
        config,
        &[],
        move |mut db_tx| {
            let tries = Arc::clone(&tries);
            Box::pin(async move {
                let n = tries.fetch_add(1, Ordering::SeqCst) + 1;
                let id = first_id + i32::try_from(n).expect("a small count");
                db_tx
                    .execute_sql(
                        "ledger",
                        "INSERT INTO app_ledger (id, label) VALUES ($1, 'attempt')",
                        &[ParameterType::Int4],
                        &[&id],
                    )
                    .await?;
                match n < succeeds_at {
                    true => Err(DatabaseStepBodyError::Declared {
                        error_code: "FLAKY".to_owned(),
                        error_message: None,
                        error_data: None,
                    }),
                    false => Ok(b"\"done\"".to_vec()),
                }
            })
        },
    )
    .await
}

/// A durable function body that panics has raised: the engine quarantines
/// its run with `WORKFLOW_CODE_RAISED` in its own transaction, and the
/// wake-up ends quarantined (seat end 5), never as a crash of its child
/// with no exit facts. The panic is raised with `resume_unwind`, which runs
/// no panic hook, so the test prints nothing.
#[tokio::test]
async fn a_panicking_durable_body_quarantines_its_run_as_code_raised() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_ctx| {
            Box::pin(async {
                if std::hint::black_box(true) {
                    std::panic::resume_unwind(Box::new("the body failed"));
                }
                Ok(DurableBodyResult::Completed(Vec::new()))
            })
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WorkflowCodeRaised,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT r.state, r.quarantine_reason, w.ended_how \
             FROM perennial.perennial_workflow_runs r \
             JOIN perennial.perennial_workflow_run_wake_ups w ON w.workflow_run_id = r.id \
             WHERE r.id = $1",
            &[&run],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i16>(0), 3, "quarantined");
    assert_eq!(
        row.get::<_, Option<i16>>(1),
        Some(1),
        "WORKFLOW_CODE_RAISED"
    );
    assert_eq!(
        row.get::<_, i16>(2),
        SeatEndCode::QuarantinedWorkflowRun.to_db_code()
    );
}

/// A body that starts a `work.echo` step with a deadline `deadline` after its
/// due time, has a second start with a deadline of zero length refused, and
/// returns the first step's output.
pub(super) async fn deadline_step_body(
    ctx: &mut DurableContext,
    deadline: Duration,
) -> Result<DurableBodyResult, DurableBodyError> {
    let mut timed = DurableTaskRequest::new("work.echo", b"{\"n\":1}".to_vec());
    timed.deadline = Some(TaskSendDeadline::AfterDue {
        duration: deadline,
        scope: DeadlineScope::BeforeEveryAttempt,
    });
    let handle = ctx.start_task(timed).await?;
    let mut late = DurableTaskRequest::new("work.echo", b"{\"n\":2}".to_vec());
    late.deadline = Some(TaskSendDeadline::AfterDue {
        duration: Duration::ZERO,
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let refusal = match ctx.start_task(late).await {
        Err(DurableBodyError::InvalidCall(cause)) => cause,
        other => panic!("the deadline is refused as an invalid call: {other:?}"),
    };
    assert_eq!(
        refusal.coded_argument(),
        CodedArgument {
            code: InvalidCallCode::DeadlineNotAfterDueTime,
            field: CallField::StartBy,
        }
    );
    match ctx.await_step(handle)? {
        DurableStepOutcome::Succeeded(output) => Ok(DurableBodyResult::Completed(output)),
        other => panic!("the step ends: {other:?}"),
    }
}

/// The deadline of a queued task step is written on its task run, with its
/// scope, and on its entry, resolved at the step's due time. A deadline of
/// zero length is refused to the body (`DEADLINE_NOT_AFTER_DUE_TIME`) and
/// writes nothing. The deadline is a call option, not the call's
/// identity: a replay that passes another deadline replays the step.
#[tokio::test]
async fn a_task_step_deadline_is_written_at_its_due_time_and_is_no_part_of_the_call() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| Box::pin(deadline_step_body(ctx, Duration::from_secs(30))),
    )
    .await
    .unwrap();
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        report.outcome
    );
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT extract(epoch FROM r.deadline - r.due_at)::float8, r.deadline_scope, \
                    q.deadline = r.deadline, \
                    (SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1) \
             FROM perennial.perennial_task_runs r JOIN perennial.perennial_attempt_queue q ON q.task_run_id = r.id \
             WHERE r.workflow_run_id = $1",
            &[&run],
        )
        .await
        .unwrap();
    assert_eq!(
        row.get::<_, f64>(0),
        30.0,
        "the deadline is 30 s after the due time"
    );
    assert_eq!(
        row.get::<_, Option<i16>>(1),
        Some(2),
        "before every attempt"
    );
    assert_eq!(
        row.get::<_, Option<bool>>(2),
        Some(true),
        "the entry has the run's deadline"
    );
    assert_eq!(
        row.get::<_, i64>(3),
        1,
        "the refused call wrote no task run"
    );

    let _ended = fx.complete_one_queued_task(b"{\"echoed\":true}").await;
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let replayed = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| Box::pin(deadline_step_body(ctx, Duration::from_secs(99))),
    )
    .await
    .unwrap();
    assert!(
        matches!(replayed.outcome, DurableTurnOutcome::Completed { .. }),
        "another deadline replays the step: {:?}",
        replayed.outcome
    );
}

async fn deadline_child_body(
    ctx: &mut DurableContext,
    deadline: Duration,
) -> Result<DurableBodyResult, DurableBodyError> {
    let mut timed = DurableChildRequest::new("dur.child", b"{\"n\":1}".to_vec());
    timed.deadline =
        perennial_core_store::workflow_engine::start::ChildRunDeadline::AfterDue(deadline);
    let handle = ctx.start_child(timed).await?;
    let mut late = DurableChildRequest::new("dur.child", b"{\"n\":2}".to_vec());
    late.deadline =
        perennial_core_store::workflow_engine::start::ChildRunDeadline::AfterDue(Duration::ZERO);
    let refusal = match ctx.start_child(late).await {
        Err(DurableBodyError::InvalidCall(cause)) => cause,
        other => panic!("a child deadline of no length must be refused: {other:?}"),
    };
    assert_eq!(
        refusal.coded_argument(),
        CodedArgument {
            code: InvalidCallCode::DeadlineNotAfterDueTime,
            field: CallField::Deadline,
        }
    );
    match ctx.await_step(handle)? {
        DurableStepOutcome::Succeeded(output) => Ok(DurableBodyResult::Completed(output)),
        other => panic!("child step ends: {other:?}"),
    }
}

/// A child workflow step's call deadline overrides the child version's run
/// deadline, refuses a deadline not after due_at without writing a child run,
/// and is not part of the replay identity.
#[tokio::test]
async fn a_child_workflow_step_deadline_overrides_the_version_deadline_and_a_length_of_zero_is_refused(
) {
    let fx = DurableFixture::new().await;
    let parent = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| Box::pin(deadline_child_body(ctx, Duration::from_secs(45))),
    )
    .await
    .unwrap();
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        report.outcome
    );
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT extract(epoch FROM deadline - due_at)::float8, \
                    (SELECT count(*) FROM perennial.perennial_workflow_runs \
                     WHERE parent_workflow_run_id = $1) \
             FROM perennial.perennial_workflow_runs \
             WHERE parent_workflow_run_id = $1",
            &[&parent],
        )
        .await
        .unwrap();
    assert_eq!(
        row.get::<_, f64>(0),
        45.0,
        "child deadline is 45 s after due_at"
    );
    assert_eq!(row.get::<_, i64>(1), 1, "refused child call wrote no run");

    let child_begun = fx.claim_and_begin(fx.child_route_id, fx.child_vid).await;
    let child_report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &child_begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_ctx| Box::pin(async { Ok(DurableBodyResult::Completed(b"\"done\"".to_vec())) }),
    )
    .await
    .unwrap();
    assert!(matches!(
        child_report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));

    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let replayed = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| Box::pin(deadline_child_body(ctx, Duration::from_secs(120))),
    )
    .await
    .unwrap();
    assert!(
        matches!(replayed.outcome, DurableTurnOutcome::Completed { .. }),
        "replaying with another child deadline succeeds: {:?}",
        replayed.outcome
    );
}

/// The context gives the run's origin and its root's origin, from the run
/// rows: a root run started by a caller is `SentByCaller` for both; its
/// child run (started at the parent's step 1) is `SentByRun` of the parent
/// at step 1, with the root's `SentByCaller` as its root origin.
#[tokio::test]
async fn a_durable_run_reads_its_origin_and_its_roots_origin() {
    let fx = DurableFixture::new().await;
    let parent = fx.start_parent(b"{}").await;
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let parent_begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let parent_seen = Arc::clone(&seen);
    let parent_report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &parent_begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                parent_seen
                    .lock()
                    .expect("the seen list")
                    .push((ctx.origin().clone(), ctx.root_origin().clone()));
                let _ = ctx
                    .run_child(DurableChildRequest::new("dur.child", b"{}".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        parent_report.outcome,
        DurableTurnOutcome::Suspend { .. }
    ));
    let child_begun = fx.claim_and_begin(fx.child_route_id, fx.child_vid).await;
    let child_seen = Arc::clone(&seen);
    let child_report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &child_begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                child_seen
                    .lock()
                    .expect("the seen list")
                    .push((ctx.origin().clone(), ctx.root_origin().clone()));
                Ok(DurableBodyResult::Completed(b"2".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        child_report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let seen = seen.lock().expect("the seen list").clone();
    assert_eq!(
        seen,
        vec![
            (
                WorkflowRunOrigin::SentByCaller,
                WorkflowRunOrigin::SentByCaller
            ),
            (
                WorkflowRunOrigin::SentByRun {
                    run: perennial_core_model::refusal::RunId::Workflow(
                        perennial_core_model::refusal::WorkflowRunId::new(parent,)
                    ),
                    step: Some(1),
                },
                WorkflowRunOrigin::SentByCaller
            ),
        ]
    );
}

/// The core read of one published value of a workflow run, in one
/// statement and with no worker: not published yet before the publish, the
/// value after it (decoded), a name that the run's workflow does not
/// declare, and a run that does not exist.
#[tokio::test]
async fn a_workflow_runs_published_value_is_read_with_no_worker() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let location = WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: fx.wf_rc_id,
    };
    let read = |location: WorkflowRunLocation, name: &'static str| {
        let pool = Arc::clone(&fx.pool);
        async move {
            read_workflow_published_value(&pool, StatementLog::Off, location, name, None)
                .await
                .expect("the read")
        }
    };
    assert_eq!(
        read(location, "status").await,
        ReadWorkflowPublishedValueOutcome::NotPublishedYet
    );
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                ctx.publish("status", b"\"ready\"").await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    match read(location, "status").await {
        ReadWorkflowPublishedValueOutcome::Found(found) => {
            assert_eq!(found.workflow_run_id, run);
            assert_eq!(
                found.value,
                PublishedValueData::Decoded(b"\"ready\"".to_vec())
            );
        }
        other => panic!("the published value reads: {other:?}"),
    }
    assert_eq!(
        read(location, "not_declared").await,
        ReadWorkflowPublishedValueOutcome::ValueNameNotDeclared
    );
    let unknown = WorkflowRunLocation {
        workflow_run_id: perennial_core_store::history::identity::uuid7::mint_workflow_id()
            .unwrap(),
        retention_class_id: fx.wf_rc_id,
    };
    assert_eq!(
        read(unknown, "status").await,
        ReadWorkflowPublishedValueOutcome::RunNotFound
    );
}

#[tokio::test]
async fn durable_stop_steps_cancels_step_1_while_step_2_completes() {
    let fx = DurableFixture::new().await;
    let run_id = fx.start_parent(b"{}").await;

    let b1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let stopped_tid_slot = Arc::new(std::sync::Mutex::new(None::<Uuid>));
    let s1 = Arc::clone(&stopped_tid_slot);
    let r1 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let h1 = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"one\"".to_vec()))
                    .await?;
                let h2 = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"two\"".to_vec()))
                    .await?;
                *s1.lock().unwrap() = h1.task_run_id;
                // Explicitly cancel h1 while keeping h2 running!
                ctx.stop_steps(&[h1]).await?;
                let o1 = ctx.await_step(h1)?;
                assert!(
                    matches!(
                        o1,
                        DurableStepOutcome::Cancelled {
                            ended_at: Some(_),
                            cancel_cause: Some(
                                perennial_core_model::catalog::CancelCause::StoppedByWorkflowCode
                            ),
                            deadline_cause: None,
                        }
                    ),
                    "expected Cancelled with StoppedByWorkflowCode, got {o1:?}"
                );
                let o2 = ctx.await_step(h2)?;
                match o2 {
                    DurableStepOutcome::Succeeded(b) => Ok(DurableBodyResult::Completed(b)),
                    other => panic!("unexpected {other:?}"),
                }
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(r1.outcome, DurableTurnOutcome::Suspend { .. }));

    // Verify h1 ended cancelled with ended_by = 6 (StoppedByWorkflowCode)!
    let tid1 = stopped_tid_slot.lock().unwrap().unwrap();
    let end1 = fx
        .db
        .client()
        .query_one(
            "SELECT e.outcome, e.ended_by, ec.code \
             FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1",
            &[&tid1],
        )
        .await
        .unwrap();
    assert_eq!(end1.get::<_, i16>("outcome"), 3);
    assert_eq!(end1.get::<_, i16>("ended_by"), 6);
    assert_eq!(
        end1.get::<_, String>("code"),
        ERROR_CODE_STOPPED_BY_WORKFLOW_CODE
    );

    // Only h2 remains in perennial_attempt_queue -> complete it!
    let _tid2 = fx.complete_one_queued_task(b"\"two-wins\"").await;

    // Wake-up 2 completes durable workflow with h2's result!
    let b2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let h1 = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"one\"".to_vec()))
                    .await?;
                let h2 = ctx
                    .start_task(DurableTaskRequest::new("work.echo", b"\"two\"".to_vec()))
                    .await?;
                ctx.stop_steps(&[h1]).await?;
                let o1 = ctx.await_step(h1)?;
                assert!(
                    matches!(
                        o1,
                        DurableStepOutcome::Cancelled {
                            ended_at: Some(_),
                            cancel_cause: Some(
                                perennial_core_model::catalog::CancelCause::StoppedByWorkflowCode
                            ),
                            deadline_cause: None,
                        }
                    ),
                    "expected replayed Cancelled with StoppedByWorkflowCode, got {o1:?}"
                );
                match ctx.await_step(h2)? {
                    DurableStepOutcome::Succeeded(b) => Ok(DurableBodyResult::Completed(b)),
                    other => panic!("unexpected {other:?}"),
                }
            })
        },
    )
    .await
    .unwrap();
    assert!(matches!(r2.outcome, DurableTurnOutcome::Completed { .. }));
    let (st, _) = fx.read_run_state_and_quarantine(run_id).await;
    assert_eq!(st, 7);
}

// Each wake-up future is boxed: the body holds twelve wake-ups, and its debug
// build overflows the 2 MiB stack of a test thread with them inline.
#[tokio::test]
async fn durable_child_runs_cancel_vs_keep_running_depth_refuse_and_atomic_end_inbox() {
    let fx = DurableFixture::new().await;

    // Part A: Normal child run completes and delivers atomic kind=3 inbox item back to parent!
    let parent_a = fx.start_parent(b"{}").await;
    let bp1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let rp1 = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bp1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let child_out = ctx
                    .run_child(DurableChildRequest::new("dur.child", b"{\"k\":9}".to_vec()))
                    .await?;
                match child_out {
                    DurableStepOutcome::Succeeded(b) => Ok(DurableBodyResult::Completed(b)),
                    other => panic!("unexpected {other:?}"),
                }
            })
        },
    ))
    .await
    .unwrap();
    assert!(matches!(rp1.outcome, DurableTurnOutcome::Suspend { .. }));

    // Run child workflow to completion -> perennial_end_workflow_run atomically wakes parent!
    let bc = fx.claim_and_begin(fx.child_route_id, fx.child_vid).await;
    let rc = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bc,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                assert_eq!(ctx.input(), b"{\"k\":9}");
                Ok(DurableBodyResult::Completed(b"{\"child_ans\":81}".to_vec()))
            })
        },
    ))
    .await
    .unwrap();
    assert!(matches!(rc.outcome, DurableTurnOutcome::Completed { .. }));

    // Parent wakes up immediately and completes with child's output!
    let bp2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(bp2.workflow_run_id, parent_a);
    let rp2 = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bp2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let child_out = ctx
                    .run_child(DurableChildRequest::new("dur.child", b"{\"k\":9}".to_vec()))
                    .await?;
                assert_eq!(
                    child_out,
                    DurableStepOutcome::Succeeded(b"{\"child_ans\":81}".to_vec())
                );
                Ok(DurableBodyResult::Completed(b"{\"child_ans\":81}".to_vec()))
            })
        },
    ))
    .await
    .unwrap();
    assert!(matches!(rp2.outcome, DurableTurnOutcome::Completed { .. }));

    // Part B: Cancel vs KeepRunning children when parent fails while both are open!
    let parent_b = fx.start_parent(b"{}").await;
    let cancel_child_id = Arc::new(std::sync::Mutex::new(None::<Uuid>));
    let keep_child_id = Arc::new(std::sync::Mutex::new(None::<Uuid>));
    let cc = Arc::clone(&cancel_child_id);
    let kc = Arc::clone(&keep_child_id);
    let bpb1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let rpb1 = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bpb1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let mut req_cancel =
                    DurableChildRequest::new("dur.child", b"\"cancel_me\"".to_vec());
                req_cancel.when_parent_ends = ChildAtParentEnd::Cancel;
                let h_cancel = ctx.start_child(req_cancel).await?;

                let mut req_keep = DurableChildRequest::new("dur.child", b"\"keep_me\"".to_vec());
                req_keep.when_parent_ends = ChildAtParentEnd::KeepRunning;
                let h_keep = ctx.start_child(req_keep).await?;

                *cc.lock().unwrap() = h_cancel.child_workflow_run_id;
                *kc.lock().unwrap() = h_keep.child_workflow_run_id;

                Ok(DurableBodyResult::Failed {
                    error_code: "APP_DECLARED_ERR".to_owned(),
                    error_message: Some("parent failed".to_owned()),
                    error_data: None,
                })
            })
        },
    ))
    .await
    .unwrap();
    // Parent entered ENDING waiting ONLY on the Cancel child (KeepRunning child was released!).
    assert!(matches!(
        rpb1.outcome,
        DurableTurnOutcome::Ending {
            open_steps_remaining: 1,
            ..
        }
    ));

    let cid_cancel = cancel_child_id.lock().unwrap().unwrap();
    let cid_keep = keep_child_id.lock().unwrap().unwrap();

    // Verify step 2 (KeepRunning) is already state 8 (Released) on parent!
    let keep_step_state: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 2",
            &[&parent_b],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(keep_step_state, DurableStepState::KeptRunning.to_db_code());

    // Drive both children: Cancel child sees cancel inbox -> drains to state 9 (Cancelled);
    // KeepRunning child has NO cancel -> runs normally and completes state 7 (Completed)!
    for _ in 0..2 {
        let child_begun = fx.claim_and_begin(fx.child_route_id, fx.child_vid).await;
        let _ = Box::pin(run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &child_begun,
            &DurableRunOptions::for_test_url(fx.db.url()),
            |_ctx| {
                Box::pin(
                    async move { Ok(DurableBodyResult::Completed(b"\"detached_ok\"".to_vec())) },
                )
            },
        ))
        .await
        .unwrap();
    }

    let (cancel_st, _) = fx.read_run_state_and_quarantine(cid_cancel).await;
    let (keep_st, _) = fx.read_run_state_and_quarantine(cid_keep).await;
    assert_eq!(cancel_st, 9, "Cancel child must be cancelled (state 9)");
    assert_eq!(
        keep_st, 7,
        "KeepRunning detached child must complete (state 7)"
    );

    // Parent wakes up after Cancel child ended -> finishes Failed (state 8)!
    let bpb2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(bpb2.workflow_run_id, parent_b);
    let rpb2 = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bpb2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_ctx| Box::pin(async move { unreachable!("ENDING drain never replays user body") }),
    ))
    .await
    .unwrap();
    assert!(matches!(rpb2.outcome, DurableTurnOutcome::Failed { .. }));
    let (parent_b_st, _) = fx.read_run_state_and_quarantine(parent_b).await;
    assert_eq!(parent_b_st, 8);

    // Part C: Depth > 32 -> CHILD_DEPTH_LIMIT_REACHED recorded failed step!
    let deep_parent = fx.start_parent(b"{}").await;
    let bdp1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(bdp1.workflow_run_id, deep_parent);
    let rdp1 = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bdp1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let _ = ctx
                    .run_child(DurableChildRequest::new(
                        "dur.child",
                        b"\"level1\"".to_vec(),
                    ))
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"unreachable\"".to_vec()))
            })
        },
    ))
    .await
    .unwrap();
    assert!(matches!(rdp1.outcome, DurableTurnOutcome::Suspend { .. }));
    let deep_child: Uuid = fx
        .db
        .client()
        .query_one(
            "SELECT child_workflow_run_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&deep_parent],
        )
        .await
        .unwrap()
        .get(0);
    fx.db
        .client()
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET depth = 32 \
             WHERE id = $1 AND retention_class_id = $2",
            &[&deep_child, &fx.wf_rc_id],
        )
        .await
        .unwrap();
    let bd = fx.claim_and_begin(fx.child_route_id, fx.child_vid).await;
    assert_eq!(bd.workflow_run_id, deep_child);
    let rd = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bd,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let out = ctx
                    .run_child(DurableChildRequest::new(
                        "dur.child",
                        b"\"too_deep\"".to_vec(),
                    ))
                    .await?;
                assert!(matches!(
                    out,
                    DurableStepOutcome::Failed { ref error_code, .. }
                        if error_code == BuiltInCode::ChildDepthLimitReached.as_str()
                ));
                Ok(DurableBodyResult::Completed(b"\"depth_handled\"".to_vec()))
            })
        },
    ))
    .await
    .unwrap();
    assert!(matches!(rd.outcome, DurableTurnOutcome::Completed { .. }));

    // Complete deep_parent so parent_route_id queue is empty before Part D.
    let bdp2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(bdp2.workflow_run_id, deep_parent);
    let rdp2 = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bdp2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let out = ctx
                    .run_child(DurableChildRequest::new(
                        "dur.child",
                        b"\"level1\"".to_vec(),
                    ))
                    .await?;
                assert_eq!(
                    out,
                    DurableStepOutcome::Succeeded(b"\"depth_handled\"".to_vec())
                );
                Ok(DurableBodyResult::Completed(
                    b"\"deep_parent_done\"".to_vec(),
                ))
            })
        },
    ))
    .await
    .unwrap();
    assert!(matches!(rdp2.outcome, DurableTurnOutcome::Completed { .. }));

    // Part D: REFUSE run limit (`refuse_one`, max_open = 1) -> second child gets RUN_LIMIT_FULL!
    let lim_parent = fx.start_parent(b"{}").await;
    let bl = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let rl = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bl,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let h1 = ctx
                    .start_child(DurableChildRequest::new(
                        "dur.child_limited",
                        b"\"first\"".to_vec(),
                    ))
                    .await?;
                let o2 = ctx
                    .run_child(DurableChildRequest::new(
                        "dur.child_limited",
                        b"\"second\"".to_vec(),
                    ))
                    .await?;
                assert!(matches!(
                    o2,
                    DurableStepOutcome::Failed { ref error_code, .. }
                        if error_code == BuiltInCode::RunLimitFull.as_str()
                ));
                let _ = ctx.await_step(h1)?;
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        },
    ))
    .await
    .unwrap();
    assert!(matches!(rl.outcome, DurableTurnOutcome::Suspend { .. }));

    // Finish the first limited child so parent completes cleanly too!
    let b_lim_c = fx
        .claim_and_begin(fx.limited_child_route_id, fx.limited_child_vid)
        .await;
    let _ = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b_lim_c,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_ctx| Box::pin(async move { Ok(DurableBodyResult::Completed(b"\"lim_ok\"".to_vec())) }),
    ))
    .await
    .unwrap();

    let bl2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(bl2.workflow_run_id, lim_parent);
    let rl2 = Box::pin(run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &bl2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let h1 = ctx
                    .start_child(DurableChildRequest::new(
                        "dur.child_limited",
                        b"\"first\"".to_vec(),
                    ))
                    .await?;
                let o2 = ctx
                    .run_child(DurableChildRequest::new(
                        "dur.child_limited",
                        b"\"second\"".to_vec(),
                    ))
                    .await?;
                assert!(matches!(
                    o2,
                    DurableStepOutcome::Failed { ref error_code, .. }
                        if error_code == BuiltInCode::RunLimitFull.as_str()
                ));
                let o1 = ctx.await_step(h1)?;
                assert_eq!(o1, DurableStepOutcome::Succeeded(b"\"lim_ok\"".to_vec()));
                Ok(DurableBodyResult::Completed(b"\"all_done\"".to_vec()))
            })
        },
    ))
    .await
    .unwrap();
    assert!(matches!(rl2.outcome, DurableTurnOutcome::Completed { .. }));
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(fx.db.url()).await;
}

#[tokio::test]
async fn a_new_segment_moves_the_run_to_another_registered_version_and_one_to_an_unregistered_version_quarantines_it(
) {
    let fx = DurableFixture::new().await;
    let moved = fx.start_parent(b"{}").await;
    let b1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r1 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| Box::pin(async move { ctx.new_segment(b"{\"round\":2}".to_vec(), Some(2)) }),
    )
    .await
    .unwrap();
    assert!(
        matches!(r1.outcome, DurableTurnOutcome::NewSegment { .. }),
        "{:?}",
        r1.outcome
    );
    let version: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT v.version FROM perennial.perennial_workflow_runs r \
             JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
             WHERE r.id = $1",
            &[&moved],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(version, 2, "the run continues on version 2");

    let refused = fx.start_parent(b"{}").await;
    let b2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| Box::pin(async move { ctx.new_segment(b"{\"round\":2}".to_vec(), Some(9)) }),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            r2.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::NewSegmentVersionNotRegistered,
                ..
            }
        ),
        "{:?}",
        r2.outcome
    );
    assert_eq!(
        fx.read_run_state_and_quarantine(refused).await,
        (
            3,
            Some(QuarantineReason::NewSegmentVersionNotRegistered.to_db_code())
        )
    );
    let events =
        perennial_core_store::feed::support::assert_pending_events_known(fx.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            perennial_core_store::feed::event::FeedEvent::WorkflowRun(
                perennial_core_store::feed::event::WorkflowRunEvent::VersionMoved { .. }
            )
        )),
        "a segment version move names the version it moved to: {events:?}"
    );
}

#[tokio::test]
async fn a_lost_inline_attempt_of_a_wake_up_that_wrote_no_end_quarantines_the_run_as_wake_up_end_not_recorded(
) {
    let fx = DurableFixture::new().await;
    let run_id = fx.start_parent(b"{}").await;
    let b1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let lost = tokio::time::timeout(
        Duration::from_millis(500),
        run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &b1,
            &DurableRunOptions::for_test_url(fx.db.url()),
            |ctx| {
                Box::pin(async move {
                    let _out = ctx
                        .inline_step(
                            "work.inline",
                            b"\"lost\"".to_vec(),
                            InlineStepConfig::default(),
                            &[],
                            |_| async {
                                tokio::time::sleep(Duration::from_secs(30)).await;
                                Ok(b"\"never\"".to_vec())
                            },
                        )
                        .await?;
                    Ok(DurableBodyResult::Completed(b"null".to_vec()))
                })
            },
        ),
    )
    .await;
    assert!(lost.is_err(), "the wake-up stops inside its inline step");
    // The wake-up entry goes back to waiting with no wake-up end written, as
    // no release path does: the next begin closes the older wake-up with
    // ended how 15.
    fx.db
        .client()
        .execute(
            "UPDATE perennial.perennial_wake_up_queue SET state = 1, worker_id = NULL, claim_generation = NULL, \
             claimed_at = NULL, queue_stripe = NULL, cluster_stripe = NULL, due_at = now() \
             WHERE workflow_run_id = $1",
            &[&run_id],
        )
        .await
        .unwrap();
    let b2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let r2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_ctx| Box::pin(async move { panic!("a quarantined replay runs no code") }),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            r2.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WakeUpEndNotRecorded,
                ..
            }
        ),
        "{:?}",
        r2.outcome
    );
    assert_eq!(
        fx.read_run_state_and_quarantine(run_id).await,
        (3, Some(QuarantineReason::WakeUpEndNotRecorded.to_db_code()))
    );
}

#[tokio::test]
async fn durable_step_outcome_deadline_expired_carries_ended_at_and_deadline_cause_on_replay() {
    use std::sync::Mutex;

    use perennial_core_model::catalog::DeadlineCause;
    use perennial_core_model::core::task::send_types::DeadlineScope;
    use perennial_core_store::broker::expiry_and_orphans::run_deadline_pass;
    use perennial_core_store::history::enqueue::TaskSendDeadline;

    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .execute(
            "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
             VALUES (900901, 'DEADLINE_PASSED_BEFORE_ATTEMPT') \
             ON CONFLICT (code) DO NOTHING",
            &[],
        )
        .await
        .unwrap();
    let run_id = fx.start_parent(b"{}").await;
    let seen: Arc<Mutex<Vec<DurableStepOutcome>>> = Arc::new(Mutex::new(Vec::new()));

    async fn expired_step_body(
        ctx: &mut DurableContext,
        slot: Arc<Mutex<Vec<DurableStepOutcome>>>,
    ) -> Result<DurableBodyResult, DurableBodyError> {
        let mut req = DurableTaskRequest::new("work.echo", b"\"expire\"".to_vec());
        req.deadline = Some(TaskSendDeadline::AfterDue {
            duration: Duration::from_secs(60),
            scope: DeadlineScope::BeforeFirstAttempt,
        });
        let h_exp = ctx.start_task(req).await?;
        let out = ctx.await_step(h_exp)?;
        slot.lock().unwrap().push(out);
        let _done = ctx
            .run_task(DurableTaskRequest::new("work.echo", b"\"after\"".to_vec()))
            .await?;
        Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
    }

    // Wake-up 1: starts task step with deadline and suspends.
    let b1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let s1 = Arc::clone(&seen);
    let r1 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b1,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| Box::pin(expired_step_body(ctx, s1)),
    )
    .await
    .unwrap();
    assert!(matches!(r1.outcome, DurableTurnOutcome::Suspend { .. }));

    // Move the queued step's deadline into the past, then run the real deadline pass.
    fx.db
        .client()
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET deadline = now() - interval '5 seconds' \
             WHERE workflow_run_id = $1",
            &[&run_id],
        )
        .await
        .unwrap();
    let report = run_deadline_pass(
        &fx.pool,
        StatementLog::Off,
        perennial_core_model::core::config::bounded::PassBatchSize::from_constant(10),
    )
    .await
    .expect("deadline pass");
    assert_eq!(report.expired_before_attempt, 1);

    // Wake-up 2: observes Failed with ended_at + DeadlinePassedBeforeAttempt, starts second task and suspends.
    let b2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let s2 = Arc::clone(&seen);
    let r2 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b2,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| Box::pin(expired_step_body(ctx, s2)),
    )
    .await
    .unwrap();
    assert!(matches!(r2.outcome, DurableTurnOutcome::Suspend { .. }));

    let _ = fx.complete_one_queued_task(b"\"after-ok\"").await;

    // Wake-up 3: replays the expired step outcome and completes.
    let b3 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let s3 = Arc::clone(&seen);
    let r3 = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &b3,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| Box::pin(expired_step_body(ctx, s3)),
    )
    .await
    .unwrap();
    assert!(matches!(r3.outcome, DurableTurnOutcome::Completed { .. }));

    let recorded = seen.lock().unwrap().clone();
    assert_eq!(recorded.len(), 2, "live observation and replay");
    assert_eq!(recorded[0], recorded[1], "replay matches live outcome");
    assert!(
        matches!(
            &recorded[0],
            DurableStepOutcome::Failed {
                error_code,
                ended_at: Some(_),
                deadline_cause: Some(DeadlineCause::DeadlinePassedBeforeAttempt),
                ..
            } if error_code == "DEADLINE_PASSED_BEFORE_ATTEMPT"
        ),
        "unexpected outcome: {:?}",
        recorded[0]
    );
    let (st, _) = fx.read_run_state_and_quarantine(run_id).await;
    assert_eq!(st, 7);
}

/// A recorded refusal of a send or a start by a run limit answers the
/// maximum that was in force when the refusal was recorded: the answer after a
/// change of the maximum names the recorded one, so a replay gives the same
/// answer.
#[tokio::test]
async fn a_recorded_run_limit_refusal_answers_the_maximum_that_it_recorded() {
    use crate::durable::recorded_calls::{RecordedRunRefusal, RecordedSend, RecordedStart};
    use crate::durable::wire_context::{prepare_answer, PreparedAnswer};
    use crate::host::ContextAnswer;

    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let limit_id: i32 = fx
        .db
        .client()
        .query_one(
            "SELECT run_limit_id FROM perennial.perennial_run_limits WHERE name = 'refuse_one'",
            &[],
        )
        .await
        .expect("read the run limit")
        .get(0);
    let url = fx.db.url().to_owned();
    let heard = Arc::new(std::sync::Mutex::new(Vec::<(i64, i64, i64)>::new()));
    let seen = Arc::clone(&heard);
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            let seen = Arc::clone(&seen);
            let url = url.clone();
            Box::pin(async move {
                let refusal = || RecordedRunRefusal::RunLimitFull {
                    run_limit_id: limit_id,
                    limit_name: "refuse_one".to_owned(),
                    limit_key_digest: Uuid::nil(),
                    max_open: 1,
                };
                let max_open_of = |prepared: PreparedAnswer| match prepared {
                    PreparedAnswer::Encoded(answer) => {
                        assert_eq!(
                            answer.json["refusal"]["limit_name"], "refuse_one",
                            "the refusal names the limit that it recorded"
                        );
                        answer.json["refusal"]["max_open"]
                            .as_i64()
                            .expect("the refusal names its max_open")
                    }
                    PreparedAnswer::RecordBegun(_) => panic!("a refusal is an encoded answer"),
                };
                let sent =
                    prepare_answer(ctx, ContextAnswer::Sent(RecordedSend::Refused(refusal())))
                        .await?;
                let started = prepare_answer(
                    ctx,
                    ContextAnswer::Started(RecordedStart::Refused(refusal())),
                )
                .await?;
                let first = max_open_of(sent);
                let second = max_open_of(started);
                perennial_core_store::test_support::connect(&url)
                    .await
                    .execute(
                    "UPDATE perennial.perennial_run_limits SET max_open = 7 WHERE run_limit_id = $1",
                    &[&limit_id],
                )
                .await
                .expect("change the maximum");
                let later =
                    prepare_answer(ctx, ContextAnswer::Sent(RecordedSend::Refused(refusal())))
                        .await?;
                seen.lock()
                    .unwrap()
                    .push((first, second, max_open_of(later)));
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up runs");
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(
        *heard.lock().unwrap(),
        vec![(1, 1, 1)],
        "the maximum recorded with the refusal is 1; the answer after the change names 1"
    );
}

/// A `new_segment` that met an open step is refused, and its record keeps the
/// refusal: the replay in the next wake-up gives the same refusal after the
/// step ended, and a call that follows it in the same wake-up gives its own.
#[tokio::test]
async fn a_refused_new_segment_is_recorded_and_a_replay_gives_the_same_refusal() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let refusals = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

    let first_wake_up = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let seen = Arc::clone(&refusals);
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first_wake_up,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            let seen = Arc::clone(&seen);
            Box::pin(async move {
                let handle = ctx
                    .start_child(DurableChildRequest::new(
                        "dur.child_limited",
                        b"\"first\"".to_vec(),
                    ))
                    .await?;
                for _ in 0..2 {
                    let refused = ctx.new_segment(b"carry".to_vec(), None);
                    seen.lock().unwrap().push(format!("{refused:?}"));
                }
                let _ = ctx.await_step(handle)?;
                Ok(DurableBodyResult::Completed(b"\"never\"".to_vec()))
            })
        },
    )
    .await
    .expect("the first wake-up runs");
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    let journal: Vec<(i32, i16)> = fx
        .db
        .client()
        .query(
            "SELECT step_seq, kind FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the journal")
        .iter()
        .map(|row| (row.get("step_seq"), row.get("kind")))
        .collect();
    assert_eq!(
        journal.iter().filter(|(_, kind)| *kind == 9).count(),
        2,
        "each refused call recorded one step: {journal:?}"
    );

    let child = fx
        .claim_and_begin(fx.limited_child_route_id, fx.limited_child_vid)
        .await;
    let _ = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &child,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_ctx| Box::pin(async move { Ok(DurableBodyResult::Completed(b"\"lim_ok\"".to_vec())) }),
    )
    .await
    .expect("the child runs");

    let second_wake_up = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(second_wake_up.workflow_run_id, run);
    let seen = Arc::clone(&refusals);
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second_wake_up,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            let seen = Arc::clone(&seen);
            Box::pin(async move {
                let handle = ctx
                    .start_child(DurableChildRequest::new(
                        "dur.child_limited",
                        b"\"first\"".to_vec(),
                    ))
                    .await?;
                for _ in 0..2 {
                    let refused = ctx.new_segment(b"carry".to_vec(), None);
                    seen.lock().unwrap().push(format!("{refused:?}"));
                }
                let outcome = ctx.await_step(handle)?;
                assert_eq!(
                    outcome,
                    DurableStepOutcome::Succeeded(b"\"lim_ok\"".to_vec())
                );
                let closed = ctx.new_segment(b"carry".to_vec(), None);
                seen.lock().unwrap().push(format!("{closed:?}"));
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        },
    )
    .await
    .expect("the second wake-up runs");
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let seen = refusals.lock().unwrap().clone();
    assert_eq!(seen.len(), 5, "{seen:?}");
    let refused = "Err(NewSegment(NewSegmentWithOpenSteps { open_steps: 1 }))";
    assert_eq!(seen[0], refused);
    assert_eq!(seen[1], refused);
    assert_eq!(seen[2], refused, "the replay gives the recorded refusal");
    assert_eq!(
        seen[3], refused,
        "and for the second call of the first wake-up"
    );
    assert!(
        seen[4].starts_with("Ok(NewSegment"),
        "with no step open the call after the end of the step succeeds: {}",
        seen[4]
    );
}

/// Reads the steps of `run` as a list and one by one, and checks that the list
/// holds `recorded_values` steps of the kind recorded value and that each step
/// reads alone as the list gives it.
async fn assert_steps_read_back(fx: &DurableFixture, run: Uuid, recorded_values: usize) {
    use perennial_core_store::broker::workflow_reads::{
        read_workflow_step, read_workflow_steps, StepSelector, WorkflowStepReadOutcome,
        WorkflowStepsReadOutcome,
    };
    let steps = match read_workflow_steps(
        &fx.pool,
        StatementLog::Off,
        run,
        Some(fx.wf_rc_id),
        Some(&NoValueCodec),
    )
    .await
    .expect("the steps read")
    {
        WorkflowStepsReadOutcome::Found(steps) => steps,
        other => panic!("expected the steps, got {other:?}"),
    };
    let found_values = steps.iter().filter(|step| step.kind as i16 == 9).count();
    assert_eq!(
        found_values, recorded_values,
        "patch, now, new_id, record, refusal: {steps:?}"
    );
    for step in &steps {
        let one = read_workflow_step(
            &fx.pool,
            StatementLog::Off,
            run,
            &StepSelector::BySeq(step.step_seq),
            Some(fx.wf_rc_id),
            Some(&NoValueCodec),
        )
        .await
        .expect("the step reads");
        match one {
            WorkflowStepReadOutcome::Found(found) => assert_eq!(&found, step),
            other => panic!("expected step {}, got {other:?}", step.step_seq),
        }
    }
}

/// The body of the read test: every kind of recorded call, then a refused
/// `new_segment` while a child step is open.
async fn record_every_kind_then_refuse(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    let _applies = ctx.patch("p1").await?;
    let _now = ctx.now().await?;
    let _id = ctx.new_id().await?;
    let _value = ctx.record(|| b"\"kept\"".to_vec()).await?;
    let handle = ctx
        .start_child(DurableChildRequest::new(
            "dur.child_limited",
            b"\"first\"".to_vec(),
        ))
        .await?;
    let refused = ctx.new_segment(b"carry".to_vec(), None);
    assert!(refused.is_err(), "a step is open: {refused:?}");
    let _outcome = ctx.await_step(handle)?;
    Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
}

/// The steps of a run that recorded every kind of recorded call and a refusal
/// of `new_segment` read back whole, as a list and one by one: the record of a
/// refusal is a stored value like the others.
#[tokio::test]
async fn a_run_with_every_recorded_call_and_a_refused_new_segment_reads_back_step_by_step() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let options = DurableRunOptions::for_test_url(fx.db.url());

    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &options,
        |ctx| Box::pin(record_every_kind_then_refuse(ctx)),
    )
    .await
    .expect("the first wake-up runs");
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    let child = fx
        .claim_and_begin(fx.limited_child_route_id, fx.limited_child_vid)
        .await;
    let _ = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &child,
        &options,
        |_ctx| Box::pin(async move { Ok(DurableBodyResult::Completed(b"\"lim_ok\"".to_vec())) }),
    )
    .await
    .expect("the child runs");
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &options,
        |ctx| Box::pin(record_every_kind_then_refuse(ctx)),
    )
    .await
    .expect("the second wake-up runs");
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));

    assert_steps_read_back(&fx, run, 5).await;
}

/// The classes that the body of the recorded-call read test needs.
#[derive(Clone, Copy)]
struct RecordedCallClasses {
    task_class_id: i16,
    workflow_class_id: i16,
}

/// The body of the recorded-call read test: a send, a start, a signal, a read
/// of another run, an end request and a command of the child (each is a
/// recorded call; the child run takes some of them and refuses others), then
/// both waits.
async fn make_every_recorded_call(
    ctx: &mut DurableContext,
    classes: RecordedCallClasses,
) -> Result<DurableBodyResult, DurableBodyError> {
    use crate::durable::recorded_calls::{RecordedReadTarget, RecordedReadWhat};
    use crate::durable::waits::{WaitMember, WaitUntil};
    use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
    use perennial_core_store::workflow_engine::signals::{
        SignalDedup, SignalMatchKey, SignalSendRequest,
    };

    let child = ctx
        .start_child(DurableChildRequest::new("dur.child", b"{}".to_vec()))
        .await?;
    let child_run = child
        .child_workflow_run_id
        .expect("the child run is made with its step");
    let child_at = WorkflowRunLocation {
        workflow_run_id: child_run,
        retention_class_id: classes.workflow_class_id,
    };
    let _ = ctx
        .send(perennial_core_store::history::enqueue::TaskSendItem::new(
            "work.echo",
            classes.task_class_id,
            b"1".to_vec(),
        ))
        .await?;
    let _ = ctx
        .start(WorkflowStartItem::new(
            "dur.child",
            Some(1),
            classes.workflow_class_id,
            b"{}".to_vec(),
        ))
        .await?;
    let _ = ctx
        .signal(SignalSendRequest {
            target: child_at,
            expected:
                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                    "dur.child".to_owned(),
                ),
            signal_name: "approval".to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByRequestId,
            request_id: mint_workflow_id().expect("a request id"),
        })
        .await?;
    let _ = ctx
        .read_other_run(
            RecordedReadTarget::WorkflowRun {
                run: child_at,
                workflow_name: "dur.child".to_owned(),
            },
            RecordedReadWhat::State,
        )
        .await?;
    let _ = ctx
        .request_end(child_at, Duration::from_secs(60), "done")
        .await?;
    let _ = ctx
        .command_workflow_run(child_at, WorkflowRunCommandAction::Resume, "continue")
        .await?;
    let _first = ctx
        .wait_first(
            &[WaitMember::Step(child)],
            WaitUntil::Bound(GraphTimerTarget::AfterDuration {
                duration_micros: 3_600_000_000,
            }),
        )
        .await?;
    let _all = ctx
        .wait_all(
            &[WaitMember::Step(child)],
            &[],
            WaitUntil::Bound(GraphTimerTarget::AfterDuration {
                duration_micros: 3_600_000_000,
            }),
        )
        .await?;
    Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
}

/// A run that made every kind of recorded call and both waits reads back step
/// by step: the answer of a recorded call or a wait is a journal form, not a
/// stored value, and the step read does not decode it as one.
#[tokio::test]
async fn a_run_with_every_recorded_call_and_both_waits_reads_back_step_by_step() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let classes = RecordedCallClasses {
        task_class_id: fx.task_rc_id,
        workflow_class_id: fx.wf_rc_id,
    };
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &options,
        move |ctx| Box::pin(make_every_recorded_call(ctx, classes)),
    )
    .await
    .expect("the first wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}: {}",
        report.outcome,
        fx.quarantine_text(run).await
    );
    let child = fx.claim_and_begin(fx.child_route_id, fx.child_vid).await;
    let _ = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &child,
        &options,
        |_ctx| Box::pin(async move { Ok(DurableBodyResult::Completed(b"\"c\"".to_vec())) }),
    )
    .await
    .expect("the child runs");
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &options,
        move |ctx| Box::pin(make_every_recorded_call(ctx, classes)),
    )
    .await
    .expect("the second wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}: {}",
        report.outcome,
        fx.quarantine_text(run).await
    );
    assert_steps_read_back(&fx, run, 0).await;
}

/// Sends a task with a deadline that is not after its due time, so the send
/// is a recorded refusal, then sleeps so its next wake-up replays the refusal.
/// The first call and the replay both give the code and the field of the
/// refusal (`DEADLINE_NOT_AFTER_DUE_TIME` at `start_by`).
async fn send_with_refused_deadline(
    ctx: &mut DurableContext,
    task_class_id: i16,
) -> Result<DurableBodyResult, DurableBodyError> {
    use crate::durable::recorded_calls::{RecordedRunRefusal, RecordedSend};
    let due: chrono::DateTime<Utc> = "2023-11-14T22:13:20Z".parse().expect("fixed timestamp");
    let mut item = TaskSendItem::new("work.echo", task_class_id, b"1".to_vec());
    item.due = TaskSendDue::At(due);
    item.deadline = Some(TaskSendDeadline::At {
        instant: due,
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let sent = ctx.send(item).await?;
    assert!(
        matches!(
            sent,
            RecordedSend::Refused(RecordedRunRefusal::InvalidCall {
                code: InvalidCallCode::DeadlineNotAfterDueTime,
                field: CallField::StartBy,
                ..
            })
        ),
        "the send is a recorded refusal of its start_by, got {sent:?}"
    );
    ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
        .await?;
    Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
}

/// A run that recorded a refused send reads back step by step after the
/// refusal's detail is replayed: its stored detail has the plain value codec
/// header, so the step read decodes it as a stored value.
#[tokio::test]
async fn a_run_with_a_recorded_send_refusal_reads_back_step_by_step() {
    use perennial_core_store::broker::workflow_reads::{
        read_workflow_steps, WorkflowStepOutcomeRead, WorkflowStepsReadOutcome,
    };
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let task_class_id = fx.task_rc_id;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &options,
        move |ctx| Box::pin(send_with_refused_deadline(ctx, task_class_id)),
    )
    .await
    .expect("the first wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}: {}",
        report.outcome,
        fx.quarantine_text(run).await
    );
    fx.db
        .client()
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
            &[],
        )
        .await
        .expect("the test clock advances");
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &options,
        move |ctx| Box::pin(send_with_refused_deadline(ctx, task_class_id)),
    )
    .await
    .expect("the second wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}: {}",
        report.outcome,
        fx.quarantine_text(run).await
    );
    let steps = match read_workflow_steps(
        &fx.pool,
        StatementLog::Off,
        run,
        Some(fx.wf_rc_id),
        Some(&NoValueCodec),
    )
    .await
    .expect("the steps read")
    {
        WorkflowStepsReadOutcome::Found(steps) => steps,
        other => panic!("expected the steps, got {other:?}"),
    };
    assert_eq!(steps.len(), 2, "{steps:?}");
    match steps[0].outcome.as_ref() {
        Some(WorkflowStepOutcomeRead::SystemFailure {
            code:
                perennial_core_store::broker::workflow_reads::StepFailureCode::BuiltIn(
                    BuiltInCode::StepInputRefused,
                ),
            ..
        }) => {}
        other => panic!("expected the recorded refusal, got {other:?}"),
    }
}

fn refuse_then_wait(
    ctx: &mut DurableContext,
) -> crate::durable_test_support::graph_harness::DurableBodyFuture<'_> {
    use crate::durable::waits::{WaitMember, WaitUntil};
    use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
    Box::pin(async move {
        let handle = ctx
            .start_task(DurableTaskRequest::new("work.echo", b"\"s1\"".to_vec()))
            .await?;
        let refused = ctx.new_segment(b"carry".to_vec(), None);
        assert!(refused.is_err());
        let until = WaitUntil::Bound(GraphTimerTarget::AfterDuration {
            duration_micros: 3_600_000_000,
        });
        let _ended = ctx
            .wait_all(&[WaitMember::Step(handle)], &[], until)
            .await?;
        Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
    })
}

/// The refusal of `new_segment` while a step is open, followed by a wait for
/// that step: the wait takes the step after the record, and the replay after
/// the step ended completes the run.
#[tokio::test]
async fn a_refused_new_segment_before_a_wait_is_replayed_and_the_run_completes() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &first,
        &DurableRunOptions::for_test_url(fx.db.url()),
        refuse_then_wait,
    )
    .await
    .expect("the first wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        report.outcome
    );
    let _ = fx.complete_one_queued_task(b"\"s1-done\"").await;
    let second = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(second.workflow_run_id, run);
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &second,
        &DurableRunOptions::for_test_url(fx.db.url()),
        refuse_then_wait,
    )
    .await
    .expect("the second wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_steps_read_back(&fx, run, 1).await;
}

#[test]
fn a_new_call_of_a_run_that_accepted_a_stop_suspends_as_stop_pending() {
    let signal = super::frontier::stop_pending_signal(4, Some(9));
    assert_eq!(signal.step_seq, 4);
    assert_eq!(signal.wake_up_generation, Some(9));
    assert_eq!(signal.reason, DurableSuspendReason::StopPending);
    assert_eq!(signal.next_due_at, None);
}

#[test]
fn the_stop_pending_suspend_reason_has_its_own_wire_text() {
    use crate::durable::wire_context::members::SuspendReasonWire;
    assert_eq!(
        SuspendReasonWire::from(DurableSuspendReason::StopPending),
        SuspendReasonWire::StopPending
    );
    assert!(SuspendReasonWire::TEXTS.contains(&"STOP_PENDING"));
}

/// A root id of the form that 0.10.0 minted at `at_ms`: 48 bits of time, the
/// version 7, the counter 0, the variant and 62 random bits, with no placement
/// group.
fn root_id_of_the_0_10_0_form(at_ms: i64) -> Uuid {
    let time = u128::try_from(at_ms).expect("a time after 1970");
    Uuid::from_u128((time << 80) | (0x7 << 76) | (0b10 << 62) | 0x33c1_9e2d_47a5_f0c8)
}

/// The id of step `step_seq` of the root `root` as 0.10.0 derived it, written
/// out here from the framing of its builder: SHA-256 over the length-prefixed
/// domain and parts, behind the 48-bit time of the root, with the version 8.
fn step_id_of_the_0_10_0_form(root: Uuid, step_seq: i32) -> Uuid {
    use sha2::{Digest, Sha256};
    let domain: &[u8] = b"perennial:0.9:step_task";
    let mut hasher = Sha256::new();
    hasher.update((domain.len() as u64).to_be_bytes());
    hasher.update(domain);
    hasher.update(2_u64.to_be_bytes());
    hasher.update(16_u64.to_be_bytes());
    hasher.update(root.as_bytes());
    hasher.update(4_u64.to_be_bytes());
    hasher.update(step_seq.to_be_bytes());
    let hash = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes[..6].copy_from_slice(&root.as_bytes()[..6]);
    bytes[6] = 0x80 | (hash[0] & 0x0f);
    bytes[7] = hash[1];
    bytes[8] = 0x80 | (hash[2] & 0x3f);
    bytes[9..].copy_from_slice(&hash[3..10]);
    Uuid::from_bytes(bytes)
}

/// A run that began under 0.10.0 continues under this release: its root id has
/// the old form, the engine computes the ids of its steps again at each
/// execution, and finds them, so its inline step runs once over two wake-ups.
#[tokio::test]
async fn a_run_begun_with_a_root_id_of_the_0_10_0_form_keeps_its_step_ids_and_runs_no_step_twice() {
    let fx = DurableFixture::new().await;
    let root = root_id_of_the_0_10_0_form(Utc::now().timestamp_millis());
    let mut item = WorkflowStartItem::new("dur.parent", Some(1), fx.wf_rc_id, b"{}".to_vec());
    item.workflow_run_id = Some(root);
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).unwrap();
    assert_eq!(
        prepared.workflow_run_id, root,
        "a given run id stays as it is"
    );
    let started = start_workflow(
        &fx.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .unwrap();
    assert!(matches!(
        started.item,
        StartWorkflowItemOutcome::Started { workflow_run_id, .. } if workflow_run_id == root
    ));

    let bodies = Arc::new(AtomicUsize::new(0));
    for wake_up in 1..=2 {
        if wake_up == 2 {
            let _ = fx.complete_one_queued_task(b"\"done\"").await;
        }
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let counted = Arc::clone(&bodies);
        let turn = run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(fx.db.url()),
            move |ctx| {
                Box::pin(async move {
                    let out = ctx
                        .inline_step(
                            "work.inline",
                            b"{\"x\":7}".to_vec(),
                            InlineStepConfig::default(),
                            &[],
                            move |_| {
                                let c = Arc::clone(&counted);
                                async move {
                                    c.fetch_add(1, Ordering::SeqCst);
                                    Ok(b"{\"y\":49}".to_vec())
                                }
                            },
                        )
                        .await?;
                    assert_eq!(out, DurableStepOutcome::Succeeded(b"{\"y\":49}".to_vec()));
                    let _ = ctx
                        .run_task(DurableTaskRequest::new("work.echo", b"\"after\"".to_vec()))
                        .await?;
                    Ok(DurableBodyResult::Completed(b"{\"y\":49}".to_vec()))
                })
            },
        )
        .await
        .unwrap();
        match wake_up {
            1 => assert!(matches!(turn.outcome, DurableTurnOutcome::Suspend { .. })),
            _ => assert!(matches!(turn.outcome, DurableTurnOutcome::Completed { .. })),
        }
        assert_eq!(
            bodies.load(Ordering::SeqCst),
            1,
            "the inline step ran in wake-up 1 only"
        );
    }

    let rows = fx
        .db
        .client()
        .query(
            "SELECT step_seq, id FROM perennial.perennial_task_runs \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&root],
        )
        .await
        .unwrap();
    let steps: Vec<(i32, Uuid)> = rows
        .iter()
        .map(|row| (row.get("step_seq"), row.get("id")))
        .collect();
    assert_eq!(
        steps,
        vec![
            (1, step_id_of_the_0_10_0_form(root, 1)),
            (2, step_id_of_the_0_10_0_form(root, 2)),
        ],
        "one task run for each step, with the id that 0.10.0 derived"
    );
}
