//! The race of a send against a registration that moves its task to another
//! queue with other options. A send reads the task's route and options in
//! its own transaction, before it locks its key row: a send that waits for a
//! key row while the registration commits keeps the route and options that
//! it read, and a send that starts after the commit takes the new ones.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{finishes_without_waiting, wait_until_blocked_by, LockWait};
use super::support::{checkout_statement, pid_in};
use super::task_support::{plain_item, sent, PLAIN_TASK};
use perennial_core_db::db::{IsolationLevel, RollbackOutcome};
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::SendOnce;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::{
    apply_send_items_on_tx, send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::registries::{
    register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
    TEST_SETTLE_SPAN,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The key of the two keyed sends.
const KEY: &str = "route-race";
/// How long the key answers after its run ends.
const KEEP_SECONDS: u64 = 3_600;

/// A registration of a new deploy that moves [`PLAIN_TASK`] to the queue
/// `secondary` with new options.
fn moving_deploy() -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 9002,
            hostname: "test-worker-host".to_owned(),
            process_name: "the next deploy".to_owned(),
            capabilities: vec![1, 2, 3],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Period { days: 14 },
        }],
        error_codes: vec![],
        queues: vec![QueueDeclaration {
            name: "secondary".to_owned(),
            priority: 20,
            permit_limit: None,
            stripe_count: None,
        }],
        run_limits: vec![],
        tasks: vec![TaskDeclaration {
            name: PLAIN_TASK.to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: "secondary".to_owned(),
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            options: TaskOptionsSpec::from_encoded(b"opts:plain_task:next".to_vec()),
            published_value_names: vec![],
        }],
        workflows: vec![],
        workflow_versions: vec![],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

/// The route and the options of the task run `task_run_id`.
async fn route_and_options(observer: &Client, task_run_id: Uuid) -> (i32, i32) {
    let row = observer
        .query_one(
            "SELECT route_id, options_id FROM perennial.perennial_task_runs WHERE id = $1",
            &[&task_run_id],
        )
        .await
        .expect("read the task run");
    (row.get(0), row.get(1))
}

/// The id of a task run that a send answered.
fn sent_run(outcome: &SendItemOutcome) -> Uuid {
    match outcome {
        SendItemOutcome::Sent { task_run_id, .. } => *task_run_id,
        other @ SendItemOutcome::Replayed { .. } => {
            panic!("expected a new task run, got {other:?}")
        }
    }
}

#[tokio::test]
async fn a_send_that_waits_for_a_key_row_while_a_registration_commits_keeps_the_route_it_read_and_a_later_send_takes_the_new_one(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (before, _unlimited) = sent(&fx, &plain_item(&fx, "the route pair exists")).await;
    let old_route = route_and_options(&observer, before).await;
    let mut keyed = plain_item(&fx, "keyed");
    keyed.once = Some(SendOnce::new(KEY, KEEP_SECONDS).expect("a key"));
    let first = prepare_task_send(&keyed, &PrepareSendConfig::default()).expect("a send");
    let second = prepare_task_send(&keyed, &PrepareSendConfig::default()).expect("a send");
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let key_holder = pid_in(&mut tx, deadline).await;
    let _held = apply_send_items_on_tx(
        &mut tx,
        StatementLog::Off,
        std::slice::from_ref(&first),
        SendMode::Fresh,
        deadline,
    )
    .await
    .expect("a keyed send that holds the key row");
    let mut deploy_client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (waited, ()) = tokio::join!(
        send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &second,
            SendMode::Fresh
        ),
        async {
            let _send_waits = wait_until_blocked_by(&observer, key_holder, LockWait::Row).await;
            let _deployed = finishes_without_waiting(
                "the registration",
                register_worker(&mut deploy_client, &moving_deploy()),
            )
            .await
            .expect("the registration of the next deploy");
            let rolled_back = tx.rollback(deadline).await;
            assert!(
                matches!(rolled_back, RollbackOutcome::RolledBack),
                "roll back the key holder: {rolled_back:?}"
            );
        }
    );
    let waited = sent_run(&waited.expect("the send that waited").item);
    assert_eq!(
        route_and_options(&observer, waited).await,
        old_route,
        "the send keeps the route and options that it read before its wait"
    );
    let (after, _unlimited) = sent(&fx, &plain_item(&fx, "after the deploy")).await;
    let new_route = route_and_options(&observer, after).await;
    assert_ne!(
        new_route.0, old_route.0,
        "a later send lands on the new queue's route"
    );
    assert_ne!(
        new_route.1, old_route.1,
        "a later send takes the new options"
    );
}
