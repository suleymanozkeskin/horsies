//! Tests of the ops calls: each refusal code and the answers.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use chrono::Utc;
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig,
};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::id_texts::WorkerIdText;
use perennial_core_model::refusal::CallField;
use perennial_core_model::refusal::{RefusalCode, RefusalKind, RegisteredName};
use perennial_core_model::wire::forms::broker_ops_list_runs_filter::Wanted;
use perennial_core_operations::operations::commands::test_kit::{
    app_on, refusal_of, run_first, run_repeat, run_under, seam_of, LostReplyHooks,
};
use perennial_core_operations::operations::commands::types::{
    CommandEffect, CommandId, OperatorReason,
};
use perennial_core_operations::operations::operation::CoreOperation;
use perennial_core_operations::operations::ops::{
    DrainWorker, ListRuns, ReadDatabaseTime, ReadHealth, ReadRegisteredWorkflow,
};
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::ops::health::HealthCheckName;
use perennial_core_store::broker::ops::health_facts::FeedSequencerWatch;
use perennial_core_store::broker::ops::list_runs::RunListRequest;
use perennial_core_store::broker::ops::list_runs::{
    RunFilter, RunListCursor, RunSubject, RunsBefore, TaskTarget,
};
use perennial_core_store::broker::wire_forms::commands_types::VersionNumber;
use perennial_core_store::feed::support::send_plain;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

fn reason() -> OperatorReason {
    OperatorReason::new("an ops test".to_owned()).expect("a reason")
}

fn drain(worker: i32) -> DrainWorker {
    DrainWorker {
        worker: WorkerIdText(worker),
        command_id: CommandId::mint().expect("an id"),
        reason: reason(),
    }
}

fn every_task_run() -> RunFilter {
    RunFilter::OpenTaskRuns {
        target: TaskTarget::EveryTask,
        states: Wanted::every_open_task_state(),
        before: RunsBefore::NoBound,
    }
}

#[tokio::test]
async fn the_database_time_is_the_time_of_the_database_clock() {
    let url = perennial_core_store::test_support::migrated_database_url().await;
    let on = app_on(&url).await;
    let before = Utc::now();
    let time = run_first(&on, ReadDatabaseTime)
        .await
        .expect("the time reads");
    let after = Utc::now();
    let slack = chrono::Duration::seconds(30);
    assert!(time >= before - slack && time <= after + slack);
}

#[tokio::test]
async fn a_list_of_runs_gives_the_run_that_was_sent_and_refuses_the_cursor_of_another_list() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let run = send_plain(&fx, "listed").await;
    let request = RunListRequest::new(every_task_run(), 10, None).expect("a request");
    let page = run_first(&on, ListRuns { request })
        .await
        .expect("the page reads");
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].subject, RunSubject::TaskRun(run));
    let other = RunListCursor::Step { step_seq: 1 };
    let request = RunListRequest::new(every_task_run(), 10, Some(other)).expect("a request");
    let refusal = refusal_of(run_first(&on, ListRuns { request }).await);
    assert_eq!(
        refusal.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::CursorOfAnotherList,
            field: CallField::After
        }
    );
}

/// The facts of a listed run that exist only inside the database. The
/// retention class id is not one of them: the list states it.
const LISTED_RUN_DATABASE_ONLY_FACTS: [&str; 8] = [
    "task_name_id",
    "route_id",
    "queue_id",
    "xact_id",
    "claim_generation",
    "limit_key_digest",
    "quarantine_event_seq",
    "detail_json",
];

#[tokio::test]
async fn a_page_of_runs_holds_no_fact_that_exists_only_in_the_database() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    send_plain(&fx, "listed").await;
    let request = RunListRequest::new(every_task_run(), 10, None).expect("a request");
    let page = run_first(&on, ListRuns { request })
        .await
        .expect("the page reads");
    assert_eq!(page.items.len(), 1);
    let written = perennial_core_operations::operations::wire::run::encode_answer(&page).json;
    let held = written.to_string();
    for fact in LISTED_RUN_DATABASE_ONLY_FACTS {
        assert!(!held.contains(&format!("\"{fact}\"")), "{fact}");
    }
}

#[tokio::test]
async fn the_health_report_holds_every_check() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let watch = Arc::new(FeedSequencerWatch::new());
    let report = run_first(
        &on,
        ReadHealth {
            sequencer_watch: watch,
        },
    )
    .await
    .expect("the report reads");
    assert_eq!(report.checks.len(), HealthCheckName::ALL.len());
}

#[tokio::test]
async fn a_drain_applies_once_answers_its_repeat_and_a_second_drain_changes_nothing() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let op = drain(fx.ids.worker_id);
    let first = run_first(&on, op.clone()).await.expect("the drain applies");
    assert_eq!(first.effect(), CommandEffect::Applied);
    let repeated = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repeated.effect(), CommandEffect::AlreadyApplied);
    assert_eq!(repeated.applied_at(), first.applied_at());
    let again = run_first(&on, drain(fx.ids.worker_id))
        .await
        .expect("draining already");
    assert_eq!(again.effect(), CommandEffect::AlreadyInTargetState);
    assert_eq!(again.applied_at(), None);
}

#[tokio::test]
async fn a_drain_of_an_unknown_worker_and_of_a_dead_worker_is_refused_with_its_own_code() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let unknown = refusal_of(run_first(&on, drain(fx.ids.worker_id + 1_000)).await);
    assert_eq!(unknown.kind, RefusalKind::WorkerNotFound);
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = perennial.perennial_now() WHERE worker_id = $1",
            &[&fx.ids.worker_id],
        )
        .await
        .expect("declare the worker dead");
    let dead = refusal_of(run_first(&on, drain(fx.ids.worker_id)).await);
    assert!(matches!(
        dead.kind,
        RefusalKind::WorkerAlreadyDeclaredDead { .. }
    ));
}

#[tokio::test]
async fn a_lost_reply_of_a_drain_names_the_same_call_and_the_same_command_answers_the_stored_answer(
) {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let op = drain(fx.ids.worker_id);
    let hooks = Arc::new(LostReplyHooks::default());
    hooks.arm(CallName::DrainWorker);
    let lost = refusal_of(run_under(&on, op.clone(), &seam_of(&hooks)).await);
    assert_eq!(lost.kind, RefusalKind::OutcomeUnknownReadsTheState);
    let repaired = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repaired.effect(), CommandEffect::AlreadyApplied);
}

#[tokio::test]
async fn the_registered_versions_of_a_workflow_are_read_and_a_name_or_version_that_is_not_is_refused(
) {
    let harness = GraphTestHarness::new(HarnessConfig::default()).await;
    let on = app_on(harness.db.url()).await;
    let name = RegisteredName::new("wf.main".to_owned()).expect("a name");
    let all = run_first(
        &on,
        ReadRegisteredWorkflow {
            name: name.clone(),
            version: None,
        },
    )
    .await
    .expect("the versions read");
    assert_eq!(all.name, "wf.main");
    assert!(!all.versions.is_empty());
    let version = all.versions[0].version;
    let one = run_first(
        &on,
        ReadRegisteredWorkflow {
            name: name.clone(),
            version: Some(
                VersionNumber::new(u16::try_from(version).expect("positive")).expect("a version"),
            ),
        },
    )
    .await
    .expect("the version reads");
    assert_eq!(one.versions.len(), 1);
    let missing_version = refusal_of(
        run_first(
            &on,
            ReadRegisteredWorkflow {
                name,
                version: Some(VersionNumber::new(999).expect("a version")),
            },
        )
        .await,
    );
    assert_eq!(
        missing_version.kind,
        RefusalKind::Deploy(DeployCode::WorkflowVersionNotRegistered)
    );
    let missing_name = refusal_of(
        run_first(
            &on,
            ReadRegisteredWorkflow {
                name: RegisteredName::new("wf.never".to_owned()).expect("a name"),
                version: None,
            },
        )
        .await,
    );
    assert_eq!(
        missing_name.kind,
        RefusalKind::Deploy(DeployCode::NameNeverRegistered)
    );
}

#[test]
fn the_default_decode_sample_is_a_valid_sample_of_one_hundred() {
    use crate::live_check::findings::{DecodeSample, DEFAULT_DECODE_SAMPLE};
    assert_eq!(DEFAULT_DECODE_SAMPLE, 100);
    assert_eq!(
        DecodeSample::new(DEFAULT_DECODE_SAMPLE).map(DecodeSample::values),
        Ok(100)
    );
}

#[test]
fn the_refusals_of_the_ops_calls_are_the_expected_sets() {
    assert!(DrainWorker::REFUSALS.contains(&RefusalCode::WorkerNotFound));
    assert!(DrainWorker::REFUSALS.contains(&RefusalCode::WorkerAlreadyDeclaredDead));
    assert!(DrainWorker::REFUSALS.contains(&RefusalCode::OutcomeUnknownReadsTheState));
    assert!(!ListRuns::REFUSALS.contains(&RefusalCode::OutcomeUnknownReadsTheState));
    assert!(ListRuns::REFUSALS.contains(&RefusalCode::CursorOfAnotherList));
    assert!(ReadHealth::REFUSALS.contains(&RefusalCode::DatabaseUnreachable));
    assert!(!ReadHealth::REFUSALS.contains(&RefusalCode::CursorOfAnotherList));
    assert!(!ReadDatabaseTime::REFUSALS.contains(&RefusalCode::NameInvalid));
}
