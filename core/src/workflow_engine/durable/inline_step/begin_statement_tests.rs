//! The one write statement of the begin of a new step, on a record that holds
//! a row of the step already: a step row refuses the whole statement, and a
//! task run row leaves the other writes as they are. Each test runs the
//! production path (`run_durable_wake_up`), and its function writes the row
//! after the wake-up read the record and before it makes the call.
//!
//! And the wake-up span of the step row: it is the span of the wake-up that
//! the run is in, and the statement takes it as a parameter.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use tokio_postgres::Client;
use uuid::Uuid;

use super::{begin_new_step_sql, InlineStepConfig, BEGIN_NEW_STEP_STATEMENT};
use crate::broker::error::BrokerError;
use crate::core::history::identity::uuid7::uuid_time_birth_at;
use crate::db::{RefusalCause, StatementFailure};
use crate::test_support::partitions::{covered_workflow_range, CoveredWorkflowRange};
use crate::workflow_engine::durable::step_attempt_tests::{long_wake_up, turn};
use crate::workflow_engine::durable::tests::DurableFixture;
use crate::workflow_engine::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::workflow_engine::graph_runtime::mint_step_task_run_id;

/// The first step of a run, and its task run.
#[derive(Debug, Clone, Copy)]
struct FirstStep {
    run: Uuid,
    task_run_id: Uuid,
    /// The partitions of the run exist.
    covered: CoveredWorkflowRange,
}

/// Starts a parent run, and gives its first step, which has no row yet.
async fn first_step(fx: &DurableFixture) -> FirstStep {
    let run = fx.start_parent(b"{}").await;
    let born_at = uuid_time_birth_at(run).expect("the id of a run has a birth time");
    FirstStep {
        run,
        task_run_id: mint_step_task_run_id(run, run, 1).expect("the id of the task run"),
        covered: covered_workflow_range(&fx.pool, fx.wf_rc_id, born_at).await,
    }
}

/// Writes the row of `step` as a second writer does: started, with no attempt
/// in flight.
async fn write_step_row(client: &Client, step: FirstStep) {
    let class: CoveredWorkflowRange = step.covered;
    let written = client
        .execute(
            "INSERT INTO horsies.horsies_workflow_run_steps ( \
                 workflow_run_id, task_run_id, started_at, step_seq, segment, span_id, \
                 wake_up_span_id, kind, state, retention_class_id \
             ) VALUES ( \
                 $1, $2, horsies.horsies_now(), 1, 1, horsies.horsies_mint_span_id(), \
                 horsies.horsies_mint_span_id(), 2::smallint, 3::smallint, $3 \
             )",
            &[&step.run, &step.task_run_id, &class.retention_class_id],
        )
        .await
        .expect("write the step row");
    assert_eq!(written, 1);
}

/// Writes the row of the task run of `step`.
async fn write_task_run_row(client: &Client, step: FirstStep) {
    let class: CoveredWorkflowRange = step.covered;
    let written = client
        .execute(
            "INSERT INTO horsies.horsies_task_runs ( \
                 id, workflow_run_id, sent_at, due_at, task_name_id, options_id, step_seq, \
                 priority, max_attempts, retention_class_id, origin, invocation, input \
             ) \
             SELECT $1::uuid, $2::uuid, horsies.horsies_now(), horsies.horsies_now(), \
                    n.task_name_id, n.options_id, 1, 50::smallint, 1::smallint, $3::smallint, \
                    4::smallint, 2::smallint, '{}'::bytea \
             FROM horsies.horsies_task_names n WHERE n.name = 'work.inline'",
            &[&step.task_run_id, &step.run, &class.retention_class_id],
        )
        .await
        .expect("write the task run row");
    assert_eq!(written, 1);
}

/// The step rows of `run`, its task runs, its outcomes and its open steps.
async fn record_of(client: &Client, run: Uuid) -> (i64, i64, i64, i32) {
    let row = client
        .query_one(
            "SELECT (SELECT count(*) FROM horsies.horsies_workflow_run_steps \
                     WHERE workflow_run_id = r.id), \
                    (SELECT count(*) FROM horsies.horsies_task_runs \
                     WHERE workflow_run_id = r.id), \
                    (SELECT count(*) FROM horsies.horsies_workflow_run_step_outcomes \
                     WHERE workflow_run_id = r.id), \
                    r.open_steps \
             FROM horsies.horsies_workflow_runs r WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("read the record of the run");
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

/// A row of the step that is there already refuses the begin with `23505`. The
/// task run and the count of the open steps are in the same statement, so
/// nothing of them stays.
#[tokio::test]
async fn a_begin_of_a_step_whose_row_is_there_is_refused_and_writes_nothing() {
    let fx = DurableFixture::new().await;
    let step = first_step(&fx).await;
    let second_writer = fx.db.connect().await;

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            write_step_row(&second_writer, step).await;
            let config = InlineStepConfig::default();
            let _refused = ctx
                .inline_step("work.inline", b"1".to_vec(), config, &[], |input| async {
                    Ok(input)
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    let refused = outcome.expect_err("the begin is refused");
    assert!(
        matches!(
            &refused,
            BrokerError::Statement(StatementFailure::StatementRefused {
                statement: BEGIN_NEW_STEP_STATEMENT,
                cause: RefusalCause::Server(error),
            }) if error.code().code() == "23505"
        ),
        "{refused:?}"
    );
    assert_eq!(
        record_of(fx.db.client(), step.run).await,
        (1, 0, 0, 0),
        "the row of the second writer, no task run, no outcome, no open step"
    );
}

/// A task run row that is there already does not stop the begin: the step row
/// and the count of the open steps are written before the body runs, and the
/// step ends as any other one.
#[tokio::test]
async fn a_begin_of_a_step_whose_task_run_is_there_writes_the_step_and_its_count() {
    let fx = DurableFixture::new().await;
    let step = first_step(&fx).await;
    let writer = Arc::new(fx.db.connect().await);
    let seen_by_the_body = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&seen_by_the_body);

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            write_task_run_row(&writer, step).await;
            let config = InlineStepConfig::default();
            let _ended = ctx
                .inline_step("work.inline", b"1".to_vec(), config, &[], |input| {
                    let (reader, seen) = (Arc::clone(&writer), Arc::clone(&seen));
                    async move {
                        let record = record_of(&reader, step.run).await;
                        seen.lock().expect("the records").push(record);
                        Ok(input)
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "{outcome:?}"
    );
    assert_eq!(
        *seen_by_the_body.lock().expect("the records"),
        [(1, 1, 0, 1)],
        "in the body: one step, one task run, no outcome, one open step"
    );
    assert_eq!(
        record_of(fx.db.client(), step.run).await,
        (1, 1, 1, 0),
        "after the end: one step, one task run, one outcome, no open step"
    );
}

/// The wake-up span of the row of the first step of `run`, and the span of the
/// wake-up that the run is in (none outside a wake-up).
async fn spans_of(client: &Client, run: Uuid) -> (i64, Option<i64>) {
    let row = client
        .query_one(
            "SELECT s.wake_up_span_id, r.wake_up_span_id \
             FROM horsies.horsies_workflow_run_steps s \
             JOIN horsies.horsies_workflow_runs r ON r.id = s.workflow_run_id \
             WHERE s.workflow_run_id = $1 AND s.step_seq = 1",
            &[&run],
        )
        .await
        .expect("read the spans of the step and of its run");
    (row.get(0), row.get(1))
}

/// The row of a new step names the wake-up that opened it: while the body of
/// the step runs, its wake-up span is the span of the wake-up that the run is
/// in.
#[tokio::test]
async fn the_row_of_a_new_step_has_the_span_of_its_wake_up() {
    let fx = DurableFixture::new().await;
    let step = first_step(&fx).await;
    let reader = Arc::new(fx.db.connect().await);
    let seen_by_the_body = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&seen_by_the_body);

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig::default();
            let _ended = ctx
                .inline_step("work.inline", b"1".to_vec(), config, &[], |input| {
                    let (reader, seen) = (Arc::clone(&reader), Arc::clone(&seen));
                    async move {
                        let spans = spans_of(&reader, step.run).await;
                        seen.lock().expect("the spans").push(spans);
                        Ok(input)
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "{outcome:?}"
    );
    let seen = seen_by_the_body.lock().expect("the spans").clone();
    match seen.as_slice() {
        [(of_the_step, Some(of_the_wake_up))] => assert_eq!(
            of_the_step, of_the_wake_up,
            "the step row has the span of the wake-up that the run is in"
        ),
        other => panic!("the body runs once, inside a wake-up: {other:?}"),
    }
}

/// The begin statement of a new step takes the wake-up span as a parameter.
/// It calls no function for it: the function that reads the span of a run
/// sends a statement of its own at each call.
#[test]
fn the_begin_statement_asks_no_function_for_the_wake_up_span() {
    let sql = begin_new_step_sql("steps_leaf", "run_leaf");
    assert!(
        !sql.contains("horsies_active_wake_up_span_id"),
        "the begin statement: {sql}"
    );
}
