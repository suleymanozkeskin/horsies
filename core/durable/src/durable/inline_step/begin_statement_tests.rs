//! The one write statement of the begin of a new step, on a record that holds
//! a row of the step already: a step row refuses the whole statement, and a
//! task run row leaves the other writes as they are. Each test runs the
//! production path (`run_durable_wake_up`), and its function writes the row
//! after the wake-up read the record and before it makes the call.
//!
//! And the wake-up span of the step row: it is the span of the wake-up that
//! the run is in, and the statement takes it as a parameter.
//!
//! And a run that accepted a stop: the statement itself writes nothing for it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_store::test_support::step_values::step_values;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use tokio_postgres::Client;
use uuid::Uuid;

use super::{begin_new_step_sql, InlineStepConfig, BEGIN_NEW_STEP_STATEMENT, BEGIN_NEW_STEP_TYPES};
use crate::durable::tests::DurableFixture;
use crate::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::step_attempts::{long_wake_up, turn};
use perennial_core_db::db::{ParameterType, RefusalCause, StatementFailure};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::run_counters::counters_now_join;
use perennial_core_store::history::identity::uuid7::uuid_time_birth_at;
use perennial_core_store::test_support::partitions::{
    covered_workflow_range, CoveredWorkflowRange,
};
use perennial_core_store::workflow_engine::graph_runtime::mint_step_task_run_id;
use perennial_core_store::workflow_engine::stored_run::DurableStepMetadata;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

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
            "INSERT INTO perennial.perennial_workflow_run_steps ( \
                 workflow_run_id, task_run_id, started_at, step_seq, segment, span_id, \
                 wake_up_span_id, kind, state, retention_class_id \
             ) VALUES ( \
                 $1, $2, perennial.perennial_now(), 1, 1, perennial.perennial_mint_span_id(), \
                 perennial.perennial_mint_span_id(), 2::smallint, 3::smallint, $3 \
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
            "INSERT INTO perennial.perennial_task_runs ( \
                 id, workflow_run_id, sent_at, due_at, task_name_id, options_id, step_seq, \
                 priority, max_attempts, retention_class_id, origin, invocation, input \
             ) \
             SELECT $1::uuid, $2::uuid, perennial.perennial_now(), perennial.perennial_now(), \
                    n.task_name_id, n.options_id, 1, 50::smallint, 1::smallint, $3::smallint, \
                    4::smallint, 2::smallint, '{}'::bytea \
             FROM perennial.perennial_task_names n WHERE n.name = 'work.inline'",
            &[&step.task_run_id, &step.run, &class.retention_class_id],
        )
        .await
        .expect("write the task run row");
    assert_eq!(written, 1);
}

/// The step rows of `run`, its task runs, its outcomes and its open steps.
async fn record_of(client: &Client, run: Uuid) -> (i64, i64, i64, i32) {
    let counters_now = counters_now_join("r", "perennial_workflow_run_steps");
    let row = client
        .query_one(
            &format!(
                "SELECT (SELECT count(*) FROM perennial.perennial_workflow_run_steps \
                     WHERE workflow_run_id = r.id), \
                    (SELECT count(*) FROM perennial.perennial_task_runs \
                     WHERE workflow_run_id = r.id), \
                    (SELECT count(*) FROM {step_values} v \
                     WHERE v.workflow_run_id = r.id), \
                    counters_now.open_steps \
             FROM perennial.perennial_workflow_runs r {counters_now} WHERE r.id = $1",
                step_values = step_values!(),
            ),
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
             FROM perennial.perennial_workflow_run_steps s \
             JOIN perennial.perennial_workflow_runs r ON r.id = s.workflow_run_id \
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

/// Runs the begin statement of the first step `step` of the begun wake-up `begun` alone, in
/// autocommit: what it writes stays. Gives its answer, whether the run accepted a stop.
async fn begin_statement_alone(client: &Client, step: FirstStep, begun: &BegunWakeUp) -> bool {
    let class: CoveredWorkflowRange = step.covered;
    let facts = client
        .query_one(
            "SELECT perennial.perennial_now(), n.task_name_id, n.options_id \
             FROM perennial.perennial_task_names n WHERE n.name = 'work.inline'",
            &[],
        )
        .await
        .expect("the facts of the task");
    let began_at: DateTime<Utc> = facts.get(0);
    let (task_name_id, options_id): (i32, i32) = (facts.get(1), facts.get(2));
    let sql = begin_new_step_sql(
        "perennial_task_runs",
        "perennial_workflow_run_steps",
        "perennial_workflow_runs",
    );
    let types = BEGIN_NEW_STEP_TYPES.map(ParameterType::postgres_type);
    let statement = client
        .prepare_typed(&sql, &types)
        .await
        .expect("prepare the begin statement");
    let row = client
        .query_one(
            &statement,
            &[
                &step.run,
                &class.retention_class_id,
                &began_at,
                &task_name_id,
                &options_id,
                &1_i32,
                &1_i16,
                &step.task_run_id,
                &b"{}".to_vec(),
                &None::<Uuid>,
                &None::<String>,
                &Uuid::nil(),
                &began_at,
                &begun.claim_generation,
                &1_i32,
                &DurableStepMetadata::for_target("work.inline").encode(),
                &None::<Vec<i32>>,
                &begun.wake_up_span_id,
            ],
        )
        .await
        .expect("the begin statement runs");
    row.get("stop_accepted")
}

/// The begin statement writes nothing for a run that accepted a stop, also when nobody rolls
/// it back: no task run, no step row and no open step. Without the stop the same statement
/// writes the three.
#[tokio::test]
async fn the_begin_statement_writes_nothing_for_a_run_that_accepted_a_stop() {
    let fx = DurableFixture::new().await;
    let step = first_step(&fx).await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert_eq!(begun.workflow_run_id, step.run);
    let client = fx.db.client();
    let accepted = client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_inbox ( \
                 workflow_run_id, seq, kind, command, ending_task_policy \
             ) VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), 4, 3, 2)",
            &[&step.run],
        )
        .await
        .expect("the run accepts a cancel");
    assert_eq!(accepted, 1);

    assert!(begin_statement_alone(client, step, &begun).await);
    assert_eq!(record_of(client, step.run).await, (0, 0, 0, 0));

    let cleared = client
        .execute(
            "DELETE FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1",
            &[&step.run],
        )
        .await
        .expect("clear the inbox");
    assert_eq!(cleared, 1);
    assert!(!begin_statement_alone(client, step, &begun).await);
    assert_eq!(record_of(client, step.run).await, (1, 1, 0, 1));
}

/// The begin statement of a new step takes the wake-up span as a parameter.
/// It calls no function for it: the function that reads the span of a run
/// sends a statement of its own at each call.
#[test]
fn the_begin_statement_asks_no_function_for_the_wake_up_span() {
    let sql = begin_new_step_sql("task_runs_leaf", "steps_leaf", "run_leaf");
    assert!(
        !sql.contains("perennial_active_wake_up_span_id"),
        "the begin statement: {sql}"
    );
    assert!(
        !sql.contains("perennial_step_span_id"),
        "the begin statement computes the step span inline: {sql}"
    );
}

/// The step span id computed inline by [`begin_new_step_sql`] matches
/// `perennial.perennial_step_span_id(workflow_run_id, step_seq)` bit for bit.
#[tokio::test]
async fn the_inline_step_span_id_matches_perennial_step_span_id() {
    let fx = DurableFixture::new().await;
    let step = first_step(&fx).await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert!(!begin_statement_alone(fx.db.client(), step, &begun).await);
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT s.span_id, perennial.perennial_step_span_id(s.workflow_run_id, s.step_seq) \
             FROM perennial.perennial_workflow_run_steps s \
             WHERE s.workflow_run_id = $1 AND s.step_seq = 1",
            &[&step.run],
        )
        .await
        .expect("read step span id");
    let stored: i64 = row.get(0);
    let expected: i64 = row.get(1);
    assert_eq!(stored, expected);
}
