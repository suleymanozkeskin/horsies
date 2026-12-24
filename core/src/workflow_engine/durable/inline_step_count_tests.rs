//! The exact statements of one inline step call ([`DurableContext::inline_step`]) of a
//! step with no end hook: a first attempt that succeeds, that fails for good and that
//! fails with a retry, and the next attempt of a step that was open before.
//!
//! Each case pins the names of the statements in their order, and their number with
//! `BEGIN` and `COMMIT`. A statement more or less is a change of the cost of each inline
//! step.
//!
//! The tests run in a process of their own: a test of the telemetry installs a span sink
//! in its process, and with a sink each transaction reads the facts of its spans too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use super::step_attempt_tests::long_wake_up;
use super::tests::DurableFixture;
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::db::CorePool;
use crate::test_support::own_process::OwnProcess;
use crate::test_support::LogCapture;
use crate::workflow_engine::port_tests::support::DurableBodyFuture;
use crate::workflow_engine::wake_up::BegunWakeUp;

const OWN_PROCESS: OwnProcess =
    OwnProcess::of_module("workflow_engine::durable::inline_step_count_tests", "ic_");

/// The error code of the bodies that fail. The fixture registers it, so no call
/// registers it.
const DECLARED: &str = "APP_DECLARED_ERR";

/// The transactions of one call: the begin of the attempt and its end. Each sends one
/// `BEGIN` and one `COMMIT`, which the statement log does not name.
const TRANSACTIONS_OF_A_CALL: u64 = 2;

/// The look for an accepted stop of the run, before a call that starts work. It runs
/// outside a transaction.
const STOP_LOOK: &str = "durable_frontier_read_stop_accepted";

/// The reads of the registry facts of the task: its options, and whether the
/// definitions of the version list it. A wake-up reads them once for a task name, at
/// its first call of that task.
const TASK_FACTS: [&str; 2] = ["durable_step_task", "durable_step_definition_listed"];

/// The lock statement of the run: its row lock, then its exclusive lock, then the
/// clock of the database, in one statement. It is the first statement of the begin and
/// of the end.
const LOCK_OF_THE_RUN: &str = "durable_inline_lock_run";

/// The begin of the first attempt of a new step, after the lock of the run. The
/// wake-up read no row of the step, so the begin reads no attempt before this one and
/// no step row.
const WRITES_OF_A_NEW_STEP: [&str; 3] = [
    "durable_inline_insert_task_run_with_feed",
    "durable_inline_insert_step",
    "durable_inline_bump_open_steps",
];

/// The begin of an attempt of a step that an earlier wake-up left open, after the lock
/// of the run: it reads the attempts before this one, and sets the live facts on the
/// row of the step.
const BEGIN_OF_AN_OPEN_STEP: [&str; 2] = [
    "durable_inline_attempts_before",
    "durable_inline_set_retry_live_facts",
];

/// The reads of the end hooks of a step that an earlier wake-up left open: its row has
/// the hooks of the call that made it. A step that the call made with no hook reads
/// none of them.
const HOOK_READS_OF_AN_OPEN_STEP: [&str; 4] = [
    "workflow_reads_hold_leaf",
    "end_hooks_read_run_facts",
    "end_hooks_read_version_hooks",
    "durable_read_step_hook_lists",
];

/// The writes of the end of an attempt that succeeds.
const WRITES_OF_A_SUCCESS: [&str; 4] = [
    "terminalization_call_end_direct_step_task_batch",
    "durable_inline_insert_success_outcome",
    "durable_inline_mark_step_succeeded",
    "durable_inline_dec_open_steps",
];

/// The end of an attempt that fails and ends its step, after its locks: one look-up
/// of the error code, then the writes.
const WRITES_OF_A_FINAL_FAILURE: [&str; 5] = [
    "durable_lookup_error_code_id",
    "terminalization_call_end_direct_step_task_batch",
    "durable_inline_insert_failed_outcome",
    "durable_inline_mark_step_failed",
    "durable_inline_fail_update_run",
];

/// The end of an attempt that fails and leaves a retry, after its locks.
const WRITES_OF_A_FAILURE_WITH_A_RETRY: [&str; 3] = [
    "durable_lookup_error_code_id",
    "terminalization_call_end_direct_step_task_batch",
    "durable_inline_clear_live_after_retry",
];

/// The statements of one call of the body: the number that the pool sent (`BEGIN` and
/// `COMMIT` included), and the names of the statement log in their order.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CallStatements {
    sent: u64,
    names: Vec<String>,
}

/// The place before one call of the body.
#[derive(Debug, Clone, Copy)]
struct BeforeCall {
    sent: u64,
    events: usize,
}

/// The record of the statements of each call of the bodies of one test.
#[derive(Clone)]
struct CallRecord {
    pool: Arc<CorePool>,
    capture: LogCapture,
    calls: Arc<Mutex<Vec<CallStatements>>>,
}

impl CallRecord {
    /// A record with no call, for the pool of `fx` and the statement log that
    /// `capture` keeps.
    fn of(fx: &DurableFixture, capture: &LogCapture) -> Self {
        Self {
            pool: Arc::clone(&fx.pool),
            capture: capture.clone(),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn before_call(&self) -> BeforeCall {
        BeforeCall {
            sent: self.pool.statements_sent(),
            events: self.capture.events().len(),
        }
    }

    /// Adds the statements since `before` as one call.
    fn add_call_since(&self, before: BeforeCall) {
        let names = self
            .capture
            .events()
            .into_iter()
            .skip(before.events)
            .filter(|event| event.target == "horsies.sql")
            .filter_map(|event| event.field("statement").map(str::to_owned))
            .collect();
        let call = CallStatements {
            sent: self.pool.statements_sent() - before.sent,
            names,
        };
        self.calls.lock().expect("the calls").push(call);
    }

    /// The calls so far, in their order.
    fn calls(&self) -> Vec<CallStatements> {
        self.calls.lock().expect("the calls").clone()
    }
}

/// How the body of a counted step ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyEnd {
    Succeeds,
    /// With the code [`DECLARED`].
    Fails,
}

impl BodyEnd {
    fn result(self) -> Result<Vec<u8>, InlineStepBodyError> {
        match self {
            Self::Succeeds => Ok(b"\"done\"".to_vec()),
            Self::Fails => Err(InlineStepBodyError::Declared {
                error_code: DECLARED.to_owned(),
                error_message: None,
                error_data: None,
                retryable: true,
            }),
        }
    }
}

/// The configuration of a step whose task gives the code [`DECLARED`] one retry, 60 s
/// after the failed attempt.
fn with_one_retry() -> InlineStepConfig {
    let stored_options = format!(
        r#"{{"retry_policy":{{"max_retries":1,"intervals_micros":[60000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["{DECLARED}"]}}}}"#
    );
    InlineStepConfig {
        retry: StepRetry::from_stored_options(stored_options.as_bytes()),
        ..InlineStepConfig::default()
    }
}

/// Runs one inline step of the task `work.inline` with `config`, whose body ends as
/// `end`, and adds the statements of the call to `record`.
async fn counted_step(
    ctx: &mut DurableContext,
    record: &CallRecord,
    config: InlineStepConfig,
    end: BodyEnd,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let before = record.before_call();
    let outcome = ctx
        .inline_step(
            "work.inline",
            b"{}".to_vec(),
            config,
            &[],
            move |_input| async move { end.result() },
        )
        .await;
    record.add_call_since(before);
    outcome
}

/// Runs the wake-up `begun` of the parent run with `body`, with the statement log on.
async fn logged_turn<F>(fx: &DurableFixture, begun: &BegunWakeUp, body: F) -> DurableTurnOutcome
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a>,
{
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Info,
        begun,
        &long_wake_up(fx),
        body,
    )
    .await
    .expect("the wake-up runs")
    .outcome
}

/// The names of one call: `parts` one after the other.
fn names_of(parts: &[&[&'static str]]) -> Vec<&'static str> {
    parts.concat()
}

/// Checks that `call` sent the statements `names` in this order, and no statement more
/// than them and the `BEGIN` and `COMMIT` of its two transactions.
fn assert_call(case: &str, call: &CallStatements, names: &[&'static str]) {
    eprintln!("STATEMENTS {case} = {} {:?}", call.sent, call.names);
    assert_eq!(call.names, names, "{case}");
    let logged = u64::try_from(names.len()).expect("the names of a call fit u64");
    assert_eq!(call.sent, logged + 2 * TRANSACTIONS_OF_A_CALL, "{case}");
}

#[test]
fn the_counts_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

/// Two steps of one task in one wake-up, each a first attempt that succeeds. The first
/// call reads the facts of the task, the second one does not.
#[tokio::test]
async fn a_first_attempt_that_succeeds_sends_its_exact_statements() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let record = CallRecord::of(&fx, &capture);
    let in_body = record.clone();

    let outcome = logged_turn(&fx, &begun, move |ctx| {
        Box::pin(async move {
            for _call in 0..2 {
                let config = InlineStepConfig::default();
                let step = counted_step(ctx, &in_body, config, BodyEnd::Succeeds).await?;
                assert!(matches!(step, DurableStepOutcome::Succeeded(_)), "{step:?}");
            }
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    assert!(
        matches!(outcome, DurableTurnOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let calls = record.calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_call(
        "the first call of a task in a wake-up",
        &calls[0],
        &names_of(&[
            &[STOP_LOOK],
            &TASK_FACTS,
            &[LOCK_OF_THE_RUN],
            &WRITES_OF_A_NEW_STEP,
            &[LOCK_OF_THE_RUN],
            &WRITES_OF_A_SUCCESS,
        ]),
    );
    assert_call(
        "a first attempt that succeeds",
        &calls[1],
        &names_of(&[
            &[STOP_LOOK, LOCK_OF_THE_RUN],
            &WRITES_OF_A_NEW_STEP,
            &[LOCK_OF_THE_RUN],
            &WRITES_OF_A_SUCCESS,
        ]),
    );
}

/// A step that succeeds, then a step whose first attempt fails with no retry.
#[tokio::test]
async fn a_first_attempt_that_fails_for_good_sends_its_exact_statements() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let record = CallRecord::of(&fx, &capture);
    let in_body = record.clone();

    let outcome = logged_turn(&fx, &begun, move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig::default();
            let _warm = counted_step(ctx, &in_body, config, BodyEnd::Succeeds).await?;
            let config = InlineStepConfig::default();
            let step = counted_step(ctx, &in_body, config, BodyEnd::Fails).await?;
            assert!(
                matches!(step, DurableStepOutcome::Failed { .. }),
                "{step:?}"
            );
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    assert!(
        matches!(outcome, DurableTurnOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let calls = record.calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_call(
        "a first attempt that fails for good",
        &calls[1],
        &names_of(&[
            &[STOP_LOOK, LOCK_OF_THE_RUN],
            &WRITES_OF_A_NEW_STEP,
            &[LOCK_OF_THE_RUN],
            &WRITES_OF_A_FINAL_FAILURE,
        ]),
    );
}

/// The body of the two wake-ups of the retry test: a step that succeeds, then a step
/// with one retry whose attempt ends as `end`.
async fn step_then_retried_step(
    ctx: &mut DurableContext,
    record: &CallRecord,
    end: BodyEnd,
) -> Result<DurableBodyResult, DurableBodyError> {
    let config = InlineStepConfig::default();
    let _first = counted_step(ctx, record, config, BodyEnd::Succeeds).await?;
    let _retried = counted_step(ctx, record, with_one_retry(), end).await?;
    Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
}

/// The first wake-up runs a step that succeeds, then the first attempt of a step, which
/// fails with a retry. The second wake-up, after the retry is due, replays the first
/// step with no statement and runs the second attempt, which succeeds: its call is the
/// first one of the task in that wake-up, so it reads the facts of the task.
#[tokio::test]
async fn a_failure_with_a_retry_and_the_next_attempt_send_their_exact_statements() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let record = CallRecord::of(&fx, &capture);

    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let in_body = record.clone();
    let first = logged_turn(&fx, &begun, move |ctx| {
        Box::pin(async move { step_then_retried_step(ctx, &in_body, BodyEnd::Fails).await })
    })
    .await;
    assert!(
        matches!(first, DurableTurnOutcome::Suspend { .. }),
        "{first:?}"
    );
    let _clock = fx
        .db
        .client()
        .query_one(
            "SELECT horsies.horsies_test_clock_advance(interval '61 seconds')",
            &[],
        )
        .await
        .expect("the retry is due");
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let in_body = record.clone();
    let second = logged_turn(&fx, &begun, move |ctx| {
        Box::pin(async move { step_then_retried_step(ctx, &in_body, BodyEnd::Succeeds).await })
    })
    .await;
    assert!(
        matches!(second, DurableTurnOutcome::Completed { .. }),
        "{second:?}"
    );

    let calls = record.calls();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert_call(
        "a first attempt that fails with a retry",
        &calls[1],
        &names_of(&[
            &[STOP_LOOK, LOCK_OF_THE_RUN],
            &WRITES_OF_A_NEW_STEP,
            &[LOCK_OF_THE_RUN],
            &WRITES_OF_A_FAILURE_WITH_A_RETRY,
        ]),
    );
    assert_eq!(
        calls[2],
        CallStatements {
            sent: 0,
            names: Vec::new(),
        },
        "the replay of an ended step"
    );
    assert_call(
        "the next attempt, which succeeds",
        &calls[3],
        &names_of(&[
            &[STOP_LOOK],
            &TASK_FACTS,
            &[LOCK_OF_THE_RUN],
            &BEGIN_OF_AN_OPEN_STEP,
            &[LOCK_OF_THE_RUN],
            &HOOK_READS_OF_AN_OPEN_STEP,
            &WRITES_OF_A_SUCCESS,
        ]),
    );
}
