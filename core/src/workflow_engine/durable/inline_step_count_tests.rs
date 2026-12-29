//! The exact statements of one inline step call ([`DurableContext::inline_step`]) of a
//! step with no end hook: a first attempt that succeeds, that fails for good and that
//! fails with a retry, and the next attempt of a step that was open before.
//!
//! Each case pins the names of the statements in their order, and their number with
//! `BEGIN` and `COMMIT`. A statement more or less is a change of the cost of each inline
//! step.
//!
//! A connection holds the statements that name a leaf prepared. Two cases pin that each
//! of them is prepared once for a connection and a leaf, and one case reads the plans
//! that the connections keep.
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

use uuid::Uuid;

use super::step_attempt_tests::long_wake_up;
use super::tests::DurableFixture;
use super::*;
use crate::broker::claims::{read_replaced_wake_ups, ReplacedWakeUpKey};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::{
    session_core_pool_for_test_url, transaction_mode_core_pool_for_test_url,
};
use crate::db::{CheckoutClass, CorePool};
use crate::test_support::own_process::OwnProcess;
use crate::test_support::queue_plans::{
    assert_no_whole_read_of_a_leaf_of_the_run, logged_texts_of,
};
use crate::test_support::LogCapture;
use crate::workflow_engine::port_tests::support::DurableBodyFuture;
use crate::workflow_engine::wake_up::BegunWakeUp;

const OWN_PROCESS: OwnProcess =
    OwnProcess::of_module("workflow_engine::durable::inline_step_count_tests", "is_");

/// The error code of the bodies that fail. The fixture registers it, so no call
/// registers it.
const DECLARED: &str = "APP_DECLARED_ERR";

/// The transactions of a call whose end stays in a transaction (a failure, or an
/// open-step retry). On a warm direct connection, begin pipelines `BEGIN` with
/// `durable_inline_lock_run`, leaving 3 unlogged transaction brackets (`COMMIT` of
/// begin, `BEGIN` and `COMMIT` of end).
const WARM_TX_END_BRACKETS: u64 = 3;

/// The unlogged transaction brackets of a cold new-step succeeding call (its begin
/// transaction sends `BEGIN` and `COMMIT` sequentially; its end runs in autocommit).
const COLD_AUTOCOMMIT_END_BRACKETS: u64 = 2;

/// The unlogged transaction brackets of a warm direct new-step succeeding call
/// (`BEGIN` pipelines with `durable_inline_lock_run`, leaving only begin's `COMMIT`;
/// its end runs in autocommit).
const WARM_DIRECT_AUTOCOMMIT_END_BRACKETS: u64 = 1;

/// The reads of the registry facts of the task: its options, and whether the
/// definitions of the version list it. A wake-up reads them once for a task name, at
/// its first call of that task.
const TASK_FACTS: [&str; 2] = ["durable_step_task", "durable_step_definition_listed"];

/// The lock statement of the run: its row lock, then its exclusive lock, then the
/// clock of the database, in one statement. It is the first statement of the begin and
/// of the end.
const LOCK_OF_THE_RUN: &str = "durable_inline_lock_run";

/// The begin of the first attempt of a new step, after the lock of the run: one
/// statement writes the task run with its feed event, the step row and the count of the
/// open steps. The wake-up read no row of the step, so the begin reads no attempt before
/// this one and no step row. It looks for an accepted stop of the run too, so no case
/// here has a statement for that look.
const BEGIN_OF_A_NEW_STEP: &str = "durable_inline_begin_new_step";

/// The begin of an attempt of a step that an earlier wake-up left open, after the lock
/// of the run: it reads the attempts before this one with the look for an accepted stop,
/// and sets the live facts on the row of the step.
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

/// The end of an attempt that succeeds, after its locks: one statement ends the task run
/// and writes the outcome, the step row and the counters of the run.
const END_OF_A_SUCCESS: &str = "durable_inline_end_success";

/// The end of an attempt that fails, after its locks: one look-up of the error code,
/// then one statement for all writes. It is the same for a failure that ends the step
/// and for a failure with a retry: the database decides between them.
const END_OF_A_FAILURE: [&str; 2] = ["durable_lookup_error_code_id", "durable_inline_end_failure"];

/// The statements of a first attempt that succeeds that name a leaf of the run: a
/// connection holds each of them prepared.
const HELD_OF_A_SUCCESS: [&str; 3] = [LOCK_OF_THE_RUN, BEGIN_OF_A_NEW_STEP, END_OF_A_SUCCESS];

/// The held statements of the failures of an attempt and of the next attempt of an
/// open step, beside [`HELD_OF_A_SUCCESS`].
const HELD_OF_FAILURES_AND_RETRIES: [&str; 5] = [
    "durable_inline_end_failure",
    "durable_inline_attempts_before",
    "durable_inline_set_retry_live_facts",
    "end_hooks_read_run_facts",
    "durable_read_step_hook_lists",
];

/// The held statements of a wake-up around its calls: the read of the wake-up that a
/// claim replaces, the write of the step limit of a segment, and the read of the steps
/// of the segment.
const HELD_OF_A_WAKE_UP: [&str; 3] = [
    "claims_read_replaced_wake_ups_leaf",
    "durable_phase1_store_segment_step_limit",
    "durable_load_active_segment_steps",
];

/// The statements of one call of the body: the number that the pool sent (`BEGIN` and
/// `COMMIT` included), the number of leaf statements that it prepared, and the names of
/// the statement log in their order. The number of the sent statements does not count a
/// prepare.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CallStatements {
    sent: u64,
    prepared: u64,
    names: Vec<String>,
}

impl CallStatements {
    /// A call that sent nothing: the replay of an ended step.
    const NONE: Self = Self {
        sent: 0,
        prepared: 0,
        names: Vec::new(),
    };
}

/// The place before one call of the body.
#[derive(Debug, Clone, Copy)]
struct BeforeCall {
    sent: u64,
    prepared: u64,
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
    /// A record with no call, for the wake-ups on `pool` and the statement log that
    /// `capture` keeps.
    fn of(pool: &Arc<CorePool>, capture: &LogCapture) -> Self {
        Self {
            pool: Arc::clone(pool),
            capture: capture.clone(),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn before_call(&self) -> BeforeCall {
        BeforeCall {
            sent: self.pool.statements_sent(),
            prepared: self.pool.leaf_statements_prepared(),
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
            .filter(|event| event.target == "perennial.sql")
            .filter_map(|event| event.field("statement").map(str::to_owned))
            .collect();
        let call = CallStatements {
            sent: self.pool.statements_sent() - before.sent,
            prepared: self.pool.leaf_statements_prepared() - before.prepared,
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

/// Runs the wake-up `begun` of the parent run with `body` on the pool of `fx`, with the
/// statement log on.
async fn logged_turn<F>(fx: &DurableFixture, begun: &BegunWakeUp, body: F) -> DurableTurnOutcome
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    logged_turn_on(&fx.pool, fx, begun, body).await
}

/// As [`logged_turn`], on `pool`.
async fn logged_turn_on<F>(
    pool: &Arc<CorePool>,
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    body: F,
) -> DurableTurnOutcome
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    run_durable_wake_up(
        Arc::clone(pool),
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
/// than them plus `unlogged_brackets` (`BEGIN` / `COMMIT` round trips not named in the
/// statement log).
fn assert_call(case: &str, call: &CallStatements, names: &[&'static str], unlogged_brackets: u64) {
    eprintln!(
        "STATEMENTS {case} = {}, {} prepared, {:?}",
        call.sent, call.prepared, call.names
    );
    assert_eq!(call.names, names, "{case}");
    let logged = u64::try_from(names.len()).expect("the names of a call fit u64");
    assert_eq!(call.sent, logged + unlogged_brackets, "{case}");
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
    let record = CallRecord::of(&fx.pool, &capture);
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
            &TASK_FACTS,
            &[LOCK_OF_THE_RUN, BEGIN_OF_A_NEW_STEP],
            &[END_OF_A_SUCCESS],
        ]),
        COLD_AUTOCOMMIT_END_BRACKETS,
    );
    assert_call(
        "a first attempt that succeeds",
        &calls[1],
        &names_of(&[&[LOCK_OF_THE_RUN, BEGIN_OF_A_NEW_STEP], &[END_OF_A_SUCCESS]]),
        WARM_DIRECT_AUTOCOMMIT_END_BRACKETS,
    );
}

/// Through a transaction pooler a first attempt that succeeds sends the same statements,
/// each in a round trip of its own, and it prepares none.
#[tokio::test]
async fn a_first_attempt_through_a_transaction_pooler_sends_the_same_statements() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pooled = Arc::new(transaction_mode_core_pool_for_test_url(fx.db.url(), 4));
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let record = CallRecord::of(&pooled, &capture);
    let in_body = record.clone();

    let outcome = logged_turn_on(&pooled, &fx, &begun, move |ctx| {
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
    assert_eq!(calls[1].prepared, 0, "{:?}", calls[1]);
    assert_call(
        "a first attempt that succeeds, through a transaction pooler",
        &calls[1],
        &names_of(&[&[LOCK_OF_THE_RUN, BEGIN_OF_A_NEW_STEP], &[END_OF_A_SUCCESS]]),
        COLD_AUTOCOMMIT_END_BRACKETS,
    );
    pooled.close();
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
    let record = CallRecord::of(&fx.pool, &capture);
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
            &[LOCK_OF_THE_RUN, BEGIN_OF_A_NEW_STEP],
            &[LOCK_OF_THE_RUN],
            &END_OF_A_FAILURE,
        ]),
        WARM_TX_END_BRACKETS,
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

async fn run_retried_turn(
    fx: &DurableFixture,
    record: &CallRecord,
    end: BodyEnd,
) -> DurableTurnOutcome {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let in_body = record.clone();
    logged_turn(fx, &begun, move |ctx| {
        Box::pin(async move { step_then_retried_step(ctx, &in_body, end).await })
    })
    .await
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
    let record = CallRecord::of(&fx.pool, &capture);

    let first = run_retried_turn(&fx, &record, BodyEnd::Fails).await;
    assert!(
        matches!(first, DurableTurnOutcome::Suspend { .. }),
        "{first:?}"
    );
    let _clock = fx
        .db
        .client()
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
            &[],
        )
        .await
        .expect("the retry is due");
    let second = run_retried_turn(&fx, &record, BodyEnd::Succeeds).await;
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
            &[LOCK_OF_THE_RUN, BEGIN_OF_A_NEW_STEP],
            &[LOCK_OF_THE_RUN],
            &END_OF_A_FAILURE,
        ]),
        WARM_TX_END_BRACKETS,
    );
    assert_eq!(
        calls[2],
        CallStatements::NONE,
        "the replay of an ended step"
    );
    assert_call(
        "the next attempt, which succeeds",
        &calls[3],
        &names_of(&[
            &TASK_FACTS,
            &[LOCK_OF_THE_RUN],
            &BEGIN_OF_AN_OPEN_STEP,
            &[LOCK_OF_THE_RUN],
            &HOOK_READS_OF_AN_OPEN_STEP,
            &[END_OF_A_SUCCESS],
        ]),
        WARM_TX_END_BRACKETS,
    );
}

/// One wake-up runs more steps than its pool has connections. The steps prepare each
/// held statement at least once, and at most once for each connection: not once for
/// each step.
#[tokio::test]
async fn the_statements_of_many_steps_are_prepared_once_for_a_connection() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let record = CallRecord::of(&fx.pool, &capture);
    let in_body = record.clone();
    let connections = fx.pool.status().max_size;
    let steps = connections + 1;

    let outcome = logged_turn(&fx, &begun, move |ctx| {
        Box::pin(async move {
            for _step in 0..steps {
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
    assert_eq!(record.calls().len(), steps);
    let most = u64::try_from(connections).expect("the size of the pool fits u64");
    for statement in HELD_OF_A_SUCCESS {
        let prepared = fx.pool.leaf_statements_prepared_of(statement);
        assert!(
            (1..=most).contains(&prepared),
            "{statement}: {prepared} prepares for {steps} steps on at most {connections} \
             connections"
        );
    }
}

/// The body of the wake-ups that send every held statement: a step that succeeds, two
/// steps that fail for good, and two steps with one retry whose attempts end as
/// `retried`. A step whose attempt leaves a retry ends the wake-up.
async fn steps_with_every_end(
    ctx: &mut DurableContext,
    record: &CallRecord,
    retried: [BodyEnd; 2],
) -> Result<DurableBodyResult, DurableBodyError> {
    for end in [BodyEnd::Succeeds, BodyEnd::Fails, BodyEnd::Fails] {
        let _ended = counted_step(ctx, record, InlineStepConfig::default(), end).await?;
    }
    for end in retried {
        let _ended = counted_step(ctx, record, with_one_retry(), end).await?;
    }
    Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
}

/// Runs a new parent run on `pool` to its end, in three wake-ups that send every held
/// statement. Each kind of attempt runs at least twice: the first wake-up ends at the
/// retry of the fourth step, the second one at the retry of the fifth step, and the
/// third one completes the run. Before each wake-up, `pool` reads the wake-up that the
/// claim replaced, as a worker does.
///
/// Gives the run and the calls of the three bodies: 4, 5 and 5.
async fn run_with_every_held_statement(
    fx: &DurableFixture,
    pool: &Arc<CorePool>,
    capture: &LogCapture,
) -> (Uuid, Vec<CallStatements>) {
    let run = fx.start_parent(b"{}").await;
    let record = CallRecord::of(pool, capture);
    let mut outcomes = Vec::new();
    for retried in [
        [BodyEnd::Fails, BodyEnd::Fails],
        [BodyEnd::Succeeds, BodyEnd::Fails],
        [BodyEnd::Succeeds, BodyEnd::Succeeds],
    ] {
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let key = ReplacedWakeUpKey {
            workflow_run_id: run,
            retention_class_id: fx.wf_rc_id,
        };
        let replaced = read_replaced_wake_ups(pool, StatementLog::Info, &[key])
            .await
            .expect("the read of the replaced wake-up");
        assert!(replaced.found.contains_key(&run), "{replaced:?}");
        let in_body = record.clone();
        let outcome = logged_turn_on(pool, fx, &begun, move |ctx| {
            Box::pin(async move { steps_with_every_end(ctx, &in_body, retried).await })
        })
        .await;
        outcomes.push(outcome);
        let _clock = fx
            .db
            .client()
            .query_one(
                "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
                &[],
            )
            .await
            .expect("the retry is due");
    }
    assert!(
        matches!(
            outcomes.as_slice(),
            [
                DurableTurnOutcome::Suspend { .. },
                DurableTurnOutcome::Suspend { .. },
                DurableTurnOutcome::Completed { .. },
            ]
        ),
        "{outcomes:?}"
    );
    let calls = record.calls();
    assert_eq!(calls.len(), 14, "{calls:?}");
    (run, calls)
}

/// Asserts that every logged run of the statements `names` was a run of the statement that
/// the one connection of `pool` holds prepared. The server counts one plan for each run of
/// a prepared statement, and none for an unnamed one.
async fn assert_each_run_used_the_held_statement(
    pool: &CorePool,
    capture: &LogCapture,
    names: &[&str],
) {
    let mut connection = pool
        .checkout(CheckoutClass::Batch)
        .await
        .expect("the one connection is free");
    for (name, sql) in logged_texts_of(capture, names) {
        let runs = capture
            .events()
            .iter()
            .filter(|event| event.target == "perennial.sql" && event.message == sql)
            .count();
        let answer = connection
            .query_unnamed(
                "test_runs_of_a_held_statement",
                crate::db::CommitOfRun::ShowsNothing,
                "SELECT coalesce(sum(generic_plans + custom_plans), 0)::int8 \
                 FROM pg_prepared_statements WHERE statement = $1",
                &[ParameterType::Text],
                &[&sql.as_str()],
                pool.caller_work_deadline(),
            )
            .await
            .expect("read the prepared statements of the session");
        let held_runs: i64 = answer.rows.first().expect("one row").get(0);
        assert_eq!(
            usize::try_from(held_runs).expect("a count"),
            runs,
            "{name}: the runs of the held statement, and all runs"
        );
    }
}

/// On a pool with one connection, the first use of a held statement prepares it and
/// each later use prepares nothing: a second step that ends as an earlier one prepares
/// no statement, in the same wake-up and in a later one. Every use runs the held one.
#[tokio::test]
async fn one_connection_prepares_each_held_statement_of_inline_steps_once() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let one_connection = Arc::new(session_core_pool_for_test_url(fx.db.url(), 1));
    let capture = LogCapture::new();
    let _installed = capture.set_default();

    let (_run, calls) = run_with_every_held_statement(&fx, &one_connection, &capture).await;

    let held = u64::try_from(HELD_OF_A_SUCCESS.len()).expect("a small count");
    assert_eq!(calls[0].prepared, held, "the first step: {:?}", calls[0]);
    for (case, call) in [
        ("a second step that fails for good", &calls[2]),
        ("a second step that fails with a retry", &calls[8]),
        ("a second next attempt", &calls[13]),
    ] {
        assert!(call.sent > 0, "{case} runs: {call:?}");
        assert_eq!(call.prepared, 0, "{case}: {call:?}");
    }
    let every_held = names_of(&[
        &HELD_OF_A_SUCCESS,
        &HELD_OF_FAILURES_AND_RETRIES,
        &HELD_OF_A_WAKE_UP,
    ]);
    for statement in &every_held {
        assert_eq!(
            one_connection.leaf_statements_prepared_of(statement),
            1,
            "{statement}"
        );
    }
    assert_each_run_used_the_held_statement(&one_connection, &capture, &every_held).await;
    one_connection.close();
}

/// A connection keeps the plan that the server made at the first use of a held
/// statement: perhaps for leaves with no row. The plan for any values of each held
/// statement reads no leaf of the run as a whole.
#[tokio::test]
async fn the_kept_plans_of_the_statements_of_inline_steps_read_no_leaf_as_a_whole() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();

    let (run, _calls) = run_with_every_held_statement(&fx, &fx.pool, &capture).await;

    let held = names_of(&[
        &HELD_OF_A_SUCCESS,
        &HELD_OF_FAILURES_AND_RETRIES,
        &HELD_OF_A_WAKE_UP,
    ]);
    let texts = logged_texts_of(&capture, &held);
    let client = fx.db.connect().await;
    assert_no_whole_read_of_a_leaf_of_the_run(&client, run, &texts).await;
}
