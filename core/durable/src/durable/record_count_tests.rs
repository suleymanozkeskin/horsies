//! The exact statements of one call that records a value: [`DurableContext::record`],
//! `patch`, `now` and `new_id`, on a pool that keeps its sessions and through a
//! transaction pooler.
//!
//! The clock of the record and the look for an accepted stop of the run are one
//! statement, so no case has a statement for the look.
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

use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::long_wake_up;
use perennial_core_db::db::CorePool;
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::{
    session_core_pool_for_test_url, transaction_mode_core_pool_for_test_url,
};
use perennial_core_store::test_support::LogCapture;

const OWN_PROCESS: OwnProcess = OwnProcess::of_module("durable::record_count_tests", "vr_");

/// The connections of each pool of a test.
const CONNECTIONS: u32 = 4;

/// The read of the clock for the value of `now`, before its record.
const CLOCK_OF_NOW: &str = "engine_read_clock";

/// The statements of the record of a value, in their order: the row lock of the run, its
/// exclusive lock, the clock with the look for an accepted stop, the step, its outcome,
/// the ended rank of the run and the event of the step.
const RECORD_OF_A_VALUE: [&str; 7] = [
    "durable_load_run_fence",
    "durable_frontier_lock_workflow_run_excl",
    "durable_record_read_clock_and_stop",
    "durable_insert_recorded_value_step",
    "durable_insert_recorded_value_outcome",
    "durable_recorded_value_bump_rank",
    "step_events_record_step_changes",
];

/// The `BEGIN` and the `COMMIT` of the record, which the statement log does not name.
const BEGIN_AND_COMMIT: u64 = 2;

/// A call that records a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordCall {
    Record,
    Patch,
    Now,
    NewId,
}

impl RecordCall {
    const ALL: [Self; 4] = [Self::Record, Self::Patch, Self::Now, Self::NewId];

    /// The names of the statements of the call.
    fn statements(self) -> Vec<&'static str> {
        let before: &[&'static str] = match self {
            Self::Now => &[CLOCK_OF_NOW],
            Self::Record | Self::Patch | Self::NewId => &[],
        };
        [before, &RECORD_OF_A_VALUE].concat()
    }

    async fn run(self, ctx: &mut DurableContext) -> Result<(), DurableBodyError> {
        match self {
            Self::Record => ctx.record(|| b"1".to_vec()).await.map(|_recorded| ()),
            Self::Patch => ctx.patch("a-patch").await.map(|_applies| ()),
            Self::Now => ctx.now().await.map(|_now| ()),
            Self::NewId => ctx.new_id().await.map(|_id| ()),
        }
    }
}

/// What one call sent: its round trips, and the names of its statements in their order.
type SentByACall = (RecordCall, u64, Vec<String>);

/// Runs each call of [`RecordCall::ALL`] in one wake-up on `pool`, and gives what each sent.
async fn sent_by_each_call(fx: &DurableFixture, pool: &Arc<CorePool>) -> Vec<SentByACall> {
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let (in_body, counted, log) = (Arc::clone(&sent), Arc::clone(pool), capture.clone());

    let report = run_durable_wake_up(
        Arc::clone(pool),
        StatementLog::Info,
        &begun,
        &long_wake_up(fx),
        move |ctx| {
            Box::pin(async move {
                for call in RecordCall::ALL {
                    let (round_trips, events) = (counted.statements_sent(), log.events().len());
                    call.run(ctx).await?;
                    let round_trips = counted.statements_sent() - round_trips;
                    let names: Vec<String> = log
                        .events()
                        .into_iter()
                        .skip(events)
                        .filter(|event| event.target == "perennial.sql")
                        .filter_map(|event| event.field("statement").map(str::to_owned))
                        .collect();
                    let mut sent = in_body.lock().expect("the calls");
                    sent.push((call, round_trips, names));
                }
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let sent = sent.lock().expect("the calls").clone();
    sent
}

/// Checks that each call sent the statements of its record, each in one round trip, with
/// one `BEGIN` and one `COMMIT`.
fn assert_each_call(case: &str, sent: &[SentByACall]) {
    let calls: Vec<RecordCall> = sent.iter().map(|(call, _count, _names)| *call).collect();
    assert_eq!(calls, RecordCall::ALL, "{case}");
    for (call, round_trips, names) in sent {
        eprintln!("STATEMENTS {case}: {call:?} = {round_trips}, {names:?}");
        assert_eq!(names, &call.statements(), "{case}: {call:?}");
        let logged = u64::try_from(names.len()).expect("the names of a call fit u64");
        assert_eq!(*round_trips, logged + BEGIN_AND_COMMIT, "{case}: {call:?}");
    }
}

#[test]
fn the_counts_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

#[tokio::test]
async fn a_recorded_value_sends_its_exact_statements() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let pool = Arc::new(session_core_pool_for_test_url(fx.db.url(), CONNECTIONS));

    assert_each_call("sessions", &sent_by_each_call(&fx, &pool).await);

    pool.close();
}

#[tokio::test]
async fn a_recorded_value_through_a_transaction_pooler_sends_the_same_statements() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let pool = Arc::new(transaction_mode_core_pool_for_test_url(
        fx.db.url(),
        CONNECTIONS,
    ));

    assert_each_call("a transaction pooler", &sent_by_each_call(&fx, &pool).await);

    pool.close();
}
