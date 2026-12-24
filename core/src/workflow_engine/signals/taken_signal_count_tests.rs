//! The exact number of statements of a wait that takes a signal from the buffer.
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

use super::tests::{approval, fixture, request, turn, until_hour};
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::test_support::own_process::OwnProcess;
use crate::workflow_engine::durable::waits::WaitFirstAnswer;
use crate::workflow_engine::durable::DurableBodyResult;

const OWN_PROCESS: OwnProcess =
    OwnProcess::of_module("workflow_engine::signals::taken_signal_count_tests", "ts_");

/// The statements of the one transaction of such a wait, `BEGIN` and `COMMIT` included. The
/// write that takes the signal gives its values, so nothing is read after the commit.
/// Measured: a change of it is a change of the cost.
const STATEMENTS_OF_THE_WAIT: u64 = 20;

#[test]
fn the_counts_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

#[tokio::test]
async fn a_wait_that_takes_a_signal_from_the_buffer_reads_nothing_after_its_transaction() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    for payload in [b"1", b"2"] {
        let call = request(&h, run, "dur.sig", "approval", payload);
        let prepared = prepare_signal(call, SignalSender::Caller).expect("valid");
        send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
            .await
            .expect("sent");
    }
    let taken = Arc::new(Mutex::new(Vec::new()));
    let (seen, pool) = (Arc::clone(&taken), Arc::clone(&h.pool));
    let _report = turn(&h, move |ctx| {
        Box::pin(async move {
            for _signal in 0..2 {
                let before = pool.statements_sent();
                let answer = ctx.wait_first(&[approval()], until_hour()).await?;
                let WaitFirstAnswer::SignalReceived { signal, .. } = answer else {
                    panic!("the signal was in the buffer")
                };
                let sent = pool.statements_sent() - before;
                seen.lock()
                    .expect("the counts")
                    .push((signal.payload, sent));
            }
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    let taken = taken.lock().expect("the counts").clone();
    eprintln!("STATEMENTS of two waits, each on a signal in the buffer: {taken:?}");
    let payloads: Vec<&[u8]> = taken
        .iter()
        .map(|(payload, _)| payload.as_slice())
        .collect();
    assert_eq!(
        payloads,
        [b"1", b"2"],
        "each wait has the values of its signal"
    );
    assert_eq!(taken[1].1, STATEMENTS_OF_THE_WAIT);
}
