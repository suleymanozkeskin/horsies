//! Wake-ups that stop between two of their transactions: a wake-up whose
//! process dies there, and a wake-up that other work overtakes there. The step
//! gate of the core (`perennial_core_db::db::step_gate`) holds the statement that comes
//! next, so the order is fixed and no sleep decides it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;

use tokio::sync::mpsc;
use tokio_postgres::Client;

use crate::broker::core_rows::StatementLog;
use crate::durable::wake_up::{
    record_wake_up_crash_or_quarantine, WakeUpCrashRecordRequest, WakeUpFailureKind,
};
use crate::workflow_engine::port_tests::support::GraphTestHarness;
use crate::workflow_engine::unbegun_wake_up::{BegunWakeUp, StepsRecorded, WakeUpReleaseOutcome};
use perennial_core_db::db::step_gate::{with_step_gate, SessionIndex, StepArrival, StepGate};
use perennial_core_db::db::COMMIT_STATEMENT_NAME;
use perennial_core_model::catalog::SeatEndCode;

/// The one gated session of a test: the wake-up.
const WAKE_UP: SessionIndex = SessionIndex(0);

/// A crash limit that no wake-up of these tests reaches.
const CRASH_LIMIT: i16 = 3;

/// Lets the gated wake-up run up to its commit number `commits`. Gives its next
/// statement, which waits at the gate.
async fn statement_after_commit(
    arrived: &mut mpsc::Receiver<StepArrival>,
    commits: usize,
) -> StepArrival {
    let mut committed = 0;
    loop {
        let arrival = arrived.recv().await.unwrap_or_else(|| {
            panic!(
                "the wake-up ended after {committed} commits, before a statement after {commits}"
            )
        });
        if committed == commits {
            return arrival;
        }
        if arrival.statement == COMMIT_STATEMENT_NAME {
            committed += 1;
        }
        release(arrival);
    }
}

fn release(arrival: StepArrival) {
    arrival
        .release
        .send(())
        .expect("the wake-up waits at its gate");
}

/// Runs `wake_up` and drops it before its first statement after its commit
/// number `commits`: its process died there.
pub(super) async fn dies_after_commit<T>(commits: usize, wake_up: impl Future<Output = T>) {
    let (arrivals, mut arrived) = mpsc::channel(1);
    let gated = with_step_gate(StepGate::new(WAKE_UP, arrivals), wake_up);
    tokio::select! {
        _ended = gated => panic!("the wake-up ended and sent no statement after commit {commits}"),
        _next = statement_after_commit(&mut arrived, commits) => {}
    }
}

/// Runs `wake_up`, and `meanwhile` before its first statement after its commit
/// number `commits`. Gives the answer of the wake-up.
pub(super) async fn overtaken_after_commit<T>(
    commits: usize,
    wake_up: impl Future<Output = T>,
    meanwhile: impl Future<Output = ()>,
) -> T {
    let (arrivals, mut arrived) = mpsc::channel(1);
    let gated = with_step_gate(StepGate::new(WAKE_UP, arrivals), wake_up);
    let (answer, ()) = tokio::join!(gated, async {
        let next = statement_after_commit(&mut arrived, commits).await;
        meanwhile.await;
        release(next);
        while let Some(arrival) = arrived.recv().await {
            release(arrival);
        }
    });
    answer
}

/// Runs `wake_up`, and `meanwhile` before its first statement after its commit
/// number `commits`. Drops the wake-up before its first statement after the commit
/// that comes next: its process died there.
pub(super) async fn dies_after_the_commit_after_an_overtaken_one<T>(
    commits: usize,
    wake_up: impl Future<Output = T>,
    meanwhile: impl Future<Output = ()>,
) {
    let (arrivals, mut arrived) = mpsc::channel(1);
    let gated = with_step_gate(StepGate::new(WAKE_UP, arrivals), wake_up);
    let overtakes = async {
        let next = statement_after_commit(&mut arrived, commits).await;
        meanwhile.await;
        release(next);
        let _next = statement_after_commit(&mut arrived, 1).await;
    };
    tokio::select! {
        _ended = gated => panic!("the wake-up ended and sent no statement after the next commit"),
        () = overtakes => {}
    }
}

/// Runs `wake_up`, and `meanwhile` before its first statement `statement`. Gives
/// the answer of the wake-up.
pub(super) async fn overtaken_before<T>(
    statement: &'static str,
    wake_up: impl Future<Output = T>,
    meanwhile: impl Future<Output = ()>,
) -> T {
    let (arrivals, mut arrived) = mpsc::channel(1);
    let gated = with_step_gate(StepGate::new(WAKE_UP, arrivals), wake_up);
    let (answer, ()) = tokio::join!(gated, async {
        let next = loop {
            let arrival = arrived
                .recv()
                .await
                .unwrap_or_else(|| panic!("the wake-up ended and sent no statement {statement}"));
            if arrival.statement == statement {
                break arrival;
            }
            release(arrival);
        };
        meanwhile.await;
        release(next);
        while let Some(arrival) = arrived.recv().await {
            release(arrival);
        }
    });
    answer
}

/// Runs `wake_up` to its end. Gives its answer and the number of its commits.
pub(super) async fn with_commits_counted<T>(wake_up: impl Future<Output = T>) -> (T, usize) {
    let (arrivals, mut arrived) = mpsc::channel(1);
    let gated = with_step_gate(StepGate::new(WAKE_UP, arrivals), wake_up);
    tokio::join!(gated, async {
        let mut commits = 0;
        while let Some(arrival) = arrived.recv().await {
            if arrival.statement == COMMIT_STATEMENT_NAME {
                commits += 1;
            }
            release(arrival);
        }
        commits
    })
}

/// Runs `wake_up` to its end. Gives its answer and the most advisory locks that one of
/// its transactions held at its commit, as `observer` saw them.
pub(super) async fn with_locks_counted<T>(
    observer: &Client,
    wake_up: impl Future<Output = T>,
) -> (T, i64) {
    let (arrivals, mut arrived) = mpsc::channel(1);
    let gated = with_step_gate(StepGate::new(WAKE_UP, arrivals), wake_up);
    tokio::join!(gated, async {
        let mut most: i64 = 0;
        while let Some(arrival) = arrived.recv().await {
            if arrival.statement == COMMIT_STATEMENT_NAME {
                most = most.max(advisory_locks_of(observer, arrival.backend_pid).await);
            }
            release(arrival);
        }
        most
    })
}

/// The advisory locks that the session of `backend_pid` holds.
async fn advisory_locks_of(observer: &Client, backend_pid: i32) -> i64 {
    observer
        .query_one(
            "SELECT count(*) FROM pg_locks WHERE pid = $1 AND locktype = 'advisory'",
            &[&backend_pid],
        )
        .await
        .expect("read the locks of the wake-up")
        .get(0)
}

/// Gives the claim of the lost wake-up `begun` back, as the recovery of a lost
/// worker does: the next wake-up of the run is due now.
pub(super) async fn recover_lost_wake_up(h: &GraphTestHarness, begun: &BegunWakeUp) {
    let request = WakeUpCrashRecordRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        crash_limit: CRASH_LIMIT,
        failure: WakeUpFailureKind::UnblamedSeatEnd {
            ended_how: SeatEndCode::WorkerLost,
            exit: None,
            steps_recorded: StepsRecorded::Known(0),
            next_due_at: None,
            next_route_id: None,
        },
    };
    let released = record_wake_up_crash_or_quarantine(&h.pool, StatementLog::Off, &request)
        .await
        .expect("give the claim of the lost wake-up back");
    assert_eq!(released, WakeUpReleaseOutcome::Released);
}
