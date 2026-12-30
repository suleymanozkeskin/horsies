//! The run lease in the slots: the run frame of each slot kind carries
//! the lease of its registry, computed at the send, and a child that ends
//! with the run-lease exit code while it holds a run gives the crash end
//! that names the lease.

use std::sync::Arc;
use std::time::Duration;

use super::scripted::{
    act_on_runs, answer_of, boot, isolated_config, isolated_init, read_frame, reported,
    result_frame, send, shared_async_init, shared_config, shared_result, shell,
    start_isolated_with_live, start_shared_with_live, submit_isolated, submit_shared, task,
    SPAWNER_STOP_WAIT,
};
use super::*;
use crate::worker::cancel_router::LiveDispatches;
use crate::worker::executor::protocol::{
    ChildFrame, ProcessId, MEMORY_LIMIT_EXIT_CODE, RUN_LEASE_ENDED_EXIT_CODE,
};
use crate::worker::executor::supervisor::{
    ChildExit, ChildLost, EndWithoutTask, LossCause, PartialFrame, ReapedExit, Spawner,
    RUN_LEASE_ENDED_TEXT,
};
use perennial_core_telemetry::telemetry::labels::ReplaceReason;

/// The fail-closed window of the registries that enforce the lease.
const WINDOW: Duration = Duration::from_secs(25);
/// The exit code of a scripted child whose run frame did not carry the
/// lease that the test expects.
const WRONG_LEASE_EXIT_CODE: i32 = 3;

/// A shell step: send `frames` when the run frame read last (`$meta`)
/// carries a lease of `kind`, else exit with [`WRONG_LEASE_EXIT_CODE`].
fn answer_if_lease(kind: &str, frames: &[ChildFrame]) -> String {
    format!(
        r#"case $meta in *'"run_lease":{{"kind":"{kind}"'*) {};; *) exit {WRONG_LEASE_EXIT_CODE};; esac"#,
        send(frames),
    )
}

async fn stop_isolated(pool: IsolatedPool, spawner: Spawner) {
    let _report = pool.stop(Duration::from_secs(5)).await;
    let _report = spawner.stop(SPAWNER_STOP_WAIT);
}

/// With the lease enforced, the isolated run frame carries `until`; with
/// the registry of no watchdog, `not_enforced`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_isolated_run_frame_carries_the_lease_of_its_registry() {
    for (enforced, kind) in [(true, "until"), (false, "not_enforced")] {
        let job = task(1, ExecutionMode::Isolated);
        let script = format!(
            "{}{}",
            boot(&isolated_init()),
            act_on_runs(
                &[(&job, answer_if_lease(kind, &[result_frame(&job, 1)]))],
                1
            ),
        );
        let live = LiveDispatches::default();
        if enforced {
            live.enforce_run_leases_from_now(WINDOW);
        }
        let spawner = Spawner::start().unwrap();
        let (pool, _board) =
            start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live);
        let answer = submit_isolated(&pool, &job, IsolatedDeadline::NoDeadline);
        assert_eq!(answer_of(answer).await, reported(1), "lease {kind}");
        stop_isolated(pool, spawner).await;
    }
}

/// With the lease enforced, the shared run frame carries `until`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_shared_run_frame_carries_the_lease_of_its_registry() {
    let job = task(1, ExecutionMode::SharedAsync);
    let run = super::scripted::run_ref(&job, 1);
    let script = format!(
        "{}{}",
        boot(&shared_async_init(1)),
        act_on_runs(
            &[(&job, answer_if_lease("until", &[shared_result(run, 1)]))],
            1
        ),
    );
    let live = LiveDispatches::default();
    live.enforce_run_leases_from_now(WINDOW);
    let spawner = Spawner::start().unwrap();
    let board = Arc::new(PoolBoard::new(super::scripted::layout(0, 1, 0)));
    let pool = start_shared_with_live(
        &spawner,
        &board,
        shared_config(shell(&script), shared_async_init(1)),
        live,
    );
    let answer = submit_shared(
        &pool,
        &job,
        super::scripted::async_work(60_000_000, 1_000_000),
    );
    assert_eq!(answer_of(answer).await, reported(1));
    let _report = pool.stop(Duration::from_secs(5)).await;
    let _report = spawner.stop(SPAWNER_STOP_WAIT);
}

/// A child that ends with the run-lease exit code while it holds the run
/// takes the crash path, and the crash reason names the lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_whose_lease_ended_gives_the_crash_end_that_names_the_lease() {
    let job = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}exit {RUN_LEASE_ENDED_EXIT_CODE}",
        boot(&isolated_init()),
        read_frame(),
    );
    let live = LiveDispatches::default();
    live.enforce_run_leases_from_now(WINDOW);
    let spawner = Spawner::start().unwrap();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live);
    let answer = submit_isolated(&pool, &job, IsolatedDeadline::NoDeadline);
    match answer_of(answer).await {
        AttemptEnd::LostWithChild(share) => {
            let reason = &share.exit().loss;
            assert!(
                reason.as_str().contains(&format!(
                    "child died: exit code {RUN_LEASE_ENDED_EXIT_CODE} ({RUN_LEASE_ENDED_TEXT})"
                )),
                "{reason}",
            );
            assert!(
                matches!(
                    share.exit().trigger,
                    crate::worker::probation::ChildExitTrigger::SeatLeaseExpired { .. }
                ),
                "a child that exits with the lease code is a lease end: {:?}",
                share.exit().trigger
            );
        }
        other => panic!("expected the crash path, got {other:?}"),
    }
    stop_isolated(pool, spawner).await;
}

/// The text of the exit names the lease; the code of another protocol end
/// keeps its plain text.
#[test]
fn the_exit_text_names_the_lease() {
    assert_eq!(
        ReapedExit::ExitedWith(RUN_LEASE_ENDED_EXIT_CODE).to_string(),
        format!("exit code {RUN_LEASE_ENDED_EXIT_CODE} ({RUN_LEASE_ENDED_TEXT})"),
    );
    assert_eq!(
        ReapedExit::ExitedWith(MEMORY_LIMIT_EXIT_CODE).to_string(),
        format!("exit code {MEMORY_LIMIT_EXIT_CODE}"),
    );
}

/// A child lost with the lease code is replaced as a child that died: the
/// replace reasons have no lease value (a new label is a public name).
#[test]
fn a_child_lost_with_the_lease_code_is_replaced_as_a_child_that_died() {
    let exit = ChildExit::Reaped(ReapedExit::ExitedWith(RUN_LEASE_ENDED_EXIT_CODE));
    assert_eq!(EndWithoutTask::of(exit), EndWithoutTask::Other);
    let lost = ChildLost {
        cause: LossCause::ChildDied,
        exit,
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(4242).unwrap(),
    };
    assert_eq!(
        super::replacement::reason_of_loss(&lost),
        ReplaceReason::ChildDied
    );
}
