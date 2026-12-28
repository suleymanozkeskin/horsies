//! A held call of a caller's transaction on a live v0.9 worker: the commit of the transaction sends the relay notice
//! of the held `signal_or_start`, and the worker applies it at that notice, round after round. A start and a start batch
//! with no key are written in the transaction: their runs execute after a commit, and a rollback leaves no run.

use std::time::{Duration, Instant};

use perennial::{
    DurableFunction, Graph, HeldAnswer, Once, Reason, ReasonCode, RunRef, SignalOrStartOutcome,
    WaitAnswer,
};
use perennial_test_worker::harness::Suite;
use perennial_test_worker::instance::{Instance, Profile};
use perennial_test_worker::tasks::workflow::{
    ApprovalMsg, DiamondGraph, DurableApprovalInput, DurableApprovalWf, MaybeFailInput,
    WF_APPROVAL, WfCode,
};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
/// The claim poll of a worker (`CLAIM_POLL_INTERVAL` of the core): its claim turns drain every owed notice at least
/// this often.
const CLAIM_POLL: Duration = Duration::from_secs(5);
/// A held call that the relay notice of its commit wakes is applied well before the claim poll: half of it.
const NOTICE_APPLY_BOUND: Duration = Duration::from_millis(2_500);
/// The longest wait for the apply of a held call: past the recovery turn (30 s) that relays a call whose notice
/// was lost.
const ANSWER_WAIT: Duration = Duration::from_secs(30);
/// The answer poll of the apply-time test: short against its bound.
const ANSWER_POLL: Duration = Duration::from_millis(20);
const RESULT_WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
#[serial]
async fn a_held_signal_or_start_is_applied_at_the_relay_notice_that_its_commit_sends() {
    assert!(NOTICE_APPLY_BOUND < CLAIM_POLL);
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;
    let mut caller = suite.client().await;

    for round in 0..3 {
        let token = format!("sos-notice-{round}-{}", Uuid::new_v4().simple());
        let note = format!("note-{round}");
        let mut transaction = caller
            .transaction()
            .await
            .expect("begin the caller's transaction");
        let held = suite
            .app
            .transaction(&mut transaction)
            .after_commit()
            .signal_or_start(
                DurableApprovalWf::call(DurableApprovalInput {
                    token: token.clone(),
                    value: 7,
                }),
                Once::forever(format!("key-{token}")),
                WF_APPROVAL.with(ApprovalMsg {
                    approved: true,
                    note: note.clone(),
                }),
            )
            .await
            .expect("the held signal_or_start");
        transaction
            .commit()
            .await
            .expect("commit the caller's transaction");
        let committed_at = Instant::now();

        let applied = loop {
            match suite
                .app
                .held_answer(&held.call)
                .await
                .expect("read the answer of the held call")
            {
                HeldAnswer::Resolved(outcome) => break outcome,
                pending @ (HeldAnswer::CallNotCommittedYet
                | HeldAnswer::CallNotYetApplied
                | HeldAnswer::CallNotCommitted) => {
                    assert!(
                        committed_at.elapsed() < ANSWER_WAIT,
                        "round {round}: still {pending:?} {:?} after the commit",
                        committed_at.elapsed()
                    );
                    tokio::time::sleep(ANSWER_POLL).await;
                }
            }
        };
        let applied_after = committed_at.elapsed();
        let SignalOrStartOutcome::StartedWithSignal(started) = applied else {
            panic!("round {round}: the first call of its key starts the run: {applied:?}");
        };
        assert!(
            applied_after < NOTICE_APPLY_BOUND,
            "round {round}: applied {applied_after:?} after the commit; the relay notice of the commit applies it \
             within {NOTICE_APPLY_BOUND:?} (claim poll {CLAIM_POLL:?}, recovery turn 30 s)"
        );

        match suite
            .app
            .wait(&started.run, RESULT_WAIT)
            .await
            .expect("the durable function ends")
        {
            WaitAnswer::Completed(out) => assert_eq!(out, format!("approved:7:{note}")),
            still @ WaitAnswer::StillOpen(_) => {
                panic!("round {round}: the run is still open after {RESULT_WAIT:?}: {still:?}")
            }
        }
    }
}

/// The runs that one transaction of [`starts_in_a_transaction`] wrote.
struct WrittenRuns {
    approval: perennial::DurableRunRef<DurableApprovalInput, String, WfCode>,
    graphs: Vec<perennial::GraphRunRef<MaybeFailInput, i64>>,
}

/// One transaction with a start, a held signal to its run and a batch of two starts, on the connection `caller`. It
/// commits, or it rolls back.
async fn starts_in_a_transaction(
    suite: &Suite,
    caller: &mut perennial_test_support::tokio_postgres::Client,
    commit: bool,
) -> WrittenRuns {
    let mut transaction = caller
        .transaction()
        .await
        .expect("begin the caller's transaction");
    let runs = {
        let mut tx = suite.app.transaction(&mut transaction);
        let approval = tx
            .now()
            .start(DurableApprovalWf::call(DurableApprovalInput {
                token: Uuid::new_v4().simple().to_string(),
                value: 7,
            }))
            .await
            .expect("the start")
            .run;
        let graph = |value| {
            DiamondGraph::call(MaybeFailInput {
                value,
                should_fail: false,
            })
        };
        let graphs = tx
            .now()
            .start_batch(vec![graph(5), graph(5)])
            .await
            .expect("the start batch")
            .runs;
        let _held = tx
            .after_commit()
            .signal(
                &approval,
                WF_APPROVAL.with(ApprovalMsg {
                    approved: true,
                    note: "in one transaction".to_owned(),
                }),
            )
            .await
            .expect("the held signal");
        WrittenRuns { approval, graphs }
    };
    let ended = if commit {
        transaction.commit().await
    } else {
        transaction.rollback().await
    };
    ended.expect("end the caller's transaction");
    runs
}

/// The run `run` does not exist after a rollback.
async fn assert_no_run<R: RunRef>(suite: &Suite, run: &R) {
    match suite.app.state(run).await {
        Ok(_) => panic!("a run exists after the rollback"),
        Err(reason) => assert!(
            matches!(
                reason.code(),
                ReasonCode::RunNotFound | ReasonCode::RunNotFoundMayStillCommit
            ),
            "{reason}"
        ),
    }
}

#[tokio::test]
#[serial]
async fn a_start_and_a_start_batch_in_a_transaction_run_after_its_commit_and_never_after_a_rollback()
 {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;
    let mut caller = suite.client().await;

    let committed = starts_in_a_transaction(&suite, &mut caller, true).await;
    let rolled_back = starts_in_a_transaction(&suite, &mut caller, false).await;

    // The commit alone makes the runs: no relay applies a start with no key.
    let _state = suite
        .app
        .state(&committed.approval)
        .await
        .expect("the run of the start is readable at the commit");
    assert_eq!(committed.graphs.len(), 2);
    match suite
        .app
        .wait(&committed.approval, RESULT_WAIT)
        .await
        .expect("the durable function ends")
    {
        WaitAnswer::Completed(out) => assert_eq!(out, "approved:7:in one transaction"),
        still @ WaitAnswer::StillOpen(_) => panic!("the run is still open: {still:?}"),
    }
    for run in &committed.graphs {
        let ended = suite
            .app
            .wait(run, RESULT_WAIT)
            .await
            .expect("the graph ends");
        assert!(matches!(ended, WaitAnswer::Completed(_)), "{ended:?}");
    }

    assert_no_run(&suite, &rolled_back.approval).await;
    for run in &rolled_back.graphs {
        assert_no_run(&suite, run).await;
    }
    let runs: i64 = caller
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs",
            &[],
        )
        .await
        .expect("count the workflow runs")
        .get(0);
    assert_eq!(runs, 3, "the start and the two items of the batch");
}

#[tokio::test]
#[serial]
async fn two_concurrent_starts_with_one_id_and_two_commands_write_one_workflow() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;

    let same_key = format!("rust-wf-race-{}", Uuid::new_v4().simple());
    let (a, b) = tokio::join!(
        suite.app.start_keyed(
            DurableApprovalWf::call(DurableApprovalInput {
                token: format!("t1-{same_key}"),
                value: 1,
            }),
            Once::forever(same_key.clone()),
        ),
        suite.app.start_keyed(
            DurableApprovalWf::call(DurableApprovalInput {
                token: format!("t1-{same_key}"),
                value: 1,
            }),
            Once::forever(same_key.clone()),
        ),
    );
    // Exactly one concurrent start makes the run; the other names it.
    let (made, named) = match (&a, &b) {
        (
            perennial::KeyedStartOutcome::Started(made),
            perennial::KeyedStartOutcome::AlreadyStarted(named),
        )
        | (
            perennial::KeyedStartOutcome::AlreadyStarted(named),
            perennial::KeyedStartOutcome::Started(made),
        ) => (made, named),
        _ => panic!("expected one Started and one AlreadyStarted, got {a:?} and {b:?}"),
    };
    assert_eq!(made.run.id(), named.run.id());

    let conflict_key = format!("rust-wf-conflict-{}", Uuid::new_v4().simple());
    let (c1, c2) = tokio::join!(
        suite.app.start_keyed(
            DurableApprovalWf::call(DurableApprovalInput {
                token: format!("a-{conflict_key}"),
                value: 1,
            }),
            Once::forever(conflict_key.clone()),
        ),
        suite.app.start_keyed(
            DurableApprovalWf::call(DurableApprovalInput {
                token: format!("b-{conflict_key}"),
                value: 2,
            }),
            Once::forever(conflict_key.clone()),
        ),
    );
    let outcomes = [
        matches!(c1, perennial::KeyedStartOutcome::Started(_)),
        matches!(c2, perennial::KeyedStartOutcome::Started(_)),
    ];
    let conflicts = [
        matches!(c1, perennial::KeyedStartOutcome::KeyConflict(_)),
        matches!(c2, perennial::KeyedStartOutcome::KeyConflict(_)),
    ];
    assert_eq!(
        outcomes.into_iter().filter(|x| *x).count(),
        1,
        "c1={c1:?} c2={c2:?}"
    );
    assert_eq!(
        conflicts.into_iter().filter(|x| *x).count(),
        1,
        "c1={c1:?} c2={c2:?}"
    );

    let rows: i64 = suite
        .client()
        .await
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs",
            &[],
        )
        .await
        .expect("count workflow runs")
        .get(0);
    assert_eq!(rows, 2);
}
