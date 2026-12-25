//! A held call of a caller's transaction on a live v0.9 worker: the commit of the transaction sends the relay notice
//! of the held `signal_or_start`, and the worker applies it at that notice, round after round.

use std::time::{Duration, Instant};

use horsies::{DurableFunction, HeldAnswer, Once, SignalOrStartOutcome, WaitAnswer};
use horsies_test_worker::harness::Suite;
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::workflow::{
    ApprovalMsg, DurableApprovalInput, DurableApprovalWf, WF_APPROVAL,
};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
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
            horsies::KeyedStartOutcome::Started(made),
            horsies::KeyedStartOutcome::AlreadyStarted(named),
        )
        | (
            horsies::KeyedStartOutcome::AlreadyStarted(named),
            horsies::KeyedStartOutcome::Started(made),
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
        matches!(c1, horsies::KeyedStartOutcome::Started(_)),
        matches!(c2, horsies::KeyedStartOutcome::Started(_)),
    ];
    let conflicts = [
        matches!(c1, horsies::KeyedStartOutcome::KeyConflict(_)),
        matches!(c2, horsies::KeyedStartOutcome::KeyConflict(_)),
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
        .query_one("SELECT count(*) FROM horsies.horsies_workflow_runs", &[])
        .await
        .expect("count workflow runs")
        .get(0);
    assert_eq!(rows, 2);
}
