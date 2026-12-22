//! The lock that an open database step holds on its run: a call of another
//! client on that run waits for the end of the step, at most for the bound of
//! its own call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use tokio::sync::mpsc;
use uuid::Uuid;

use super::claim_fence_tests::database_target;
use super::end_statement_tests::turn_with;
use super::step_attempt_tests::long_wake_up;
use super::tests::DurableFixture;
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url_with_timeout;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::TransientCode;
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use crate::refusal::convert::{Failure, RefusalOf};
use crate::refusal::RefusalKind;
use crate::workflow_engine::signals::{
    prepare_signal, send_signal, PreparedSignal, SignalDedup, SignalMatchKey, SignalSendAnswer,
    SignalSendError, SignalSendRequest, SignalSender,
};

/// The bound of each call of the client that sends the signal: enough for its
/// connect on a busy machine, so that the bound passes in the wait for the lock.
const CALL_BOUND_SECONDS: u32 = 3;

/// The signal `approval` of a client to the parent run `run`.
fn approval_of(fx: &DurableFixture, run: Uuid) -> PreparedSignal {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: fx.wf_rc_id,
        },
        expected_workflow_name: Some("dur.parent".to_owned()),
        signal_name: "approval".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    prepare_signal(request, SignalSender::Caller).expect("a valid signal")
}

/// What the client reads when the database refused its signal.
fn refusal_of(answer: Result<SignalSendAnswer, SignalSendError>) -> RefusalKind {
    let error = match answer {
        Err(SignalSendError::Broker(error)) => error,
        other => panic!("the signal waits for the open step: {other:?}"),
    };
    let site = CallSite {
        call: CallName::Signal,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::ReadOnly,
    };
    match error.failure(&site) {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a defect, not a refusal: {defect:?}"),
    }
}

/// An open database step holds the lock of its run to its end. A signal of
/// another client waits for the lock, and is refused at the bound of its call as
/// a statement that ran out of time. That call wrote nothing: the same request,
/// sent again after the step, is accepted as a first one.
#[tokio::test]
async fn a_signal_waits_for_the_open_database_step_of_its_run_and_writes_nothing_at_its_bound() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let target = database_target(&fx);
    let client = session_core_pool_for_test_url_with_timeout(fx.db.url(), 1, CALL_BOUND_SECONDS);
    let (client, signal) = (Arc::new(client), Arc::new(approval_of(&fx, run)));
    let (answers, mut answered) = mpsc::channel(2);

    let ended = turn_with(&fx, long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let (input, config) = (b"{}".to_vec(), DatabaseStepConfig::default());
            let _step = ctx
                .database_step(&target, "work.db", input, config, &[], |_db_tx| {
                    let (client, signal) = (Arc::clone(&client), Arc::clone(&signal));
                    let answers = answers.clone();
                    Box::pin(async move {
                        let during =
                            send_signal(&client, StatementLog::Off, None, None, &signal).await;
                        answers.send(during).await.expect("the test reads it");
                        Ok(b"\"done\"".to_vec())
                    })
                })
                .await?;
            let after = send_signal(&client, StatementLog::Off, None, None, &signal).await;
            answers.send(after).await.expect("the test reads it");
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    let during = answered.recv().await.expect("the signal during the step");
    let after = answered.recv().await.expect("the signal after the step");

    assert_eq!(
        refusal_of(during),
        RefusalKind::Transient(TransientCode::DatabaseStatementTimedOut)
    );
    assert!(
        matches!(after, Ok(SignalSendAnswer::Accepted { .. })),
        "{after:?}"
    );
    assert!(
        matches!(&ended, Ok(report) if matches!(report.outcome, DurableTurnOutcome::Completed { .. })),
        "{ended:?}"
    );
}
