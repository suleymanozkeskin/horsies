//! Layer 6: durable functions (steps, published values, signals + replies,
//! end hooks, pause/resume/cancel, rejection failure) on a live v0.9 worker.

use std::time::Duration;

use perennial::{
    DurableFunction, NotCompleted, PublishedReadAnswer, ReplyWaitAnswer, RunningSteps, WaitError,
    WorkflowRunState, sets::DurableRunEndReason,
};
use perennial_test_support::poll;
use perennial_test_worker::harness::{Must, Suite, failed, succeeded};
use perennial_test_worker::instance::{Instance, Profile};
use perennial_test_worker::tasks::workflow::{
    ApprovalMsg, DurableApprovalInput, DurableApprovalWf, WF_APPROVAL, WF_STAGE, WfCode,
};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
#[serial]
async fn test_durable_function_signal_reply_publish_and_end_hook() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;

    let token = format!("wf-{}", Uuid::new_v4().simple());
    let started = suite
        .app
        .start(DurableApprovalWf::call(DurableApprovalInput {
            token: token.clone(),
            value: 7,
        }))
        .await
        .must("start durable approval");

    // Wait until workflow publishes "awaiting_approval"
    poll::poll_until(
        RESULT_WAIT,
        "durable workflow reaches awaiting_approval",
        async || match suite.app.published(&started.run, WF_STAGE).await {
            Ok(PublishedReadAnswer::Published(stage)) if stage == "awaiting_approval" => Some(()),
            _ => None,
        },
    )
    .await;

    // Pause, verify paused state, then resume
    suite
        .app
        .pause(&started.run, "layer6 pause")
        .await
        .must("pause workflow");
    let paused = suite.app.state(&started.run).await.must("state");
    assert!(
        matches!(paused.state, WorkflowRunState::Paused(_)),
        "a paused run reads as paused: {paused:?}"
    );
    suite
        .app
        .resume(&started.run, "layer6 resume")
        .await
        .must("resume workflow");

    // Send approval signal and wait for reply + completion
    let sent_sig = suite
        .app
        .signal(
            &started.run,
            WF_APPROVAL.with(ApprovalMsg {
                approved: true,
                note: "lgtm".to_owned(),
            }),
        )
        .await
        .must("send approval signal");
    match suite
        .app
        .wait_reply(&sent_sig, RESULT_WAIT)
        .await
        .must("wait approval reply")
    {
        ReplyWaitAnswer::Replied(reply) => assert!(reply.accepted),
        other => panic!("expected a reply, got {other:?}"),
    }

    let out = succeeded(&suite.app, &started.run, RESULT_WAIT).await;
    assert_eq!(out, "approved:7:lgtm");

    // Verify end hook ran and wrote its marker
    poll::poll_until(RESULT_WAIT, "end hook writes marker", async || {
        suite
            .markers
            .read(&format!("hook-{token}"))
            .filter(|t| t.contains("hook_ran"))
            .map(|_| ())
    })
    .await;
}

#[tokio::test]
#[serial]
async fn test_durable_function_rejection_and_cancel() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;

    // Rejection path
    let rej_token = format!("rej-{}", Uuid::new_v4().simple());
    let rej = suite
        .app
        .start(DurableApprovalWf::call(DurableApprovalInput {
            token: rej_token,
            value: 3,
        }))
        .await
        .must("start rejection wf");
    let sent_rej = suite
        .app
        .signal(
            &rej.run,
            WF_APPROVAL.with(ApprovalMsg {
                approved: false,
                note: "nope".to_owned(),
            }),
        )
        .await
        .must("send rejection signal");
    match suite
        .app
        .wait_reply(&sent_rej, RESULT_WAIT)
        .await
        .must("wait rejection reply")
    {
        ReplyWaitAnswer::Replied(reply) => assert!(!reply.accepted),
        other => panic!("expected a reply, got {other:?}"),
    }
    match failed(&suite.app, &rej.run, RESULT_WAIT).await {
        WaitError::Failed(WfCode::Rejected { reason }) => {
            assert_eq!(reason, "nope");
        }
        other => panic!("expected Rejected, got {other:?}"),
    }

    // Cancel path
    let cancel_token = format!("cxl-{}", Uuid::new_v4().simple());
    let cxl = suite
        .app
        .start(DurableApprovalWf::call(DurableApprovalInput {
            token: cancel_token,
            value: 9,
        }))
        .await
        .must("start cancel wf");
    suite
        .app
        .cancel(&cxl.run, RunningSteps::StopRunningSteps, "layer6 cancel")
        .await
        .must("cancel workflow");
    assert!(matches!(
        failed(&suite.app, &cxl.run, RESULT_WAIT).await,
        WaitError::NotCompleted(NotCompleted {
            reason: DurableRunEndReason::Cancelled(_),
            ..
        })
    ));
}
