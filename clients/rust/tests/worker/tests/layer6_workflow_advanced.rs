//! Layer 6: durable functions (steps, published values, signals + replies,
//! end hooks, pause/resume/cancel, rejection failure) on a live v0.9 worker.

use std::time::Duration;

use horsies::{DurableFunction, RunningSteps, WorkflowRunStateCode, WorkflowWaitError};
use horsies_test_support::poll;
use horsies_test_worker::harness::Suite;
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::workflow::{
    ApprovalMsg, DurableApprovalInput, DurableApprovalWf, WfCode, WF_APPROVAL, WF_STAGE,
};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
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
        .expect("start durable approval");

    // Wait until workflow publishes "awaiting_approval"
    poll::poll_until(
        RESULT_WAIT,
        "durable workflow reaches awaiting_approval",
        async || {
            let stage = suite.app.published(&started.run, WF_STAGE).await.ok()??;
            (stage == "awaiting_approval").then_some(())
        },
    )
    .await;

    // Pause, verify paused state, then resume
    suite
        .app
        .pause(&started.run, "layer6 pause")
        .await
        .expect("pause workflow");
    assert_eq!(
        suite.app.state(&started.run).await.expect("state").state,
        WorkflowRunStateCode::Paused
    );
    suite
        .app
        .resume(&started.run, "layer6 resume")
        .await
        .expect("resume workflow");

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
        .expect("send approval signal");
    let reply = suite
        .app
        .wait_reply(&sent_sig, RESULT_WAIT)
        .await
        .expect("wait approval reply");
    assert!(reply.accepted);

    let out = suite
        .app
        .wait(&started.run, RESULT_WAIT)
        .await
        .expect("durable workflow completes");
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
        .expect("start rejection wf");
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
        .expect("send rejection signal");
    let reply = suite
        .app
        .wait_reply(&sent_rej, RESULT_WAIT)
        .await
        .expect("wait rejection reply");
    assert!(!reply.accepted);
    match suite.app.wait(&rej.run, RESULT_WAIT).await {
        Err(WorkflowWaitError::Failed(WfCode::Rejected { reason })) => {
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
        .expect("start cancel wf");
    suite
        .app
        .cancel(&cxl.run, RunningSteps::StopRunningSteps, "layer6 cancel")
        .await
        .expect("cancel workflow");
    assert!(matches!(
        suite.app.wait(&cxl.run, RESULT_WAIT).await,
        Err(WorkflowWaitError::Cancelled(_))
    ));
}
