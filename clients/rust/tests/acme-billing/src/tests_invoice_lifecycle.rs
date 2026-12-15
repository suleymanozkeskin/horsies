//! Real-PostgreSQL tests of invoice_lifecycle with the test runtime: a crash, a lost reply, a 24 h clock jump, and
//! an approval with a reply. Plain async functions; a test harness of the program's choice runs them.

use std::time::Duration;

use horsies::{
    CallName, CrashPoint, DurableFunction, Refusal, SendError, TestRuntime, TestRuntimeError,
    WorkflowWaitError,
};

use crate::app::definitions;
use crate::domain::{FinanceApproval, InvoiceInput};
use crate::shared::{InvoiceError, FINANCE_APPROVAL, HOUR};
use crate::workflows::invoice_lifecycle::InvoiceLifecycle;

const MAX_STEPS: u32 = 500;

async fn open_runtime() -> TestRuntime {
    let url = match std::env::var("HORSIES_TEST_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => panic!("HORSIES_TEST_DATABASE_URL is not set"),
    };
    match TestRuntime::create(definitions(), &url).await {
        Ok(runtime) => runtime,
        Err(TestRuntimeError::InvalidConfig(invalid)) => {
            panic!("invalid config: {:?}", invalid.problems)
        }
        Err(other) => panic!("test runtime refused: {other:?}"),
    }
}

async fn run_until_idle(runtime: &TestRuntime) {
    if let Err(refusal) = runtime.run_until_idle(MAX_STEPS).await {
        panic!("run_until_idle refused: {}", refusal.code().as_text());
    }
}

fn invoice(id: &str, amount_cents: i64) -> InvoiceInput {
    InvoiceInput {
        invoice_id: id.to_string(),
        tenant_id: "acme".to_string(),
        customer_id: "cus_42".to_string(),
        customer_email: "buyer@acme.test".to_string(),
        amount_cents,
    }
}

pub async fn high_value_invoice_expires_after_24h() {
    let rt = open_runtime().await;
    rt.crash_at(CrashPoint::AfterClaimCommit);
    rt.lose_next_reply(CallName::Start);
    let run = match rt
        .app()
        .start(InvoiceLifecycle::call(invoice("inv-100", 250_000)))
        .await
    {
        Ok(started) => started.run,
        Err(SendError::OutcomeUnknown(lost)) => match rt.app().repeat(lost).await {
            Ok(repaired) => repaired.answer.run,
            Err(refusal) => panic!("repeat refused: {}", refusal.code().as_text()),
        },
        Err(refusal) => panic!("start refused: {}", refusal.code().as_text()),
    };
    run_until_idle(&rt).await;
    // Moves the database clock (horsies_now()) 24 hours; no real sleep.
    if let Err(refusal) = rt.clock().advance(Duration::from_secs(24 * HOUR)).await {
        panic!("clock advance refused: {}", refusal.code().as_text());
    }
    run_until_idle(&rt).await;
    match rt.app().wait(&run, Duration::from_secs(5)).await {
        Err(WorkflowWaitError::Failed(InvoiceError::ApprovalExpired)) => {}
        other => panic!("expected ApprovalExpired, got {other:?}"),
    }
    rt.close().await;
}

pub async fn high_value_invoice_approved_and_charged() {
    let rt = open_runtime().await;
    let run = match rt
        .app()
        .start(InvoiceLifecycle::call(invoice("inv-200", 150_000)))
        .await
    {
        Ok(started) => started.run,
        Err(refusal) => panic!("start refused: {}", refusal.code().as_text()),
    };
    run_until_idle(&rt).await;
    let approval = FinanceApproval {
        approved: true,
        reviewer: "alice".to_string(),
        note: String::new(),
    };
    let sent = match rt
        .app()
        .signal(&run, FINANCE_APPROVAL.with(approval).match_key("inv-200"))
        .await
    {
        Ok(sent) => sent,
        Err(refusal) => panic!("signal refused: {}", refusal.code().as_text()),
    };
    run_until_idle(&rt).await;
    match rt.app().wait_reply(&sent, Duration::from_secs(5)).await {
        Ok(ack) => assert!(ack.accepted),
        Err(other) => panic!("expected the approval reply, got {other:?}"),
    }
    match rt.app().wait(&run, Duration::from_secs(5)).await {
        Ok(receipt) => assert_eq!(receipt.invoice_id, "inv-200"),
        Err(other) => panic!("expected the receipt, got {other:?}"),
    }
    rt.close().await;
}
