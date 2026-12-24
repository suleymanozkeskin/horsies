//! Calls of the test runtime.

use std::time::Duration;

use horsies::{
    blocking, Attempt, CallName, CrashPoint, RunUntilIdleError, ServiceRefusal, TestRuntime,
    TestRuntimeError,
};

use crate::definition_calls::registry;
use crate::fixtures::*;

async fn fake_charge(attempt: Attempt, input: Order) -> Result<Receipt, ChargeError> {
    Ok(Receipt { id: input.account })
}

fn fake_resize(attempt: blocking::Attempt, input: Order) -> Result<Receipt, ChargeError> {
    Ok(Receipt { id: input.account })
}

pub async fn runtime(url: &str) {
    let order = Order {
        account: "a".to_string(),
        cents: 1,
    };
    let rt = match TestRuntime::create(registry(order.clone()), url).await {
        Ok(rt) => rt,
        Err(TestRuntimeError::InvalidConfig(invalid)) => return,
        Err(TestRuntimeError::InvalidCall(refusal)) => return,
        Err(TestRuntimeError::DeployError(refusal)) => return,
        Err(TestRuntimeError::TransientError(refusal)) => return,
    };
    if let Ok(other) = TestRuntime::create(registry(order), url)
        .wake_up_crash_limit(5)
        .await
    {
        other.close().await;
    }
    rt.crash_at(CrashPoint::AfterClaimCommit);
    rt.lose_next_reply(CallName::Start);
    rt.with_body::<Charge, _, _>(fake_charge);
    rt.with_blocking_body::<Resize, _>(fake_resize);
    rt.with_database_step_body::<Ledger, _>(|_tx, _input| Box::pin(async { Ok(1) }));
    rt.with_blocking_database_step_body::<BlockingLedger, _>(|_tx, _input| Ok(1));
    match rt.run_until_idle(500).await {
        Ok(items) => {}
        Err(refusal) => {
            refusals!(refusal, RunUntilIdleError::{ItemLimitReached, DeployError, TransientError})
        }
    }
    match rt.run_next().await {
        Ok(ran) => {}
        Err(refusal) => refusals!(refusal, ServiceRefusal::{DeployError, TransientError}),
    }
    let _ = (
        rt.lose_worker().await,
        rt.clock().advance(Duration::from_secs(3_600)).await,
        rt.clock().now().await,
    );
    let _ = rt.app();
    rt.close().await;
}
