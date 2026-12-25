//! Calls of the test runtime.

use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, CallName, CrashPoint, NextItem, TestRuntime, TestRuntimeReason,
    TestSettings, blocking,
};

use crate::definition_calls::registry;
use crate::fixtures::*;

async fn fake_charge(_attempt: Attempt, input: Order) -> Result<Receipt, AttemptStop<ChargeError>> {
    Ok(Receipt { id: input.account })
}

fn fake_resize(
    _attempt: blocking::Attempt,
    input: Order,
) -> Result<Receipt, AttemptStop<ChargeError>> {
    Ok(Receipt { id: input.account })
}

/// Every call of the runtime inside its scope. `Err`: the runtime did not open, or it did not reach the idle state.
pub async fn runtime(url: &str) -> Result<u32, TestRuntimeReason> {
    let order = Order {
        account: "a".to_owned(),
        cents: 1,
    };
    let settings = TestSettings::new(url)
        .wake_up_crash_limit(5)
        .give_up_after(Duration::from_secs(1));
    TestRuntime::run(registry(order), settings, async |rt| {
        rt.with_body::<Charge, _, _>(fake_charge);
        rt.with_blocking_body::<Resize, _>(fake_resize);
        rt.with_database_step_body::<Ledger, _>(|_tx, _input| Box::pin(async { Ok(1) }));
        rt.with_blocking_database_step_body::<BlockingLedger, _>(|_tx, _input| Ok(1));
        rt.crash_at(CrashPoint::AfterClaimCommit);
        rt.lose_next_reply(CallName::Start);
        rt.lose_reply_until_give_up(CallName::Send);
        let _advanced = rt.clock().advance(Duration::from_secs(3_600)).await;
        let _now = rt.clock().now().await;
        let _lost = rt.lose_worker().await;
        let ran = match rt.run_next().await {
            Ok(NextItem::ItemRan) => 1,
            Ok(NextItem::NothingDue) => 0,
            Err(reason) => {
                reasons!(reason, TestServiceReason::{DeployError, TransientError});
                0
            }
        };
        let _database_time = rt.app().ops().database_time().await;
        match rt.run_until_idle(500).await {
            Ok(items) => Ok(items + ran),
            Err(reason) => {
                reasons!(reason, RunUntilIdleReason::{ItemLimitReached, InvalidCall, DeployError, TransientError});
                Ok(ran)
            }
        }
    })
    .await
}
