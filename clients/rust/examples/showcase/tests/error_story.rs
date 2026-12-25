//! The three error codes of the promotion story, through a worker of the
//! `acme` binary: a panic, a mapped size code, and a caught panic.

mod support;

use std::time::Duration;

use acme_showcase::app::build_app_for_url;
use acme_showcase::tasks::promotions::{
    ApplyPromotions, ApplyPromotionsInput, ComputeLoyaltyPoints, ComputeLoyaltyPointsInput,
};
use acme_showcase::{simulate, tuning};
use horsies::{
    sets::TaskRunEndReason, HorsiesError, SendOutcome, Task, TaskRunStateCode, WaitAnswer,
    WaitError,
};
use serial_test::serial;

fn id_for(rate: f64, label: &str, avoid: Option<(&str, f64)>) -> String {
    (0..100_000)
        .map(|index| format!("s2-db-{index}"))
        .find(|id| {
            simulate::draw(rate, &[id, label])
                && avoid.is_none_or(|(other_label, other_rate)| {
                    !simulate::draw(other_rate, &[id, other_label])
                })
        })
        .expect("seeded population contains the requested draw")
}

/// The code of a read that must give a failed task: a declared code or the
/// system-failure code of a panic.
fn failed_code<T, E>(
    read: Result<WaitAnswer<T, TaskRunStateCode>, WaitError<E, TaskRunEndReason>>,
) -> String
where
    T: std::fmt::Debug,
    E: HorsiesError + std::fmt::Debug,
{
    match read {
        Err(WaitError::Failed(error)) => error.code().to_owned(),
        Err(WaitError::NotCompleted(not_completed)) => match not_completed.reason {
            TaskRunEndReason::BuiltInFailure(failure) => failure.code.to_string(),
            other => panic!("expected a system failure, got {other:?}"),
        },
        other => panic!("expected a task error, got {other:?}"),
    }
}

#[tokio::test]
#[serial]
async fn three_error_codes_cross_the_worker() {
    let Some((settings, _store)) = support::database().await else {
        return;
    };
    let showcase = build_app_for_url(settings.sqlx_url()).expect("the showcase app");
    let _worker = support::WorkerProcess::start(&showcase).await;

    let bundle_id = id_for(tuning::PROMOTION_BUNDLE_BUG_RATE, "bundle-bug", None);
    let size_id = id_for(
        tuning::PROMOTION_SIZE_CODE_BUG_RATE,
        "size-code",
        Some(("bundle-bug", tuning::PROMOTION_BUNDLE_BUG_RATE)),
    );
    let loyalty_id = id_for(tuning::LOYALTY_ENGINE_BUG_RATE, "lifetime-bug", None);

    let bundle = match showcase
        .app
        .send(ApplyPromotions::call(ApplyPromotionsInput {
            order_id: bundle_id,
        }))
        .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("expected Sent, got {other:?}"),
    };
    let size = match showcase
        .app
        .send(ApplyPromotions::call(ApplyPromotionsInput {
            order_id: size_id,
        }))
        .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("expected Sent, got {other:?}"),
    };
    let loyalty = match showcase
        .app
        .send(ComputeLoyaltyPoints::call(ComputeLoyaltyPointsInput {
            customer_id: loyalty_id,
            order_id: "story-order".to_owned(),
        }))
        .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("expected Sent, got {other:?}"),
    };

    let limit = Duration::from_secs(90);
    assert_eq!(
        failed_code(showcase.app.wait(&bundle, limit).await),
        "UNHANDLED_EXCEPTION"
    );
    assert_eq!(
        failed_code(showcase.app.wait(&size, limit).await),
        "DATA_CORRUPTION"
    );
    assert_eq!(
        failed_code(showcase.app.wait(&loyalty, limit).await),
        "LOYALTY_ENGINE_BUG"
    );
}
