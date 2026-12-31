//! Tests of the start deadline of a claim that no child process took: the
//! deadline before the first attempt applies again after its release, and never
//! again once a body of that attempt started.

use super::*;

/// Claims the waiting entry of `fx` and begins it.
async fn claim_and_begin(fx: &TaskSendFixture, route: &ClaimRouteInput) -> ClaimedAttempt {
    let request = claim_request(fx, *route, 1).await;
    let mut pass = claim_attempts(&fx.core, StatementLog::Off, &request)
        .await
        .expect("a claim pass");
    let claimed = pass.claimed.pop().expect("the waiting entry");
    let scope = Some(DEADLINE_SCOPE_BEFORE_FIRST_ATTEMPT);
    let begun = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        &[BeginAttemptItem::from_claimed(&claimed, scope)],
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("a begin");
    assert!(matches!(
        begun.outcomes[&claimed.task_run_id],
        BeginAttemptOutcome::Begun { .. }
    ));
    claimed
}

/// Releases the begun attempt of `claimed`, which reached no child process.
async fn release_unreached(fx: &TaskSendFixture, claimed: &ClaimedAttempt) {
    let released = release_unreached_attempt(
        &fx.core,
        StatementLog::Off,
        claimed.task_run_id,
        fx.ids.worker_id,
        claimed.claim_generation,
        ReleaseDue::AtOnce,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("a release");
    assert_eq!(released, ReleaseUnreachedAttemptOutcome::Released);
}

async fn deadline_of_the_entry(fx: &TaskSendFixture, task_run_id: Uuid) -> Option<DateTime<Utc>> {
    crate::test_support::sql::query_scalar(
        "SELECT deadline FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_run_id)
    .fetch_one(&fx.pool)
    .await
    .expect("the entry")
}

#[tokio::test]
async fn the_start_deadline_applies_again_after_an_unreached_claim_and_not_after_a_drain() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let route = default_isolated_route(&fx, &client).await;
    let start_by: DateTime<Utc> = client
        .query_one(
            "SELECT perennial.perennial_now() + interval '10 minutes'",
            &[],
        )
        .await
        .expect("the clock")
        .get(0);
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    item.deadline = Some(TaskSendDeadline::At {
        instant: start_by,
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare send");
    let _sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send");

    let unreached = claim_and_begin(&fx, &route).await;
    let run = unreached.task_run_id;
    assert_eq!(deadline_of_the_entry(&fx, run).await, None, "it began");
    release_unreached(&fx, &unreached).await;
    assert_eq!(
        deadline_of_the_entry(&fx, run).await,
        Some(start_by),
        "no body started"
    );

    let drained = claim_and_begin(&fx, &route).await;
    let released = release_begun_attempt(
        &fx.core,
        StatementLog::Off,
        run,
        fx.ids.worker_id,
        drained.claim_generation,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("the release of a drain");
    assert_eq!(released, ReleaseBegunAttemptOutcome::Released);

    let unreached = claim_and_begin(&fx, &route).await;
    release_unreached(&fx, &unreached).await;
    assert_eq!(
        deadline_of_the_entry(&fx, run).await,
        None,
        "a body of this attempt started before the drain"
    );
}
