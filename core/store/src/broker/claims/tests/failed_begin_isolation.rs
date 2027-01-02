//! The count of a failed begin that ends its run, on a session that is not `READ
//! COMMITTED`: a run that begins to wait for the end, while the end waits for the lock of
//! the attempt, gets its notice.

use super::*;
use crate::broker::claims::{count_failed_begin, FailedBeginCause, FailedBeginOutcome};
use crate::test_support::isolation::{
    answer_after_a_lock_wait, begin_to_wait, change_notices_of, pool_at_server_level,
    LEVELS_WITH_ONE_SNAPSHOT,
};

#[tokio::test]
async fn a_run_that_begins_to_wait_during_the_end_gets_its_notice_at_every_level() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let route = default_isolated_route(&fx, &client).await;
    for level in LEVELS_WITH_ONE_SNAPSHOT {
        let task = send_plain(&fx, "plain_task", br#"{"n":1}"#).await;
        let claimed = claim_attempts(
            &fx.core,
            StatementLog::Off,
            &claim_request(&fx, route, 1).await,
        )
        .await
        .expect("claim")
        .claimed;
        let waiter = crate::test_support::connect(fx.pool.url()).await;
        let entry_lock = format!(
            "SELECT 1 FROM perennial.perennial_attempt_queue \
             WHERE task_run_id = '{task}' FOR KEY SHARE"
        );
        begin_to_wait(&waiter, &entry_lock, task, 1, 1).await;
        let pool = pool_at_server_level(&client, fx.pool.url(), level).await;

        let cause = FailedBeginCause::RecordUnreadable("the record does not read".to_owned());
        let count = count_failed_begin(
            &pool,
            StatementLog::Off,
            &claimed[0],
            fx.ids.worker_id,
            &cause,
            Duration::from_secs(1),
            NoticeDrain::LeaveInOutbox,
        );
        let counted = answer_after_a_lock_wait(&client, &waiter, count).await;

        assert_eq!(
            counted.expect("the count"),
            FailedBeginOutcome::Ended,
            "{level}"
        );
        assert_eq!(change_notices_of(&client, task).await, 1, "{level}");
    }
}
