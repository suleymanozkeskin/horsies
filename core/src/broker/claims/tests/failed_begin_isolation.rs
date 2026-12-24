//! The count of a failed begin that ends its run, on a session that is not `READ
//! COMMITTED`: a run that begins to wait for the end, while the end waits for the lock of
//! the attempt, gets its notice.

use super::*;
use crate::broker::claims::{count_failed_begin, FailedBeginOutcome};
use crate::test_support::isolation::{
    begin_to_wait, change_notices_of, commit_when_a_session_waits, pool_at_server_level,
    LEVELS_WITH_ONE_SNAPSHOT,
};

#[tokio::test]
async fn a_run_that_begins_to_wait_during_the_end_gets_its_notice_at_every_level() {
    for level in LEVELS_WITH_ONE_SNAPSHOT {
        let fx = TaskSendFixture::new().await;
        let client = crate::test_support::connect(fx.pool.url()).await;
        let route = default_isolated_route(&fx, &client).await;
        let task = send_plain(&fx, "plain_task", br#"{"n":1}"#).await;
        let claimed = claim_attempts(&fx.core, StatementLog::Off, &claim_request(&fx, route, 1))
            .await
            .expect("claim")
            .claimed;
        let waiter = crate::test_support::connect(fx.pool.url()).await;
        let entry_lock = format!(
            "SELECT 1 FROM horsies.horsies_attempt_queue \
             WHERE task_run_id = '{task}' FOR KEY SHARE"
        );
        begin_to_wait(&waiter, &entry_lock, task, 1, 1).await;
        let pool = pool_at_server_level(&client, fx.pool.url(), level).await;

        let (counted, ()) = tokio::join!(
            count_failed_begin(
                &pool,
                StatementLog::Off,
                &claimed[0],
                fx.ids.worker_id,
                "the record does not read",
                Duration::ZERO,
                NoticeDrain::LeaveInOutbox,
            ),
            commit_when_a_session_waits(&client, &waiter),
        );

        assert_eq!(
            counted.expect("the count"),
            FailedBeginOutcome::Ended,
            "{level}"
        );
        assert_eq!(change_notices_of(&client, task).await, 1, "{level}");
    }
}
