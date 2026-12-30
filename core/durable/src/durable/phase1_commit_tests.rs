//! How phase 1 commits when it stores the step limit of a segment: without the wait for the
//! disk when it wrote nothing else, and as the session does when it took an inbox item.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use uuid::Uuid;

use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::graph_harness::DurableBodyFuture;
use perennial_core_store::broker::core_rows::StatementLog;

/// Records the value of `synchronous_commit` at the commit of each transaction that stores a
/// step limit: the trigger is deferred, so it runs in the commit.
const RECORD_THE_COMMITS: &str = "\
    CREATE TABLE public.step_limit_commits (id bigserial, setting text NOT NULL); \
    CREATE FUNCTION public.note_step_limit_commit() RETURNS trigger LANGUAGE plpgsql AS $$ \
    BEGIN \
        INSERT INTO public.step_limit_commits (setting) \
        VALUES (current_setting('synchronous_commit')); \
        RETURN NULL; \
    END $$; \
    CREATE CONSTRAINT TRIGGER note_step_limit_commit \
        AFTER UPDATE ON perennial.perennial_workflow_runs \
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW \
        WHEN (OLD.segment_step_limit IS NULL AND NEW.segment_step_limit IS NOT NULL) \
        EXECUTE FUNCTION public.note_step_limit_commit()";

/// The end of the task step `$2` of the run `$1`, as an item of its inbox.
const ADD_A_STEP_END: &str = "\
    INSERT INTO perennial.perennial_workflow_run_inbox \
        (workflow_run_id, seq, step_seq, kind, outcome_kind) \
    VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), $2, 1, 1)";

/// Runs the next wake-up of the parent run with `body`.
async fn wake_up<F>(fx: &DurableFixture, body: F) -> DurableTurnOutcome
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        body,
    )
    .await
    .expect("the wake-up runs")
    .outcome
}

/// The recorded settings, in the order of the commits.
async fn settings_of_the_commits(fx: &DurableFixture) -> Vec<String> {
    fx.db
        .client()
        .query(
            "SELECT setting FROM public.step_limit_commits ORDER BY id",
            &[],
        )
        .await
        .expect("read the recorded settings")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// Starts a run whose first wake-up records one value and starts a new segment.
async fn run_in_its_second_segment(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let first = wake_up(fx, |ctx| {
        Box::pin(async move {
            let recorded = ctx.record(|| b"\"x\"".to_vec()).await?;
            assert!(matches!(recorded, DurableStepOutcome::Succeeded(_)));
            ctx.new_segment(b"{}".to_vec(), None)
        })
    })
    .await;
    assert!(
        matches!(first, DurableTurnOutcome::NewSegment { .. }),
        "{first:?}"
    );
    run
}

/// Each of two segments begins with an empty inbox: both limits commit without the wait.
#[tokio::test]
async fn a_step_limit_that_is_the_only_write_commits_without_the_wait_for_the_disk() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute(RECORD_THE_COMMITS)
        .await
        .expect("install the commit probe");
    let _run = run_in_its_second_segment(&fx).await;

    let second = wake_up(&fx, |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
    })
    .await;

    assert!(
        matches!(second, DurableTurnOutcome::Completed { .. }),
        "{second:?}"
    );
    assert_eq!(settings_of_the_commits(&fx).await, ["off", "off"]);
}

/// The second segment begins with an inbox item, which phase 1 drops with an event: that
/// write waits for the disk, and the step limit with it.
#[tokio::test]
async fn a_step_limit_beside_an_inbox_item_commits_as_the_session_does() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute(RECORD_THE_COMMITS)
        .await
        .expect("install the commit probe");
    let run = run_in_its_second_segment(&fx).await;
    let added = fx
        .db
        .client()
        .execute(ADD_A_STEP_END, &[&run, &1_i32])
        .await
        .expect("add the inbox item");
    assert_eq!(added, 1);

    let second = wake_up(&fx, |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
    })
    .await;

    assert!(
        matches!(second, DurableTurnOutcome::Completed { .. }),
        "{second:?}"
    );
    assert_eq!(settings_of_the_commits(&fx).await, ["off", "on"]);
}
