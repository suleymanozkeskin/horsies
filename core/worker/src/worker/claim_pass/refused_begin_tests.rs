//! Live PostgreSQL tests of a claimed task run whose begin the database refuses.
//! A refusal with a code that a value of the run's own row gives counts one failed
//! begin at each claim whose pass began another run, and the run ends at its
//! `max_attempts`. In a pass that began no run, and for every other refusal, nothing
//! is counted: the run waits, and the pass says so once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use tokio_postgres::Client;
use uuid::Uuid;

use super::unreadable_record_tests::{
    begun, due_now, end_of, entry_of, pass_of, sent_run, PLAIN_TASK,
};
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode};
use perennial_core_store::test_support::task_send_fixture::{TaskSendFixture, RETRYING_TASK};
use perennial_core_store::test_support::LogCapture;

const THE_REFUSAL: &str = "the row of the run is refused";

/// Refuses each begin of the runs of `task` with `sqlstate`, until [`allow_the_begins`] or
/// the next call: the fixtures of one test share a database.
async fn refuse_the_begins_of(fx: &TaskSendFixture, client: &Client, task: &str, sqlstate: &str) {
    let task_name_id = fx.ids.task_names[task];
    client
        .batch_execute(&format!(
            "DROP FUNCTION IF EXISTS public.refuse_the_begin CASCADE; \
             CREATE FUNCTION public.refuse_the_begin() RETURNS trigger \
             LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION '{THE_REFUSAL}' USING ERRCODE = '{sqlstate}'; END $$; \
             CREATE TRIGGER refuse_the_begins BEFORE UPDATE ON perennial.perennial_attempt_queue \
             FOR EACH ROW WHEN (OLD.state = 2 AND NEW.state = 3 \
                 AND NEW.task_name_id = {task_name_id}) \
             EXECUTE FUNCTION public.refuse_the_begin()"
        ))
        .await
        .expect("refuse the begins of a task");
}

async fn allow_the_begins(client: &Client) {
    client
        .batch_execute("DROP TRIGGER refuse_the_begins ON perennial.perennial_attempt_queue")
        .await
        .expect("allow the begins again");
}

/// The run has three attempts. The run that each pass claims with it begins.
#[tokio::test]
async fn a_run_whose_row_refuses_its_begin_ends_after_its_attempts() {
    for sqlstate in ["22008", "23514", "23502"] {
        let fx = TaskSendFixture::new().await;
        let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
        refuse_the_begins_of(&fx, &client, RETRYING_TASK, sqlstate).await;
        let refused = sent_run(&fx, RETRYING_TASK).await;
        for failed in 1..=3_i16 {
            let good = sent_run(&fx, PLAIN_TASK).await;

            let pass = pass_of(&fx, None).await;

            assert_eq!(begun(&pass), vec![good], "{sqlstate}");
            assert_eq!(pass.refused_task_run_ids, vec![refused], "{sqlstate}");
            assert!(pass.refused_begins.is_empty(), "{sqlstate}");
            assert!(pass.unbegun.is_empty(), "{sqlstate}");
            if failed < 3 {
                assert_eq!(
                    entry_of(&client, refused).await,
                    Some((1, 1, failed)),
                    "{sqlstate}: the run waits, its attempt is the first, the count rises"
                );
                due_now(&client, refused).await;
            }
        }
        let (outcome, ended_by, code, message, names_an_attempt) = end_of(&client, refused).await;
        assert_eq!(
            (outcome, ended_by, code.as_str()),
            (
                2,
                AttemptEndedBy::TaskRunBeginRefused.to_db_code(),
                BuiltInCode::TaskRunBeginRefused.as_str()
            )
        );
        assert!(
            message.contains(&format!("SQLSTATE {sqlstate}: {THE_REFUSAL}")),
            "{message}"
        );
        assert!(!names_an_attempt);
        assert_eq!(entry_of(&client, refused).await, None);
    }
}

/// A cause that refuses every run, with a code that a value of a row gives too: no pass
/// begins a run, so no run is counted, also one with a single attempt. The first pass
/// that begins another run counts the refusal, and that run ends.
#[tokio::test]
async fn a_refusal_counts_only_in_a_pass_that_began_another_run() {
    for sqlstate in ["22008", "23514", "23502"] {
        let fx = TaskSendFixture::new().await;
        let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
        refuse_the_begins_of(&fx, &client, PLAIN_TASK, sqlstate).await;
        let runs = [
            sent_run(&fx, PLAIN_TASK).await,
            sent_run(&fx, PLAIN_TASK).await,
        ];
        for _claim in 0..3 {
            let mut pass = pass_of(&fx, None).await;

            assert!(begun(&pass).is_empty(), "{sqlstate}");
            assert!(pass.refused_task_run_ids.is_empty(), "{sqlstate}");
            assert_eq!(
                pass.refused_begins,
                BTreeMap::from([(sqlstate.to_owned(), 2)])
            );
            assert_eq!(
                pass.unbegun.len(),
                2,
                "{sqlstate}: the worker releases both"
            );
            for given_back in pass.unbegun.drain(..) {
                release(&fx, given_back.claimed.task_run_id).await;
            }
            for run in runs {
                assert_eq!(entry_of(&client, run).await, Some((1, 1, 0)), "{sqlstate}");
            }
        }
        let good = sent_run(&fx, RETRYING_TASK).await;

        let pass = pass_of(&fx, None).await;

        assert_eq!(begun(&pass), vec![good], "{sqlstate}");
        assert_eq!(pass.refused_task_run_ids.len(), 2, "{sqlstate}");
        assert!(pass.refused_begins.is_empty(), "{sqlstate}");
        for run in runs {
            let (_, ended_by, ..) = end_of(&client, run).await;
            assert_eq!(ended_by, AttemptEndedBy::TaskRunBeginRefused.to_db_code());
        }
    }
}

/// Each pass meets the refusal again, more often than the run has attempts. The run
/// begins in its first attempt when the cause is gone.
#[tokio::test]
async fn a_refusal_that_is_not_of_the_row_ends_no_run() {
    for sqlstate in ["42501", "23505", "55P03"] {
        let fx = TaskSendFixture::new().await;
        let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
        refuse_the_begins_of(&fx, &client, PLAIN_TASK, sqlstate).await;
        let run = sent_run(&fx, PLAIN_TASK).await;
        for _claim in 0..4 {
            let mut pass = pass_of(&fx, None).await;

            assert!(begun(&pass).is_empty(), "{sqlstate}");
            assert_eq!(
                pass.refused_begins,
                BTreeMap::from([(sqlstate.to_owned(), 1)])
            );
            assert!(pass.refused_task_run_ids.is_empty(), "{sqlstate}");
            assert_eq!(pass.unbegun.len(), 1, "{sqlstate}: the worker releases it");
            for given_back in pass.unbegun.drain(..) {
                release(&fx, given_back.claimed.task_run_id).await;
            }
            assert_eq!(entry_of(&client, run).await, Some((1, 1, 0)), "{sqlstate}");
        }
        allow_the_begins(&client).await;

        let pass = pass_of(&fx, None).await;

        assert_eq!(begun(&pass), vec![run], "{sqlstate}");
    }
}

/// Puts the claimed attempt of `run` back to waiting, due now, as the worker does.
pub(super) async fn release(fx: &TaskSendFixture, run: Uuid) {
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let released: String = client
        .query_one(
            "SELECT perennial.perennial_release_attempt(task_run_id, worker_id, claim_generation) \
             FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("release the claim")
        .get(0);
    assert_eq!(released, "RELEASED");
}

/// Three runs meet one refusal in one pass: one line names the SQLSTATE and the
/// number of the attempts.
#[tokio::test]
async fn a_pass_logs_its_refused_begins_in_one_line() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    refuse_the_begins_of(&fx, &client, PLAIN_TASK, "42501").await;
    for _run in 0..3 {
        let _sent = sent_run(&fx, PLAIN_TASK).await;
    }
    let capture = LogCapture::new();
    let guard = capture.set_default();

    let pass = pass_of(&fx, None).await;

    drop(guard);
    assert_eq!(
        pass.refused_begins,
        BTreeMap::from([("42501".to_owned(), 3)])
    );
    let lines = capture.lines_starting(
        tracing::Level::WARN,
        "the database refused the begin of 3 claimed attempt(s) (42501: 3)",
    );
    assert_eq!(lines.len(), 1, "{:?}", capture.events());
}
