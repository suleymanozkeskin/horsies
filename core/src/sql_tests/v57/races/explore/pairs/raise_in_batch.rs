//! A send batch of two runs of one full limit key, against a raise of the
//! limit's `max_open`. The raise takes no limit key lock, so it can commit
//! between the two arrivals of the batch: the second arrival then gives the
//! first run a place before the batch wrote the entry of that run.
//!
//! Checks after each order: both sessions succeed; each run of the batch holds
//! a place and its entry is claimable, or it has a waiter row and its entry
//! waits. An entry that waits with no waiter row is never moved again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use futures::future::BoxFuture;
use tokio_postgres::Client;
use uuid::Uuid;

use super::super::super::task_support::{limited_item, sent, LIMIT};
use super::super::database::{IdleTransactionTimeout, WalkTemplate};
use super::super::walk::{FreezeMoves, WalkBounds};
use super::super::walk_pair::{walk_pair, WalkEnd};
use super::super::{Pair, Release, SessionEnd};
use super::{database_of, walk_plan};
use perennial_core_db::db::step_gate::SessionIndex;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task_batch, NoticeDrain, SendMode, SendTaskBatchAnswer, SendTaskError,
};
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::broker::run_limits::{
    set_max_open, RunLimitError, SetMaxOpenOutcome, SetMaxOpenRequest,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send_batch, PrepareSendConfig, TaskSendBatch,
};
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::test_support::connect;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

const SESSIONS: &[&str] = &["send batch", "raise"];
const BATCH_SESSION: SessionIndex = SessionIndex(0);
const RAISE_SESSION: SessionIndex = SessionIndex(1);

/// The raised `max_open`: a place for the holder and for each run of the batch.
const RAISED_MAX_OPEN: i32 = 5;
/// The most orders of the walk. Engine tuning: the walk of these two short
/// paths runs far fewer; the limit only stops a walk whose paths grew.
const ORDER_LIMIT: u64 = 3_000;

/// What one session returned.
#[derive(Debug)]
enum Outcome {
    Batch(Result<SendTaskBatchAnswer, SendTaskError>),
    Raise(Result<SetMaxOpenOutcome, RunLimitError>),
}

/// The batch, and the run that holds the place of the limit before it. The
/// items name no ids: each order makes the ids of its batch and of its
/// command. A new send with an id that is too old for the server clock is
/// refused, and a walk can take longer than that.
struct RaiseInBatch {
    batch: TaskSendBatch,
    holder: Uuid,
}

impl Pair for RaiseInBatch {
    type Outcome = Outcome;

    fn session_names(&self) -> &'static [&'static str] {
        SESSIONS
    }

    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Outcome> {
        let url = url.to_owned();
        match session {
            BATCH_SESSION => {
                let batch = prepare_task_send_batch(&self.batch, &PrepareSendConfig::default())
                    .expect("a valid batch");
                Box::pin(async move {
                    let pool = core_pool_for_test_url(&url);
                    let answer = send_task_batch(
                        &pool,
                        StatementLog::Off,
                        NoticeDrain::LeaveInOutbox,
                        &batch,
                        SendMode::Fresh,
                    )
                    .await;
                    Outcome::Batch(answer)
                })
            }
            RAISE_SESSION => {
                let raise = SetMaxOpenRequest {
                    command_id: mint_task_id().expect("a command id"),
                    limit_name: LIMIT.to_owned(),
                    new_max_open: RAISED_MAX_OPEN,
                    operator_reason: "a race test".to_owned(),
                };
                Box::pin(async move {
                    let pool = core_pool_for_test_url(&url);
                    Outcome::Raise(set_max_open(&pool, StatementLog::Off, &raise).await)
                })
            }
            SessionIndex(other) => panic!("the pair has two sessions, not session {other}"),
        }
    }

    fn check<'a>(
        &'a self,
        observer: &'a Client,
        ends: &'a [SessionEnd<Outcome>],
        _releases: &'a [Release],
    ) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move {
            let mut failed = Vec::new();
            for (name, end) in SESSIONS.iter().zip(ends) {
                match end {
                    SessionEnd::Returned(Outcome::Batch(Ok(_)) | Outcome::Raise(Ok(_))) => {}
                    other @ (SessionEnd::Returned(_)
                    | SessionEnd::Panicked(_)
                    | SessionEnd::Stopped(_)
                    | SessionEnd::NotRun) => failed.push(format!("{name}: ended as {other:?}")),
                }
            }
            let rows = observer
                .query(
                    "SELECT q.state, \
                            EXISTS (SELECT 1 FROM perennial.perennial_run_limit_places p \
                                    WHERE p.holder_id = q.task_run_id) AS holds, \
                            EXISTS (SELECT 1 FROM perennial.perennial_run_limit_waiters w \
                                    WHERE w.subject_id = q.task_run_id) AS waits \
                     FROM perennial.perennial_attempt_queue q WHERE q.task_run_id <> $1",
                    &[&self.holder],
                )
                .await
                .expect("read the entries of the batch");
            if rows.len() != self.batch.items.len() {
                failed.push(format!(
                    "{} entries of {} runs",
                    rows.len(),
                    self.batch.items.len()
                ));
            }
            for row in &rows {
                let entry: (i16, bool, bool) = (row.get(0), row.get(1), row.get(2));
                if !matches!(entry, (1, true, false) | (6, false, true)) {
                    failed.push(format!(
                        "an entry of the batch has (state, holds a place, waiter row) = {entry:?}"
                    ));
                }
            }
            failed
        })
    }
}

/// A batch of two limited sends and a raise of the limit leave no run of the
/// batch that waits and is in no line. The walk stops each session at each of
/// its steps once and runs the other one there.
#[tokio::test]
async fn a_raise_between_two_arrivals_of_a_batch_leaves_no_run_that_waits_in_no_line() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let observer = connect(fx.pool.url()).await;
    let (holder, _holds) = sent(&fx, &limited_item(&fx, "holder")).await;
    let pair = RaiseInBatch {
        batch: TaskSendBatch {
            items: vec![limited_item(&fx, "first"), limited_item(&fx, "second")],
        },
        holder,
    };
    let bounds = WalkBounds {
        preemptions: 1,
        freezes: FreezeMoves::Off,
    };
    let url = fx.pool.url().to_owned();
    let plan = walk_plan(
        &observer,
        &url,
        bounds,
        IdleTransactionTimeout::ServerValue,
        ORDER_LIMIT,
        WalkEnd::AllOrders,
    )
    .await;
    fx.core.close();
    drop(observer);
    let template = WalkTemplate::seal(database_of(&url)).await;
    let report = walk_pair("send batch x raise of max_open", &pair, &template, plan).await;
    println!("{}", report.text());
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}
