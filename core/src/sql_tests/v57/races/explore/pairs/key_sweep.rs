//! A keyed send whose key's window passed, against the sweep of the expired
//! key rows. The setup ends the first run of the key and moves the end of its
//! window eight days back, past the seven days of the fixture's request
//! records: the send moves the key row to its new run, and the
//! sweep deletes rows like it.
//!
//! Checks after each order: the send makes a new run; the key has exactly one
//! row, open, and it names that run. A run with no key row would run again at
//! the next send of the key.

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

use super::super::super::task_support::{plain_item, sent};
use super::super::database::{IdleTransactionTimeout, WalkTemplate};
use super::super::walk::{FreezeMoves, WalkBounds};
use super::super::walk_pair::{walk_pair, WalkEnd};
use super::super::{Pair, Release, SessionEnd};
use super::{database_of, walk_plan};
use perennial_core_db::db::step_gate::SessionIndex;
use perennial_core_model::core::task::SendOnce;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode, SendTaskError,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::connect;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_worker::worker::recovery::sweep_expired_keys;

const SESSIONS: &[&str] = &["send", "sweep"];
const SEND_SESSION: SessionIndex = SessionIndex(0);
const SWEEP_SESSION: SessionIndex = SessionIndex(1);

/// The keep window of the first run's key, in seconds.
const KEEP_SECONDS: u64 = 60;
/// The batch of the sweep: the one expired row fits.
const SWEEP_BATCH: i64 = 10;
/// The most orders of the walk. Engine tuning: the walk of these two short
/// paths runs far fewer; the limit only stops a walk whose paths grew.
const ORDER_LIMIT: u64 = 3_000;

/// What one session returned.
#[derive(Debug)]
enum Outcome {
    Send(Result<SendItemOutcome, SendTaskError>),
    Sweep(Result<u64, BrokerError>),
}

/// The second send of the key. It names no run id: each order makes a new one,
/// because a new send with an id that is too old for the server clock is
/// refused, and a walk can take longer than that.
struct KeySweep {
    second: TaskSendItem,
}

impl Pair for KeySweep {
    type Outcome = Outcome;

    fn session_names(&self) -> &'static [&'static str] {
        SESSIONS
    }

    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Outcome> {
        let url = url.to_owned();
        match session {
            SEND_SESSION => {
                let second = prepare_task_send(&self.second, &PrepareSendConfig::default())
                    .expect("a valid second send");
                Box::pin(async move {
                    let pool = core_pool_for_test_url(&url);
                    let answer = send_task(
                        &pool,
                        StatementLog::Off,
                        NoticeDrain::LeaveInOutbox,
                        &second,
                        SendMode::Fresh,
                    )
                    .await;
                    Outcome::Send(answer.map(|answer| answer.item))
                })
            }
            SWEEP_SESSION => Box::pin(async move {
                let pool = core_pool_for_test_url(&url);
                Outcome::Sweep(sweep_expired_keys(&pool, StatementLog::Off, SWEEP_BATCH).await)
            }),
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
            let new_run = match &ends[SEND_SESSION.0] {
                SessionEnd::Returned(Outcome::Send(Ok(SendItemOutcome::Sent {
                    task_run_id,
                    ..
                }))) => Some(*task_run_id),
                other @ (SessionEnd::Returned(_)
                | SessionEnd::Panicked(_)
                | SessionEnd::Stopped(_)
                | SessionEnd::NotRun) => {
                    failed.push(format!("send: ended as {other:?}"));
                    None
                }
            };
            match &ends[SWEEP_SESSION.0] {
                SessionEnd::Returned(Outcome::Sweep(Ok(_deleted))) => {}
                other @ (SessionEnd::Returned(_)
                | SessionEnd::Panicked(_)
                | SessionEnd::Stopped(_)
                | SessionEnd::NotRun) => failed.push(format!("sweep: ended as {other:?}")),
            }
            let rows = observer
                .query(
                    "SELECT subject_id, state FROM perennial.perennial_idempotency_keys",
                    &[],
                )
                .await
                .expect("read the key rows");
            let rows: Vec<(Option<Uuid>, i16)> =
                rows.iter().map(|row| (row.get(0), row.get(1))).collect();
            if rows != [(new_run, 1)] {
                failed.push(format!(
                    "the key rows are {rows:?}, expected one open row of the new run {new_run:?}"
                ));
            }
            failed
        })
    }
}

/// A keyed send and the sweep of the expired key rows, in every order, leave
/// the key with the row of the new run.
#[tokio::test]
async fn a_send_that_moves_an_expired_key_keeps_its_key_row_against_the_sweep() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let observer = connect(fx.pool.url()).await;
    let keyed = |tag: &str| {
        let mut item = plain_item(&fx, tag);
        item.once = Some(SendOnce::new("swept-key", KEEP_SECONDS).expect("a key"));
        item
    };
    let (first, _limit) = sent(&fx, &keyed("first")).await;
    fx.end_task_run_completed(first, fx.period_14d_class).await;
    let moved = observer
        .execute(
            "UPDATE perennial.perennial_idempotency_keys \
             SET expires_at = perennial.perennial_now() - interval '8 days' WHERE subject_id = $1",
            &[&first],
        )
        .await
        .expect("move the end of the window");
    assert_eq!(moved, 1);
    let pair = KeySweep {
        second: keyed("second"),
    };
    let bounds = WalkBounds {
        preemptions: 3,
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
    let report = walk_pair("keyed send x expired key sweep", &pair, &template, plan).await;
    println!("{}", report.text());
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}
