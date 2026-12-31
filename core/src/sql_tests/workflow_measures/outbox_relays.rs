//! Two workers that relay the outbox of one separate app database at the same
//! time. Both read the same rows oldest first; the transaction that applies a
//! row tries the relay lock of the app database first, so one relay applies
//! at a time, and a relay that meets the lock held ends its pass at once and
//! waits for its next wake (here a pause of [`NEXT_WAKE_PAUSE`]). The
//! measure: the time to relay the same number of rows with one relay and
//! with two, the rows each relay applied, the passes that met the lock held,
//! and the share of samples in which a session of the Perennial database
//! waited for a lock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use super::support::print_measure;
use perennial_core_db::db::{CorePool, IsolationLevel};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::outbox::{
    ensure_app_outbox_schema, outbox_send_in_tx, AppOutbox, FIXTURE_RETENTION,
};
use perennial_core_store::broker::pools::{core_pool_for_test_url, session_core_pool_for_test_url};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::uuid7::mint_task_id_at;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_worker::worker::relay::{
    fetch_app_outbox_page, relay_app_outbox, PassPosition, RelayLockMeeting,
};

/// The rows that each window relays.
const OUTBOX_ROWS: usize = 256;
/// The task that each row sends.
const ROW_TASK: &str = "plain_task";
/// The connections of each app database pool.
const APP_POOL_SIZE: u32 = 6;
/// The passes of one relay loop at most (each answers up to `RELAY_BATCH`,
/// or ends at the relay lock held by the other relay).
const RELAY_PASSES: usize = 10_000;
/// The pause of a relay loop after a pass that met the relay lock held: the
/// wait for its next wake.
const NEXT_WAKE_PAUSE: Duration = Duration::from_millis(2);
/// The interval of the lock wait samples.
const SAMPLE_EVERY: Duration = Duration::from_millis(2);

/// One worker's pools: its Perennial database pool and its app database pool.
struct Relay {
    perennial: CorePool,
    app: CorePool,
}

impl Relay {
    fn new(perennial_url: &str, app_url: &str) -> Self {
        Self {
            perennial: core_pool_for_test_url(perennial_url),
            app: session_core_pool_for_test_url(app_url, APP_POOL_SIZE),
        }
    }
}

/// What one relay loop answered.
#[derive(Debug, Default, Clone, Copy)]
struct RelayTally {
    passes: usize,
    passes_at_the_lock: usize,
    applied: usize,
    already_applied: usize,
    deferred: usize,
    failed: usize,
}

impl RelayTally {
    fn as_json(&self) -> Value {
        json!({
            "passes": self.passes,
            "passes_at_the_lock": self.passes_at_the_lock,
            "applied": self.applied,
            "already_applied": self.already_applied,
            "deferred": self.deferred,
            "failed": self.failed,
        })
    }
}

async fn queue_rows(fx: &TaskSendFixture, relay: &Relay, outbox: &AppOutbox) {
    let base_ms = fx.db_now().await.timestamp_millis();
    let deadline = relay.app.caller_work_deadline();
    let mut conn = checkout_batch(&relay.app, &outbox.statements().fetch_first_page, deadline)
        .await
        .expect("an app database connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    for row in 0..OUTBOX_ROWS {
        let offset = i64::try_from(row).expect("a row number");
        let mut item = TaskSendItem::new(
            ROW_TASK,
            fx.period_14d_class,
            format!("{{\"row\":{row}}}").into_bytes(),
        );
        item.task_run_id = Some(mint_task_id_at(base_ms + offset).expect("a task run id"));
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a send");
        let _call = outbox_send_in_tx(
            &mut tx,
            StatementLog::Off,
            outbox,
            &prepared,
            FIXTURE_RETENTION,
            deadline,
        )
        .await
        .expect("an outbox row");
    }
    tx.commit(deadline).await.expect("commit the outbox rows");
}

async fn outbox_is_empty(relay: &Relay, outbox: &AppOutbox) -> bool {
    fetch_app_outbox_page(
        &relay.app,
        outbox,
        StatementLog::Off,
        PassPosition::Start,
        1,
    )
    .await
    .expect("read the outbox")
    .into_rows()
    .is_empty()
}

/// Runs relay passes until the outbox is empty.
async fn relay_until_empty(relay: &Relay, outbox: &AppOutbox) -> RelayTally {
    let mut tally = RelayTally::default();
    for _ in 0..RELAY_PASSES {
        let report = relay_app_outbox(
            &relay.perennial,
            &relay.app,
            outbox,
            StatementLog::Off,
            None,
            None,
            RELAY_BATCH,
        )
        .await
        .expect("a relay pass");
        tally.passes += 1;
        tally.applied += report.applied;
        tally.already_applied += report.already_applied_cleaned;
        tally.deferred += report.transient_deferred;
        tally.failed += report.failed.len();
        if outbox_is_empty(relay, outbox).await {
            return tally;
        }
        match report.relay_lock {
            RelayLockMeeting::HeldByAnotherRelay { .. } => {
                tally.passes_at_the_lock += 1;
                tokio::time::sleep(NEXT_WAKE_PAUSE).await;
            }
            RelayLockMeeting::NotMet => {}
        }
    }
    panic!("the outbox kept rows after {RELAY_PASSES} passes");
}

/// Samples the sessions of the Perennial database that wait for a lock until
/// `stop`; answers (samples, samples with a waiting session).
async fn sample_lock_waits(url: String, stop: Arc<AtomicBool>) -> (u64, u64) {
    let sampler = perennial_core_store::test_support::connect(&url).await;
    let (mut samples, mut waiting) = (0_u64, 0_u64);
    while !stop.load(Ordering::Relaxed) {
        let waits: i64 = sampler
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND pid <> pg_backend_pid() \
                   AND wait_event_type = 'Lock'",
                &[],
            )
            .await
            .expect("sample the lock waits")
            .get(0);
        samples += 1;
        waiting += u64::from(waits > 0);
        tokio::time::sleep(SAMPLE_EVERY).await;
    }
    (samples, waiting)
}

/// Relays the queued rows with every relay of `relays` at once; answers the
/// time, each relay's tally, and the lock wait samples.
async fn relay_at_once(relays: Vec<Arc<Relay>>, outbox: &AppOutbox, perennial_url: &str) -> Value {
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = tokio::spawn(sample_lock_waits(
        perennial_url.to_owned(),
        Arc::clone(&stop),
    ));
    let started = Instant::now();
    let loops: Vec<_> = relays
        .into_iter()
        .map(|relay| {
            let outbox = outbox.clone();
            tokio::spawn(async move { relay_until_empty(&relay, &outbox).await })
        })
        .collect();
    let mut tallies = Vec::with_capacity(loops.len());
    for relay_loop in loops {
        tallies.push(relay_loop.await.expect("a relay loop").as_json());
    }
    let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
    stop.store(true, Ordering::Relaxed);
    let (samples, waiting) = sampler.await.expect("the lock wait sampler");
    json!({
        "relays": tallies.len(),
        "rows": OUTBOX_ROWS,
        "ms": elapsed_ms,
        "rows_per_s": OUTBOX_ROWS as f64 * 1_000.0 / elapsed_ms,
        "tallies": tallies,
        "lock_wait_samples": waiting,
        "samples": samples,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measure: run alone with --ignored --nocapture"]
async fn two_workers_that_relay_one_outbox_take_turns_under_its_relay_lock() {
    let fx = TaskSendFixture::new().await;
    let app_db = TestDatabase::create_empty().await;
    let outbox = AppOutbox::in_public_schema_without_notice(
        AppDatabaseName::parse("orders_app").expect("an app database name"),
    );
    let first = Arc::new(Relay::new(fx.pool.url(), app_db.url()));
    let second = Arc::new(Relay::new(fx.pool.url(), app_db.url()));
    ensure_app_outbox_schema(&first.app, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    queue_rows(&fx, &first, &outbox).await;
    let one = relay_at_once(vec![Arc::clone(&first)], &outbox, fx.pool.url()).await;
    queue_rows(&fx, &first, &outbox).await;
    let two = relay_at_once(vec![first, second], &outbox, fx.pool.url()).await;
    let relayed: i64 = perennial_core_store::test_support::connect(fx.pool.url())
        .await
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs t JOIN perennial.perennial_task_names n \
             ON n.task_name_id = t.task_name_id WHERE n.name = $1",
            &[&ROW_TASK],
        )
        .await
        .expect("count the relayed runs")
        .get(0);
    assert_eq!(
        relayed,
        i64::try_from(2 * OUTBOX_ROWS).expect("a row count")
    );
    print_measure(&json!({
        "measure": "two_relays_of_one_outbox",
        "side": "core",
        "one_relay": one,
        "two_relays": two,
    }));
    app_db.drop().await;
}
