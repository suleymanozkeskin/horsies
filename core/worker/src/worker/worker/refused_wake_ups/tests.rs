//! Live PostgreSQL tests of the claim turns of a worker that meet a run whose wake-up
//! begin the database refuses each time.

use std::collections::HashSet;
use std::num::NonZeroUsize;

use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::held_ends::{test_held_ends_watched, HELD_ENDS_BYTE_BOUND};
use crate::worker::worker::wake_up_ends::route_tests::{
    coordinator_claiming, fixture, start_with_its_own_priority, CRASH_LIMIT,
};
use crate::worker::worker::WorkerCoordinator;
use crate::worker_test_support::telemetry::WatchedTelemetry;
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_telemetry::telemetry::catalog::MetricId;
use perennial_core_telemetry::telemetry::registry::SampleValue;

/// The free seats of a turn: room for the refused run and a healthy one.
const SEATS: NonZeroUsize = match NonZeroUsize::new(4) {
    Some(seats) => seats,
    None => panic!("4 is not zero"),
};

/// Which updates of the row of the run the database refuses.
#[derive(Clone, Copy)]
enum Refuses {
    /// The begin of a wake-up only.
    TheBegin,
    /// The begin and the quarantine, and not the count.
    TheBeginAndTheQuarantine,
    /// Every one: the count and the quarantine too.
    EveryUpdate,
}

async fn watched_worker(h: &GraphTestHarness, watched: &WatchedTelemetry) -> WorkerCoordinator {
    let held_ends = test_held_ends_watched(SEATS, HELD_ENDS_BYTE_BOUND, watched.telemetry.clone());
    coordinator_claiming(h, held_ends, ClaimLimit::from_constant(4)).await
}

/// Refuses updates of the row of `run` with the SQLSTATE of a missing privilege.
async fn refuse(h: &GraphTestHarness, client: &Client, run: Uuid, refuses: Refuses) {
    let leaf = h.run_leaf_of(run).await;
    let of_these = match refuses {
        Refuses::TheBegin => "AND NEW.wake_up_state = 2",
        Refuses::TheBeginAndTheQuarantine => "AND (NEW.wake_up_state = 2 OR NEW.state = 3)",
        Refuses::EveryUpdate => "",
    };
    client
        .batch_execute(&format!(
            "CREATE FUNCTION public.refuse_the_run() RETURNS trigger LANGUAGE plpgsql AS $f$ \
             BEGIN RAISE EXCEPTION 'the row of the run is refused' \
                 USING ERRCODE = 'insufficient_privilege'; END $f$; \
             CREATE TRIGGER refuse_the_run BEFORE UPDATE ON perennial.\"{leaf}\" \
             FOR EACH ROW WHEN (NEW.id = '{run}'::uuid {of_these}) \
             EXECUTE FUNCTION public.refuse_the_run()"
        ))
        .await
        .expect("refuse the updates of the run");
}

/// One claim turn of `worker`, which holds the runs `held`: the runs that it began.
async fn turn(worker: &WorkerCoordinator, held: &[Uuid]) -> Vec<Uuid> {
    let modes = [ExecutionMode::Isolated, ExecutionMode::SharedAsync];
    let mut begun = Vec::new();
    let _turn = worker
        .run_wake_up_claim_turn(
            &modes,
            SEATS.get(),
            held.to_vec(),
            &CancellationToken::new(),
            |wake_up| begun.push(wake_up.workflow_run_id),
        )
        .await
        .expect("a refused begin does not fail the turn");
    begun
}

/// The state of the wake-up entry of `run`, and whether it is due later. `None`: no entry.
async fn entry_of(client: &Client, run: Uuid) -> Option<(i16, bool)> {
    client
        .query_opt(
            "SELECT state, due_at > perennial.perennial_clock_timestamp() \
             FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the entry")
        .map(|row| (row.get(0), row.get(1)))
}

/// The entry of `run` waits for a later time, so it holds no claim and no permit.
const WAITS: Option<(i16, bool)> = Some((1, true));

/// The failed wake-ups in a row of `run`.
async fn crash_count_of(client: &Client, run: Uuid) -> i16 {
    client
        .query_one(
            "SELECT wake_up_crash_count FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the crash count")
        .get(0)
}

/// The wake-up records of `run`.
async fn wake_up_records_of(client: &Client, run: Uuid) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count the wake-up records")
        .get(0)
}

async fn due_now(client: &Client, run: Uuid) {
    let changed = client
        .execute(
            "UPDATE perennial.perennial_wake_up_queue SET due_at = perennial.perennial_now() \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("make the entry due");
    assert_eq!(changed, 1, "the entry waits");
}

async fn quarantine_reason_of(client: &Client, run: Uuid) -> Option<i16> {
    client
        .query_one(
            "SELECT quarantine_reason FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the run")
        .get(0)
}

fn refusals_in_the_metric(watched: &WatchedTelemetry) -> Vec<(Vec<String>, SampleValue)> {
    watched.counted_series(MetricId::WorkflowWakeUpBeginsRefused)
}

/// Each turn begins a healthy run too, so each refusal counts, and the last one quarantines
/// the run with the refused statement.
#[tokio::test]
async fn refused_begins_beside_other_wake_ups_quarantine_the_run_at_the_crash_limit() {
    let h = fixture().await;
    let client = h.db.connect().await;
    let watched = WatchedTelemetry::new();
    let worker = watched_worker(&h, &watched).await;
    let refused = start_with_its_own_priority(&h).await;
    refuse(&h, &client, refused, Refuses::TheBegin).await;
    let mut held = Vec::new();
    for count in 1..=CRASH_LIMIT {
        let healthy = start_with_its_own_priority(&h).await;

        assert_eq!(turn(&worker, &held).await, vec![healthy], "turn {count}");

        held.push(healthy);
        if count < CRASH_LIMIT {
            assert_eq!(entry_of(&client, refused).await, WAITS);
            assert_eq!(crash_count_of(&client, refused).await, count);
            assert_eq!(quarantine_reason_of(&client, refused).await, None);
            due_now(&client, refused).await;
        }
    }
    assert_eq!(
        quarantine_reason_of(&client, refused).await,
        Some(QuarantineReason::DatabaseStatementRefused.to_db_code())
    );
    assert_eq!(entry_of(&client, refused).await, None);
    assert_eq!(
        crash_count_of(&client, refused).await,
        CRASH_LIMIT - 1,
        "the quarantine is written in place of the last count"
    );
    assert_eq!(
        wake_up_records_of(&client, refused).await,
        0,
        "no wake-up of the run began"
    );
    let refusals = u64::try_from(CRASH_LIMIT).expect("a count");
    assert_eq!(
        refusals_in_the_metric(&watched),
        vec![(vec!["42501".to_owned()], SampleValue::Counter(refusals))]
    );
    h.teardown().await;
}

/// No other wake-up begins, so nothing shows that the cause belongs to the run: it is not
/// counted, more often than the crash limit. It begins when the cause is gone.
#[tokio::test]
async fn refused_begins_of_a_run_alone_in_its_passes_count_nothing() {
    let h = fixture().await;
    let client = h.db.connect().await;
    let watched = WatchedTelemetry::new();
    let worker = watched_worker(&h, &watched).await;
    let refused = start_with_its_own_priority(&h).await;
    refuse(&h, &client, refused, Refuses::TheBegin).await;
    for _turn in 0..=CRASH_LIMIT {
        assert!(turn(&worker, &[]).await.is_empty());
        assert_eq!(entry_of(&client, refused).await, WAITS);
        assert_eq!(crash_count_of(&client, refused).await, 0);
        due_now(&client, refused).await;
    }
    let refusals = u64::try_from(CRASH_LIMIT + 1).expect("a count");
    assert_eq!(
        refusals_in_the_metric(&watched),
        vec![(vec!["42501".to_owned()], SampleValue::Counter(refusals))]
    );
    client
        .batch_execute("DROP FUNCTION public.refuse_the_run() CASCADE")
        .await
        .expect("remove the cause");
    assert_eq!(turn(&worker, &[]).await, vec![refused]);
    h.teardown().await;
}

/// The refusal counts with every other failed wake-up of the run: after `CRASH_LIMIT - 1`
/// of them, one refused begin quarantines the run, and the refusal is the reason.
#[tokio::test]
async fn one_refused_begin_after_other_failed_wake_ups_reaches_the_crash_limit() {
    let h = fixture().await;
    let client = h.db.connect().await;
    let worker = watched_worker(&h, &WatchedTelemetry::new()).await;
    let run = start_with_its_own_priority(&h).await;
    let changed = client
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET wake_up_crash_count = $2 WHERE id = $1",
            &[&run, &(CRASH_LIMIT - 1)],
        )
        .await
        .expect("the failed wake-ups before");
    assert_eq!(changed, 1);
    refuse(&h, &client, run, Refuses::TheBegin).await;
    let healthy = start_with_its_own_priority(&h).await;

    assert_eq!(turn(&worker, &[]).await, vec![healthy]);

    assert_eq!(
        quarantine_reason_of(&client, run).await,
        Some(QuarantineReason::DatabaseStatementRefused.to_db_code())
    );
    h.teardown().await;
}

/// A wake-up that begins keeps the count, as after every other failed wake-up: only an end
/// that ran well sets it to 0.
#[tokio::test]
async fn a_begin_keeps_the_count_of_the_refused_begins() {
    let h = fixture().await;
    let client = h.db.connect().await;
    let worker = watched_worker(&h, &WatchedTelemetry::new()).await;
    let run = start_with_its_own_priority(&h).await;
    refuse(&h, &client, run, Refuses::TheBegin).await;
    let healthy = start_with_its_own_priority(&h).await;
    assert_eq!(turn(&worker, &[]).await, vec![healthy]);
    assert_eq!(crash_count_of(&client, run).await, 1);
    due_now(&client, run).await;
    client
        .batch_execute("DROP FUNCTION public.refuse_the_run() CASCADE")
        .await
        .expect("remove the cause");

    assert_eq!(turn(&worker, &[healthy]).await, vec![run]);

    assert_eq!(crash_count_of(&client, run).await, 1);
    h.teardown().await;
}

/// Turns of a run whose updates the database refuses, beside a healthy run each time: the
/// entry goes back each time, the healthy runs begin, and the count stays at `highest`.
async fn turns_past_the_limit_without_a_quarantine(refuses: Refuses, highest: i16) {
    let h = fixture().await;
    let client = h.db.connect().await;
    let worker = watched_worker(&h, &WatchedTelemetry::new()).await;
    let refused = start_with_its_own_priority(&h).await;
    refuse(&h, &client, refused, refuses).await;
    let mut held = Vec::new();
    for count in 1..=CRASH_LIMIT + 1 {
        let healthy = start_with_its_own_priority(&h).await;

        assert_eq!(turn(&worker, &held).await, vec![healthy], "turn {count}");

        held.push(healthy);
        assert_eq!(entry_of(&client, refused).await, WAITS, "turn {count}");
        assert_eq!(
            crash_count_of(&client, refused).await,
            count.min(highest),
            "turn {count}"
        );
        due_now(&client, refused).await;
    }
    assert_eq!(quarantine_reason_of(&client, refused).await, None);
    h.teardown().await;
}

#[tokio::test]
async fn a_run_whose_quarantine_is_refused_too_stays_one_below_the_limit() {
    turns_past_the_limit_without_a_quarantine(Refuses::TheBeginAndTheQuarantine, CRASH_LIMIT - 1)
        .await;
}

#[tokio::test]
async fn a_run_whose_every_update_is_refused_counts_nothing_and_comes_back() {
    turns_past_the_limit_without_a_quarantine(Refuses::EveryUpdate, 0).await;
}

/// The entry of a quarantined run with a deadline stays, and waits for it. The begin at the
/// deadline is refused too, at the limit again: the quarantine answers that the run is
/// quarantined already, and the claim still goes back.
#[tokio::test]
async fn a_quarantined_run_whose_begin_at_its_deadline_is_refused_gives_its_claim_back() {
    let h = fixture().await;
    let client = h.db.connect().await;
    let worker = watched_worker(&h, &WatchedTelemetry::new()).await;
    let refused = start_with_its_own_priority(&h).await;
    set_deadline(&client, refused, "+ interval '1 hour'").await;
    refuse(&h, &client, refused, Refuses::TheBegin).await;
    let mut held = Vec::new();
    for count in 1..=CRASH_LIMIT + 1 {
        let healthy = start_with_its_own_priority(&h).await;

        assert_eq!(turn(&worker, &held).await, vec![healthy], "turn {count}");

        held.push(healthy);
        assert_eq!(entry_of(&client, refused).await, WAITS, "turn {count}");
        assert_eq!(
            crash_count_of(&client, refused).await,
            count.min(CRASH_LIMIT - 1)
        );
        let quarantined =
            (count >= CRASH_LIMIT).then(|| QuarantineReason::DatabaseStatementRefused.to_db_code());
        assert_eq!(
            quarantine_reason_of(&client, refused).await,
            quarantined,
            "turn {count}"
        );
        if count == CRASH_LIMIT {
            set_deadline(&client, refused, "").await;
        }
        due_now(&client, refused).await;
    }
    h.teardown().await;
}

/// Sets the deadline of `run` to now, moved by `offset`.
async fn set_deadline(client: &Client, run: Uuid, offset: &str) {
    let changed = client
        .execute(
            &format!(
                "UPDATE perennial.perennial_workflow_runs \
                 SET deadline = perennial.perennial_now() {offset} WHERE id = $1"
            ),
            &[&run],
        )
        .await
        .expect("set the deadline");
    assert_eq!(changed, 1);
}

/// Each turn claims a refused run with two healthy runs beside it: both healthy
/// runs begin in every turn, and the refused run is settled and quarantined at
/// the crash limit.
#[tokio::test]
async fn refused_begins_beside_two_healthy_runs_settle_the_refused_and_begin_both_others() {
    let h = fixture().await;
    let client = h.db.connect().await;
    let watched = WatchedTelemetry::new();
    let worker = watched_worker(&h, &watched).await;
    let refused = start_with_its_own_priority(&h).await;
    refuse(&h, &client, refused, Refuses::TheBegin).await;
    let mut held = Vec::new();
    for count in 1..=CRASH_LIMIT {
        let healthy_a = start_with_its_own_priority(&h).await;
        let healthy_b = start_with_its_own_priority(&h).await;

        let begun: HashSet<Uuid> = turn(&worker, &held).await.into_iter().collect();
        assert_eq!(begun, HashSet::from([healthy_a, healthy_b]), "turn {count}");

        held.push(healthy_a);
        held.push(healthy_b);
        if count < CRASH_LIMIT {
            assert_eq!(entry_of(&client, refused).await, WAITS);
            assert_eq!(crash_count_of(&client, refused).await, count);
            assert_eq!(quarantine_reason_of(&client, refused).await, None);
            due_now(&client, refused).await;
        }
    }
    assert_eq!(
        quarantine_reason_of(&client, refused).await,
        Some(QuarantineReason::DatabaseStatementRefused.to_db_code())
    );
    assert_eq!(entry_of(&client, refused).await, None);
    let refusals = u64::try_from(CRASH_LIMIT).expect("a count");
    assert_eq!(
        refusals_in_the_metric(&watched),
        vec![(vec!["42501".to_owned()], SampleValue::Counter(refusals))]
    );
    h.teardown().await;
}
