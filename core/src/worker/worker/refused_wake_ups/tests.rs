//! Live PostgreSQL tests of the claim turns of a worker that meet a run whose wake-up
//! begin the database refuses each time.

use std::num::NonZeroUsize;

use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::claims::ClaimLimit;
use crate::broker::registries::ExecutionMode;
use crate::catalog::QuarantineReason;
use crate::telemetry::catalog::MetricId;
use crate::telemetry::registry::SampleValue;
use crate::test_support::telemetry::WatchedTelemetry;
use crate::worker::held_ends::{test_held_ends_watched, HELD_ENDS_BYTE_BOUND};
use crate::worker::worker::wake_up_ends::route_tests::{
    coordinator_claiming, fixture, start_with_its_own_priority, CRASH_LIMIT,
};
use crate::worker::worker::WorkerCoordinator;
use crate::workflow_engine::port_tests::support::GraphTestHarness;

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
    /// Every one: the quarantine too.
    EveryUpdate,
}

fn watched_worker(h: &GraphTestHarness, watched: &WatchedTelemetry) -> WorkerCoordinator {
    let held_ends = test_held_ends_watched(SEATS, HELD_ENDS_BYTE_BOUND, watched.telemetry.clone());
    coordinator_claiming(h, held_ends, ClaimLimit::from_constant(4))
}

/// Refuses updates of the row of `run` with the SQLSTATE of a missing privilege.
async fn refuse(h: &GraphTestHarness, client: &Client, run: Uuid, refuses: Refuses) {
    let leaf = h.run_leaf_of(run).await;
    let begin_only = match refuses {
        Refuses::TheBegin => "AND NEW.wake_up_state = 2",
        Refuses::EveryUpdate => "",
    };
    client
        .batch_execute(&format!(
            "CREATE FUNCTION public.refuse_the_run() RETURNS trigger LANGUAGE plpgsql AS $f$ \
             BEGIN RAISE EXCEPTION 'the row of the run is refused' \
                 USING ERRCODE = 'insufficient_privilege'; END $f$; \
             CREATE TRIGGER refuse_the_run BEFORE UPDATE ON horsies.\"{leaf}\" \
             FOR EACH ROW WHEN (NEW.id = '{run}'::uuid {begin_only}) \
             EXECUTE FUNCTION public.refuse_the_run()"
        ))
        .await
        .expect("refuse the updates of the run");
}

/// One claim turn of `worker`, which holds the runs `held`: the runs that it began.
async fn turn(worker: &WorkerCoordinator, held: &[Uuid]) -> Vec<Uuid> {
    let modes = [ExecutionMode::Isolated, ExecutionMode::SharedAsync];
    worker
        .run_wake_up_claim_turn(
            &modes,
            SEATS.get(),
            held.to_vec(),
            &CancellationToken::new(),
        )
        .await
        .expect("a refused begin does not fail the turn")
        .ready_to_dispatch
        .into_iter()
        .map(|begun| begun.workflow_run_id)
        .collect()
}

/// The state of the wake-up entry of `run`, its refused begins in a row, and whether it is
/// due later. `None`: no entry.
async fn entry_of(client: &Client, run: Uuid) -> Option<(i16, i16, bool)> {
    client
        .query_opt(
            "SELECT state, refused_begins, due_at > horsies.horsies_clock_timestamp() \
             FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the entry")
        .map(|row| (row.get(0), row.get(1), row.get(2)))
}

async fn due_now(client: &Client, run: Uuid) {
    let changed = client
        .execute(
            "UPDATE horsies.horsies_wake_up_queue SET due_at = horsies.horsies_now() \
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
            "SELECT quarantine_reason FROM horsies.horsies_workflow_runs WHERE id = $1",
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
    let worker = watched_worker(&h, &watched);
    let refused = start_with_its_own_priority(&h).await;
    refuse(&h, &client, refused, Refuses::TheBegin).await;
    let mut held = Vec::new();
    for count in 1..=CRASH_LIMIT {
        let healthy = start_with_its_own_priority(&h).await;

        assert_eq!(turn(&worker, &held).await, vec![healthy], "turn {count}");

        held.push(healthy);
        if count < CRASH_LIMIT {
            assert_eq!(
                entry_of(&client, refused).await,
                Some((1, count, true)),
                "the entry waits, and the count rises"
            );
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

/// No other wake-up begins, so nothing shows that the cause belongs to the run: it is not
/// counted, more often than the crash limit. It begins when the cause is gone.
#[tokio::test]
async fn refused_begins_of_a_run_alone_in_its_passes_count_nothing() {
    let h = fixture().await;
    let client = h.db.connect().await;
    let watched = WatchedTelemetry::new();
    let worker = watched_worker(&h, &watched);
    let refused = start_with_its_own_priority(&h).await;
    refuse(&h, &client, refused, Refuses::TheBegin).await;
    for _turn in 0..=CRASH_LIMIT {
        assert!(turn(&worker, &[]).await.is_empty());
        assert_eq!(entry_of(&client, refused).await, Some((1, 0, true)));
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

/// A begin ends the row of refused begins.
#[tokio::test]
async fn a_begin_starts_the_count_of_the_refused_begins_again() {
    let h = fixture().await;
    let client = h.db.connect().await;
    let worker = watched_worker(&h, &WatchedTelemetry::new());
    let run = start_with_its_own_priority(&h).await;
    refuse(&h, &client, run, Refuses::TheBegin).await;
    let healthy = start_with_its_own_priority(&h).await;
    assert_eq!(turn(&worker, &[]).await, vec![healthy]);
    assert_eq!(entry_of(&client, run).await, Some((1, 1, true)));
    due_now(&client, run).await;
    client
        .batch_execute("DROP FUNCTION public.refuse_the_run() CASCADE")
        .await
        .expect("remove the cause");

    assert_eq!(turn(&worker, &[healthy]).await, vec![run]);

    let entry = entry_of(&client, run)
        .await
        .map(|(state, refused, _)| (state, refused));
    assert_eq!(entry, Some((2, 0)));
    h.teardown().await;
}

/// The cause refuses the quarantine too: the run stays below the limit, its entry goes back
/// each time, and the healthy runs begin.
#[tokio::test]
async fn a_run_whose_quarantine_is_refused_too_goes_back_and_holds_up_no_other_run() {
    let h = fixture().await;
    let client = h.db.connect().await;
    let worker = watched_worker(&h, &WatchedTelemetry::new());
    let refused = start_with_its_own_priority(&h).await;
    refuse(&h, &client, refused, Refuses::EveryUpdate).await;
    let mut held = Vec::new();
    for count in 1..=CRASH_LIMIT + 1 {
        let healthy = start_with_its_own_priority(&h).await;

        assert_eq!(turn(&worker, &held).await, vec![healthy], "turn {count}");

        held.push(healthy);
        let below_the_limit = count.min(CRASH_LIMIT - 1);
        assert_eq!(
            entry_of(&client, refused).await,
            Some((1, below_the_limit, true)),
            "turn {count}"
        );
        due_now(&client, refused).await;
    }
    assert_eq!(quarantine_reason_of(&client, refused).await, None);
    h.teardown().await;
}

/// The entry of a quarantined run with a deadline stays, and waits for it. The begin at the
/// deadline is refused too, at the limit again: the quarantine answers that the run is
/// quarantined already, and the claim still goes back. The count starts again at each limit.
#[tokio::test]
async fn a_quarantined_run_whose_begin_at_its_deadline_is_refused_gives_its_claim_back() {
    let h = fixture().await;
    let client = h.db.connect().await;
    let worker = watched_worker(&h, &WatchedTelemetry::new());
    let refused = start_with_its_own_priority(&h).await;
    set_deadline(&client, refused, "+ interval '1 hour'").await;
    refuse(&h, &client, refused, Refuses::TheBegin).await;
    let mut held = Vec::new();
    for round in ["to the quarantine", "at the deadline"] {
        for count in 1..=CRASH_LIMIT {
            let healthy = start_with_its_own_priority(&h).await;
            assert_eq!(
                turn(&worker, &held).await,
                vec![healthy],
                "{round}, {count}"
            );
            held.push(healthy);
            let counted = if count < CRASH_LIMIT { count } else { 0 };
            assert_eq!(
                entry_of(&client, refused).await,
                Some((1, counted, true)),
                "{round}, {count}: the entry waits, so it holds no claim and no permit"
            );
            if count == CRASH_LIMIT {
                set_deadline(&client, refused, "").await;
            }
            due_now(&client, refused).await;
        }
        assert_eq!(
            quarantine_reason_of(&client, refused).await,
            Some(QuarantineReason::DatabaseStatementRefused.to_db_code()),
            "{round}"
        );
    }
    h.teardown().await;
}

/// Sets the deadline of `run` to now, moved by `offset`.
async fn set_deadline(client: &Client, run: Uuid, offset: &str) {
    let changed = client
        .execute(
            &format!(
                "UPDATE horsies.horsies_workflow_runs \
                 SET deadline = horsies.horsies_now() {offset} WHERE id = $1"
            ),
            &[&run],
        )
        .await
        .expect("set the deadline");
    assert_eq!(changed, 1);
}
