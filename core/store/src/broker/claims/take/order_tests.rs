//! Live PostgreSQL tests of the four take statements (attempts and wake-ups,
//! each with and without a tight queue cap) over several routes of one
//! priority level: the oldest due entries come first, whatever their routes,
//! and a take locks only the entries that it takes, so a worker that claims
//! at the same moment gets the next ones.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use std::collections::BTreeMap;
use std::time::Duration;

use uuid::Uuid;

use super::{
    AttemptsPass, ClaimAttemptsRequest, ClaimKind, ClaimRouteInput, PassRoute, TakeBindings,
};
use crate::broker::claims::SkippedTaskNameIds;
use crate::broker::core_rows::{checkout_batch, query_in, StatementLog};
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::registries::WorkerRegistration;
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::test_support::registries::registration_of;
use crate::test_support::task_send_fixture::{TaskSendFixture, RETRYING_TASK};

use perennial_core_db::db::{CorePool, IsolationLevel, PooledConnection};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::task::execution::ExecutionMode;

/// How many entries one take asks for.
const TAKEN_AT_ONCE: usize = 4;
/// The limit of each queue in the form with a tight queue cap.
const QUEUE_CAP: usize = 3;
/// The entries of each route. The first claim could lock all of them if it
/// locked up to its limits in every route.
const DUE_IN_EACH_ROUTE: usize = QUEUE_CAP;
/// The one queue priority of every route in these tests.
const QUEUE_PRIORITY: i16 = 50;

/// The two forms of a take statement.
#[derive(Debug, Clone, Copy)]
pub enum Form {
    /// No queue cap is tighter than the limit of the claim.
    Simple,
    /// Each queue gives at most [`QUEUE_CAP`] entries.
    Capped,
}

const FORMS: [Form; 2] = [Form::Simple, Form::Capped];

fn limit() -> ClaimLimit {
    ClaimLimit::try_from(TAKEN_AT_ONCE).expect("a limit above zero")
}

pub fn bindings(form: Form, routes: &[PassRoute]) -> TakeBindings {
    let simple = TakeBindings {
        only_without_permit_pools: false,
        ..TakeBindings::without_permits(routes, limit())
    };
    match form {
        Form::Simple => simple,
        Form::Capped => TakeBindings {
            queue_limits: vec![i32::try_from(QUEUE_CAP).expect("a small cap"); routes.len()],
            needs_per_queue_cap: true,
            ..simple
        },
    }
}

/// The entries that one take must give when nothing else claims: the first of
/// `due` (oldest first, each with its queue) inside the limits of `form`.
pub fn first_due(form: Form, due: &[(Uuid, i16)]) -> Vec<Uuid> {
    let cap = match form {
        Form::Simple => TAKEN_AT_ONCE,
        Form::Capped => QUEUE_CAP,
    };
    let mut in_queue: BTreeMap<i16, usize> = BTreeMap::new();
    let mut first = Vec::new();
    for &(id, queue_id) in due {
        let used = in_queue.entry(queue_id).or_default();
        if first.len() < TAKEN_AT_ONCE && *used < cap {
            *used += 1;
            first.push(id);
        }
    }
    first
}

/// How many entries a take gives at least while another take holds the oldest
/// ones and enough entries are due. In the capped form two routes of one queue
/// can fill the places before the cap of the queue drops some of them; the
/// worker then claims again at once, as after every take that is not empty.
fn least_beside_another_take(form: Form) -> usize {
    match form {
        Form::Simple => TAKEN_AT_ONCE,
        Form::Capped => 1,
    }
}

/// Runs the take of `kind` on a transaction of `conn` and hands the ids of the
/// taken entries, in take order, to `after`, while the transaction is open.
/// The transaction then rolls back.
macro_rules! with_open_take {
    ($conn:ident, $pool:expr, $kind:expr, $bindings:expr, $id:ident, |$ids:ident| $after:expr) => {{
        let deadline = $pool.worker_parent_work_deadline();
        let mut tx = $conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let (statement, bound) = $kind.bound($bindings);
        let rows = query_in(&mut tx, StatementLog::Off, &bound, deadline)
            .await
            .expect("the take");
        let taken = $kind.decode(statement, &rows).expect("the taken rows");
        assert!(taken.flags.worker_found, "the worker is live");
        let $ids: Vec<Uuid> = taken.claimed.iter().map(|entry| entry.$id).collect();
        $after;
        crate::broker::core_rows::roll_back(tx, deadline)
            .await
            .expect("roll back");
    }};
}

async fn connection(pool: &CorePool) -> PooledConnection {
    checkout_batch(
        pool,
        &super::LOCK_LIVE_WORKER_FOR_SHARE,
        pool.worker_parent_work_deadline(),
    )
    .await
    .expect("a connection")
}

/// Three attempt routes of one level: two execution modes of the default
/// queue, and a second queue. The entries become due in turn, the route with
/// the highest id first.
async fn due_attempts(
    fx: &TaskSendFixture,
    rounds: usize,
) -> (Vec<ClaimRouteInput>, Vec<(Uuid, i16)>) {
    let client = crate::test_support::connect(fx.pool.url()).await;
    let mut routes = Vec::new();
    for (task, queue, mode) in [
        ("plain_task", "default", ExecutionMode::Isolated),
        ("shared_task", "default", ExecutionMode::SharedAsync),
        (RETRYING_TASK, "secondary", ExecutionMode::Isolated),
    ] {
        let queue_id = fx.ids.queues[queue];
        let route_id: i32 = client
            .query_one(
                "SELECT route_id FROM perennial.perennial_claim_routes \
                 WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
                &[&queue_id, &mode.to_db_code()],
            )
            .await
            .expect("the route")
            .get(0);
        let route = ClaimRouteInput {
            route_id,
            queue_id,
            queue_priority: QUEUE_PRIORITY,
            execution_mode: mode,
        };
        routes.push((task, route));
    }
    routes.sort_by_key(|(_, route)| std::cmp::Reverse(route.route_id));
    let mut due = Vec::new();
    for round in 0..rounds {
        for (task, route) in &routes {
            let item =
                TaskSendItem::new(*task, fx.period_14d_class, format!("{round}").into_bytes());
            let prepared =
                prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare the send");
            let sent = send_task(
                &fx.core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
            .expect("the send");
            let SendItemOutcome::Sent { task_run_id, .. } = sent.item else {
                panic!("the send makes a run: {:?}", sent.item)
            };
            due.push((task_run_id, route.queue_id));
        }
    }
    (routes.into_iter().map(|(_, route)| route).collect(), due)
}

async fn attempts_request(
    fx: &TaskSendFixture,
    routes: Vec<ClaimRouteInput>,
) -> ClaimAttemptsRequest {
    ClaimAttemptsRequest {
        registration: crate::test_support::registries::registration_of(&fx.core, fx.ids.worker_id)
            .await,
        routes,
        limit: limit(),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    }
}

/// Runs the take of `$kind` in both forms: alone, it gives the oldest due
/// entries in order; while it is open, a second take gives other entries.
macro_rules! assert_order_and_locks {
    ($pool:expr, $kind:expr, $due:expr, $id:ident) => {{
        for form in FORMS {
            let bindings = bindings(form, &$kind.routes());
            let wanted = first_due(form, $due);
            let mut first = connection($pool).await;
            let mut second = connection($pool).await;
            with_open_take!(first, $pool, $kind, &bindings, $id, |taken| {
                assert_eq!(taken, wanted, "{form:?}: the oldest due entries, in order");
                with_open_take!(second, $pool, $kind, &bindings, $id, |next| {
                    assert!(
                        next.len() >= least_beside_another_take(form),
                        "{form:?}: a worker that claims at the same moment gets {} entries",
                        next.len()
                    );
                    assert!(next.iter().all(|id| !taken.contains(id)), "{form:?}");
                });
            });
        }
    }};
}

/// Promise C2: queue priority, task priority, due time, id. The routes of a
/// queue (its execution modes) and the queues of one priority are one level.
#[tokio::test]
async fn attempts_of_several_routes_are_taken_by_due_time_and_leave_the_rest_unlocked() {
    let fx = TaskSendFixture::new().await;
    let (routes, due) = due_attempts(&fx, DUE_IN_EACH_ROUTE).await;
    let request = attempts_request(&fx, routes).await;
    let pass = AttemptsPass::new(&request, 60_000_000);
    assert_order_and_locks!(&fx.core, pass, &due, task_run_id);
}

/// The oldest entries are all on one route, and another worker holds them:
/// the take goes on with the other routes and does not come back empty.
#[tokio::test]
async fn a_take_whose_first_entries_are_held_goes_on_with_the_other_routes() {
    let fx = TaskSendFixture::new().await;
    let (routes, due) = due_attempts(&fx, DUE_IN_EACH_ROUTE).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let held_queue = fx.ids.queues["secondary"];
    let held: Vec<Uuid> = due
        .iter()
        .filter(|(_, queue_id)| *queue_id == held_queue)
        .map(|(id, _)| *id)
        .collect();
    let _ = client
        .execute(
            "UPDATE perennial.perennial_attempt_queue \
             SET due_at = due_at - interval '1 hour' WHERE task_run_id = ANY($1)",
            &[&held],
        )
        .await
        .expect("make the entries of one route the oldest");
    client.batch_execute("BEGIN").await.expect("begin");
    let locked = client
        .query(
            "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = ANY($1) FOR UPDATE",
            &[&held],
        )
        .await
        .expect("hold the oldest entries");
    assert_eq!(locked.len(), QUEUE_CAP);

    let request = attempts_request(&fx, routes).await;
    let pass = AttemptsPass::new(&request, 60_000_000);
    for (form, wanted) in [(Form::Simple, TAKEN_AT_ONCE), (Form::Capped, QUEUE_CAP)] {
        let bindings = bindings(form, &pass.routes());
        let mut conn = connection(&fx.core).await;
        with_open_take!(conn, fx.core, pass, &bindings, task_run_id, |taken| {
            assert_eq!(taken.len(), wanted, "{form:?}");
            assert!(taken.iter().all(|id| !held.contains(id)), "{form:?}");
        });
    }
    client.batch_execute("ROLLBACK").await.expect("roll back");
}

/// A failover lost the registration of a worker, and the new primary gave its number to
/// another process. No form of the take gives the worker an entry, and the other process
/// gets the due ones.
#[tokio::test]
async fn a_lost_registration_takes_no_attempt_under_its_reissued_number() {
    let fx = TaskSendFixture::new().await;
    let (routes, due) = due_attempts(&fx, 1).await;
    let of_the_other = attempts_request(&fx, routes).await;
    let mut of_the_lost_one = of_the_other.clone();
    of_the_lost_one.registration.booted_at -= Duration::from_micros(1);
    let pass = AttemptsPass::new(&of_the_lost_one, 60_000_000);
    let deadline = fx.core.worker_parent_work_deadline();
    for form in FORMS {
        let bindings = bindings(form, &pass.routes());
        let mut conn = connection(&fx.core).await;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let (statement, bound) = pass.bound(&bindings);
        let rows = query_in(&mut tx, StatementLog::Off, &bound, deadline)
            .await
            .expect("the take");
        let taken = pass.decode(statement, &rows).expect("the taken rows");
        assert!(!taken.flags.worker_found, "{form:?}: it is another worker");
        assert!(taken.claimed.is_empty(), "{form:?}: {:?}", taken.claimed);
        tx.commit(deadline).await.expect("commit");
    }

    let claimed = super::claim_attempts(&fx.core, StatementLog::Off, &of_the_other)
        .await
        .expect("the claim of the other process");
    assert_eq!(claimed.claimed.len(), due.len().min(TAKEN_AT_ONCE));
}

/// The look of a pass that finds no free permit: a row of the same number with another
/// start time is not the worker.
#[tokio::test]
async fn a_lost_registration_is_not_live_when_its_number_is_reissued() {
    let fx = TaskSendFixture::new().await;
    let other = registration_of(&fx.core, fx.ids.worker_id).await;
    let lost = WorkerRegistration {
        booted_at: other.booted_at - Duration::from_micros(1),
        ..other
    };
    let deadline = fx.core.worker_parent_work_deadline();
    let mut conn = connection(&fx.core).await;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    for (registration, live) in [(lost, false), (other, true)] {
        let found = super::worker_is_live(&mut tx, StatementLog::Off, registration, deadline)
            .await
            .expect("the look");
        assert_eq!(found, live, "{registration:?}");
    }
    tx.commit(deadline).await.expect("commit");
}
