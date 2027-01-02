//! The tests of `broker::claims::take::order_tests` that use the layer durable.

use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_db::db::{CorePool, IsolationLevel, PooledConnection};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_store::broker::claims::take::order_tests::{bindings, first_due, Form};
use perennial_core_store::broker::claims::take::{ClaimKind, WakeUpsPass};
use perennial_core_store::broker::claims::ClaimWakeUpsRequest;
use perennial_core_store::broker::core_rows::{checkout_batch, query_in, StatementLog};
use uuid::Uuid;

/// How many entries one take asks for.
const TAKEN_AT_ONCE: usize = 4;

/// The limit of each queue in the form with a tight queue cap.
const QUEUE_CAP: usize = 3;

/// The entries of each route. The first claim could lock all of them if it
/// locked up to its limits in every route.
const DUE_IN_EACH_ROUTE: usize = QUEUE_CAP;

/// The one queue priority of every route in these tests.
const QUEUE_PRIORITY: i16 = 50;

const FORMS: [Form; 2] = [Form::Simple, Form::Capped];

fn limit() -> ClaimLimit {
    ClaimLimit::try_from(TAKEN_AT_ONCE).expect("a limit above zero")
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
        perennial_core_store::broker::core_rows::roll_back(tx, deadline)
            .await
            .expect("roll back");
    }};
}

async fn connection(pool: &CorePool) -> PooledConnection {
    checkout_batch(
        pool,
        &perennial_core_store::broker::claims::take::LOCK_LIVE_WORKER_FOR_SHARE,
        pool.worker_parent_work_deadline(),
    )
    .await
    .expect("a connection")
}

/// The wake-ups of three workflows, each with a route of its own in one
/// queue. The runs start in turn, the workflow with the highest route id
/// first.
async fn due_wake_ups(
    h: &GraphTestHarness,
    rounds: usize,
) -> (ClaimWakeUpsRequest, Vec<(Uuid, i16)>) {
    let mut routes = h.all_wake_up_routes();
    routes.sort_by_key(|route| std::cmp::Reverse(route.route_id));
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let mut due = Vec::new();
    for _round in 0..rounds {
        for route in &routes {
            let name: String = client
                .query_one(
                    "SELECT w.name FROM perennial.perennial_workflow_versions v \
                     JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id \
                     WHERE v.workflow_version_id = $1",
                    &[&route.workflow_version_id],
                )
                .await
                .expect("the workflow of the route")
                .get(0);
            due.push((h.start_graph(&name, 1, b"{}").await, route.queue_id));
        }
    }
    let request = ClaimWakeUpsRequest {
        registration: perennial_core_store::test_support::registries::registration_of(
            &h.pool,
            h.ids.worker_id,
        )
        .await,
        routes: routes
            .into_iter()
            .map(
                |route| perennial_core_store::broker::claims::WakeUpClaimRouteInput {
                    queue_priority: QUEUE_PRIORITY,
                    ..route
                },
            )
            .collect(),
        limit: limit(),
        runs_held_by_worker: Vec::new(),
    };
    (request, due)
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

/// The same for the wake-ups of several workflows: each workflow version has
/// a route of its own.
#[tokio::test]
async fn wake_ups_of_several_workflows_are_taken_by_due_time_and_leave_the_rest_unlocked() {
    let h = GraphTestHarness::default_harness().await;
    let (request, due) = due_wake_ups(&h, DUE_IN_EACH_ROUTE).await;
    let pass = WakeUpsPass { request: &request };
    assert_order_and_locks!(&h.pool, pass, &due, workflow_run_id);
    h.teardown().await;
}

/// A failover lost the registration of a worker, and the new primary gave its number to
/// another process. No form of the take gives the worker a wake-up, and the other process
/// gets the due ones.
#[tokio::test]
async fn a_lost_registration_takes_no_wake_up_under_its_reissued_number() {
    let h = GraphTestHarness::default_harness().await;
    let (of_the_other, due) = due_wake_ups(&h, 1).await;
    let mut of_the_lost_one = of_the_other.clone();
    of_the_lost_one.registration.booted_at -= std::time::Duration::from_micros(1);
    let pass = WakeUpsPass {
        request: &of_the_lost_one,
    };
    let deadline = h.pool.worker_parent_work_deadline();
    for form in FORMS {
        let bindings = bindings(form, &pass.routes());
        let mut conn = connection(&h.pool).await;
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

    let claimed = perennial_core_store::broker::claims::claim_wake_ups(
        &h.pool,
        StatementLog::Off,
        &of_the_other,
    )
    .await
    .expect("the claim of the other process");
    assert_eq!(claimed.claimed.len(), due.len().min(TAKEN_AT_ONCE));
    h.teardown().await;
}
