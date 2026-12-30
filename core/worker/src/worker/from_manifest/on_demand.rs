//! The isolated child that a worker with shared children only starts on demand,
//! as the claim loop drives it: a look at the isolated routes at most once in
//! each [`CLAIM_POLL_INTERVAL`], the start of the child in the place of one
//! shared seat while work waits, and its end when no work waits
//! ([`crate::worker::executor::slots::on_demand`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio::time::Instant;

use super::claimed::QueueNames;
use super::step_rest::{ClaimTurn, StepRest};
use crate::worker::children::{OnDemandIsolated, WorkerChildren};
use crate::worker::executor::slots::on_demand::{RouteLook, WaitingWork};
use crate::worker::worker::{WaitingIsolatedRoute, WorkerCoordinator};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_store::broker::claims::{LeftInRoutes, NextDue};

/// Looks at the isolated routes of a worker whose isolated child starts on
/// demand, when a look is due, and starts the child when work waits and a shared
/// seat is free. Notes in `rest` when the next look is due, or that work waits
/// for a seat. The claim turns of the isolated budget run while that child is
/// free. Without it they can claim nothing, and the look finds their work, so a
/// freed shared seat starts no step for them. Nothing for a worker with isolated
/// children. A failed look is
/// logged and changes nothing; the next look runs one interval later.
pub(super) async fn look_for_isolated_work(
    coordinator: &WorkerCoordinator,
    children: &WorkerChildren,
    queue_names: &QueueNames,
    rest: &mut StepRest,
) {
    let Some(on_demand) = children.on_demand() else {
        return;
    };
    let now = Instant::now();
    let next_look = match on_demand.seat().look_at(now, CLAIM_POLL_INTERVAL) {
        RouteLook::NotBefore(next) => next,
        RouteLook::Due => {
            look(coordinator, on_demand, queue_names).await;
            now + CLAIM_POLL_INTERVAL
        }
    };
    children.start_on_demand_child_in_a_free_seat();
    let left = match on_demand.seat().waits_for_seat() {
        true => LeftInRoutes::NotRead,
        false => LeftInRoutes::NoneDue(NextDue::At(next_look)),
    };
    rest.note(ClaimTurn::LookForIsolatedWork, left);
    let of_isolated_turns = match children.free_capacity().isolated {
        0 => LeftInRoutes::NoneDue(NextDue::NoneWaits),
        1.. => LeftInRoutes::NotRead,
    };
    rest.note(
        ClaimTurn::WakeUpsOf(ExecutionMode::Isolated),
        of_isolated_turns,
    );
    rest.note(
        ClaimTurn::AttemptsOf(ExecutionMode::Isolated),
        of_isolated_turns,
    );
}

/// One look: what it found is noted at the seat of the child. The first look
/// that finds work logs the route on which it waits.
async fn look(
    coordinator: &WorkerCoordinator,
    on_demand: &OnDemandIsolated,
    queue_names: &QueueNames,
) {
    match coordinator.waiting_isolated_route().await {
        Ok(Some(route)) => match on_demand.work_waits() {
            WaitingWork::New => log_waiting_route(route, queue_names),
            WaitingWork::Known => {}
        },
        Ok(None) => on_demand.no_work_waits(),
        Err(error) => tracing::warn!(
            %error,
            "the worker could not look at its isolated routes ({error}); it looks again"
        ),
    }
}

/// Logs that work waits on `route` and that the worker starts its isolated
/// child for it.
fn log_waiting_route(route: WaitingIsolatedRoute, queue_names: &QueueNames) {
    let queue = queue_names.get(route.queue_id).unwrap_or("unknown");
    let work = route.work.as_str();
    tracing::info!(
        route_id = route.route_id,
        queue,
        "{work} on the ISOLATED route of queue '{queue}' must run alone in a child process, and \
         the worker has shared children only; it starts one isolated child in the place of one \
         shared seat"
    );
}
