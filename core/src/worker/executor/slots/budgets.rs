//! The capacity in service of each budget, sent with each claim pass. Pure.
//!
//! - `ISOLATED`: the isolated slots that are not down.
//! - A shared class: every seat of a slot that is booting, open or retiring;
//!   the runs of a closing slot; nothing for a down slot; and, beside each,
//!   the runs of the child that drains beside the slot's child.

#[cfg(any(test, feature = "test-support"))]
use std::collections::BTreeMap;

use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::claim_plan::ClaimPlan;
#[cfg(any(test, feature = "test-support"))]
use perennial_core_store::broker::claim_plan::ClaimRoute;

#[cfg(any(test, feature = "test-support"))]
/// A route referenced a budget class that has no configured capacity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("route for {class} targets unheld budget {budget}")]
pub struct UnheldBudget {
    pub class: ExecutionMode,
    pub budget: ExecutionMode,
}

#[cfg(any(test, feature = "test-support"))]
/// Active budgets and class routes advertised by a worker on a claim pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimClasses {
    budgets: BTreeMap<ExecutionMode, u32>,
    routes: BTreeMap<ExecutionMode, ExecutionMode>,
}

#[cfg(any(test, feature = "test-support"))]
impl ClaimClasses {
    /// Builds validated class budgets and routes: every route target must exist in `budgets`.
    pub fn new(
        budgets: BTreeMap<ExecutionMode, u32>,
        routes: BTreeMap<ExecutionMode, ExecutionMode>,
    ) -> Result<Self, UnheldBudget> {
        for (&class, &budget) in &routes {
            if !budgets.contains_key(&budget) {
                return Err(UnheldBudget { class, budget });
            }
        }
        Ok(Self { budgets, routes })
    }

    pub fn budgets(&self) -> &BTreeMap<ExecutionMode, u32> {
        &self.budgets
    }

    pub fn routes(&self) -> &BTreeMap<ExecutionMode, ExecutionMode> {
        &self.routes
    }
}

/// The service state of one slot, as the claim sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotService {
    /// A child boots; its slot counts as capacity, so the first claim does
    /// not wait for every child.
    Booting,
    /// A child serves.
    InService,
    /// A shared child takes no new task; `runs` tasks are still on it.
    Closing { runs: u32 },
    /// The child retires; a new one boots next.
    Retiring,
    /// The slot is down after a boot failure that can clear.
    Down,
}

/// The seats of the child of a shared slot that drains beside the slot's
/// child, as the claim sees them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainingSeats {
    NoDrainingChild,
    /// The draining child holds `runs` seats until its occupants end.
    Draining {
        runs: u32,
    },
}

/// One shared slot: the state of the child that it serves, the seats of a
/// child, and the seats of its draining child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedSlotService {
    pub service: SlotService,
    pub seats: u32,
    pub draining: DrainingSeats,
}

#[cfg(any(test, feature = "test-support"))]
/// The capacity of one budget in a claim pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetCapacity {
    pub budget: ExecutionMode,
    pub in_service: u32,
}

/// The children or seats of each budget that take a task at once: an
/// isolated child that waits for a task, a free seat of an open shared
/// child, less the tasks that already wait for one (Python
/// `SlotPool.free_slots`, `free_shared_async_seats`,
/// `free_shared_thread_seats`). A kind with no pool has 0.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FreeCapacity {
    pub isolated: u32,
    pub shared_async: u32,
    pub shared_thread: u32,
}

impl FreeCapacity {
    /// The free capacity of `budget`.
    pub fn of(&self, budget: ExecutionMode) -> u32 {
        match budget {
            ExecutionMode::Isolated => self.isolated,
            ExecutionMode::SharedAsync => self.shared_async,
            ExecutionMode::SharedThread => self.shared_thread,
        }
    }

    /// This capacity after `taken` places of `budget` were used. Pure.
    pub fn less(self, budget: ExecutionMode, taken: usize) -> Self {
        let taken = u32::try_from(taken).unwrap_or(u32::MAX);
        let mut left = self;
        match budget {
            ExecutionMode::Isolated => left.isolated = self.isolated.saturating_sub(taken),
            ExecutionMode::SharedAsync => {
                left.shared_async = self.shared_async.saturating_sub(taken);
            }
            ExecutionMode::SharedThread => {
                left.shared_thread = self.shared_thread.saturating_sub(taken);
            }
        }
        left
    }

    /// The free seats of both shared kinds. Pure.
    pub fn shared_seats(self) -> u32 {
        self.shared_async.saturating_add(self.shared_thread)
    }

    /// This capacity with one shared seat less, of the kind with more free
    /// seats. Pure.
    pub fn less_one_shared_seat(self) -> Self {
        match self.shared_async >= self.shared_thread {
            true => self.less(ExecutionMode::SharedAsync, 1),
            false => self.less(ExecutionMode::SharedThread, 1),
        }
    }
}

/// What is taken in one pool now, read under one lock, for the claim: the
/// children or seats that a task takes (a run, a task that waits for a
/// child or a seat, and a child that may still run the code of an ended run
/// because its exit is not seen yet), and the ids of the tasks that a child
/// of the pool runs or may still run.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PoolTaken {
    pub(crate) taken: u32,
    pub(crate) live_task_ids: Vec<uuid::Uuid>,
}

#[cfg(any(test, feature = "test-support"))]
/// The capacity of the `ISOLATED` budget.
pub fn isolated_capacity(slots: &[SlotService]) -> u32 {
    let in_service = slots
        .iter()
        .filter(|slot| !matches!(slot, SlotService::Down))
        .count();
    u32::try_from(in_service).unwrap_or(u32::MAX)
}

#[cfg(any(test, feature = "test-support"))]
/// The capacity of a shared budget: the seats of the child that each slot
/// serves, and the runs of its draining child.
pub fn shared_capacity(slots: &[SharedSlotService]) -> u32 {
    slots
        .iter()
        .map(|slot| {
            let serving = match slot.service {
                SlotService::Booting | SlotService::InService | SlotService::Retiring => slot.seats,
                SlotService::Closing { runs } => runs,
                SlotService::Down => 0,
            };
            let draining = match slot.draining {
                DrainingSeats::NoDrainingChild => 0,
                DrainingSeats::Draining { runs } => runs,
            };
            serving.saturating_add(draining)
        })
        .fold(0_u32, u32::saturating_add)
}

/// The slots of a worker, per kind, as the claim sees them.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PoolService {
    pub isolated: Vec<SlotService>,
    pub shared_async: Vec<SharedSlotService>,
    pub shared_thread: Vec<SharedSlotService>,
}

impl PoolService {
    /// The plan of this worker: a budget for each kind it runs children of.
    pub fn plan(&self) -> ClaimPlan {
        ClaimPlan::for_children(
            self.isolated.len(),
            self.shared_async.len(),
            self.shared_thread.len(),
        )
    }

    #[cfg(any(test, feature = "test-support"))]
    /// The capacity of every budget of the plan.
    pub fn capacities(&self) -> Vec<BudgetCapacity> {
        self.plan()
            .budgets()
            .into_iter()
            .map(|budget| BudgetCapacity {
                budget,
                in_service: match budget {
                    ExecutionMode::Isolated => isolated_capacity(&self.isolated),
                    ExecutionMode::SharedAsync => shared_capacity(&self.shared_async),
                    ExecutionMode::SharedThread => shared_capacity(&self.shared_thread),
                },
            })
            .collect()
    }

    #[cfg(any(test, feature = "test-support"))]
    /// The budgets and routes of one claim pass (Python `_claim_params`:
    /// `budgets_json(self._claim_capacity())`, `routes_json(claim_plan)`):
    /// the capacity in service of each budget of the plan, and the budget of
    /// each class that the plan serves. A class the plan does not serve has
    /// no route, so the claim takes no row of it. The routes come from
    /// [`ClaimPlan::route`], the one routing rule of the worker.
    pub fn claim_classes(&self) -> ClaimClasses {
        let plan = self.plan();
        let budgets = self
            .capacities()
            .into_iter()
            .map(|capacity| (capacity.budget, capacity.in_service))
            .collect();
        let routes = ExecutionMode::ALL
            .into_iter()
            .filter_map(|class| match plan.route(class) {
                ClaimRoute::ServedBy(budget) => Some((class, budget)),
                ClaimRoute::NotServed => None,
            })
            .collect();
        match ClaimClasses::new(budgets, routes) {
            Ok(classes) => classes,
            // The plan gives a budget to each class it routes to, so a route
            // to a missing budget is a defect of the plan.
            Err(unheld) => panic!("the claim plan of the worker broke its own rule: {unheld}"),
        }
    }

    /// The seats of the worker: one per isolated slot plus the seats of each
    /// shared slot (Python `core/worker/config.py`, the seat count). The
    /// claim of today takes this one number until it takes a budget per
    /// class.
    #[cfg(any(test, feature = "test-support"))]
    pub fn total_capacity(&self) -> u32 {
        self.capacities()
            .iter()
            .map(|capacity| capacity.in_service)
            .fold(0_u32, u32::saturating_add)
    }
}
