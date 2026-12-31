//! The claim plan of a worker: which budget claims the rows of each execution mode,
//! by the children that the worker runs. Pure.
//!
//! - A class that the worker runs children for is claimed into its own budget.
//! - A shared class that the worker runs no children for is claimed into the
//!   `ISOLATED` budget when the worker runs isolated children: a task may get more
//!   isolation than its row asks, never less.
//! - A worker with shared children only starts one isolated child while `ISOLATED`
//!   rows wait: they have a budget, and the shared classes that it has no children
//!   for do not use it.
//! - Any other class is not served.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::core::task::ExecutionMode;

/// Whether the worker runs children of one class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildrenOfClass {
    Runs,
    /// The worker starts one child of the class while work of the class waits.
    OnDemand,
    None,
}

impl ChildrenOfClass {
    fn of_count(children: usize) -> Self {
        match children {
            0 => Self::None,
            _ => Self::Runs,
        }
    }
}

/// The budget that claims rows of a class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimRoute {
    ServedBy(ExecutionMode),
    NotServed,
}

/// The routes of a worker, from the classes it runs children for. Every
/// route follows from these three facts, so a plan cannot hold a route the
/// rules refuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimPlan {
    isolated: ChildrenOfClass,
    shared_async: ChildrenOfClass,
    shared_thread: ChildrenOfClass,
}

impl ClaimPlan {
    /// The plan of a worker that runs these children.
    pub fn for_children(isolated: usize, shared_async: usize, shared_thread: usize) -> Self {
        Self {
            isolated: ChildrenOfClass::of_count(isolated),
            shared_async: ChildrenOfClass::of_count(shared_async),
            shared_thread: ChildrenOfClass::of_count(shared_thread),
        }
    }

    /// This plan for a worker that starts one isolated child on demand: the
    /// `ISOLATED` rows have a budget. A shared class with no children stays not
    /// served. Pure.
    pub fn with_isolated_on_demand(self) -> Self {
        Self {
            isolated: ChildrenOfClass::OnDemand,
            ..self
        }
    }

    /// Whether the isolated child of the worker starts on demand. Pure.
    pub fn starts_isolated_on_demand(self) -> bool {
        match self.isolated {
            ChildrenOfClass::OnDemand => true,
            ChildrenOfClass::Runs | ChildrenOfClass::None => false,
        }
    }

    /// The classes whose rows the worker claims ahead of its free seats, in the
    /// order of [`ExecutionMode::ALL`]: every served class but the `ISOLATED`
    /// one of an on-demand child, which has no process to wait for. Pure.
    pub fn claimed_ahead_classes(self) -> Vec<ExecutionMode> {
        self.served_classes()
            .into_iter()
            .filter(|class| self.children_of(*class) != ChildrenOfClass::OnDemand)
            .collect()
    }

    fn children_of(self, class: ExecutionMode) -> ChildrenOfClass {
        match class {
            ExecutionMode::Isolated => self.isolated,
            ExecutionMode::SharedAsync => self.shared_async,
            ExecutionMode::SharedThread => self.shared_thread,
        }
    }

    /// The budget that claims rows of `class`.
    pub fn route(self, class: ExecutionMode) -> ClaimRoute {
        match (self.children_of(class), class, self.isolated) {
            (ChildrenOfClass::Runs | ChildrenOfClass::OnDemand, _, _) => {
                ClaimRoute::ServedBy(class)
            }
            (ChildrenOfClass::None, ExecutionMode::Isolated, _) => ClaimRoute::NotServed,
            (
                ChildrenOfClass::None,
                ExecutionMode::SharedAsync | ExecutionMode::SharedThread,
                ChildrenOfClass::Runs,
            ) => ClaimRoute::ServedBy(ExecutionMode::Isolated),
            (
                ChildrenOfClass::None,
                ExecutionMode::SharedAsync | ExecutionMode::SharedThread,
                ChildrenOfClass::OnDemand | ChildrenOfClass::None,
            ) => ClaimRoute::NotServed,
        }
    }

    /// The budget classes, in the order of [`ExecutionMode::ALL`].
    pub fn budgets(self) -> Vec<ExecutionMode> {
        ExecutionMode::ALL
            .into_iter()
            .filter(|class| self.children_of(*class) != ChildrenOfClass::None)
            .collect()
    }

    /// The classes whose rows the worker claims into some budget, in the
    /// order of [`ExecutionMode::ALL`]: the classes of its capability.
    pub fn served_classes(self) -> Vec<ExecutionMode> {
        ExecutionMode::ALL
            .into_iter()
            .filter(|class| match self.route(*class) {
                ClaimRoute::ServedBy(_) => true,
                ClaimRoute::NotServed => false,
            })
            .collect()
    }

    /// The classes whose rows the budget of `budget` claims.
    pub fn served_by(self, budget: ExecutionMode) -> Vec<ExecutionMode> {
        ExecutionMode::ALL
            .into_iter()
            .filter(|class| self.route(*class) == ClaimRoute::ServedBy(budget))
            .collect()
    }
}
